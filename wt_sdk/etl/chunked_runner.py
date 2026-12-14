"""Process-isolated whole-job execution behind the existing ETL CLI."""

from __future__ import annotations

import hashlib
import json
import os
import re
import signal
import subprocess
import sys
import threading
import time
from contextlib import contextmanager
from dataclasses import asdict
from datetime import datetime, timezone
from functools import partial
from pathlib import Path
from typing import Iterable
from uuid import uuid4

import wt_sdk._time as sdk_time
from wt_sdk import GatewayConfig, TableConfig, WTGatewayClient
from wt_sdk.etl import (
    ETLEngine,
    ETLRunFailed,
    PipelineDefinition,
    PipelineMode,
    RunSummary,
    load_pipeline,
)
from wt_sdk.etl.policy import TrainabilityPolicy
from wt_sdk.etl.rss import RSSMonitor
from wt_sdk.trajectory_stats.service import TrajectoryStatsService
from wt_sdk.trajectory_stats.store import TrajectoryStatsStore

try:
    import fcntl
except ImportError:  # pragma: no cover - production workers are Linux.
    fcntl = None


DEFAULT_CHUNK_SIZE = 50
_STATE_SCHEMA_VERSION = 1
_COUNT_FIELDS = (
    "buckets_scanned",
    "discovery_rows",
    "sessions_processed",
    "sessions_failed",
    "sessions_warned",
    "source_rows",
    "selected_rows",
    "successful_rows",
    "failed_rows",
    "landing_rows_updated",
    "serving_rows_upserted",
)
_PHASE_FIELDS = ("discovery", "load", "transform", "sink")


class ChunkedRunnerError(RuntimeError):
    """Raised when the parent cannot safely coordinate a report directory."""


@contextmanager
def _report_directory_lock(report_dir: Path):
    report_dir.mkdir(parents=True, exist_ok=True)
    lock_path = report_dir / ".chunk_runner.lock"
    if fcntl is None:  # pragma: no cover - Windows fallback is not a production target.
        raise ChunkedRunnerError("chunked ETL requires platform file-lock support")
    with lock_path.open("a+", encoding="utf-8") as lock_file:
        try:
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise ChunkedRunnerError(
                f"report directory is already being executed: {report_dir}"
            ) from exc
        lock_file.seek(0)
        lock_file.truncate()
        lock_file.write(f"{os.getpid()}\n")
        lock_file.flush()
        try:
            yield
        finally:
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)


def _atomic_write_json(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{os.getpid()}.{uuid4().hex}.tmp")
    try:
        temporary.write_text(
            json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
        temporary.replace(path)
    finally:
        if temporary.exists():
            temporary.unlink()


def _load_state(path: Path) -> dict:
    if not path.exists():
        return {"schema_version": _STATE_SCHEMA_VERSION, "plans": {}}
    try:
        state = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ChunkedRunnerError(f"cannot read chunk state {path}: {exc}") from exc
    if (
        not isinstance(state, dict)
        or state.get("schema_version") != _STATE_SCHEMA_VERSION
        or not isinstance(state.get("plans"), dict)
    ):
        raise ChunkedRunnerError(f"unsupported or malformed chunk state: {path}")
    return state


def _safe_filename_component(value: str) -> str:
    normalized = re.sub(r"[^A-Za-z0-9._-]+", "_", value.strip())
    return normalized.strip("._-") or "etl"


def _iso_time(timestamp_ms: int) -> str:
    return datetime.fromtimestamp(timestamp_ms / 1000, tz=timezone.utc).isoformat().replace(
        "+00:00", "Z"
    )


def _new_pipeline_run_id(pipeline: PipelineDefinition, started_at_ms: int) -> str:
    timestamp = datetime.fromtimestamp(
        started_at_ms / 1000, tz=timezone.utc
    ).strftime("%Y%m%dT%H%M%S.%fZ")
    identity = _safe_filename_component(f"{pipeline.name}__v{pipeline.version}")
    return f"{identity}__{timestamp}__{uuid4().hex[:12]}"


def _write_report(payload: dict, report_dir: Path) -> Path:
    path = report_dir / f"{payload['pipeline_run_id']}.json"
    payload["report_path"] = str(path.resolve())
    _atomic_write_json(path, payload)
    return path


def _table_config_payload(table_config: TableConfig) -> dict:
    return {
        "profile": table_config.profile,
        "landing_table": table_config.landing_table,
        "serving_table": table_config.serving_table,
        "landing_db_uri": table_config.landing_db_uri,
        "serving_db_uri": table_config.serving_db_uri,
    }


def _plan_identity(
    pipeline: PipelineDefinition,
    job_ids: Iterable[str],
    table_config: TableConfig,
    trainability_policy: TrainabilityPolicy,
    dry_run: bool,
) -> dict:
    normalized_job_ids = sorted({job_id.strip() for job_id in job_ids if job_id.strip()})
    if not normalized_job_ids:
        raise ValueError("at least one non-empty job_id is required")
    return {
        "pipeline_name": pipeline.name,
        "pipeline_version": pipeline.version,
        "mode": pipeline.mode.value,
        "job_ids": normalized_job_ids,
        "table_config": _table_config_payload(table_config),
        "trainability_policy": trainability_policy.value,
        "job_discovery_filter": pipeline.job_discovery_filter,
        "dry_run": dry_run,
    }


def _plan_id(identity: dict) -> str:
    serialized = json.dumps(identity, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(serialized.encode("utf-8")).hexdigest()[:24]


def _new_chunk(chunk_id: str, job_id: str, session_ids: list[str]) -> dict:
    return {
        "chunk_id": chunk_id,
        "job_id": job_id,
        "session_ids": session_ids,
        "status": "PENDING",
        "attempt": 0,
        "return_code": None,
        "started_at_ms": None,
        "ended_at_ms": None,
        "report_path": None,
        "child_log_path": None,
        "rss_samples_path": None,
        "error": None,
        "child_pid": None,
        "last_rss": None,
        "rss_peak_bytes": None,
        "rss_peak_source": "unavailable",
    }


def _chunk_sessions(
    session_keys: Iterable[tuple[str, str]],
    *,
    chunk_size: int,
    next_sequence: int,
) -> tuple[list[dict], int]:
    by_job: dict[str, set[str]] = {}
    for job_id, session_id in session_keys:
        by_job.setdefault(job_id, set()).add(session_id)
    chunks = []
    sequence = next_sequence
    for job_id in sorted(by_job):
        session_ids = sorted(by_job[job_id])
        for offset in range(0, len(session_ids), chunk_size):
            chunks.append(
                _new_chunk(
                    f"chunk-{sequence:06d}",
                    job_id,
                    session_ids[offset : offset + chunk_size],
                )
            )
            sequence += 1
    return chunks, sequence


def _new_finalization_state() -> dict:
    return {
        "status": "PENDING",
        "error": None,
        "counts": None,
        "session_counts": None,
        "p1_session_counts": None,
    }


def _new_trajectory_stats_state() -> dict:
    return {
        "initialized": False,
        "status": "PENDING",
        "error": None,
        "chunks": [],
        "previous_categories": [],
        "category_counts": None,
    }


def _new_plan(identity: dict, plan_id: str, chunk_size: int) -> dict:
    return {
        "plan_id": plan_id,
        "identity": identity,
        "chunk_size": chunk_size,
        "discovery_status": "PENDING",
        "discovery_error": None,
        "discovery_summary": None,
        "sessions": [],
        "initial_chunks": [],
        "chunks": [],
        "next_chunk_sequence": 1,
        "status": "PENDING",
        "finalization": _new_finalization_state(),
        "trajectory_stats": _new_trajectory_stats_state(),
    }


def _pid_alive(pid: object) -> bool:
    if not isinstance(pid, int) or isinstance(pid, bool) or pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def _report_files(report_dir: Path) -> list[Path]:
    return sorted(path for path in report_dir.glob("*.json") if path.is_file())


def _validate_chunk_report(
    payload: object,
    *,
    pipeline: PipelineDefinition,
    chunk: dict,
    trainability_policy: TrainabilityPolicy,
    expected_status: str | None = None,
) -> dict:
    if not isinstance(payload, dict):
        raise ValueError("report is not a JSON object")
    status = payload.get("status")
    if expected_status is None and status not in {"SUCCEEDED", "FAILED"}:
        raise ValueError(f"report status must be SUCCEEDED or FAILED, got {status!r}")
    if expected_status is not None and status != expected_status:
        raise ValueError(f"report status must be {expected_status!r}, got {status!r}")
    expected = {
        "pipeline_name": pipeline.name,
        "pipeline_version": pipeline.version,
        "mode": pipeline.mode.value,
        "trainability_policy": trainability_policy.value,
    }
    for field, value in expected.items():
        if payload.get(field) != value:
            raise ValueError(f"report {field} must be {value!r}, got {payload.get(field)!r}")
    if set(payload.get("job_ids") or []) != {chunk["job_id"]}:
        raise ValueError(f"report job_ids must contain only {chunk['job_id']!r}")
    if not isinstance(payload.get("pipeline_run_id"), str) or not payload["pipeline_run_id"]:
        raise ValueError("report pipeline_run_id is missing")
    for field in _COUNT_FIELDS:
        value = payload.get(field)
        if not isinstance(value, int) or isinstance(value, bool) or value < 0:
            raise ValueError(f"report {field} must be a non-negative integer")
    timings = payload.get("phase_timings_ms")
    if not isinstance(timings, dict):
        raise ValueError("report phase_timings_ms must be an object")
    for field in _PHASE_FIELDS:
        value = timings.get(field)
        if not isinstance(value, (int, float)) or isinstance(value, bool) or value < 0:
            raise ValueError(f"report phase timing {field} must be non-negative")
    for field in ("warnings", "failures", "dirty_sessions", "failed_row_ids"):
        if not isinstance(payload.get(field), list):
            raise ValueError(f"report {field} must be a list")
    if status == "SUCCEEDED":
        if payload["sessions_processed"] != len(chunk["session_ids"]):
            raise ValueError(
                "successful report sessions_processed must cover every chunk session: "
                f"{payload['sessions_processed']} != {len(chunk['session_ids'])}"
            )
        for field in ("sessions_failed", "failed_rows"):
            if payload[field] != 0:
                raise ValueError(f"successful report {field} must be zero")
        if payload["failures"]:
            raise ValueError("successful report failures must be empty")
    return payload


def _read_chunk_report(
    report_dir: Path,
    *,
    pipeline: PipelineDefinition,
    chunk: dict,
    trainability_policy: TrainabilityPolicy,
) -> tuple[dict | None, Path | None, str | None]:
    paths = _report_files(report_dir)
    if not paths:
        return None, None, "child produced no JSON report"
    path = paths[-1]
    if len(paths) != 1:
        return None, path, f"child produced {len(paths)} JSON reports instead of one"
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
        return (
            _validate_chunk_report(
                payload,
                pipeline=pipeline,
                chunk=chunk,
                trainability_policy=trainability_policy,
            ),
            path,
            None,
        )
    except (OSError, json.JSONDecodeError, ValueError, TypeError) as exc:
        return None, path, str(exc)


def _read_session_stats_report(
    report_dir: Path,
    *,
    chunk: dict,
    expected_status: str | None = None,
) -> tuple[dict | None, Path | None, str | None]:
    paths = _report_files(report_dir)
    if not paths:
        return None, None, "stats child produced no JSON report"
    path = paths[-1]
    if len(paths) != 1:
        return None, path, f"stats child produced {len(paths)} JSON reports instead of one"
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(payload, dict):
            raise ValueError("stats report is not a JSON object")
        if payload.get("kind") != "session_trajectory_stats":
            raise ValueError("report kind must be session_trajectory_stats")
        status = payload.get("status")
        if status not in {"SUCCEEDED", "FAILED"}:
            raise ValueError(f"invalid stats report status: {status!r}")
        if expected_status is not None and status != expected_status:
            raise ValueError(f"stats report status must be {expected_status}")
        if payload.get("job_id") != chunk["job_id"]:
            raise ValueError("stats report job_id does not match its chunk")
        if payload.get("session_ids") != chunk["session_ids"]:
            raise ValueError("stats report sessions do not match their chunk")
        sessions_updated = payload.get("sessions_updated")
        if (
            not isinstance(sessions_updated, int)
            or isinstance(sessions_updated, bool)
            or sessions_updated < 0
        ):
            raise ValueError("stats report sessions_updated must be non-negative")
        if status == "SUCCEEDED" and sessions_updated != len(chunk["session_ids"]):
            raise ValueError("successful stats report does not cover every chunk session")
        return payload, path, None
    except (OSError, json.JSONDecodeError, ValueError, TypeError) as exc:
        return None, path, str(exc)


def _read_stored_session_stats_report(chunk: dict) -> dict:
    path_value = chunk.get("report_path")
    if not path_value:
        raise ValueError("succeeded stats chunk has no report path")
    payload, _path, error = _read_session_stats_report(
        Path(path_value).parent,
        chunk=chunk,
        expected_status="SUCCEEDED",
    )
    if error is not None:
        raise ValueError(error)
    return payload


def _read_stored_chunk_report(
    chunk: dict,
    *,
    pipeline: PipelineDefinition,
    trainability_policy: TrainabilityPolicy,
    expected_status: str,
) -> dict:
    path_value = chunk.get("report_path")
    if not path_value:
        raise ValueError(f"{expected_status.lower()} chunk has no report path")
    path = Path(path_value)
    payload = json.loads(path.read_text(encoding="utf-8"))
    return _validate_chunk_report(
        payload,
        pipeline=pipeline,
        chunk=chunk,
        trainability_policy=trainability_policy,
        expected_status=expected_status,
    )


def _read_successful_report(
    chunk: dict,
    *,
    pipeline: PipelineDefinition,
    trainability_policy: TrainabilityPolicy,
) -> dict:
    return _read_stored_chunk_report(
        chunk,
        pipeline=pipeline,
        trainability_policy=trainability_policy,
        expected_status="SUCCEEDED",
    )


def _invalidate_serving_finalization(plan: dict, pipeline: PipelineDefinition) -> None:
    if pipeline.mode is PipelineMode.SERVING and not plan["identity"]["dry_run"]:
        plan["finalization"] = _new_finalization_state()
        plan["trajectory_stats"] = _new_trajectory_stats_state()


def _prepare_existing_trajectory_stats(plan: dict) -> None:
    stats = plan.setdefault("trajectory_stats", _new_trajectory_stats_state())
    for chunk in stats.get("chunks", []):
        if chunk.get("status") == "RUNNING":
            if _pid_alive(chunk.get("child_pid")):
                raise ChunkedRunnerError(
                    f"session stats chunk {chunk['chunk_id']} still has a live child "
                    f"process (pid {chunk['child_pid']})"
                )
            chunk["status"] = "PENDING"
            chunk["error"] = "previous parent exited before committing stats progress"
            chunk["child_pid"] = None
        if chunk.get("status") == "SUCCEEDED":
            try:
                _read_stored_session_stats_report(chunk)
            except (OSError, json.JSONDecodeError, ValueError, TypeError) as exc:
                chunk["status"] = "PENDING"
                chunk["error"] = f"previous stats success report is no longer valid: {exc}"
                stats["status"] = "PENDING"
                stats["category_counts"] = None


def _prepare_existing_plan(
    plan: dict,
    *,
    pipeline: PipelineDefinition,
    trainability_policy: TrainabilityPolicy,
    chunk_size: int,
) -> None:
    for chunk in plan["chunks"]:
        if chunk.get("status") == "RUNNING":
            if _pid_alive(chunk.get("child_pid")):
                raise ChunkedRunnerError(
                    f"chunk {chunk['chunk_id']} still has a live child process "
                    f"(pid {chunk['child_pid']})"
                )
            chunk["status"] = "PENDING"
            chunk["error"] = "previous parent exited before committing chunk progress"
            chunk["child_pid"] = None
        if chunk.get("status") == "SUCCEEDED":
            try:
                _read_successful_report(
                    chunk,
                    pipeline=pipeline,
                    trainability_policy=trainability_policy,
                )
            except (OSError, json.JSONDecodeError, ValueError, TypeError) as exc:
                chunk["status"] = "PENDING"
                chunk["error"] = f"previous success report is no longer valid: {exc}"

    _prepare_existing_trajectory_stats(plan)
    if plan.get("chunk_size") == chunk_size:
        if any(chunk.get("status") != "SUCCEEDED" for chunk in plan["chunks"]):
            _invalidate_serving_finalization(plan, pipeline)
        return

    succeeded = [chunk for chunk in plan["chunks"] if chunk.get("status") == "SUCCEEDED"]
    completed_sessions = {
        (chunk["job_id"], session_id)
        for chunk in succeeded
        for session_id in chunk["session_ids"]
    }
    unfinished = [
        (session["job_id"], session["session_id"])
        for session in plan["sessions"]
        if (session["job_id"], session["session_id"]) not in completed_sessions
    ]
    new_chunks, next_sequence = _chunk_sessions(
        unfinished,
        chunk_size=chunk_size,
        next_sequence=plan["next_chunk_sequence"],
    )
    plan["chunks"] = succeeded + new_chunks
    plan["next_chunk_sequence"] = next_sequence
    plan["chunk_size"] = chunk_size
    if new_chunks:
        _invalidate_serving_finalization(plan, pipeline)


def _child_argv(
    pipeline: PipelineDefinition,
    chunk: dict,
    *,
    table_config: TableConfig,
    session_batch_size: int,
    sink_batch_size: int,
    dry_run: bool,
    confirm_production: bool,
    attempt_report_dir: Path,
) -> list[str]:
    argv = [
        sys.executable,
        "-m",
        "wt_sdk.etl.cli.chunk_worker",
        "--pipeline",
        pipeline.name,
        "--profile",
        table_config.profile,
        "--landing-table",
        table_config.landing_table,
        "--serving-table",
        table_config.serving_table,
        "--job-id",
        chunk["job_id"],
        "--session-id",
        *chunk["session_ids"],
        "--session-batch-size",
        str(session_batch_size),
        "--sink-batch-size",
        str(sink_batch_size),
        "--report-dir",
        str(attempt_report_dir),
    ]
    if dry_run:
        argv.append("--dry-run")
    if confirm_production:
        argv.append("--confirm-production")
    return argv


def _session_stats_child_argv(
    chunk: dict,
    *,
    table_config: TableConfig,
    confirm_production: bool,
    attempt_report_dir: Path,
    stats_landing_page_size: int,
    stats_landing_id_page_size: int,
) -> list[str]:
    argv = [
        sys.executable,
        "-m",
        "wt_sdk.etl.cli.session_stats_worker",
        "--profile",
        table_config.profile,
        "--landing-table",
        table_config.landing_table,
        "--serving-table",
        table_config.serving_table,
        "--job-id",
        chunk["job_id"],
        "--session-id",
        *chunk["session_ids"],
        "--report-dir",
        str(attempt_report_dir),
        "--landing-page-size",
        str(stats_landing_page_size),
        "--landing-id-page-size",
        str(stats_landing_id_page_size),
    ]
    if confirm_production:
        argv.append("--confirm-production")
    return argv


class _RunControl:
    def __init__(self) -> None:
        self.process = None
        self.stop_requested = False
        self.signal_number: int | None = None

    def request_stop(self, signum: int) -> None:
        self.stop_requested = True
        self.signal_number = signum
        self._terminate(signum)

    def _terminate(self, signum: int) -> None:
        process = self.process
        if process is None or process.poll() is not None:
            return
        try:
            os.killpg(process.pid, signum)
        except (ProcessLookupError, AttributeError):
            return
        except PermissionError:
            process.terminate()


def _next_attempt_dir(
    report_dir: Path,
    pipeline: PipelineDefinition,
    chunk: dict,
    *,
    namespace: str = "chunks",
) -> tuple[Path, int]:
    chunk_dir = (
        report_dir
        / namespace
        / _safe_filename_component(f"{pipeline.name}__v{pipeline.version}")
        / chunk["chunk_id"]
    )
    existing_numbers = []
    if chunk_dir.exists():
        for path in chunk_dir.glob("attempt-*"):
            try:
                existing_numbers.append(int(path.name.removeprefix("attempt-")))
            except ValueError:
                continue
    attempt = max([int(chunk.get("attempt") or 0), *existing_numbers]) + 1
    attempt_dir = chunk_dir / f"attempt-{attempt:06d}"
    (attempt_dir / "reports").mkdir(parents=True, exist_ok=False)
    return attempt_dir, attempt


def _stream_child_output(process, child_log, stage_name: str | None = None) -> None:
    if process.stdout is None:
        return
    try:
        for line in iter(process.stdout.readline, ""):
            if stage_name and line.strip():
                line = f"[{stage_name}] {line}"
            child_log.write(line)
            child_log.flush()
            sys.stdout.write(line)
            sys.stdout.flush()
        process.stdout.close()
    except (OSError, ValueError):
        pass


def _wait_after_kill(process, control: _RunControl) -> int | None:
    control._terminate(signal.SIGKILL)
    try:
        return process.wait(timeout=5)
    except subprocess.TimeoutExpired:
        return None


def _wait_for_child(process, control: _RunControl) -> tuple[int | None, bool]:
    termination_deadline = time.monotonic() + 5 if control.stop_requested else None
    while True:
        try:
            return process.wait(timeout=0.1), False
        except subprocess.TimeoutExpired:
            if not control.stop_requested:
                continue
            if process.poll() is not None:
                return process.returncode, False
            now = time.monotonic()
            if termination_deadline is None:
                termination_deadline = now + 5
            elif now >= termination_deadline:
                return_code = _wait_after_kill(process, control)
                return return_code, return_code is None


def _execute_chunk(
    chunk: dict,
    *,
    pipeline: PipelineDefinition,
    table_config: TableConfig,
    trainability_policy: TrainabilityPolicy,
    session_batch_size: int,
    sink_batch_size: int,
    dry_run: bool,
    confirm_production: bool,
    report_dir: Path,
    rss_sample_interval_seconds: float,
    state: dict,
    state_path: Path,
    control: _RunControl,
    argv_factory=None,
    report_reader=None,
    attempt_namespace: str = "chunks",
    stage_name: str | None = None,
) -> bool:
    attempt_dir, attempt = _next_attempt_dir(
        report_dir,
        pipeline,
        chunk,
        namespace=attempt_namespace,
    )
    attempt_report_dir = attempt_dir / "reports"
    child_log_path = attempt_dir / "child.log"
    rss_samples_path = attempt_dir / "rss_samples.jsonl"
    if argv_factory is not None:
        argv = argv_factory(attempt_report_dir=attempt_report_dir)
    else:
        argv = _child_argv(
            pipeline,
            chunk,
            table_config=table_config,
            session_batch_size=session_batch_size,
            sink_batch_size=sink_batch_size,
            dry_run=dry_run,
            confirm_production=confirm_production,
            attempt_report_dir=attempt_report_dir,
        )
    if report_reader is None:
        report_reader = partial(
            _read_chunk_report,
            pipeline=pipeline,
            chunk=chunk,
            trainability_policy=trainability_policy,
        )
    if stage_name is None:
        stage_name = "P2-SERVING" if pipeline.mode is PipelineMode.SERVING else "P1-LANDING"
    chunk.update(
        status="RUNNING",
        attempt=attempt,
        return_code=None,
        started_at_ms=sdk_time.now_ms(),
        ended_at_ms=None,
        report_path=None,
        child_log_path=str(child_log_path.resolve()),
        rss_samples_path=str(rss_samples_path.resolve()),
        error=None,
        child_pid=None,
        last_rss=None,
        rss_peak_bytes=None,
        rss_peak_source="unavailable",
    )
    _atomic_write_json(state_path, state)
    monitor = None
    output_thread = None
    process = None
    return_code = None
    post_kill_timeout = False
    try:
        with child_log_path.open("w", encoding="utf-8") as child_log:
            process = subprocess.Popen(
                argv,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                bufsize=1,
                start_new_session=True,
                env={
                    **os.environ,
                    "WT_SDK_LANDING_DB_URI": table_config.landing_db_uri,
                    "WT_SDK_SERVING_DB_URI": table_config.serving_db_uri,
                },
            )
            control.process = process
            chunk["child_pid"] = process.pid
            _atomic_write_json(state_path, state)
            if control.stop_requested:
                control._terminate(signal.SIGTERM)
            try:
                monitor = RSSMonitor(
                    process.pid,
                    rss_samples_path,
                    interval_seconds=rss_sample_interval_seconds,
                )
                monitor.start()
            except Exception:
                monitor = None
            if process.stdout is not None:
                output_thread = threading.Thread(
                    target=_stream_child_output,
                    args=(process, child_log, stage_name),
                    name=f"chunk-output-{process.pid}",
                    daemon=True,
                )
                output_thread.start()
            return_code, post_kill_timeout = _wait_for_child(process, control)
    except Exception as exc:
        chunk["error"] = f"failed to execute child process: {exc}"
        if return_code is None:
            return_code = getattr(process, "returncode", None)
    finally:
        if process is not None and process.poll() is None and not post_kill_timeout:
            control.process = process
            control._terminate(signal.SIGTERM)
            try:
                return_code = process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                return_code = _wait_after_kill(process, control)
                post_kill_timeout = return_code is None
        control.process = None
        if output_thread is not None:
            output_thread.join(timeout=5)
        if monitor is not None:
            try:
                monitor.finish()
            except Exception:
                pass

    if post_kill_timeout:
        report, report_path, report_error = None, None, None
    else:
        report, report_path, report_error = report_reader(attempt_report_dir)
    chunk["return_code"] = return_code
    if not post_kill_timeout:
        chunk["ended_at_ms"] = sdk_time.now_ms()
        chunk["child_pid"] = None
    if report_path is not None:
        chunk["report_path"] = str(report_path.resolve())
    if monitor is not None:
        last = monitor.last_snapshot
        chunk["last_rss"] = last.to_dict() if last is not None else None
        chunk["rss_peak_bytes"] = monitor.peak_rss_bytes
        chunk["rss_peak_source"] = monitor.peak_source

    if post_kill_timeout:
        timeout_error = (
            f"child process {process.pid} remained alive after SIGKILL; "
            "chunk stays RUNNING until the old child exits"
        )
        chunk["status"] = "RUNNING"
        chunk["error"] = "; ".join(
            value for value in (chunk.get("error"), timeout_error) if value
        )
        succeeded = False
    elif (
        return_code == 0
        and report is not None
        and report["status"] == "SUCCEEDED"
        and not control.stop_requested
    ):
        chunk["status"] = "SUCCEEDED"
        chunk["error"] = None
        succeeded = True
    else:
        chunk["status"] = "FAILED"
        errors = []
        if return_code != 0:
            errors.append(f"child exited with return code {return_code}")
        if report is not None and report["status"] != "SUCCEEDED":
            errors.append("child report status is FAILED")
        if control.stop_requested:
            errors.append(f"chunk runner received signal {control.signal_number}")
        if chunk.get("error"):
            errors.append(chunk["error"])
        if report_error:
            errors.append(report_error)
        chunk["error"] = "; ".join(dict.fromkeys(errors)) or "chunk failed"
        succeeded = False
    _atomic_write_json(state_path, state)
    return succeeded


def _new_engine(client, table_config, trainability_policy, session_batch_size, sink_batch_size):
    del table_config
    return ETLEngine(
        client,
        session_batch_size=session_batch_size,
        sink_batch_size=sink_batch_size,
        trainability_policy=trainability_policy,
    )


def _failure_payload(
    *,
    job_id: str = "",
    session_id: str = "",
    stage_name: str,
    error_type: str,
    message: str,
) -> dict:
    return {
        "record_id": None,
        "job_id": job_id,
        "session_id": session_id,
        "stage_name": stage_name,
        "error_type": error_type,
        "message": message,
    }


def _aggregate_report(
    plan: dict,
    *,
    pipeline: PipelineDefinition,
    trainability_policy: TrainabilityPolicy,
    report_dir: Path,
    started_at_ms: int,
    control: _RunControl,
) -> dict:
    ended_at_ms = sdk_time.now_ms()
    pipeline_run_id = _new_pipeline_run_id(pipeline, started_at_ms)
    payload = {
        "pipeline_run_id": pipeline_run_id,
        "pipeline_name": pipeline.name,
        "pipeline_version": pipeline.version,
        "mode": pipeline.mode.value,
        "trainability_policy": trainability_policy.value,
        "status": "FAILED",
        "started_at": _iso_time(started_at_ms),
        "ended_at": _iso_time(ended_at_ms),
        "started_at_ms": started_at_ms,
        "ended_at_ms": ended_at_ms,
        "duration_ms": max(0, ended_at_ms - started_at_ms),
        "phase_timings_ms": {field: 0.0 for field in _PHASE_FIELDS},
        **{field: 0 for field in _COUNT_FIELDS},
        "job_ids": list(plan["identity"]["job_ids"]),
        "sub_job_ids": [],
        "successful_sub_job_ids": [],
        "failed_sub_job_ids": [],
        "serving_reward_positive_rows": None,
        "serving_reward_positive_rows_by_job_id": {},
        "serving_reward_positive_sessions": None,
        "serving_reward_positive_sessions_by_job_id": {},
        "p1_sessions_processed": None,
        "p1_sessions_processed_by_job_id": {},
        "session_success_rate": None,
        "session_success_rate_by_job_id": {},
        "trajectory_stats": None,
        "warning_count": 0,
        "warnings": [],
        "failures": [],
        "dirty_sessions": [],
        "failed_row_ids": [],
        "sessions_planned": len(plan["sessions"]),
        "sessions_succeeded": 0,
    }
    discovery = plan.get("discovery_summary") or {}
    payload["discovery_rows"] = int(discovery.get("discovery_rows") or 0)
    payload["phase_timings_ms"]["discovery"] = float(
        discovery.get("discovery_duration_ms") or 0.0
    )
    sub_job_ids = set(discovery.get("sub_job_ids") or [])
    successful_sub_job_ids = set()
    failed_sub_job_ids = set(discovery.get("failed_sub_job_ids") or [])
    dirty_sessions = set()
    failed_row_ids = set()
    chunk_payloads = []
    for chunk in sorted(plan["chunks"], key=lambda item: (item["job_id"], item["chunk_id"])):
        chunk_payload = {
            key: value
            for key, value in chunk.items()
            if key not in {"child_pid", "last_rss"}
        }
        chunk_payload["last_rss"] = chunk.get("last_rss")
        chunk_payloads.append(chunk_payload)
        report = None
        if chunk.get("status") == "SUCCEEDED":
            try:
                report = _read_successful_report(
                    chunk,
                    pipeline=pipeline,
                    trainability_policy=trainability_policy,
                )
            except (OSError, json.JSONDecodeError, ValueError, TypeError) as exc:
                payload["failures"].append(
                    _failure_payload(
                        job_id=chunk["job_id"],
                        stage_name="__aggregate__",
                        error_type=type(exc).__name__,
                        message=f"cannot aggregate chunk {chunk['chunk_id']}: {exc}",
                    )
                )
                payload["failed_rows"] += 1
                continue
        elif chunk.get("status") == "FAILED":
            try:
                report = _read_stored_chunk_report(
                    chunk,
                    pipeline=pipeline,
                    trainability_policy=trainability_policy,
                    expected_status="FAILED",
                )
            except (OSError, json.JSONDecodeError, ValueError, TypeError):
                report = None
            if report is None:
                failure = _failure_payload(
                    job_id=chunk["job_id"],
                    stage_name="__chunk__",
                    error_type="ChunkFailed",
                    message=(
                        f"chunk {chunk['chunk_id']} failed: {chunk.get('error')}; "
                        f"log={chunk.get('child_log_path')}"
                    ),
                )
                payload["failures"].append(failure)
                payload["failed_rows"] += 1
                continue
        elif chunk.get("status") == "RUNNING" and chunk.get("error"):
            payload["failures"].append(
                _failure_payload(
                    job_id=chunk["job_id"],
                    stage_name="__chunk__",
                    error_type="ChunkStillRunning",
                    message=str(chunk["error"]),
                )
            )
            payload["failed_rows"] += 1
            continue
        else:
            continue
        if chunk.get("status") == "SUCCEEDED":
            payload["sessions_succeeded"] += len(chunk["session_ids"])
        for field in _COUNT_FIELDS:
            payload[field] += report[field]
        for field in _PHASE_FIELDS:
            payload["phase_timings_ms"][field] += report["phase_timings_ms"][field]
        payload["warnings"].extend(report["warnings"])
        payload["failures"].extend(report["failures"])
        sub_job_ids.update(report.get("sub_job_ids") or [])
        if chunk.get("status") == "SUCCEEDED":
            successful_sub_job_ids.update(report.get("successful_sub_job_ids") or [])
        failed_sub_job_ids.update(report.get("failed_sub_job_ids") or [])
        failed_row_ids.update(report.get("failed_row_ids") or [])
        for item in report["dirty_sessions"]:
            if isinstance(item, dict):
                dirty_sessions.add((str(item.get("job_id") or ""), str(item.get("session_id") or "")))

    discovery_error = plan.get("discovery_error")
    if discovery_error:
        payload["failures"].extend(discovery_error.get("failures") or [])
        payload["failed_rows"] += len(discovery_error.get("failures") or []) or 1
    finalization = plan.get("finalization") or {}
    if finalization.get("status") == "FAILED":
        payload["failures"].append(
            _failure_payload(
                stage_name="__final_report__",
                error_type="FinalAggregationFailed",
                message=str(finalization.get("error") or "final aggregation failed"),
            )
        )
        payload["failed_rows"] += 1
    trajectory_stats_state = plan.get("trajectory_stats") or {}
    if (
        _trajectory_stats_required(plan, pipeline)
        and trajectory_stats_state.get("status") == "FAILED"
    ):
        payload["failures"].append(
            _failure_payload(
                stage_name="__trajectory_stats__",
                error_type="TrajectoryStatsFailed",
                message=str(
                    trajectory_stats_state.get("error") or "trajectory stats failed"
                ),
            )
        )
        payload["failed_rows"] += 1
    if control.stop_requested:
        payload["failures"].append(
            _failure_payload(
                stage_name="__chunk_runner__",
                error_type="Interrupted",
                message=f"chunk runner received signal {control.signal_number}",
            )
        )
        payload["failed_rows"] += 1

    counts = finalization.get("counts") if finalization.get("status") == "SUCCEEDED" else None
    session_counts = (
        finalization.get("session_counts")
        if finalization.get("status") == "SUCCEEDED"
        else None
    )
    p1_session_counts = (
        finalization.get("p1_session_counts")
        if finalization.get("status") == "SUCCEEDED"
        else None
    )
    if counts is not None:
        payload["serving_reward_positive_rows_by_job_id"] = counts
        payload["serving_reward_positive_rows"] = sum(counts.values())
    if session_counts is not None:
        payload["serving_reward_positive_sessions_by_job_id"] = session_counts
        payload["serving_reward_positive_sessions"] = sum(session_counts.values())
    if p1_session_counts:
        payload["p1_sessions_processed_by_job_id"] = p1_session_counts
        payload["p1_sessions_processed"] = sum(p1_session_counts.values())
        payload["session_success_rate_by_job_id"] = {
            job_id: (
                round(session_counts[job_id] / session_total, 4)
                if session_total
                else None
            )
            for job_id, session_total in p1_session_counts.items()
        }
        if payload["p1_sessions_processed"]:
            payload["session_success_rate"] = round(
                payload["serving_reward_positive_sessions"]
                / payload["p1_sessions_processed"],
                4,
            )
    payload["trajectory_stats"] = _trajectory_stats_counts(plan, pipeline)
    if (
        plan.get("discovery_status") == "SUCCEEDED"
        and all(chunk.get("status") == "SUCCEEDED" for chunk in plan["chunks"])
        and not payload["failures"]
    ):
        successful_sub_job_ids.update(discovery.get("successful_sub_job_ids") or [])
    payload["sub_job_ids"] = sorted(sub_job_ids)
    payload["successful_sub_job_ids"] = sorted(successful_sub_job_ids)
    payload["failed_sub_job_ids"] = sorted(failed_sub_job_ids)
    payload["dirty_sessions"] = [
        {"job_id": job_id, "session_id": session_id}
        for job_id, session_id in sorted(dirty_sessions)
    ]
    failed_row_ids.update(
        failure["record_id"]
        for failure in payload["failures"]
        if isinstance(failure, dict) and failure.get("record_id") is not None
    )
    payload["failed_row_ids"] = sorted(failed_row_ids)
    payload["warning_count"] = len(payload["warnings"])
    for field in _PHASE_FIELDS:
        payload["phase_timings_ms"][field] = round(payload["phase_timings_ms"][field], 3)

    chunk_counts = {
        status: sum(chunk.get("status") == status for chunk in plan["chunks"])
        for status in ("PENDING", "RUNNING", "SUCCEEDED", "FAILED")
    }
    remaining = chunk_counts["PENDING"] + chunk_counts["RUNNING"] + chunk_counts["FAILED"]
    rss_values = [
        (chunk.get("rss_peak_bytes"), chunk["chunk_id"])
        for chunk in plan["chunks"]
        if isinstance(chunk.get("rss_peak_bytes"), int)
    ]
    peak_rss, peak_chunk = max(rss_values, default=(None, None))
    payload["chunking"] = {
        "chunk_size": plan["chunk_size"],
        "chunk_count": len(plan["chunks"]),
        "successful_chunk_count": chunk_counts["SUCCEEDED"],
        "failed_chunk_count": chunk_counts["FAILED"],
        "remaining_chunk_count": remaining,
        "pending_chunk_count": chunk_counts["PENDING"],
        "rss_peak_bytes": peak_rss,
        "rss_peak_chunk_id": peak_chunk,
        "chunks": chunk_payloads,
    }
    all_chunks_succeeded = (
        plan.get("discovery_status") == "SUCCEEDED"
        and chunk_counts["SUCCEEDED"] == len(plan["chunks"])
        and not payload["failures"]
    )
    final_ready = (
        (
            pipeline.mode is PipelineMode.LANDING
            or plan["identity"]["dry_run"]
            or finalization.get("status") == "SUCCEEDED"
        )
        and (
            not _trajectory_stats_required(plan, pipeline)
            or trajectory_stats_state.get("status") == "SUCCEEDED"
        )
    )
    if all_chunks_succeeded and final_ready and not control.stop_requested:
        payload["status"] = "SUCCEEDED"
    payload["audit"] = {
        "discovery_rows_read": payload["discovery_rows"],
        "source_rows_read": payload["source_rows"],
        "rows_selected": payload["selected_rows"],
        "rows_succeeded": payload["successful_rows"],
        "rows_failed": payload["failed_rows"],
        "warnings_emitted": payload["warning_count"],
        "landing_rows_updated": payload["landing_rows_updated"],
        "serving_rows_upserted": payload["serving_rows_upserted"],
    }
    if counts is not None:
        payload["audit"]["serving_reward_positive_rows"] = sum(counts.values())
    if session_counts is not None:
        payload["audit"]["serving_reward_positive_sessions"] = sum(
            session_counts.values()
        )
    if p1_session_counts:
        payload["audit"]["p1_sessions_processed"] = sum(p1_session_counts.values())
        payload["audit"]["session_success_rate"] = payload["session_success_rate"]
    return payload


def _discovery_summary_payload(summary: RunSummary) -> dict:
    return {
        "discovery_rows": summary.discovery_rows,
        "discovery_duration_ms": summary.discovery_duration_ms,
        "sub_job_ids": sorted(summary.sub_job_ids),
        "successful_sub_job_ids": sorted(summary.successful_sub_job_ids),
        "failed_sub_job_ids": sorted(summary.failed_sub_job_ids),
    }


def _discover_and_initialize_plan(
    plan: dict,
    *,
    pipeline: PipelineDefinition,
    table_config: TableConfig,
    trainability_policy: TrainabilityPolicy,
    session_batch_size: int,
    sink_batch_size: int,
    chunk_size: int,
    state: dict,
    state_path: Path,
) -> None:
    plan["discovery_summary"] = None
    client = WTGatewayClient(GatewayConfig(tables=table_config))
    try:
        engine = _new_engine(
            client,
            table_config,
            trainability_policy,
            session_batch_size,
            sink_batch_size,
        )
        discovery_summary = RunSummary(
            pipeline_name=pipeline.name,
            pipeline_version=pipeline.version,
            mode=pipeline.mode,
            trainability_policy=trainability_policy,
        )
        session_keys = engine.discover_job_sessions(
            pipeline,
            plan["identity"]["job_ids"],
            summary=discovery_summary,
        )
    except ETLRunFailed as exc:
        failures = [asdict(failure) for failure in exc.summary.failures]
        plan["discovery_status"] = "FAILED"
        plan["discovery_summary"] = _discovery_summary_payload(exc.summary)
        plan["discovery_error"] = {
            "message": "job session discovery failed",
            "failures": failures,
        }
        _atomic_write_json(state_path, state)
        return
    except Exception as exc:
        plan["discovery_status"] = "FAILED"
        plan["discovery_error"] = {
            "message": str(exc),
            "failures": [
                _failure_payload(
                    stage_name="__discovery__",
                    error_type=type(exc).__name__,
                    message=str(exc),
                )
            ],
        }
        _atomic_write_json(state_path, state)
        return
    finally:
        client.close()

    normalized_keys = sorted({(key.job_id, key.session_id) for key in session_keys})
    sessions = [
        {"job_id": job_id, "session_id": session_id}
        for job_id, session_id in normalized_keys
    ]
    chunks, next_sequence = _chunk_sessions(
        normalized_keys,
        chunk_size=chunk_size,
        next_sequence=1,
    )
    plan.update(
        discovery_status="SUCCEEDED",
        discovery_error=None,
        discovery_summary=_discovery_summary_payload(discovery_summary),
        sessions=sessions,
        initial_chunks=[
            {
                "chunk_id": chunk["chunk_id"],
                "job_id": chunk["job_id"],
                "session_ids": list(chunk["session_ids"]),
            }
            for chunk in chunks
        ],
        chunks=chunks,
        next_chunk_sequence=next_sequence,
        chunk_size=chunk_size,
        status="PENDING",
        finalization=_new_finalization_state(),
        trajectory_stats=_new_trajectory_stats_state(),
    )
    if pipeline.mode is PipelineMode.LANDING or plan["identity"]["dry_run"]:
        plan["finalization"]["status"] = "SUCCEEDED"
        plan["finalization"]["counts"] = None
    _atomic_write_json(state_path, state)


def _p1_session_counts(
    plan: dict,
    *,
    table_config: TableConfig,
    trainability_policy: TrainabilityPolicy,
    state: dict,
) -> dict[str, int]:
    landing_pipeline = load_pipeline("landing_enrichment_pipeline")
    identity = _plan_identity(
        landing_pipeline,
        plan["identity"]["job_ids"],
        table_config,
        trainability_policy,
        plan["identity"]["dry_run"],
    )
    landing_plan = state["plans"].get(_plan_id(identity))
    if landing_plan is None or landing_plan.get("status") != "SUCCEEDED":
        return {}
    counts = {job_id: 0 for job_id in plan["identity"]["job_ids"]}
    for session in landing_plan.get("sessions", []):
        job_id = session.get("job_id")
        if job_id in counts:
            counts[job_id] += 1
    return counts


def _serving_finalization_complete(plan: dict) -> bool:
    finalization = plan.get("finalization") or {}
    return finalization.get("status") == "SUCCEEDED" and all(
        isinstance(finalization.get(field), dict)
        for field in ("counts", "session_counts", "p1_session_counts")
    )


def _finalize_serving_reward_counts(
    plan: dict,
    *,
    pipeline: PipelineDefinition,
    table_config: TableConfig,
    trainability_policy: TrainabilityPolicy,
    session_batch_size: int,
    sink_batch_size: int,
    state: dict,
    state_path: Path,
) -> None:
    client = WTGatewayClient(GatewayConfig(tables=table_config))
    try:
        engine = _new_engine(
            client,
            table_config,
            trainability_policy,
            session_batch_size,
            sink_batch_size,
        )
        metrics = engine.count_serving_reward_positive_metrics(
            plan["identity"]["job_ids"]
        )
        if set(metrics) != set(plan["identity"]["job_ids"]):
            raise ValueError(f"reward count jobs do not match the plan: {metrics}")
        for job_metrics in metrics.values():
            if not isinstance(job_metrics, dict) or any(
                not isinstance(job_metrics.get(field), int)
                or isinstance(job_metrics.get(field), bool)
                or job_metrics[field] < 0
                for field in ("rows", "sessions")
            ):
                raise ValueError(
                    f"reward row/session counts must be non-negative integers: {metrics}"
                )
        counts = {
            job_id: job_metrics["rows"] for job_id, job_metrics in metrics.items()
        }
        session_counts = {
            job_id: job_metrics["sessions"] for job_id, job_metrics in metrics.items()
        }
        p1_session_counts = _p1_session_counts(
            plan,
            table_config=table_config,
            trainability_policy=trainability_policy,
            state=state,
        )
    except Exception as exc:
        plan["finalization"] = {
            "status": "FAILED",
            "error": f"failed to count serving rows/sessions with reward > 0: {exc}",
            "counts": None,
            "session_counts": None,
            "p1_session_counts": None,
        }
    else:
        plan["finalization"] = {
            "status": "SUCCEEDED",
            "error": None,
            "counts": counts,
            "session_counts": session_counts,
            "p1_session_counts": p1_session_counts,
            "completed_at_ms": sdk_time.now_ms(),
        }
    finally:
        client.close()
    _atomic_write_json(state_path, state)


def _stage_log(stage: str, message: str) -> None:
    sys.stdout.write(f"[{stage}] {message}\n")
    sys.stdout.flush()


def _trajectory_stats_required(plan: dict, pipeline: PipelineDefinition) -> bool:
    return (
        pipeline.mode is PipelineMode.SERVING
        and not plan["identity"]["dry_run"]
        and plan["identity"]["table_config"]["profile"] == "production"
    )


def _trajectory_stats_counts(plan: dict, pipeline: PipelineDefinition) -> dict | None:
    if not _trajectory_stats_required(plan, pipeline):
        return None
    stats = plan.get("trajectory_stats") or {}
    if not stats.get("initialized"):
        return None
    counts = {
        "sessions_updated": sum(
            len(chunk["session_ids"])
            for chunk in stats.get("chunks", [])
            if chunk.get("status") == "SUCCEEDED"
        ),
        "categories_upserted": 0,
        "categories_deleted": 0,
    }
    category_counts = stats.get("category_counts")
    if isinstance(category_counts, dict):
        counts.update(category_counts)
    return counts


def _run_trajectory_stats_phase(
    plan: dict,
    *,
    pipeline: PipelineDefinition,
    table_config: TableConfig,
    trainability_policy: TrainabilityPolicy,
    session_batch_size: int,
    sink_batch_size: int,
    stats_landing_page_size: int,
    stats_landing_id_page_size: int,
    confirm_production: bool,
    report_dir: Path,
    rss_sample_interval_seconds: float,
    state: dict,
    state_path: Path,
    control: _RunControl,
) -> None:
    stats = plan.setdefault("trajectory_stats", _new_trajectory_stats_state())
    if stats.get("status") == "SUCCEEDED":
        return
    stats["status"] = "RUNNING"
    stats["error"] = None
    _stage_log(
        "P2-SESSION-STATS",
        "SERVING_DELIVERY_COMPLETED "
        f"job_ids={plan['identity']['job_ids']} report_dir={report_dir}",
    )
    _atomic_write_json(state_path, state)

    if not stats.get("initialized"):
        client = WTGatewayClient(GatewayConfig(tables=table_config))
        store = None
        try:
            store = TrajectoryStatsStore(db_uri=table_config.serving_db_uri)
            service = TrajectoryStatsService(client, store)
            delivered = set(
                service.discover_delivered_sessions(plan["identity"]["job_ids"])
            )
            planned = {
                (session["job_id"], session["session_id"])
                for session in plan["sessions"]
            }
            chunks, _next_sequence = _chunk_sessions(
                sorted(delivered & planned),
                chunk_size=plan["chunk_size"],
                next_sequence=1,
            )
            previous_categories = set()
            for chunk in chunks:
                previous_categories.update(
                    service.category_keys_for_sessions(
                        (chunk["job_id"], session_id)
                        for session_id in chunk["session_ids"]
                    )
                )
            stats["chunks"] = chunks
            stats["previous_categories"] = [
                list(key) for key in sorted(previous_categories)
            ]
            stats["initialized"] = True
            stats["category_counts"] = None
        except Exception as exc:
            stats["status"] = "FAILED"
            stats["error"] = f"failed to discover delivered sessions for stats: {exc}"
            _atomic_write_json(state_path, state)
            return
        finally:
            try:
                if store is not None:
                    store.close()
            finally:
                client.close()
        _atomic_write_json(state_path, state)

    session_count = sum(len(chunk["session_ids"]) for chunk in stats["chunks"])
    _stage_log(
        "P2-SESSION-STATS",
        f"SESSION_STATS_PLAN delivered_sessions={session_count} "
        f"chunk_count={len(stats['chunks'])}",
    )
    if not stats["chunks"]:
        stats["category_counts"] = {
            "categories_upserted": 0,
            "categories_deleted": 0,
        }
        stats["status"] = "SUCCEEDED"
        _atomic_write_json(state_path, state)
        return

    for chunk in sorted(stats["chunks"], key=lambda item: (item["job_id"], item["chunk_id"])):
        if control.stop_requested:
            stats["status"] = "PENDING"
            _atomic_write_json(state_path, state)
            return
        if chunk.get("status") == "SUCCEEDED":
            continue
        succeeded = _execute_chunk(
            chunk,
            pipeline=pipeline,
            table_config=table_config,
            trainability_policy=trainability_policy,
            session_batch_size=session_batch_size,
            sink_batch_size=sink_batch_size,
            dry_run=False,
            confirm_production=confirm_production,
            report_dir=report_dir,
            rss_sample_interval_seconds=rss_sample_interval_seconds,
            state=state,
            state_path=state_path,
            control=control,
            argv_factory=partial(
                _session_stats_child_argv,
                chunk,
                table_config=table_config,
                confirm_production=confirm_production,
                stats_landing_page_size=stats_landing_page_size,
                stats_landing_id_page_size=stats_landing_id_page_size,
            ),
            report_reader=partial(_read_session_stats_report, chunk=chunk),
            attempt_namespace="session_stats_chunks",
            stage_name="P2-SESSION-STATS",
        )
        if not succeeded:
            stats["status"] = "FAILED"
            stats["error"] = f"session stats chunk {chunk['chunk_id']} failed: {chunk.get('error')}"
            _atomic_write_json(state_path, state)
            return

    if stats.get("category_counts") is None:
        _stage_log(
            "P2-CATEGORY-STATS",
            "recomputing affected category trajectory statistics",
        )
        client = None
        store = None
        try:
            client = WTGatewayClient(GatewayConfig(tables=table_config))
            store = TrajectoryStatsStore(db_uri=table_config.serving_db_uri)
            service = TrajectoryStatsService(client, store)
            affected_categories = {
                tuple(key) for key in stats.get("previous_categories", [])
            }
            for chunk in stats["chunks"]:
                affected_categories.update(
                    service.category_keys_for_sessions(
                        (chunk["job_id"], session_id)
                        for session_id in chunk["session_ids"]
                    )
                )
            result = service.update_categories(affected_categories)
            stats["category_counts"] = {
                "categories_upserted": result.categories_upserted,
                "categories_deleted": result.categories_deleted,
            }
        except Exception as exc:
            stats["status"] = "FAILED"
            stats["error"] = f"failed to update affected category trajectory statistics: {exc}"
            _atomic_write_json(state_path, state)
            return
        finally:
            try:
                if store is not None:
                    store.close()
            finally:
                if client is not None:
                    client.close()
    stats["status"] = "SUCCEEDED"
    stats["error"] = None
    _atomic_write_json(state_path, state)


def _run_pipeline(
    pipeline: PipelineDefinition,
    *,
    job_ids: list[str],
    table_config: TableConfig,
    trainability_policy: TrainabilityPolicy,
    session_batch_size: int,
    sink_batch_size: int,
    stats_landing_page_size: int,
    stats_landing_id_page_size: int,
    dry_run: bool,
    confirm_production: bool,
    report_dir: Path,
    chunk_size: int,
    rss_sample_interval_seconds: float,
    state: dict,
    state_path: Path,
    control: _RunControl,
) -> dict:
    started_at_ms = sdk_time.now_ms()
    identity = _plan_identity(pipeline, job_ids, table_config, trainability_policy, dry_run)
    plan_id = _plan_id(identity)
    plan = state["plans"].get(plan_id)
    if plan is None:
        plan = _new_plan(identity, plan_id, chunk_size)
        state["plans"][plan_id] = plan
        _atomic_write_json(state_path, state)
    elif plan.get("discovery_status") == "SUCCEEDED":
        _prepare_existing_plan(
            plan,
            pipeline=pipeline,
            trainability_policy=trainability_policy,
            chunk_size=chunk_size,
        )
        _atomic_write_json(state_path, state)

    plan["status"] = "RUNNING"
    if pipeline.mode is PipelineMode.SERVING:
        _stage_log("P2-SERVING", f"pipeline={pipeline.name} starting serving chunks")
    _atomic_write_json(state_path, state)
    if plan.get("discovery_status") != "SUCCEEDED" and not control.stop_requested:
        _discover_and_initialize_plan(
            plan,
            pipeline=pipeline,
            table_config=table_config,
            trainability_policy=trainability_policy,
            session_batch_size=session_batch_size,
            sink_batch_size=sink_batch_size,
            chunk_size=chunk_size,
            state=state,
            state_path=state_path,
        )

    if plan.get("discovery_status") == "SUCCEEDED":
        for chunk in sorted(plan["chunks"], key=lambda item: (item["job_id"], item["chunk_id"])):
            if control.stop_requested:
                break
            if chunk.get("status") == "SUCCEEDED":
                continue
            succeeded = _execute_chunk(
                chunk,
                pipeline=pipeline,
                table_config=table_config,
                trainability_policy=trainability_policy,
                session_batch_size=session_batch_size,
                sink_batch_size=sink_batch_size,
                dry_run=dry_run,
                confirm_production=confirm_production,
                report_dir=report_dir,
                rss_sample_interval_seconds=rss_sample_interval_seconds,
                state=state,
                state_path=state_path,
                control=control,
            )
            if not succeeded:
                break

    all_chunks_succeeded = (
        plan.get("discovery_status") == "SUCCEEDED"
        and all(chunk.get("status") == "SUCCEEDED" for chunk in plan["chunks"])
    )
    if (
        pipeline.mode is PipelineMode.SERVING
        and not dry_run
        and all_chunks_succeeded
        and not control.stop_requested
        and not _serving_finalization_complete(plan)
    ):
        _finalize_serving_reward_counts(
            plan,
            pipeline=pipeline,
            table_config=table_config,
            trainability_policy=trainability_policy,
            session_batch_size=session_batch_size,
            sink_batch_size=sink_batch_size,
            state=state,
            state_path=state_path,
        )

    if (
        _trajectory_stats_required(plan, pipeline)
        and all_chunks_succeeded
        and not control.stop_requested
        and plan["finalization"].get("status") == "SUCCEEDED"
    ):
        _run_trajectory_stats_phase(
            plan,
            pipeline=pipeline,
            table_config=table_config,
            trainability_policy=trainability_policy,
            session_batch_size=session_batch_size,
            sink_batch_size=sink_batch_size,
            stats_landing_page_size=stats_landing_page_size,
            stats_landing_id_page_size=stats_landing_id_page_size,
            confirm_production=confirm_production,
            report_dir=report_dir,
            rss_sample_interval_seconds=rss_sample_interval_seconds,
            state=state,
            state_path=state_path,
            control=control,
        )

    payload = _aggregate_report(
        plan,
        pipeline=pipeline,
        trainability_policy=trainability_policy,
        report_dir=report_dir,
        started_at_ms=started_at_ms,
        control=control,
    )
    report_path = _write_report(payload, report_dir)
    plan["status"] = payload["status"]
    plan["last_report_path"] = str(report_path.resolve())
    plan["last_pipeline_run_id"] = payload["pipeline_run_id"]
    _atomic_write_json(state_path, state)
    if pipeline.mode is PipelineMode.SERVING and payload["status"] == "SUCCEEDED":
        _stage_log(
            "P2-DONE",
            f"ETL_COMPLETED pipeline={pipeline.name} report_path={report_path}",
        )
    return payload


def run_chunked_pipelines(
    pipelines: list[PipelineDefinition],
    *,
    job_ids: list[str],
    table_config: TableConfig,
    trainability_policy: TrainabilityPolicy,
    session_batch_size: int,
    sink_batch_size: int,
    report_dir: str,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
    stats_landing_page_size: int = 100,
    stats_landing_id_page_size: int = 1000,
    dry_run: bool = False,
    confirm_production: bool = False,
    rss_sample_interval_seconds: float = 5.0,
) -> tuple[list[dict], int]:
    """Execute whole-job pipelines serially, one fresh process per session chunk."""

    if chunk_size <= 0:
        raise ValueError("chunk_size must be positive")
    if stats_landing_page_size <= 0:
        raise ValueError("stats_landing_page_size must be positive")
    if stats_landing_id_page_size <= 0:
        raise ValueError("stats_landing_id_page_size must be positive")
    if rss_sample_interval_seconds <= 0:
        raise ValueError("rss_sample_interval_seconds must be positive")
    report_path = Path(report_dir).expanduser().resolve()
    state_path = report_path / "chunk_state.json"
    outputs = []
    control = _RunControl()
    previous_handlers = {}
    with _report_directory_lock(report_path):
        for signum in (signal.SIGINT, signal.SIGTERM):
            try:
                previous_handlers[signum] = signal.getsignal(signum)
                signal.signal(signum, lambda received, _frame: control.request_stop(received))
            except (ValueError, OSError):
                previous_handlers.pop(signum, None)
        try:
            state = _load_state(state_path)
            for pipeline in pipelines:
                payload = _run_pipeline(
                    pipeline,
                    job_ids=job_ids,
                    table_config=table_config,
                    trainability_policy=trainability_policy,
                    session_batch_size=session_batch_size,
                    sink_batch_size=sink_batch_size,
                    stats_landing_page_size=stats_landing_page_size,
                    stats_landing_id_page_size=stats_landing_id_page_size,
                    dry_run=dry_run,
                    confirm_production=confirm_production,
                    report_dir=report_path,
                    chunk_size=chunk_size,
                    rss_sample_interval_seconds=rss_sample_interval_seconds,
                    state=state,
                    state_path=state_path,
                    control=control,
                )
                outputs.append(payload)
                if payload["status"] != "SUCCEEDED":
                    break
                if control.stop_requested:
                    break
        finally:
            if control.process is not None:
                control._terminate(signal.SIGTERM)
            for signum, handler in previous_handlers.items():
                signal.signal(signum, handler)
    succeeded = (
        len(outputs) == len(pipelines)
        and bool(outputs)
        and all(item["status"] == "SUCCEEDED" for item in outputs)
        and not control.stop_requested
    )
    return outputs, 0 if succeeded else 1
