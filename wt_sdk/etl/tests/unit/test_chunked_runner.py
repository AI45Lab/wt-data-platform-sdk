import io
import json
import os
import signal
import threading
from pathlib import Path
from types import SimpleNamespace

import pytest

import wt_sdk.etl.chunked_runner as chunked
import wt_sdk.etl.engine as engine_module
import wt_sdk.etl.rss as rss_module
from wt_sdk import TableConfig
from wt_sdk.etl import (
    ETLRunFailed,
    PipelineMode,
    RecordFailure,
    RunSummary,
    SessionKey,
    TrainabilityPolicy,
    load_pipeline,
)
from wt_sdk.etl.rss import RSSSnapshot, RSSMonitor, parse_proc_status_rss, read_process_rss
from wt_sdk.etl.tests.unit.test_engine import FakeGatewayClient
from wt_sdk.etl.tests.unit.test_pipeline import _row


LANDING = load_pipeline("landing_enrichment_pipeline")
SERVING = load_pipeline("landing_to_serving_pipeline")
CATEGORY_KEY = ("cybergym", "claudecode", "glm-5.3", "挖掘", "level1")


def _table_config(profile="test"):
    return TableConfig(
        profile=profile,
        landing_db_uri="memory://landing",
        serving_db_uri="memory://serving",
        landing_table="landing_test",
        serving_table="serving_test",
    )


@pytest.fixture
def backend(monkeypatch):
    state = SimpleNamespace(
        sessions={},
        discover_calls=[],
        discovery_errors=[],
        reward_calls=[],
        reward_errors=[],
        reward_session_counts=None,
        delivered_sessions=None,
        stats_discover_calls=[],
        category_key_reads=[],
        category_update_calls=[],
        category_errors=[],
        events=[],
        clients=[],
    )

    class FakeClient:
        def __init__(self, config):
            self.config = config
            self.closed = False
            state.clients.append(self)

        def close(self):
            self.closed = True
            state.events.append("client_closed")

    class FakeEngine:
        def __init__(
            self,
            client,
            *,
            session_batch_size,
            sink_batch_size,
            trainability_policy,
        ):
            self.client = client
            self.trainability_policy = trainability_policy
            assert session_batch_size == 7
            assert sink_batch_size == 9

        def discover_job_sessions(self, pipeline, job_ids, *, summary):
            state.discover_calls.append(
                {
                    "pipeline": pipeline.name,
                    "filter": pipeline.job_discovery_filter,
                    "job_ids": list(job_ids),
                }
            )
            state.events.append(f"discover:{pipeline.name}")
            if state.discovery_errors:
                raise state.discovery_errors.pop(0)
            keys = state.sessions.get(pipeline.name, set())
            normalized_keys = {
                key if isinstance(key, SessionKey) else SessionKey(job_ids[0], str(key))
                for key in keys
            }
            summary.merge(
                RunSummary(
                    pipeline_name=pipeline.name,
                    pipeline_version=pipeline.version,
                    mode=pipeline.mode,
                    trainability_policy=self.trainability_policy,
                    discovery_rows=len(normalized_keys) + 4,
                    discovery_duration_ms=12.5,
                    job_ids=set(job_ids),
                    sub_job_ids=set(job_ids),
                    successful_sub_job_ids=set(job_ids),
                )
            )
            return normalized_keys

        def count_serving_reward_positive_metrics(self, job_ids):
            normalized = sorted(job_ids)
            state.reward_calls.append(normalized)
            if state.reward_errors:
                raise state.reward_errors.pop(0)
            session_counts = state.reward_session_counts or {}
            return {
                job_id: {
                    "rows": index + 2,
                    "sessions": session_counts.get(job_id, index + 2),
                }
                for index, job_id in enumerate(normalized)
            }

    class FakeStatsStore:
        def __init__(self, db_uri):
            self.db_uri = db_uri

        def close(self):
            return None

    class FakeStatsService:
        def __init__(self, client, store):
            self.client = client
            self.store = store

        def discover_delivered_sessions(self, job_ids):
            state.stats_discover_calls.append(sorted(job_ids))
            if state.delivered_sessions is not None:
                return sorted(state.delivered_sessions)
            return sorted(
                (key.job_id, key.session_id)
                if isinstance(key, SessionKey)
                else (job_ids[0], str(key))
                for key in state.sessions.get(SERVING.name, set())
            )

        def category_keys_for_sessions(self, session_keys):
            keys = list(session_keys)
            state.category_key_reads.append(keys)
            return {CATEGORY_KEY} if keys else set()

        def update_categories(self, category_keys):
            keys = sorted(set(category_keys))
            state.category_update_calls.append(keys)
            if state.category_errors:
                raise state.category_errors.pop(0)
            return SimpleNamespace(categories_upserted=4, categories_deleted=1)

        def rebuild_all_categories(self):
            pytest.fail("normal ETL must not rebuild every category")

    monkeypatch.setattr(chunked, "WTGatewayClient", FakeClient)
    monkeypatch.setattr(chunked, "ETLEngine", FakeEngine)
    monkeypatch.setattr(chunked, "TrajectoryStatsStore", FakeStatsStore)
    monkeypatch.setattr(chunked, "TrajectoryStatsService", FakeStatsService)
    return state


class FakeRSSMonitor:
    def __init__(self, pid, output_path, *, interval_seconds):
        del output_path, interval_seconds
        self.last_snapshot = RSSSnapshot(
            pid=pid,
            timestamp_ms=123,
            rss_bytes=100,
            peak_rss_bytes=200,
            source="test-rss",
        )
        self.peak_rss_bytes = 200
        self.peak_source = "test-rss"

    def start(self):
        return None

    def finish(self):
        return None


@pytest.fixture(autouse=True)
def fake_rss_monitor(monkeypatch):
    monkeypatch.setattr(chunked, "RSSMonitor", FakeRSSMonitor)


def _argument(argv, name):
    return argv[argv.index(name) + 1]


def _session_ids(argv):
    start = argv.index("--session-id") + 1
    end_name = "--session-batch-size" if "--session-batch-size" in argv else "--report-dir"
    end = argv.index(end_name)
    return argv[start:end]


def _child_report(argv, status="SUCCEEDED", updates=None):
    pipeline = load_pipeline(_argument(argv, "--pipeline"))
    job_id = _argument(argv, "--job-id")
    session_count = len(_session_ids(argv))
    failed = status != "SUCCEEDED"
    failure = {
        "record_id": "bad-row" if failed else None,
        "job_id": job_id if failed else "",
        "session_id": _session_ids(argv)[0] if failed else "",
        "stage_name": "stage" if failed else "",
        "error_type": "StageError" if failed else "",
        "message": "child failed" if failed else "",
    }
    payload = {
        "pipeline_run_id": f"child-{job_id}-{session_count}",
        "pipeline_name": pipeline.name,
        "pipeline_version": pipeline.version,
        "mode": pipeline.mode.value,
        "trainability_policy": "normal",
        "status": status,
        "started_at_ms": 1,
        "ended_at_ms": 2,
        "phase_timings_ms": {
            "discovery": 0,
            "load": 1,
            "transform": 2,
            "sink": 3,
        },
        "buckets_scanned": 0,
        "discovery_rows": 0,
        "sessions_processed": session_count,
        "sessions_failed": int(failed),
        "sessions_warned": 0,
        "source_rows": session_count * 2,
        "selected_rows": session_count * 2,
        "successful_rows": 0 if failed else session_count * 2,
        "failed_rows": int(failed),
        "landing_rows_updated": (
            session_count * 2 if pipeline.mode is PipelineMode.LANDING and not failed else 0
        ),
        "serving_rows_upserted": (
            session_count * 2 if pipeline.mode is PipelineMode.SERVING and not failed else 0
        ),
        "job_ids": [job_id],
        "sub_job_ids": [],
        "successful_sub_job_ids": [],
        "failed_sub_job_ids": [],
        "warnings": [],
        "failures": [failure] if failed else [],
        "dirty_sessions": [],
        "failed_row_ids": ["bad-row"] if failed else [],
        "trajectory_stats": None,
    }
    payload.update(updates or {})
    return payload


class FakeProcess:
    _next_pid = 400_000

    def __init__(self, argv, *, returncode=0, report_kind="success", report_updates=None):
        self.argv = argv
        self._returncode = returncode
        self.returncode = None
        self.pid = FakeProcess._next_pid
        FakeProcess._next_pid += 1
        self.stdout = io.StringIO("fake child output\n")
        self.terminated = False
        report_dir = Path(_argument(argv, "--report-dir"))
        if argv[2] == "wt_sdk.etl.cli.session_stats_worker":
            failed = report_kind == "failed"
            payload = {
                "kind": "session_trajectory_stats",
                "job_id": _argument(argv, "--job-id"),
                "session_ids": _session_ids(argv),
                "status": "FAILED" if failed else "SUCCEEDED",
                "sessions_updated": 0 if failed else len(_session_ids(argv)),
                "started_at_ms": 1,
                "ended_at_ms": 2,
                "error": "stats failed" if failed else None,
            }
            (report_dir / "session-stats.json").write_text(
                json.dumps(payload),
                encoding="utf-8",
            )
            return
        if report_kind == "malformed":
            (report_dir / "broken.json").write_text("{not-json", encoding="utf-8")
        elif report_kind == "missing":
            pass
        elif report_kind == "multiple":
            for name in ("one.json", "two.json"):
                (report_dir / name).write_text(
                    json.dumps(_child_report(argv, updates=report_updates)), encoding="utf-8"
                )
        else:
            status = "FAILED" if report_kind == "failed" else "SUCCEEDED"
            (report_dir / "child.json").write_text(
                json.dumps(
                    _child_report(argv, status=status, updates=report_updates)
                ),
                encoding="utf-8",
            )

    def wait(self, timeout=None):
        del timeout
        self.returncode = self._returncode
        return self.returncode

    def poll(self):
        return self.returncode

    def terminate(self):
        self.terminated = True
        self.returncode = -signal.SIGTERM


@pytest.fixture
def popen(monkeypatch):
    state = SimpleNamespace(calls=[], behavior=None, events=[])

    def factory(argv, **kwargs):
        state.calls.append({"argv": list(argv), "kwargs": dict(kwargs)})
        options = state.behavior(argv, len(state.calls)) if state.behavior else {}
        if argv[2] == "wt_sdk.etl.cli.session_stats_worker":
            state.events.append("spawn:session-stats")
        else:
            state.events.append(f"spawn:{_argument(argv, '--pipeline')}")
        return FakeProcess(argv, **options)

    monkeypatch.setattr(chunked.subprocess, "Popen", factory)
    return state


def _invoke(
    report_dir,
    pipelines,
    backend,
    *,
    job_ids=("job-a",),
    chunk_size=2,
    dry_run=True,
    profile="test",
    stats_landing_page_size=100,
    stats_landing_id_page_size=1000,
):
    return chunked.run_chunked_pipelines(
        pipelines,
        job_ids=list(job_ids),
        table_config=_table_config(profile),
        trainability_policy=TrainabilityPolicy.NORMAL,
        session_batch_size=7,
        sink_batch_size=9,
        report_dir=str(report_dir),
        chunk_size=chunk_size,
        stats_landing_page_size=stats_landing_page_size,
        stats_landing_id_page_size=stats_landing_id_page_size,
        dry_run=dry_run,
        confirm_production=True,
        rss_sample_interval_seconds=0.01,
    )


def _only_plan(report_dir):
    state = json.loads((Path(report_dir) / "chunk_state.json").read_text())
    assert len(state["plans"]) == 1
    return next(iter(state["plans"].values()))


def test_chunking_is_sorted_deduplicated_and_scoped_to_one_job():
    session_keys = [("job-a", f"s-{index}") for index in range(593)]
    session_keys += [("job-b", f"s-{index}") for index in range(3499)]
    session_keys += [("job-a", "s-0"), ("job-b", "s-0")]

    chunks, next_sequence = chunked._chunk_sessions(
        session_keys,
        chunk_size=50,
        next_sequence=1,
    )

    assert len([chunk for chunk in chunks if chunk["job_id"] == "job-a"]) == 12
    assert len([chunk for chunk in chunks if chunk["job_id"] == "job-b"]) == 70
    assert len(chunks) == 82
    assert next_sequence == 83
    assert chunks[0]["session_ids"] == sorted(chunks[0]["session_ids"])
    assert all(len(chunk["session_ids"]) <= 50 for chunk in chunks)
    assert all(chunk["job_id"] == "job-a" for chunk in chunks[:12])
    assert all(chunk["job_id"] == "job-b" for chunk in chunks[12:])


def test_pipeline_discovery_filters_and_order_follow_existing_pipeline_config(
    tmp_path,
    backend,
):
    outputs, exit_code = _invoke(tmp_path, [LANDING, SERVING], backend)

    assert exit_code == 0
    assert [call["filter"] for call in backend.discover_calls] == [
        "is_session_completed = true",
        "is_trainable = true",
    ]
    assert all(output["status"] == "SUCCEEDED" for output in outputs)
    assert all(output["chunking"]["chunk_count"] == 0 for output in outputs)


def test_generic_discovery_retry_clears_previous_attempt_summary(
    tmp_path,
    backend,
):
    failure = RecordFailure(
        record_id=None,
        job_id="job-a",
        session_id="",
        stage_name="__discovery__",
        error_type="ReadError",
        message="first discovery failed",
    )
    summary = RunSummary(
        pipeline_name=LANDING.name,
        pipeline_version=LANDING.version,
        mode=LANDING.mode,
        discovery_rows=9,
        failed_rows=1,
        discovery_duration_ms=4.5,
        failures=[failure],
        job_ids={"job-a"},
        sub_job_ids={"job-a#shard"},
        failed_sub_job_ids={"job-a#shard"},
    )
    backend.discovery_errors.extend(
        [ETLRunFailed(summary), RuntimeError("second discovery failed")]
    )

    first, first_exit = _invoke(tmp_path, [LANDING], backend)
    assert first_exit == 1
    assert first[0]["discovery_rows"] == 9
    assert first[0]["phase_timings_ms"]["discovery"] == 4.5
    assert first[0]["sub_job_ids"] == ["job-a#shard"]

    second, second_exit = _invoke(tmp_path, [LANDING], backend)

    assert second_exit == 1
    assert second[0]["discovery_rows"] == 0
    assert second[0]["phase_timings_ms"]["discovery"] == 0.0
    assert second[0]["sub_job_ids"] == []
    assert second[0]["failed_sub_job_ids"] == []
    assert [failure["message"] for failure in second[0]["failures"]] == [
        "second discovery failed"
    ]
    assert _only_plan(tmp_path)["discovery_summary"] is None


def test_child_process_argv_fresh_attempts_and_parent_client_shutdown(
    tmp_path,
    backend,
    popen,
):
    backend.sessions[LANDING.name] = {SessionKey("job-a", value) for value in ("s2", "s1", "s3")}
    backend.events = popen.events

    outputs, exit_code = _invoke(tmp_path, [LANDING], backend, chunk_size=2)

    assert exit_code == 0
    assert popen.events[:3] == [
        f"discover:{LANDING.name}",
        "client_closed",
        f"spawn:{LANDING.name}",
    ]
    assert len(popen.calls) == 2
    for call in popen.calls:
        argv = call["argv"]
        kwargs = call["kwargs"]
        assert argv[:3] == [chunked.sys.executable, "-m", "wt_sdk.etl.cli.chunk_worker"]
        assert _argument(argv, "--session-batch-size") == "7"
        assert _argument(argv, "--sink-batch-size") == "9"
        assert "--dry-run" in argv
        assert "--confirm-production" in argv
        assert kwargs["start_new_session"] is True
        assert kwargs["env"]["WT_SDK_LANDING_DB_URI"] == "memory://landing"
        assert kwargs["env"]["WT_SDK_SERVING_DB_URI"] == "memory://serving"
        assert kwargs["stderr"] is chunked.subprocess.STDOUT
        assert "shell" not in kwargs
        report_dir = Path(_argument(argv, "--report-dir"))
        assert report_dir.name == "reports"
        assert report_dir.parent.name.startswith("attempt-")
    assert _session_ids(popen.calls[0]["argv"]) == ["s1", "s2"]
    assert _session_ids(popen.calls[1]["argv"]) == ["s3"]
    report = outputs[0]
    assert report["sessions_processed"] == 3
    assert report["discovery_rows"] == 7
    assert report["phase_timings_ms"]["discovery"] == 12.5
    assert report["audit"]["discovery_rows_read"] == 7
    assert report["sub_job_ids"] == ["job-a"]
    assert report["successful_sub_job_ids"] == ["job-a"]
    assert report["successful_rows"] == 6
    assert report["landing_rows_updated"] == 6
    assert report["chunking"]["successful_chunk_count"] == 2
    assert report["chunking"]["rss_peak_bytes"] == 200
    attempts = [chunk["attempt"] for chunk in _only_plan(tmp_path)["chunks"]]
    assert attempts == [1, 1]


@pytest.mark.parametrize(
    "options",
    [
        {"returncode": 137},
        {"returncode": 0, "report_kind": "missing"},
        {"returncode": 0, "report_kind": "failed"},
        {"returncode": 0, "report_kind": "malformed"},
        {"returncode": 0, "report_kind": "multiple"},
        {"returncode": 0, "report_updates": {"sessions_processed": 0}},
        {"returncode": 0, "report_updates": {"sessions_failed": 1}},
        {"returncode": 0, "report_updates": {"failed_rows": 1}},
        {
            "returncode": 0,
            "report_updates": {
                "failures": [
                    {
                        "record_id": "bad-row",
                        "job_id": "job-a",
                        "session_id": "s1",
                        "stage_name": "stage",
                        "error_type": "StageError",
                        "message": "unexpected failure",
                    }
                ]
            },
        },
    ],
)
def test_only_zero_exit_with_one_valid_succeeded_report_can_succeed(
    tmp_path,
    backend,
    popen,
    options,
):
    backend.sessions[LANDING.name] = {
        SessionKey("job-a", "s1"),
        SessionKey("job-a", "s2"),
    }
    popen.behavior = lambda _argv, _index: options

    outputs, exit_code = _invoke(tmp_path, [LANDING], backend, chunk_size=1)

    assert exit_code == 1
    assert outputs[0]["status"] == "FAILED"
    assert len(popen.calls) == 1  # Stop at the first failed chunk.
    plan = _only_plan(tmp_path)
    assert [chunk["status"] for chunk in plan["chunks"]] == ["FAILED", "PENDING"]
    assert plan["chunks"][0]["attempt"] == 1
    assert plan["chunks"][0]["child_log_path"].endswith("child.log")
    assert outputs[0]["chunking"]["remaining_chunk_count"] == 2


def test_failed_child_report_preserves_partial_progress_and_is_replaced_on_retry(
    tmp_path,
    backend,
    popen,
):
    backend.sessions[SERVING.name] = {
        SessionKey("job-a", "s1"),
        SessionKey("job-a", "s2"),
    }
    failed_updates = {
        "successful_rows": 2,
        "serving_rows_upserted": 2,
        "warnings": [
            {
                "job_id": "job-a",
                "session_id": "s1",
                "stage_name": "stage",
                "message": "partial warning",
            }
        ],
        "dirty_sessions": [{"job_id": "job-a", "session_id": "s1"}],
        "trajectory_stats": {
            "sessions_updated": 1,
            "categories_upserted": 3,
            "categories_deleted": 1,
        },
    }
    popen.behavior = lambda _argv, index: (
        {"report_kind": "failed", "report_updates": failed_updates}
        if index == 1
        else {}
    )

    first, first_exit = _invoke(
        tmp_path,
        [SERVING],
        backend,
        chunk_size=2,
        dry_run=False,
    )

    assert first_exit == 1
    report = first[0]
    assert report["sessions_processed"] == 2
    assert report["sessions_failed"] == 1
    assert report["successful_rows"] == 2
    assert report["failed_rows"] == 1
    assert report["serving_rows_upserted"] == 2
    assert report["sessions_succeeded"] == 0
    assert report["warning_count"] == 1
    assert report["failed_row_ids"] == ["bad-row"]
    assert [failure["error_type"] for failure in report["failures"]] == ["StageError"]
    assert report["dirty_sessions"] == [{"job_id": "job-a", "session_id": "s1"}]
    assert report["trajectory_stats"] is None

    popen.behavior = None
    second, second_exit = _invoke(
        tmp_path,
        [SERVING],
        backend,
        chunk_size=2,
        dry_run=False,
    )

    assert second_exit == 0
    assert second[0]["sessions_processed"] == 2
    assert second[0]["successful_rows"] == 4
    assert second[0]["failed_rows"] == 0
    assert second[0]["serving_rows_upserted"] == 4
    assert second[0]["sessions_succeeded"] == 2
    assert second[0]["trajectory_stats"] is None


def test_same_command_skips_success_and_retries_failed_chunk_without_double_counting(
    tmp_path,
    backend,
    popen,
):
    backend.sessions[LANDING.name] = {
        SessionKey("job-a", "s1"),
        SessionKey("job-a", "s2"),
    }
    popen.behavior = lambda _argv, index: (
        {"returncode": 137} if index == 2 else {"returncode": 0}
    )
    first, first_exit = _invoke(tmp_path, [LANDING], backend, chunk_size=1)
    assert first_exit == 1

    popen.behavior = None
    second, second_exit = _invoke(tmp_path, [LANDING], backend, chunk_size=1)

    assert second_exit == 0
    assert len(popen.calls) == 3
    assert len(backend.discover_calls) == 1
    plan = _only_plan(tmp_path)
    assert [chunk["attempt"] for chunk in plan["chunks"]] == [1, 2]
    assert second[0]["sessions_processed"] == 2
    assert second[0]["successful_rows"] == 4
    assert second[0]["landing_rows_updated"] == 4
    assert first[0]["pipeline_run_id"] != second[0]["pipeline_run_id"]
    assert len(list(Path(tmp_path).glob(f"{LANDING.name}__v*.json"))) == 2


def test_reducing_chunk_size_rechunks_only_unfinished_sessions(
    tmp_path,
    backend,
    popen,
):
    backend.sessions[LANDING.name] = {
        SessionKey("job-a", f"s{index}") for index in range(1, 6)
    }
    popen.behavior = lambda _argv, index: (
        {"returncode": 137} if index == 2 else {"returncode": 0}
    )
    _, first_exit = _invoke(tmp_path, [LANDING], backend, chunk_size=3)
    assert first_exit == 1

    popen.behavior = None
    outputs, exit_code = _invoke(tmp_path, [LANDING], backend, chunk_size=1)

    assert exit_code == 0
    assert len(popen.calls) == 4
    assert _session_ids(popen.calls[-2]["argv"]) == ["s4"]
    assert _session_ids(popen.calls[-1]["argv"]) == ["s5"]
    plan = _only_plan(tmp_path)
    assert len(plan["initial_chunks"]) == 2
    assert [len(chunk["session_ids"]) for chunk in plan["initial_chunks"]] == [3, 2]
    assert [len(chunk["session_ids"]) for chunk in plan["chunks"]] == [3, 1, 1]
    assert [chunk["status"] for chunk in plan["chunks"]] == ["SUCCEEDED"] * 3
    assert outputs[0]["sessions_processed"] == 5


def test_new_report_directory_is_a_full_replay(tmp_path, backend, popen):
    backend.sessions[LANDING.name] = {SessionKey("job-a", "s1")}

    _invoke(tmp_path / "first", [LANDING], backend, chunk_size=1)
    _invoke(tmp_path / "second", [LANDING], backend, chunk_size=1)

    assert len(popen.calls) == 2
    assert len(backend.discover_calls) == 2


def test_serving_reward_is_finalized_once_per_job_and_retried_without_replaying_chunks(
    tmp_path,
    backend,
    popen,
):
    backend.sessions[SERVING.name] = {
        SessionKey("job-a", "s1"),
        SessionKey("job-b", "s2"),
    }
    backend.reward_errors.append(RuntimeError("reward scan failed"))

    first, first_exit = _invoke(
        tmp_path,
        [SERVING],
        backend,
        job_ids=("job-a", "job-b"),
        chunk_size=1,
        dry_run=False,
    )
    assert first_exit == 1
    assert first[0]["chunking"]["successful_chunk_count"] == 2
    assert _only_plan(tmp_path)["finalization"]["status"] == "FAILED"

    second, second_exit = _invoke(
        tmp_path,
        [SERVING],
        backend,
        job_ids=("job-a", "job-b"),
        chunk_size=1,
        dry_run=False,
    )

    assert second_exit == 0
    assert len(popen.calls) == 2
    assert backend.reward_calls == [["job-a", "job-b"], ["job-a", "job-b"]]
    assert all("--skip-serving-reward-count" not in call["argv"] for call in popen.calls)
    assert all(call["argv"][2] == "wt_sdk.etl.cli.chunk_worker" for call in popen.calls)
    assert second[0]["serving_reward_positive_rows_by_job_id"] == {"job-a": 2, "job-b": 3}
    assert second[0]["serving_reward_positive_rows"] == 5
    assert second[0]["trajectory_stats"] is None


def test_serving_chunks_finish_before_session_and_category_stats(
    tmp_path,
    backend,
    popen,
    capsys,
):
    backend.sessions[SERVING.name] = {
        SessionKey("job-a", "s1"),
        SessionKey("job-a", "s2"),
    }
    backend.delivered_sessions = {("job-a", "s1")}

    outputs, exit_code = _invoke(
        tmp_path,
        [SERVING],
        backend,
        chunk_size=1,
        dry_run=False,
        profile="production",
        stats_landing_page_size=200,
        stats_landing_id_page_size=2000,
    )

    assert exit_code == 0
    assert popen.events == [
        f"spawn:{SERVING.name}",
        f"spawn:{SERVING.name}",
        "spawn:session-stats",
    ]
    stats_argv = popen.calls[-1]["argv"]
    assert stats_argv[2] == "wt_sdk.etl.cli.session_stats_worker"
    assert _session_ids(stats_argv) == ["s1"]
    assert _argument(stats_argv, "--landing-page-size") == "200"
    assert _argument(stats_argv, "--landing-id-page-size") == "2000"
    assert backend.stats_discover_calls == [["job-a"]]
    assert backend.category_update_calls == [[CATEGORY_KEY]]
    assert backend.category_key_reads == [
        [("job-a", "s1")],
        [("job-a", "s1")],
    ]
    assert outputs[0]["trajectory_stats"] == {
        "sessions_updated": 1,
        "categories_upserted": 4,
        "categories_deleted": 1,
    }
    console = capsys.readouterr().out
    markers = [
        "[P2-SERVING]",
        "[P2-SESSION-STATS] SERVING_DELIVERY_COMPLETED",
        "[P2-CATEGORY-STATS]",
        "[P2-DONE] ETL_COMPLETED",
    ]
    positions = [console.index(marker) for marker in markers]
    assert positions == sorted(positions)
    assert "[P2-SERVING] fake child output" in console
    assert "[P2-SESSION-STATS] fake child output" in console


def test_session_stats_failure_resumes_without_replaying_serving(
    tmp_path,
    backend,
    popen,
):
    backend.sessions[SERVING.name] = {SessionKey("job-a", "s1")}

    def fail_first_stats(argv, _index):
        if argv[2] == "wt_sdk.etl.cli.session_stats_worker":
            return {"report_kind": "failed"}
        return {}

    popen.behavior = fail_first_stats
    first, first_exit = _invoke(
        tmp_path,
        [SERVING],
        backend,
        dry_run=False,
        profile="production",
    )

    assert first_exit == 1
    assert first[0]["failures"][-1]["error_type"] == "TrajectoryStatsFailed"
    assert _only_plan(tmp_path)["trajectory_stats"]["status"] == "FAILED"

    popen.behavior = None
    second, second_exit = _invoke(
        tmp_path,
        [SERVING],
        backend,
        dry_run=False,
        profile="production",
    )

    assert second_exit == 0
    assert len(popen.calls) == 3
    assert [call["argv"][2] for call in popen.calls] == [
        "wt_sdk.etl.cli.chunk_worker",
        "wt_sdk.etl.cli.session_stats_worker",
        "wt_sdk.etl.cli.session_stats_worker",
    ]
    assert backend.stats_discover_calls == [["job-a"]]
    assert len(backend.category_update_calls) == 1
    assert second[0]["trajectory_stats"]["sessions_updated"] == 1


def test_stats_page_size_changes_resume_legacy_plan_without_replaying_success(
    tmp_path,
    backend,
    popen,
):
    backend.sessions[SERVING.name] = {
        SessionKey("job-a", "s1"),
        SessionKey("job-a", "s2"),
        SessionKey("job-a", "s3"),
    }
    stats_attempts = 0

    def fail_second_stats(argv, _index):
        nonlocal stats_attempts
        if argv[2] == "wt_sdk.etl.cli.session_stats_worker":
            stats_attempts += 1
            if stats_attempts == 2:
                return {"report_kind": "failed"}
        return {}

    popen.behavior = fail_second_stats
    first, first_exit = _invoke(
        tmp_path,
        [SERVING],
        backend,
        chunk_size=1,
        dry_run=False,
        profile="production",
    )

    assert first_exit == 1
    state_path = Path(tmp_path) / "chunk_state.json"
    first_state = json.loads(state_path.read_text())
    assert len(first_state["plans"]) == 1
    plan_id = next(iter(first_state["plans"]))
    first_plan = first_state["plans"][plan_id]
    assert [chunk["status"] for chunk in first_plan["chunks"]] == ["SUCCEEDED"] * 3
    assert [
        chunk["status"] for chunk in first_plan["trajectory_stats"]["chunks"]
    ] == ["SUCCEEDED", "FAILED", "PENDING"]
    # Page sizes are runtime knobs, so this state is compatible with older runs
    # that have no pagination fields in their plan or chunk records.
    assert "stats_landing" not in state_path.read_text()

    popen.behavior = None
    second, second_exit = _invoke(
        tmp_path,
        [SERVING],
        backend,
        chunk_size=1,
        dry_run=False,
        profile="production",
        stats_landing_page_size=1000,
        stats_landing_id_page_size=10000,
    )

    assert second_exit == 0
    second_state = json.loads(state_path.read_text())
    assert list(second_state["plans"]) == [plan_id]
    second_plan = second_state["plans"][plan_id]
    assert [chunk["attempt"] for chunk in second_plan["chunks"]] == [1, 1, 1]
    assert [
        chunk["attempt"] for chunk in second_plan["trajectory_stats"]["chunks"]
    ] == [1, 2, 1]
    stats_argv = [
        call["argv"]
        for call in popen.calls
        if call["argv"][2] == "wt_sdk.etl.cli.session_stats_worker"
    ]
    assert [_session_ids(argv) for argv in stats_argv] == [
        ["s1"],
        ["s2"],
        ["s2"],
        ["s3"],
    ]
    for argv in stats_argv[-2:]:
        assert _argument(argv, "--landing-page-size") == "1000"
        assert _argument(argv, "--landing-id-page-size") == "10000"
    assert len(popen.calls) == 7
    assert backend.stats_discover_calls == [["job-a"]]
    assert first[0]["trajectory_stats"]["sessions_updated"] == 1
    assert second[0]["trajectory_stats"]["sessions_updated"] == 3


def test_category_failure_retries_only_affected_category_update(tmp_path, backend, popen):
    backend.sessions[SERVING.name] = {SessionKey("job-a", "s1")}
    backend.category_errors.append(RuntimeError("category unavailable"))

    first, first_exit = _invoke(
        tmp_path,
        [SERVING],
        backend,
        dry_run=False,
        profile="production",
    )
    assert first_exit == 1
    assert "category unavailable" in first[0]["failures"][-1]["message"]

    second, second_exit = _invoke(
        tmp_path,
        [SERVING],
        backend,
        dry_run=False,
        profile="production",
    )

    assert second_exit == 0
    assert len(popen.calls) == 2
    assert backend.stats_discover_calls == [["job-a"]]
    assert len(backend.category_update_calls) == 2
    assert second[0]["trajectory_stats"] == {
        "sessions_updated": 1,
        "categories_upserted": 4,
        "categories_deleted": 1,
    }


def test_successful_serving_resume_does_not_repeat_reward_scan(tmp_path, backend, popen):
    backend.sessions[SERVING.name] = {SessionKey("job-a", "s1")}
    _invoke(tmp_path, [SERVING], backend, dry_run=False)
    _invoke(tmp_path, [SERVING], backend, dry_run=False)

    assert len(popen.calls) == 1
    assert backend.reward_calls == [["job-a"]]


def test_replaying_invalidated_serving_chunk_refreshes_reward_counts(
    tmp_path,
    backend,
    popen,
):
    backend.sessions[SERVING.name] = {SessionKey("job-a", "s1")}
    _invoke(tmp_path, [SERVING], backend, dry_run=False)
    plan = _only_plan(tmp_path)
    Path(plan["chunks"][0]["report_path"]).unlink()

    outputs, exit_code = _invoke(tmp_path, [SERVING], backend, dry_run=False)

    assert exit_code == 0
    assert len(popen.calls) == 2
    assert backend.reward_calls == [["job-a"], ["job-a"]]
    assert _only_plan(tmp_path)["chunks"][0]["attempt"] == 2
    assert outputs[0]["serving_reward_positive_rows_by_job_id"] == {"job-a": 2}


def test_session_success_rates_use_p1_totals_and_weighted_aggregate(
    tmp_path,
    backend,
    popen,
):
    backend.sessions[LANDING.name] = {
        SessionKey("job-a", "a1"),
        SessionKey("job-a", "a2"),
        SessionKey("job-a", "a3"),
        SessionKey("job-a", "a4"),
        SessionKey("job-b", "b1"),
        SessionKey("job-b", "b2"),
    }
    backend.sessions[SERVING.name] = {
        SessionKey("job-a", "a1"),
        SessionKey("job-a", "a2"),
        SessionKey("job-b", "b1"),
    }
    backend.reward_session_counts = {"job-a": 1, "job-b": 1}

    outputs, exit_code = _invoke(
        tmp_path,
        [LANDING, SERVING],
        backend,
        job_ids=("job-a", "job-b"),
        chunk_size=2,
        dry_run=False,
    )

    assert exit_code == 0
    report = outputs[1]
    assert report["serving_reward_positive_rows_by_job_id"] == {
        "job-a": 2,
        "job-b": 3,
    }
    assert report["serving_reward_positive_sessions_by_job_id"] == {
        "job-a": 1,
        "job-b": 1,
    }
    assert report["serving_reward_positive_sessions"] == 2
    assert report["p1_sessions_processed_by_job_id"] == {"job-a": 4, "job-b": 2}
    assert report["p1_sessions_processed"] == 6
    assert report["session_success_rate_by_job_id"] == {
        "job-a": 0.25,
        "job-b": 0.5,
    }
    assert report["session_success_rate"] == 0.3333
    assert report["audit"]["serving_reward_positive_sessions"] == 2
    assert report["audit"]["p1_sessions_processed"] == 6
    assert report["audit"]["session_success_rate"] == 0.3333


def test_session_success_rate_does_not_use_p2_as_missing_p1_denominator(
    tmp_path,
    backend,
    popen,
):
    backend.sessions[SERVING.name] = {
        SessionKey("job-a", "s1"),
        SessionKey("job-a", "s2"),
    }
    backend.reward_session_counts = {"job-a": 1}

    outputs, exit_code = _invoke(tmp_path, [SERVING], backend, dry_run=False)

    assert exit_code == 0
    report = outputs[0]
    assert report["serving_reward_positive_sessions"] == 1
    assert report["p1_sessions_processed"] is None
    assert report["p1_sessions_processed_by_job_id"] == {}
    assert report["session_success_rate"] is None
    assert report["session_success_rate_by_job_id"] == {}


def test_legacy_successful_finalization_is_refreshed_for_session_metrics(
    tmp_path,
    backend,
    popen,
):
    backend.sessions[SERVING.name] = {SessionKey("job-a", "s1")}
    _invoke(tmp_path, [SERVING], backend, dry_run=False)
    state_path = Path(tmp_path) / "chunk_state.json"
    state = json.loads(state_path.read_text())
    finalization = next(iter(state["plans"].values()))["finalization"]
    del finalization["session_counts"]
    del finalization["p1_session_counts"]
    state_path.write_text(json.dumps(state))

    outputs, exit_code = _invoke(tmp_path, [SERVING], backend, dry_run=False)

    assert exit_code == 0
    assert len(popen.calls) == 1
    assert backend.reward_calls == [["job-a"], ["job-a"]]
    assert outputs[0]["serving_reward_positive_sessions"] == 2


def test_report_directory_lock_rejects_concurrent_parent(tmp_path, backend):
    with chunked._report_directory_lock(Path(tmp_path)):
        with pytest.raises(chunked.ChunkedRunnerError, match="already being executed"):
            _invoke(tmp_path, [LANDING], backend)


def test_live_running_child_rejects_duplicate_writer(tmp_path, backend, popen):
    backend.sessions[LANDING.name] = {SessionKey("job-a", "s1")}
    _invoke(tmp_path, [LANDING], backend)
    state_path = Path(tmp_path) / "chunk_state.json"
    state = json.loads(state_path.read_text())
    plan = next(iter(state["plans"].values()))
    plan["chunks"][0]["status"] = "RUNNING"
    plan["chunks"][0]["child_pid"] = os.getpid()
    state_path.write_text(json.dumps(state))

    with pytest.raises(chunked.ChunkedRunnerError, match="live child process"):
        _invoke(tmp_path, [LANDING], backend)
    assert len(popen.calls) == 1


def test_dead_running_chunk_is_retried(tmp_path, backend, popen):
    backend.sessions[LANDING.name] = {SessionKey("job-a", "s1")}
    _invoke(tmp_path, [LANDING], backend)
    state_path = Path(tmp_path) / "chunk_state.json"
    state = json.loads(state_path.read_text())
    plan = next(iter(state["plans"].values())
    )
    plan["chunks"][0]["status"] = "RUNNING"
    plan["chunks"][0]["child_pid"] = 999_999_999
    state_path.write_text(json.dumps(state))

    _, exit_code = _invoke(tmp_path, [LANDING], backend)

    assert exit_code == 0
    assert len(popen.calls) == 2
    assert _only_plan(tmp_path)["chunks"][0]["attempt"] == 2


def test_signal_control_stops_and_cleans_process_group(monkeypatch):
    control = chunked._RunControl()
    process = SimpleNamespace(
        pid=432_100,
        returncode=None,
        poll=lambda: None,
        terminate=lambda: None,
    )
    control.process = process
    killed = []
    monkeypatch.setattr(chunked.os, "killpg", lambda pid, signum: killed.append((pid, signum)))

    control.request_stop(signal.SIGTERM)

    assert control.stop_requested is True
    assert control.signal_number == signal.SIGTERM
    assert killed == [(process.pid, signal.SIGTERM)]


def test_signal_during_spawn_terminates_and_escalates_without_blocking_stdout(
    tmp_path,
    backend,
    monkeypatch,
):
    backend.sessions[LANDING.name] = {SessionKey("job-a", "s1")}
    controls = []
    original_control = chunked._RunControl

    def make_control():
        control = original_control()
        controls.append(control)
        return control

    monkeypatch.setattr(chunked, "_RunControl", make_control)
    output_released = threading.Event()

    class BlockingOutput:
        def readline(self):
            output_released.wait()
            return ""

        def close(self):
            output_released.set()

    class TermIgnoringProcess:
        pid = 432_101
        returncode = None

        def __init__(self):
            self.stdout = BlockingOutput()

        def poll(self):
            return self.returncode

        def wait(self, timeout=None):
            if self.returncode is not None:
                return self.returncode
            if timeout is None:
                raise AssertionError("unkilled child cannot complete")
            raise chunked.subprocess.TimeoutExpired("child", timeout)

        def terminate(self):
            return None

    process = TermIgnoringProcess()

    def spawn(_argv, **_kwargs):
        controls[0].request_stop(signal.SIGTERM)
        assert controls[0].process is None
        return process

    killed = []

    def killpg(pid, signum):
        killed.append((pid, signum))
        if signum == signal.SIGKILL:
            process.returncode = -signal.SIGKILL
            output_released.set()

    monkeypatch.setattr(chunked.subprocess, "Popen", spawn)
    monkeypatch.setattr(chunked.os, "killpg", killpg)
    monotonic_values = iter((0.0, 10.0, 20.0))
    monkeypatch.setattr(chunked.time, "monotonic", lambda: next(monotonic_values))

    outputs, exit_code = _invoke(tmp_path, [LANDING], backend)

    assert exit_code == 1
    assert outputs[0]["status"] == "FAILED"
    assert killed == [
        (process.pid, signal.SIGTERM),
        (process.pid, signal.SIGKILL),
    ]
    assert _only_plan(tmp_path)["chunks"][0]["status"] == "FAILED"


def test_post_kill_timeout_preserves_live_running_chunk_and_blocks_retry(
    tmp_path,
    backend,
    monkeypatch,
):
    backend.sessions[LANDING.name] = {SessionKey("job-a", "s1")}
    controls = []
    original_control = chunked._RunControl

    def make_control():
        control = original_control()
        controls.append(control)
        return control

    monkeypatch.setattr(chunked, "_RunControl", make_control)
    output_released = threading.Event()

    class BlockingOutput:
        def readline(self):
            output_released.wait()
            return ""

        def close(self):
            output_released.set()

    class KillIgnoringProcess:
        pid = 432_102
        returncode = None

        def __init__(self):
            self.stdout = BlockingOutput()

        def poll(self):
            return None

        def wait(self, timeout=None):
            raise chunked.subprocess.TimeoutExpired("child", timeout)

        def terminate(self):
            return None

    process = KillIgnoringProcess()
    spawn_calls = []

    def spawn(argv, **_kwargs):
        spawn_calls.append(argv)
        controls[0].request_stop(signal.SIGTERM)
        return process

    killed = []

    def killpg(pid, signum):
        killed.append((pid, signum))
        if signum == signal.SIGKILL:
            output_released.set()

    monkeypatch.setattr(chunked.subprocess, "Popen", spawn)
    monkeypatch.setattr(chunked.os, "killpg", killpg)
    monotonic_values = iter((0.0, 10.0))
    monkeypatch.setattr(chunked.time, "monotonic", lambda: next(monotonic_values))

    outputs, exit_code = _invoke(tmp_path, [LANDING], backend)

    assert exit_code == 1
    assert outputs[0]["status"] == "FAILED"
    assert killed == [
        (process.pid, signal.SIGTERM),
        (process.pid, signal.SIGKILL),
    ]
    chunk = _only_plan(tmp_path)["chunks"][0]
    assert chunk["status"] == "RUNNING"
    assert chunk["child_pid"] == process.pid
    assert chunk["return_code"] is None
    assert chunk["ended_at_ms"] is None
    assert "remained alive after SIGKILL" in chunk["error"]
    assert any(
        failure["error_type"] == "ChunkStillRunning"
        for failure in outputs[0]["failures"]
    )

    monkeypatch.setattr(chunked, "_pid_alive", lambda pid: pid == process.pid)
    with pytest.raises(chunked.ChunkedRunnerError, match="live child process"):
        _invoke(tmp_path, [LANDING], backend)
    assert len(spawn_calls) == 1


def test_engine_discovery_uses_pipeline_filters_and_deduplicates_sessions():
    rows = [
        _row(
            id="completed",
            session_id="s1",
            is_session_completed=True,
            is_trainable=False,
            _bucket=3,
        ),
        _row(id="trainable", session_id="s1", is_trainable=True, _bucket=3),
        _row(
            id="incomplete",
            session_id="s2",
            is_session_completed=False,
            is_trainable=False,
            _bucket=3,
        ),
    ]
    client = FakeGatewayClient(rows)
    engine = engine_module.ETLEngine(client)

    landing_summary = RunSummary(
        pipeline_name=LANDING.name,
        pipeline_version=LANDING.version,
        mode=LANDING.mode,
    )
    landing_keys = engine.discover_job_sessions(
        LANDING,
        [rows[0]["job_id"]],
        summary=landing_summary,
    )
    serving_keys = engine.discover_job_sessions(SERVING, [rows[0]["job_id"]])

    assert landing_keys == {SessionKey(rows[0]["job_id"], "s1")}
    assert serving_keys == {SessionKey(rows[0]["job_id"], "s1")}
    assert landing_summary.discovery_rows == 2
    assert landing_summary.sub_job_ids == {rows[0]["job_id"]}
    assert landing_summary.successful_sub_job_ids == {rows[0]["job_id"]}
    assert "is_session_completed = true" in client.query_calls[0]["filter_query"]
    assert "is_trainable = true" in client.query_calls[1]["filter_query"]
    assert all(call["checkout_latest"] is True for call in client.query_calls)


def test_engine_batch_log_contains_batch_number_and_self_rss(monkeypatch, caplog):
    row = _row(id="row-1", session_id="s1", _bucket=3)
    client = FakeGatewayClient([row])
    monkeypatch.setattr(
        engine_module,
        "self_rss_snapshot",
        lambda: RSSSnapshot(
            pid=os.getpid(),
            timestamp_ms=1,
            rss_bytes=1234,
            peak_rss_bytes=2345,
            source="test-rss",
        ),
    )

    with caplog.at_level("INFO", logger=engine_module.__name__):
        engine_module.ETLEngine(client, session_batch_size=1).run_sessions(
            LANDING,
            [SessionKey(row["job_id"], "s1")],
        )

    assert "batch_number=1 batch_count=1" in caplog.text
    assert "self_rss_bytes=1234 self_peak_rss_bytes=2345" in caplog.text


def test_proc_status_rss_parsing_and_unavailable_fallback(tmp_path):
    snapshot = parse_proc_status_rss(
        "Name: python\nVmRSS:\t  123 kB\nVmHWM:\t  456 kB\n",
        pid=42,
        timestamp_ms=100,
    )
    assert snapshot.rss_bytes == 123 * 1024
    assert snapshot.peak_rss_bytes == 456 * 1024
    assert snapshot.timestamp_ms == 100

    unavailable = read_process_rss(42, status_path=tmp_path / "missing")
    assert unavailable.rss_bytes is None
    assert unavailable.peak_rss_bytes is None


def test_rss_monitor_records_last_and_peak_samples(tmp_path):
    output = tmp_path / "rss_samples.jsonl"
    monitor = RSSMonitor(42, output, interval_seconds=0.01)
    monitor._record(
        RSSSnapshot(42, 1, rss_bytes=100, peak_rss_bytes=150, source="proc")
    )
    monitor._record(
        RSSSnapshot(42, 2, rss_bytes=125, peak_rss_bytes=175, source="proc")
    )
    monitor.finish()

    samples = [json.loads(line) for line in output.read_text().splitlines()]
    assert len(samples) == 2
    assert monitor.last_snapshot.rss_bytes == 125
    assert monitor.peak_rss_bytes == 175
    assert monitor.peak_source == "proc"


def test_rss_monitor_getrusage_fallback_keeps_child_pid(tmp_path, monkeypatch):
    output = tmp_path / "rss_samples.jsonl"
    monitor = RSSMonitor(42, output, interval_seconds=0.01)
    monkeypatch.setattr(
        rss_module,
        "resource_peak_rss",
        lambda *, children, pid: RSSSnapshot(
            pid=pid,
            timestamp_ms=3,
            peak_rss_bytes=2048,
            source="resource.getrusage(RUSAGE_CHILDREN)" if children else "self",
        ),
    )

    monitor.finish()

    assert monitor.peak_rss_bytes == 2048
    assert monitor.last_snapshot.pid == 42
    sample = json.loads(output.read_text().strip())
    assert sample["pid"] == 42
    assert sample["source"] == "resource.getrusage(RUSAGE_CHILDREN)"
