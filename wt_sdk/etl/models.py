"""Data models shared by the ETL engine, pipelines, and checkpoint stores."""

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Optional

from wt_sdk.models import ServingRecord

from .stage import SessionKey, StageWarning
from .policy import TrainabilityPolicy, normalize_trainability_policy


class PipelineMode(str, Enum):
    LANDING = "landing"
    SERVING = "serving"


class PipelineInputScope(str, Enum):
    """Rows loaded for each discovered session before stage execution."""

    COMPLETE_SESSION = "complete_session"
    MATCHED_ROWS = "matched_rows"


@dataclass(frozen=True)
class LandingRowPatch:
    record_id: str
    job_id: str
    session_id: str
    updates: dict[str, Any]


@dataclass(frozen=True)
class RecordFailure:
    record_id: Optional[str]
    job_id: str
    session_id: str
    stage_name: str
    error_type: str
    message: str


@dataclass(frozen=True)
class SessionResult:
    session_key: SessionKey
    source_rows: int
    selected_rows: int
    successful_rows: int
    landing_patches: tuple[LandingRowPatch, ...] = ()
    serving_records: tuple[ServingRecord, ...] = ()
    warnings: tuple[StageWarning, ...] = ()
    failures: tuple[RecordFailure, ...] = ()

    @property
    def changed(self) -> bool:
        return bool(self.landing_patches or self.serving_records)


@dataclass
class RunSummary:
    pipeline_name: str
    pipeline_version: str
    mode: PipelineMode
    trainability_policy: TrainabilityPolicy = TrainabilityPolicy.NORMAL
    buckets_scanned: int = 0
    discovery_rows: int = 0
    sessions_processed: int = 0
    sessions_failed: int = 0
    sessions_warned: int = 0
    source_rows: int = 0
    selected_rows: int = 0
    successful_rows: int = 0
    failed_rows: int = 0
    landing_rows_updated: int = 0
    serving_rows_upserted: int = 0
    discovery_duration_ms: float = 0.0
    load_duration_ms: float = 0.0
    transform_duration_ms: float = 0.0
    sink_duration_ms: float = 0.0
    warnings: list[StageWarning] = field(default_factory=list)
    failures: list[RecordFailure] = field(default_factory=list)
    job_ids: set[str] = field(default_factory=set)
    dirty_sessions: set[SessionKey] = field(default_factory=set)
    successful_sessions: set[SessionKey] = field(default_factory=set)
    # Sessions with at least one serving row successfully upserted in this run.
    delivered_sessions: set[SessionKey] = field(default_factory=set)
    # Job splitting: shards touched by this run and their per-shard outcome.
    sub_job_ids: set[str] = field(default_factory=set)
    successful_sub_job_ids: set[str] = field(default_factory=set)
    failed_sub_job_ids: set[str] = field(default_factory=set)

    def __post_init__(self) -> None:
        self.trainability_policy = normalize_trainability_policy(
            self.trainability_policy
        )

    def add_session(self, result: SessionResult, *, dry_run: bool) -> None:
        if result.session_key.job_id:
            self.job_ids.add(result.session_key.job_id)
        self.sessions_processed += 1
        self.source_rows += result.source_rows
        self.selected_rows += result.selected_rows
        self.successful_rows += result.successful_rows
        self.failed_rows += len(result.failures)
        self.warnings.extend(result.warnings)
        self.failures.extend(result.failures)
        if result.warnings:
            self.sessions_warned += 1
        if result.failures:
            self.sessions_failed += 1
        else:
            self.successful_sessions.add(result.session_key)
        self.landing_rows_updated += len(result.landing_patches)
        self.serving_rows_upserted += len(result.serving_records)
        if (
            self.mode is PipelineMode.SERVING
            and result.serving_records
            and not dry_run
        ):
            self.delivered_sessions.add(result.session_key)
        if result.landing_patches and not dry_run:
            self.dirty_sessions.add(result.session_key)

    def add_failure(self, failure: RecordFailure) -> None:
        if failure.job_id:
            self.job_ids.add(failure.job_id)
        self.failed_rows += 1
        self.failures.append(failure)

    def merge(self, other: "RunSummary") -> None:
        if (
            self.pipeline_name,
            self.pipeline_version,
            self.mode,
            self.trainability_policy,
        ) != (
            other.pipeline_name,
            other.pipeline_version,
            other.mode,
            other.trainability_policy,
        ):
            raise ValueError("cannot merge summaries from different pipelines")
        self.buckets_scanned += other.buckets_scanned
        self.discovery_rows += other.discovery_rows
        self.sessions_processed += other.sessions_processed
        self.sessions_failed += other.sessions_failed
        self.sessions_warned += other.sessions_warned
        self.source_rows += other.source_rows
        self.selected_rows += other.selected_rows
        self.successful_rows += other.successful_rows
        self.failed_rows += other.failed_rows
        self.landing_rows_updated += other.landing_rows_updated
        self.serving_rows_upserted += other.serving_rows_upserted
        self.discovery_duration_ms += other.discovery_duration_ms
        self.load_duration_ms += other.load_duration_ms
        self.transform_duration_ms += other.transform_duration_ms
        self.sink_duration_ms += other.sink_duration_ms
        self.warnings.extend(other.warnings)
        self.failures.extend(other.failures)
        self.job_ids.update(other.job_ids)
        self.dirty_sessions.update(other.dirty_sessions)
        self.successful_sessions.update(other.successful_sessions)
        self.delivered_sessions.update(other.delivered_sessions)
        self.sub_job_ids.update(other.sub_job_ids)
        self.successful_sub_job_ids.update(other.successful_sub_job_ids)
        self.failed_sub_job_ids.update(other.failed_sub_job_ids)

    @property
    def status(self) -> str:
        return "FAILED" if self.failed_rows else "SUCCEEDED"

    @property
    def warning_count(self) -> int:
        return len(self.warnings)


@dataclass(frozen=True)
class Checkpoint:
    pipeline_name: str
    pipeline_version: str
    source_table: str
    target_table: str
    bucket: int
    committed_until_ms: int
    last_run_id: Optional[str] = None
    active_window_start_ms: Optional[int] = None
    active_window_end_ms: Optional[int] = None
    last_processed_id: Optional[str] = None
    status: str = "IDLE"
    updated_at_ms: int = 0

    @property
    def checkpoint_id(self) -> str:
        return checkpoint_identity(
            self.pipeline_name,
            self.pipeline_version,
            self.source_table,
            self.target_table,
            self.bucket,
        )


def checkpoint_identity(
    pipeline_name: str,
    pipeline_version: str,
    source_table: str,
    target_table: str,
    bucket: int,
) -> str:
    return "|".join(
        (
            pipeline_name,
            pipeline_version,
            source_table,
            target_table,
            str(bucket),
        )
    )
