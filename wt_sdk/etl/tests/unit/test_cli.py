import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

import wt_sdk.etl.chunked_runner as chunked_runner
import wt_sdk.etl.cli.chunk_worker as chunk_worker
import wt_sdk.etl.cli.run as run_module
import wt_sdk.etl.cli.session_stats_worker as session_stats_worker
from wt_sdk.etl import (
    ETLRunFailed,
    PipelineMode,
    RecordFailure,
    RunSummary,
    SessionKey,
    StageWarning,
    TrainabilityPolicy,
)


def test_builtin_pipeline_short_name_is_directly_loadable():
    pipeline = run_module.load_pipeline("landing_to_serving_pipeline")

    assert pipeline.name == "landing_to_serving_pipeline"
    assert [stage.name for stage in pipeline.ordered_stages] == [
        "check_trajectory",
        "build_chosen_trace",
        "derive_job_tags",
        "build_search_text",
    ]


def test_parser_accepts_job_and_session_id_lists():
    args = run_module.build_parser().parse_args(
        [
            "--pipeline",
            "landing_to_serving_pipeline",
            "--job-id",
            "job-1",
            "--session-id",
            "session-1",
            "session-2",
        ]
    )

    assert args.job_id == ["job-1"]
    assert args.session_id == ["session-1", "session-2"]

    jobs = run_module.build_parser().parse_args(
        [
            "--pipeline",
            "landing_to_serving_pipeline",
            "--job-id",
            "job-1",
            "job-2",
        ]
    )
    assert jobs.job_id == ["job-1", "job-2"]


def test_parser_accepts_exact_session_pairs_from_multiple_jobs():
    args = run_module.build_parser().parse_args(
        [
            "--pipeline",
            "landing_to_serving_pipeline",
            "--session",
            "job-1",
            "session-1",
            "--session",
            "job-2",
            "session-2",
        ]
    )

    assert args.session == [["job-1", "session-1"], ["job-2", "session-2"]]


def test_parser_defaults_to_zero_settle_delay():
    args = run_module.build_parser().parse_args(
        ["--pipeline", "landing_to_serving_pipeline"]
    )

    assert args.settle_delay_seconds == 0


def test_parser_accepts_sub_job_id():
    args = run_module.build_parser().parse_args(
        [
            "--pipeline",
            "landing_to_serving_pipeline",
            "--job-id",
            "job-1",
            "--sub-job-id",
            "job-1#s3",
        ]
    )

    assert args.sub_job_id == "job-1#s3"


@pytest.mark.parametrize(
    ("extra_argv", "message"),
    [
        (["--sub-job-id", "job-1#s3"], "--sub-job-id requires --job-id"),
        (
            [
                "--job-id",
                "job-1",
                "--job-id",
                "job-2",
                "--sub-job-id",
                "job-1#s3",
            ],
            "--sub-job-id requires exactly one --job-id",
        ),
        (
            [
                "--job-id",
                "job-1",
                "--session-id",
                "session-1",
                "--sub-job-id",
                "job-1#s3",
            ],
            "--sub-job-id cannot be combined with --session-id",
        ),
    ],
)
def test_sub_job_id_combination_rules(monkeypatch, extra_argv, message):
    monkeypatch.setattr(
        sys,
        "argv",
        ["run.py", "--pipeline", "landing_to_serving_pipeline", *extra_argv],
    )

    with pytest.raises(SystemExit, match=message):
        run_module.main()


def test_cli_dispatches_sub_job_id_to_single_shard_run(
    monkeypatch,
    tmp_path,
):
    pipeline = run_module.load_pipeline("landing_to_serving_pipeline")
    captured = {}

    class FakeClient:
        def __init__(self, config):
            self.config = config

        def close(self):
            return None

    class FakeEngine:
        def __init__(
            self,
            client,
            checkpoint_store=None,
            session_batch_size=25,
            sink_batch_size=100,
            trainability_policy=TrainabilityPolicy.NORMAL,
        ):
            del client, checkpoint_store, session_batch_size, sink_batch_size
            del trainability_policy

        def run_job(self, pipeline, job_id, sub_job_id=None, dry_run=False):
            captured.update(
                job_id=job_id,
                sub_job_id=sub_job_id,
                dry_run=dry_run,
            )
            return RunSummary(
                pipeline_name=pipeline.name,
                pipeline_version=pipeline.version,
                mode=pipeline.mode,
                sub_job_ids={sub_job_id},
                successful_sub_job_ids={sub_job_id},
            )

    monkeypatch.setenv("WT_SDK_PROFILE", "test")
    monkeypatch.setattr(run_module, "load_pipeline", lambda name: pipeline)
    monkeypatch.setattr(run_module, "WTGatewayClient", FakeClient)
    monkeypatch.setattr(run_module, "ETLEngine", FakeEngine)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "run.py",
            "--pipeline",
            "example_pipeline",
            "--job-id",
            "job-1",
            "--sub-job-id",
            "job-1#s3",
            "--dry-run",
            "--report-dir",
            str(tmp_path),
        ],
    )

    assert run_module.main() == 0
    assert captured == {
        "job_id": "job-1",
        "sub_job_id": "job-1#s3",
        "dry_run": True,
    }


def test_summary_payload_reports_sub_job_ids():
    summary = RunSummary(
        pipeline_name="landing_to_serving_pipeline",
        pipeline_version="1",
        mode=PipelineMode.SERVING,
        sub_job_ids={"job-1", "job-1#s1", "job-1#s2"},
        successful_sub_job_ids={"job-1", "job-1#s1"},
        failed_sub_job_ids={"job-1#s2"},
    )

    payload = run_module._summary_payload(
        summary,
        pipeline_run_id="landing_to_serving_pipeline__v1__run",
        started_at_ms=1_000,
        ended_at_ms=1_100,
    )

    assert payload["sub_job_ids"] == ["job-1", "job-1#s1", "job-1#s2"]
    assert payload["successful_sub_job_ids"] == ["job-1", "job-1#s1"]
    assert payload["failed_sub_job_ids"] == ["job-1#s2"]


def test_list_pipelines_uses_short_module_names(monkeypatch, capsys):
    monkeypatch.setattr(
        sys,
        "argv",
        ["run.py", "--list-pipelines"],
    )

    assert run_module.main() == 0
    assert json.loads(capsys.readouterr().out)["pipelines"] == [
        "landing_enrichment_pipeline",
        "landing_to_serving_pipeline",
    ]


@pytest.mark.parametrize(
    ("flag", "expect_details"),
    [
        ("--validate-only", False),
        ("--list-stages", True),
    ],
)
def test_stage_introspection_does_not_create_database_client(
    monkeypatch,
    capsys,
    flag,
    expect_details,
):
    pipeline = run_module.load_pipeline("landing_to_serving_pipeline")
    monkeypatch.setattr(run_module, "load_pipeline", lambda name: pipeline)
    monkeypatch.setattr(
        run_module,
        "WTGatewayClient",
        lambda *args, **kwargs: pytest.fail("introspection must not create a client"),
    )
    monkeypatch.setattr(
        sys,
        "argv",
        ["run.py", "--pipeline", "example_pipeline", flag],
    )

    assert run_module.main() == 0

    payload = json.loads(capsys.readouterr().out)
    assert payload["valid"] is True
    assert payload["pipeline_count"] == 1
    assert payload["pipelines"][0]["execution_order"] == [
        "check_trajectory",
        "build_chosen_trace",
        "derive_job_tags",
        "build_search_text",
    ]
    assert ("stages" in payload["pipelines"][0]) is expect_details


def test_manual_etl_defaults_to_test_and_does_not_require_state_uri(
    monkeypatch,
    tmp_path,
):
    pipeline = run_module.load_pipeline("landing_to_serving_pipeline")
    monkeypatch.delenv("WT_SDK_PROFILE", raising=False)
    monkeypatch.delenv("WT_SDK_ETL_STATE_DB_URI", raising=False)
    monkeypatch.delenv("TRAINABILITY_DOWNGRADE_LABEL", raising=False)

    class FakeClient:
        def __init__(self, config):
            assert config.tables.profile == "test"
            self.config = config

        def close(self):
            return None

    class FakeEngine:
        def __init__(
            self,
            client,
            checkpoint_store=None,
            session_batch_size=25,
            sink_batch_size=100,
            trainability_policy=TrainabilityPolicy.NORMAL,
        ):
            assert checkpoint_store is None
            assert session_batch_size == 25
            assert sink_batch_size == 100
            assert trainability_policy is TrainabilityPolicy.NORMAL

        def run_sessions(self, pipeline, session_keys, dry_run=False):
            assert session_keys == [SessionKey("job-1", "session-1")]
            return RunSummary(
                pipeline_name=pipeline.name,
                pipeline_version=pipeline.version,
                mode=pipeline.mode,
            )

    monkeypatch.setattr(run_module, "load_pipeline", lambda name: pipeline)
    monkeypatch.setattr(run_module, "WTGatewayClient", FakeClient)
    monkeypatch.setattr(run_module, "ETLEngine", FakeEngine)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "run.py",
            "--pipeline",
            "example_pipeline",
            "--job-id",
            "job-1",
            "--session-id",
            "session-1",
            "--dry-run",
            "--report-dir",
            str(tmp_path),
        ],
    )

    assert run_module.main() == 0


def test_cli_reads_downgrade_policy_from_run_environment_and_reports_it(
    monkeypatch,
    capsys,
    tmp_path,
):
    pipeline = run_module.load_pipeline("landing_to_serving_pipeline")
    captured = {}

    class FakeClient:
        def __init__(self, config):
            self.config = config

        def close(self):
            return None

    class FakeEngine:
        def __init__(
            self,
            client,
            checkpoint_store=None,
            session_batch_size=25,
            sink_batch_size=100,
            trainability_policy=TrainabilityPolicy.NORMAL,
        ):
            del client, checkpoint_store, session_batch_size, sink_batch_size
            captured["policy"] = trainability_policy

        def run_sessions(self, pipeline, session_keys, dry_run=False):
            del session_keys, dry_run
            return RunSummary(
                pipeline_name=pipeline.name,
                pipeline_version=pipeline.version,
                mode=pipeline.mode,
                trainability_policy=captured["policy"],
            )

    monkeypatch.setenv("TRAINABILITY_DOWNGRADE_LABEL", "true")
    monkeypatch.setenv("WT_SDK_PROFILE", "test")
    monkeypatch.setattr(run_module, "load_pipeline", lambda name: pipeline)
    monkeypatch.setattr(run_module, "WTGatewayClient", FakeClient)
    monkeypatch.setattr(run_module, "ETLEngine", FakeEngine)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "run.py",
            "--pipeline",
            "example_pipeline",
            "--job-id",
            "job-1",
            "--session-id",
            "session-1",
            "--dry-run",
            "--report-dir",
            str(tmp_path),
        ],
    )

    assert run_module.main() == 0
    assert captured["policy"] is TrainabilityPolicy.DOWNGRADE
    output = json.loads(capsys.readouterr().out)
    assert output[0]["trainability_policy"] == "downgrade"
    report_path = tmp_path / f"{output[0]['pipeline_run_id']}.json"
    assert json.loads(report_path.read_text())["trainability_policy"] == "downgrade"


def test_incremental_uses_env_profile_for_test_checkpoint_table(
    monkeypatch,
    tmp_path,
):
    pipeline = run_module.load_pipeline("landing_to_serving_pipeline")
    captured = {}

    class FakeClient:
        def __init__(self, config):
            self.config = config

        def close(self):
            return None

    class FakeCheckpointStore:
        def __init__(self, db_uri, table_name):
            captured["db_uri"] = db_uri
            captured["table_name"] = table_name

        def verify_ready(self):
            return None

        def close(self):
            return None

    class FakeEngine:
        def __init__(
            self,
            client,
            checkpoint_store=None,
            session_batch_size=25,
            sink_batch_size=100,
            trainability_policy=TrainabilityPolicy.NORMAL,
        ):
            assert client.config.tables.profile == "test"
            assert checkpoint_store is not None
            assert session_batch_size == 25
            assert sink_batch_size == 100
            assert trainability_policy is TrainabilityPolicy.NORMAL

        def run_incremental(self, pipeline, **kwargs):
            captured["settle_delay_ms"] = kwargs["settle_delay_ms"]
            captured["run_started_at_ms"] = kwargs["run_started_at_ms"]
            return RunSummary(
                pipeline_name=pipeline.name,
                pipeline_version=pipeline.version,
                mode=pipeline.mode,
            )

    monkeypatch.setenv("WT_SDK_PROFILE", "test")
    monkeypatch.setenv("WT_SDK_ETL_STATE_DB_URI", "s3://wind-tunnel-etl")
    monkeypatch.setattr(run_module.sdk_time, "now_ms", lambda: 12_000)
    monkeypatch.setattr(run_module, "load_pipeline", lambda name: pipeline)
    monkeypatch.setattr(run_module, "WTGatewayClient", FakeClient)
    monkeypatch.setattr(run_module, "DldbCheckpointStore", FakeCheckpointStore)
    monkeypatch.setattr(run_module, "ETLEngine", FakeEngine)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "run.py",
            "--pipeline",
            "example_pipeline",
            "--start-from",
            "0",
            "--dry-run",
            "--report-dir",
            str(tmp_path),
        ],
    )

    assert run_module.main() == 0
    assert captured == {
        "db_uri": "s3://wind-tunnel-etl",
        "table_name": "etl_checkpoints_test",
        "settle_delay_ms": 0,
        "run_started_at_ms": 12_000,
    }


@pytest.mark.parametrize(
    ("delay_args", "expected_end_ms"),
    [
        ([], 12_000),
        (["--settle-delay-seconds", "2"], 10_000),
    ],
)
def test_open_ended_manual_range_uses_fixed_start_cutoff_and_optional_delay(
    monkeypatch,
    tmp_path,
    delay_args,
    expected_end_ms,
):
    pipeline = run_module.load_pipeline("landing_to_serving_pipeline")
    captured = {}

    class FakeClient:
        def __init__(self, config):
            self.config = config

        def close(self):
            return None

    class FakeEngine:
        def __init__(
            self,
            client,
            checkpoint_store=None,
            session_batch_size=25,
            sink_batch_size=100,
            trainability_policy=TrainabilityPolicy.NORMAL,
        ):
            assert checkpoint_store is None
            assert session_batch_size == 25
            assert sink_batch_size == 100
            assert trainability_policy is TrainabilityPolicy.NORMAL

        def run_range(self, pipeline, *, start_ms, end_ms, page_size, dry_run):
            captured.update(start_ms=start_ms, end_ms=end_ms)
            return RunSummary(
                pipeline_name=pipeline.name,
                pipeline_version=pipeline.version,
                mode=pipeline.mode,
            )

    monkeypatch.setattr(run_module.sdk_time, "now_ms", lambda: 12_000)
    monkeypatch.setattr(run_module, "load_pipeline", lambda name: pipeline)
    monkeypatch.setattr(run_module, "WTGatewayClient", FakeClient)
    monkeypatch.setattr(run_module, "ETLEngine", FakeEngine)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "run.py",
            "--pipeline",
            "example_pipeline",
            "--start-time",
            "1",
            "--dry-run",
            "--report-dir",
            str(tmp_path),
            *delay_args,
        ],
    )

    assert run_module.main() == 0
    assert captured == {"start_ms": 1_000, "end_ms": expected_end_ms}


def test_summary_payload_contains_audit_counts_and_failed_row_ids():
    summary = RunSummary(
        pipeline_name="serving_publish",
        pipeline_version="1",
        mode=PipelineMode.SERVING,
        discovery_rows=5,
        source_rows=4,
        selected_rows=3,
        successful_rows=2,
        failed_rows=1,
        serving_rows_upserted=2,
        discovery_duration_ms=10.1254,
        load_duration_ms=20.5,
        transform_duration_ms=3.0,
        sink_duration_ms=7.7777,
        dirty_sessions={SessionKey("job-1", "session-1")},
        failures=[
            RecordFailure(
                record_id="bad-row",
                job_id="job-1",
                session_id="session-1",
                stage_name="build_chosen_trace",
                error_type="StageTransformError",
                message="malformed response",
            )
        ],
    )

    payload = run_module._summary_payload(
        summary,
        pipeline_run_id="serving_publish__v1__run",
        started_at_ms=1_000,
        ended_at_ms=1_250,
    )

    assert payload["status"] == "FAILED"
    assert payload["trainability_policy"] == "normal"
    assert payload["failed_row_ids"] == ["bad-row"]
    assert payload["started_at_ms"] == 1_000
    assert payload["ended_at_ms"] == 1_250
    assert payload["duration_ms"] == 250
    assert payload["phase_timings_ms"] == {
        "discovery": 10.125,
        "load": 20.5,
        "transform": 3.0,
        "sink": 7.778,
    }
    assert payload["dirty_sessions"] == [
        {"job_id": "job-1", "session_id": "session-1"}
    ]
    assert payload["audit"] == {
        "discovery_rows_read": 5,
        "source_rows_read": 4,
        "rows_selected": 3,
        "rows_succeeded": 2,
        "rows_failed": 1,
        "warnings_emitted": 0,
        "landing_rows_updated": 0,
        "serving_rows_upserted": 2,
    }


def test_summary_payload_reports_warnings_without_changing_success_status():
    summary = RunSummary(
        pipeline_name="landing_enrichment",
        pipeline_version="1",
        mode=PipelineMode.LANDING,
        sessions_processed=1,
        sessions_warned=1,
        source_rows=2,
        selected_rows=2,
        successful_rows=2,
        landing_rows_updated=2,
        warnings=[
            StageWarning(
                job_id="job-1",
                session_id="session-1",
                stage_name="normalize_messages",
                warning_type="FallbackNormalization",
                message="used fallback normalization",
            ),
            StageWarning(
                job_id="job-1",
                session_id="session-1",
                stage_name="normalize_messages",
                warning_type="SessionShape",
                message="session contains a legacy payload",
            ),
        ],
    )

    payload = run_module._summary_payload(
        summary,
        pipeline_run_id="landing_enrichment__v1__run",
        started_at_ms=1_000,
        ended_at_ms=1_100,
    )

    assert payload["status"] == "SUCCEEDED"
    assert payload["failed_rows"] == 0
    assert payload["sessions_failed"] == 0
    assert payload["sessions_warned"] == 1
    assert payload["warning_count"] == 2
    assert payload["warnings"][0]["warning_type"] == "FallbackNormalization"
    assert payload["audit"]["warnings_emitted"] == 2


def test_dirty_handoff_excludes_sessions_already_processed_by_serving():
    already_processed = SessionKey("job-1", "session-1")
    needs_handoff = SessionKey("job-2", "session-2")
    summary = RunSummary(
        pipeline_name="landing_to_serving_pipeline",
        pipeline_version="1",
        mode=PipelineMode.SERVING,
        successful_sessions={already_processed},
    )

    assert run_module._pending_dirty_sessions(
        {already_processed, needs_handoff},
        summary,
    ) == {needs_handoff}


def test_failed_pipeline_prints_report_and_returns_nonzero(
    monkeypatch,
    capsys,
    tmp_path,
):
    pipeline = run_module.load_pipeline("landing_to_serving_pipeline")
    summary = RunSummary(
        pipeline_name=pipeline.name,
        pipeline_version=pipeline.version,
        mode=pipeline.mode,
        source_rows=1,
        selected_rows=1,
        failed_rows=1,
        failures=[
            RecordFailure(
                record_id="bad-row",
                job_id="job-1",
                session_id="session-1",
                stage_name="build_chosen_trace",
                error_type="StageTransformError",
                message="bad JSON",
            )
        ],
    )

    class FakeClient:
        def __init__(self, config):
            self.config = config

        def close(self):
            return None

    class FakeEngine:
        def __init__(
            self,
            client,
            checkpoint_store=None,
            session_batch_size=25,
            sink_batch_size=100,
            trainability_policy=TrainabilityPolicy.NORMAL,
        ):
            del client, checkpoint_store
            assert session_batch_size == 25
            assert sink_batch_size == 100
            assert trainability_policy is TrainabilityPolicy.NORMAL

        def run_sessions(self, pipeline, session_keys, dry_run=False):
            del pipeline, session_keys, dry_run
            raise ETLRunFailed(summary)

    monkeypatch.setenv("WT_SDK_PROFILE", "test")
    monkeypatch.setattr(run_module, "load_pipeline", lambda name: pipeline)
    monkeypatch.setattr(run_module, "WTGatewayClient", FakeClient)
    monkeypatch.setattr(run_module, "ETLEngine", FakeEngine)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "run.py",
            "--pipeline",
            "example_pipeline",
            "--job-id",
            "job-1",
            "--session-id",
            "session-1",
            "--report-dir",
            str(tmp_path),
        ],
    )

    assert run_module.main() == 1
    payload = json.loads(capsys.readouterr().out)
    assert payload[0]["status"] == "FAILED"
    assert payload[0]["failed_row_ids"] == ["bad-row"]
    report_path = tmp_path / f"{payload[0]['pipeline_run_id']}.json"
    assert report_path.exists()
    assert json.loads(report_path.read_text())["ended_at"] == payload[0]["ended_at"]


def test_warning_only_pipeline_prints_report_and_returns_zero(
    monkeypatch,
    capsys,
    tmp_path,
):
    pipeline = run_module.load_pipeline("landing_to_serving_pipeline")
    summary = RunSummary(
        pipeline_name=pipeline.name,
        pipeline_version=pipeline.version,
        mode=pipeline.mode,
        sessions_processed=1,
        sessions_warned=1,
        source_rows=1,
        selected_rows=1,
        successful_rows=1,
        serving_rows_upserted=1,
        warnings=[
            StageWarning(
                job_id="job-1",
                session_id="session-1",
                stage_name="build_chosen_trace",
                warning_type="FallbackNormalization",
                message="used fallback normalization",
            )
        ],
    )

    class FakeClient:
        def __init__(self, config):
            self.config = config

        def close(self):
            return None

    class FakeEngine:
        def __init__(
            self,
            client,
            checkpoint_store=None,
            session_batch_size=25,
            sink_batch_size=100,
            trainability_policy=TrainabilityPolicy.NORMAL,
        ):
            del client, checkpoint_store, session_batch_size, sink_batch_size
            assert trainability_policy is TrainabilityPolicy.NORMAL

        def run_sessions(self, pipeline, session_keys, dry_run=False):
            del pipeline, session_keys, dry_run
            return summary

    monkeypatch.setenv("WT_SDK_PROFILE", "test")
    monkeypatch.setattr(run_module, "load_pipeline", lambda name: pipeline)
    monkeypatch.setattr(run_module, "WTGatewayClient", FakeClient)
    monkeypatch.setattr(run_module, "ETLEngine", FakeEngine)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "run.py",
            "--pipeline",
            "example_pipeline",
            "--job-id",
            "job-1",
            "--session-id",
            "session-1",
            "--report-dir",
            str(tmp_path),
        ],
    )

    assert run_module.main() == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload[0]["status"] == "SUCCEEDED"
    assert payload[0]["warning_count"] == 1
    assert payload[0]["failed_rows"] == 0
    report_path = tmp_path / f"{payload[0]['pipeline_run_id']}.json"
    report = json.loads(report_path.read_text())
    assert "record_id" not in report["warnings"][0]


@pytest.mark.parametrize("stats_error", [None, RuntimeError("stats unavailable")])
def test_production_serving_updates_trajectory_stats_and_reports_failure(
    monkeypatch,
    capsys,
    tmp_path,
    stats_error,
):
    pipeline = run_module.load_pipeline("landing_to_serving_pipeline")
    successful_sessions = {
        SessionKey("job-a", "s2"),
        SessionKey("job-a", "s1"),
    }
    delivered_sessions = {SessionKey("job-a", "s1")}
    summary = RunSummary(
        pipeline_name=pipeline.name,
        pipeline_version=pipeline.version,
        mode=pipeline.mode,
        successful_rows=2,
        serving_rows_upserted=2,
        job_ids={"job-a"},
        successful_sessions=successful_sessions,
        delivered_sessions=delivered_sessions,
    )
    stats_result = {
        "sessions_updated": 2,
        "categories_upserted": 1,
        "categories_deleted": 0,
    }
    captured = {}

    class FakeClient:
        def __init__(self, config):
            self.config = config

        def close(self):
            return None

    class FakeEngine:
        def __init__(
            self,
            client,
            checkpoint_store=None,
            session_batch_size=25,
            sink_batch_size=100,
            trainability_policy=TrainabilityPolicy.NORMAL,
        ):
            del client, checkpoint_store, session_batch_size, sink_batch_size
            del trainability_policy

        def run_sessions(self, pipeline, session_keys, dry_run=False):
            del pipeline, session_keys, dry_run
            return summary

        def count_serving_reward_positive_rows(self, job_ids):
            assert job_ids == {"job-a"}
            return {"job-a": 2}

    def update_stats(
        client,
        session_keys,
        *,
        landing_page_size,
        landing_id_page_size,
    ):
        assert isinstance(client, FakeClient)
        captured["session_keys"] = session_keys
        captured["landing_page_size"] = landing_page_size
        captured["landing_id_page_size"] = landing_id_page_size
        if stats_error is not None:
            raise stats_error
        return stats_result

    monkeypatch.setenv("WT_SDK_PROFILE", "production")
    monkeypatch.setattr(run_module, "load_pipeline", lambda name: pipeline)
    monkeypatch.setattr(run_module, "WTGatewayClient", FakeClient)
    monkeypatch.setattr(run_module, "ETLEngine", FakeEngine)
    monkeypatch.setattr(run_module, "_run_trajectory_stats_update", update_stats)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "run.py",
            "--pipeline",
            "example_pipeline",
            "--job-id",
            "job-a",
            "--session-id",
            "session-1",
            "--stats-landing-page-size",
            "200",
            "--stats-landing-id-page-size",
            "2000",
            "--confirm-production",
            "--report-dir",
            str(tmp_path),
        ],
    )

    assert run_module.main() == (1 if stats_error else 0)
    assert captured["session_keys"] is delivered_sessions
    assert captured["landing_page_size"] == 200
    assert captured["landing_id_page_size"] == 2000
    payload = json.loads(capsys.readouterr().out)[0]
    assert payload["trajectory_stats"] == (None if stats_error else stats_result)
    if stats_error:
        assert payload["status"] == "FAILED"
        assert payload["failures"][-1]["stage_name"] == "__trajectory_stats__"
        assert "stats unavailable" in payload["failures"][-1]["message"]
    else:
        assert payload["status"] == "SUCCEEDED"


def test_trajectory_stats_update_separates_session_and_category_phases(monkeypatch):
    events = []
    category = ("cybergym", "claudecode", "glm-5.3", "挖掘", "level1")

    class FakeStore:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return None

    class FakeService:
        def __init__(self, client, store):
            assert isinstance(store, FakeStore)

        def category_keys_for_sessions(self, session_keys):
            keys = list(session_keys)
            events.append(("read-categories", keys))
            return {category}

        def update_session_metrics(
            self,
            session_keys,
            *,
            landing_page_size,
            landing_id_page_size,
        ):
            events.append(
                (
                    "sessions",
                    list(session_keys),
                    landing_page_size,
                    landing_id_page_size,
                )
            )
            return 1

        def update_categories(self, category_keys):
            events.append(("categories", sorted(category_keys)))
            return SimpleNamespace(categories_upserted=3, categories_deleted=2)

        def update_sessions(self, session_keys):
            raise AssertionError("ETL must not update categories inside session chunks")

        def rebuild_all_categories(self):
            raise AssertionError("normal ETL must not rebuild every category")

    monkeypatch.setattr(run_module, "TrajectoryStatsStore", FakeStore)
    monkeypatch.setattr(run_module, "TrajectoryStatsService", FakeService)

    result = run_module._run_trajectory_stats_update(
        object(),
        {SessionKey("job-a", "s1")},
        landing_page_size=200,
        landing_id_page_size=2000,
    )

    assert events == [
        ("read-categories", [("job-a", "s1")]),
        ("sessions", [("job-a", "s1")], 200, 2000),
        ("read-categories", [("job-a", "s1")]),
        ("categories", [category]),
    ]
    assert result == {
        "sessions_updated": 1,
        "categories_upserted": 3,
        "categories_deleted": 2,
    }


def test_parser_defaults_chunk_size_to_50():
    args = run_module.build_parser().parse_args(
        ["--pipeline", "landing_enrichment_pipeline"]
    )

    assert args.chunk_size == 50


def test_parser_stats_landing_page_size_defaults_and_explicit_values():
    parser = run_module.build_parser()
    defaults = parser.parse_args(["--pipeline", "landing_enrichment_pipeline"])
    explicit = parser.parse_args(
        [
            "--pipeline",
            "landing_enrichment_pipeline",
            "--stats-landing-page-size",
            "200",
            "--stats-landing-id-page-size",
            "2000",
        ]
    )

    assert defaults.stats_landing_page_size == 100
    assert defaults.stats_landing_id_page_size == 1000
    assert explicit.stats_landing_page_size == 200
    assert explicit.stats_landing_id_page_size == 2000


def test_whole_job_mode_dispatches_to_chunk_parent_without_normal_client(
    monkeypatch,
    capsys,
    tmp_path,
):
    captured = {}

    def run_chunked(pipelines, **kwargs):
        captured["pipelines"] = pipelines
        captured.update(kwargs)
        return [{"status": "SUCCEEDED", "pipeline_run_id": "chunked-run"}], 0

    monkeypatch.setattr(chunked_runner, "run_chunked_pipelines", run_chunked)
    monkeypatch.setattr(
        run_module,
        "WTGatewayClient",
        lambda *args, **kwargs: pytest.fail("normal worker client must not be created"),
    )
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "run.py",
            "--pipeline",
            "landing_enrichment_pipeline",
            "--profile",
            "test",
            "--job-id",
            "job-a",
            "job-b",
            "--chunk-size",
            "20",
            "--session-batch-size",
            "10",
            "--sink-batch-size",
            "20",
            "--stats-landing-page-size",
            "200",
            "--stats-landing-id-page-size",
            "2000",
            "--report-dir",
            str(tmp_path),
        ],
    )

    assert run_module.main() == 0
    assert json.loads(capsys.readouterr().out)[0]["pipeline_run_id"] == "chunked-run"
    assert captured["job_ids"] == ["job-a", "job-b"]
    assert captured["chunk_size"] == 20
    assert captured["session_batch_size"] == 10
    assert captured["sink_batch_size"] == 20
    assert captured["stats_landing_page_size"] == 200
    assert captured["stats_landing_id_page_size"] == 2000


@pytest.mark.parametrize("chunk_size", ["0", "-1"])
def test_invalid_chunk_size_is_rejected_before_client_creation(monkeypatch, chunk_size):
    monkeypatch.setattr(
        run_module,
        "WTGatewayClient",
        lambda *args, **kwargs: pytest.fail("client must not be created"),
    )
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "run.py",
            "--pipeline",
            "landing_enrichment_pipeline",
            "--job-id",
            "job-a",
            "--chunk-size",
            chunk_size,
        ],
    )

    with pytest.raises(SystemExit, match="--chunk-size must be positive"):
        run_module.main()


@pytest.mark.parametrize(
    "option",
    ["--stats-landing-page-size", "--stats-landing-id-page-size"],
)
@pytest.mark.parametrize("value", ["0", "-1"])
def test_invalid_stats_page_size_is_rejected_before_client_or_child_startup(
    monkeypatch,
    option,
    value,
):
    monkeypatch.setattr(
        run_module,
        "WTGatewayClient",
        lambda *args, **kwargs: pytest.fail("client must not be created"),
    )
    monkeypatch.setattr(
        chunked_runner,
        "run_chunked_pipelines",
        lambda *args, **kwargs: pytest.fail("chunk parent must not start"),
    )
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "run.py",
            "--pipeline",
            "landing_enrichment_pipeline",
            "--job-id",
            "job-a",
            option,
            value,
        ],
    )

    with pytest.raises(SystemExit, match=f"{option} must be positive"):
        run_module.main()


def test_whole_job_production_guard_runs_before_chunk_parent(monkeypatch):
    monkeypatch.setenv("WT_SDK_PROFILE", "production")
    monkeypatch.setattr(
        chunked_runner,
        "run_chunked_pipelines",
        lambda *args, **kwargs: pytest.fail("chunk parent must not start"),
    )
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "run.py",
            "--pipeline",
            "landing_enrichment_pipeline",
            "--job-id",
            "job-a",
        ],
    )

    with pytest.raises(SystemExit, match="refusing production ETL writes"):
        run_module.main()


def test_chunk_worker_skips_reward_scan_and_never_reenters_parent(
    monkeypatch,
    tmp_path,
):
    pipeline = run_module.load_pipeline("landing_to_serving_pipeline")
    summary = RunSummary(
        pipeline_name=pipeline.name,
        pipeline_version=pipeline.version,
        mode=pipeline.mode,
        job_ids={"job-a"},
    )

    class FakeClient:
        def __init__(self, config):
            self.config = config

        def close(self):
            return None

    class FakeEngine:
        def __init__(self, client, **kwargs):
            del client, kwargs

        def run_sessions(self, pipeline, session_keys, dry_run=False):
            del pipeline, dry_run
            assert session_keys == [SessionKey("job-a", "s1")]
            return summary

        def count_serving_reward_positive_rows(self, job_ids):
            del job_ids
            pytest.fail("chunk worker must skip the whole-job reward scan")

    monkeypatch.setenv("WT_SDK_PROFILE", "production")
    monkeypatch.setattr(chunk_worker, "WTGatewayClient", FakeClient)
    monkeypatch.setattr(chunk_worker, "ETLEngine", FakeEngine)
    monkeypatch.setattr(
        run_module,
        "_run_trajectory_stats_update",
        lambda *args, **kwargs: pytest.fail("session chunk must not update trajectory stats"),
    )
    monkeypatch.setattr(
        chunked_runner,
        "run_chunked_pipelines",
        lambda *args, **kwargs: pytest.fail("session worker must not recursively chunk"),
    )
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "chunk_worker.py",
            "--pipeline",
            "landing_to_serving_pipeline",
            "--job-id",
            "job-a",
            "--session-id",
            "s1",
            "--confirm-production",
            "--report-dir",
            str(tmp_path),
        ],
    )

    assert chunk_worker.main() == 0


@pytest.mark.parametrize("stats_error", [None, RuntimeError("stats unavailable")])
def test_session_stats_worker_writes_only_session_metrics(
    monkeypatch,
    capsys,
    tmp_path,
    stats_error,
):
    events = []

    class FakeClient:
        def __init__(self, config):
            assert config.tables.profile == "production"

        def close(self):
            events.append("client_closed")

    class FakeStore:
        def __init__(self, db_uri):
            assert db_uri

        def close(self):
            events.append("store_closed")

    class FakeService:
        def __init__(self, client, store):
            assert isinstance(client, FakeClient)
            assert isinstance(store, FakeStore)

        def update_session_metrics(
            self,
            session_keys,
            *,
            landing_page_size,
            landing_id_page_size,
        ):
            keys = list(session_keys)
            events.append(
                ("sessions", keys, landing_page_size, landing_id_page_size)
            )
            if stats_error is not None:
                raise stats_error
            return len(keys)

        def rebuild_all_categories(self):
            pytest.fail("session stats worker must not rebuild categories")

    monkeypatch.setattr(session_stats_worker, "WTGatewayClient", FakeClient)
    monkeypatch.setattr(session_stats_worker, "TrajectoryStatsStore", FakeStore)
    monkeypatch.setattr(session_stats_worker, "TrajectoryStatsService", FakeService)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "session_stats_worker.py",
            "--profile",
            "production",
            "--job-id",
            "job-a",
            "--session-id",
            "s2",
            "s1",
            "s1",
            "--landing-page-size",
            "200",
            "--landing-id-page-size",
            "2000",
            "--confirm-production",
            "--report-dir",
            str(tmp_path),
        ],
    )

    assert session_stats_worker.main() == (1 if stats_error else 0)
    payload = json.loads(capsys.readouterr().out)
    assert events[0] == (
        "sessions",
        [("job-a", "s1"), ("job-a", "s2")],
        200,
        2000,
    )
    assert set(events[1:]) == {"store_closed", "client_closed"}
    assert payload["session_ids"] == ["s1", "s2"]
    assert payload["status"] == ("FAILED" if stats_error else "SUCCEEDED")
    assert payload["sessions_updated"] == (0 if stats_error else 2)
    if stats_error:
        assert "stats unavailable" in payload["error"]
    report = json.loads((tmp_path / Path(payload["report_path"]).name).read_text())
    assert report == payload


@pytest.mark.parametrize("option", ["--landing-page-size", "--landing-id-page-size"])
@pytest.mark.parametrize("value", ["0", "-1"])
def test_session_stats_worker_rejects_nonpositive_pages_before_client_creation(
    monkeypatch,
    option,
    value,
):
    monkeypatch.setattr(
        session_stats_worker,
        "WTGatewayClient",
        lambda *args, **kwargs: pytest.fail("client must not be created"),
    )
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "session_stats_worker.py",
            "--profile",
            "production",
            "--job-id",
            "job-a",
            "--session-id",
            "s1",
            "--report-dir",
            "unused",
            "--confirm-production",
            option,
            value,
        ],
    )

    with pytest.raises(SystemExit, match=f"{option} must be positive"):
        session_stats_worker.main()


def test_session_stats_worker_requires_confirmation_before_client_creation(monkeypatch):
    monkeypatch.setattr(
        session_stats_worker,
        "WTGatewayClient",
        lambda *args, **kwargs: pytest.fail("client must not be created"),
    )
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "session_stats_worker.py",
            "--profile",
            "production",
            "--job-id",
            "job-a",
            "--session-id",
            "s1",
            "--report-dir",
            "unused",
        ],
    )

    with pytest.raises(SystemExit, match="require --confirm-production"):
        session_stats_worker.main()
