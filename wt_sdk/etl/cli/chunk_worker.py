"""Execute one isolated ETL session chunk without whole-job finalization."""

from __future__ import annotations

import argparse
import json
import os

import wt_sdk._time as sdk_time
from wt_sdk import GatewayConfig, TableConfig, WTGatewayClient
from wt_sdk.config import DEFAULT_LANDING_TABLE, DEFAULT_SERVING_TABLE
from wt_sdk.etl import (
    ETLEngine,
    ETLRunFailed,
    RecordFailure,
    RunSummary,
    SessionKey,
    load_pipeline,
)
from wt_sdk.etl.cli import run as run_cli
from wt_sdk.etl.policy import trainability_policy_from_env_value


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pipeline", required=True)
    parser.add_argument("--profile", choices=["production", "test"], default=None)
    parser.add_argument("--landing-table", default=None)
    parser.add_argument("--serving-table", default=None)
    parser.add_argument("--job-id", required=True)
    parser.add_argument("--session-id", nargs="+", required=True)
    parser.add_argument("--session-batch-size", type=int, default=25)
    parser.add_argument("--sink-batch-size", type=int, default=100)
    parser.add_argument("--report-dir", required=True)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--confirm-production", action="store_true")
    return parser


def main() -> int:
    args = build_parser().parse_args()
    if args.session_batch_size <= 0:
        raise SystemExit("--session-batch-size must be positive")
    if args.sink_batch_size <= 0:
        raise SystemExit("--sink-batch-size must be positive")

    table_config = TableConfig(
        profile=args.profile,
        landing_table=args.landing_table,
        serving_table=args.serving_table,
    )
    targets_production = (
        table_config.profile == "production"
        or table_config.landing_table == DEFAULT_LANDING_TABLE
        or table_config.serving_table == DEFAULT_SERVING_TABLE
    )
    if targets_production and not args.dry_run and not args.confirm_production:
        raise SystemExit("refusing production ETL writes without --confirm-production")

    pipeline = load_pipeline(args.pipeline)
    trainability_policy = trainability_policy_from_env_value(
        os.environ.get("TRAINABILITY_DOWNGRADE_LABEL")
    )
    client = WTGatewayClient(GatewayConfig(tables=table_config))
    started_at_ms = sdk_time.now_ms()
    pipeline_run_id = run_cli._new_pipeline_run_id(pipeline, started_at_ms)
    exit_code = 0
    try:
        engine = ETLEngine(
            client,
            session_batch_size=args.session_batch_size,
            sink_batch_size=args.sink_batch_size,
            trainability_policy=trainability_policy,
        )
        try:
            summary = engine.run_sessions(
                pipeline,
                [SessionKey(args.job_id, session_id) for session_id in args.session_id],
                dry_run=args.dry_run,
            )
        except ETLRunFailed as exc:
            summary = exc.summary
            exit_code = 1
        except Exception as exc:
            summary = RunSummary(
                pipeline_name=pipeline.name,
                pipeline_version=pipeline.version,
                mode=pipeline.mode,
                trainability_policy=trainability_policy,
            )
            summary.add_failure(
                RecordFailure(
                    record_id=None,
                    job_id=args.job_id,
                    session_id="",
                    stage_name="__pipeline__",
                    error_type=type(exc).__name__,
                    message=str(exc),
                )
            )
            exit_code = 1
        payload = run_cli._summary_payload(
            summary,
            pipeline_run_id=pipeline_run_id,
            started_at_ms=started_at_ms,
            ended_at_ms=sdk_time.now_ms(),
        )
        run_cli._write_report(payload, args.report_dir)
    finally:
        client.close()

    print(json.dumps([payload], ensure_ascii=False, indent=2, sort_keys=True))
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
