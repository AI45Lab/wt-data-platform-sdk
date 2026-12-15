"""Compute and upsert one isolated batch of session trajectory metrics."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from uuid import uuid4

import wt_sdk._time as sdk_time
from wt_sdk import GatewayConfig, TableConfig, WTGatewayClient
from wt_sdk.trajectory_stats.service import TrajectoryStatsService
from wt_sdk.trajectory_stats.store import TrajectoryStatsStore


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", choices=["production"], required=True)
    parser.add_argument("--landing-table", default=None)
    parser.add_argument("--serving-table", default=None)
    parser.add_argument("--job-id", required=True)
    parser.add_argument("--session-id", nargs="+", required=True)
    parser.add_argument("--report-dir", required=True)
    parser.add_argument("--landing-page-size", type=int, default=100)
    parser.add_argument("--landing-id-page-size", type=int, default=1000)
    parser.add_argument("--confirm-production", action="store_true")
    return parser


def _write_report(report_dir: str, payload: dict) -> None:
    directory = Path(report_dir)
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / f"session-stats-{uuid4().hex}.json"
    payload["report_path"] = str(path.resolve())
    temporary = path.with_suffix(".json.tmp")
    temporary.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    temporary.replace(path)


def main() -> int:
    args = build_parser().parse_args()
    if args.landing_page_size <= 0:
        raise SystemExit("--landing-page-size must be positive")
    if args.landing_id_page_size <= 0:
        raise SystemExit("--landing-id-page-size must be positive")
    if not args.confirm_production:
        raise SystemExit("session trajectory metrics require --confirm-production")
    table_config = TableConfig(
        profile=args.profile,
        landing_table=args.landing_table,
        serving_table=args.serving_table,
    )
    started_at_ms = sdk_time.now_ms()
    payload = {
        "kind": "session_trajectory_stats",
        "job_id": args.job_id,
        "session_ids": sorted(set(args.session_id)),
        "status": "FAILED",
        "sessions_updated": 0,
        "started_at_ms": started_at_ms,
        "ended_at_ms": started_at_ms,
        "error": None,
    }
    client = WTGatewayClient(GatewayConfig(tables=table_config))
    store = None
    try:
        store = TrajectoryStatsStore(db_uri=table_config.serving_db_uri)
        service = TrajectoryStatsService(client, store)
        payload["sessions_updated"] = service.update_session_metrics(
            (
                (args.job_id, session_id)
                for session_id in sorted(set(args.session_id))
            ),
            landing_page_size=args.landing_page_size,
            landing_id_page_size=args.landing_id_page_size,
        )
        payload["status"] = "SUCCEEDED"
    except Exception as exc:
        payload["error"] = f"{type(exc).__name__}: {exc}"
    finally:
        try:
            if store is not None:
                store.close()
        finally:
            client.close()
    payload["ended_at_ms"] = sdk_time.now_ms()
    _write_report(args.report_dir, payload)
    print(json.dumps(payload, ensure_ascii=False, sort_keys=True))
    return 0 if payload["status"] == "SUCCEEDED" else 1


if __name__ == "__main__":
    raise SystemExit(main())
