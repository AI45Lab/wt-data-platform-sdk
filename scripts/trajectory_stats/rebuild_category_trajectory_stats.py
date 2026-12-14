#!/usr/bin/env python3
"""Rebuild production category trajectory statistics from all session metrics."""

import argparse
import json
from dataclasses import asdict

from wt_sdk.trajectory_stats.service import rebuild_category_table
from wt_sdk.trajectory_stats.store import TrajectoryStatsStore


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(
        description=(
            "Rebuild every production category from wt_session_trajectory_metrics. "
            "This updates trajectory statistics only; it does not run ETL or modify "
            "landing/serving data."
        )
    )
    parser.add_argument("--execute", action="store_true")
    parser.add_argument("--confirm-production", action="store_true")
    args = parser.parse_args(argv)
    if not args.execute or not args.confirm_production:
        parser.error("category rebuild requires --execute --confirm-production")

    store = TrajectoryStatsStore()
    try:
        store.verify_ready()
        result = rebuild_category_table(store)
    finally:
        store.close()
    print(json.dumps(asdict(result), ensure_ascii=False, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
