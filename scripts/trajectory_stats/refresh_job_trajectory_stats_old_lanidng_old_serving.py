#!/usr/bin/env python3
"""Refresh production trajectory statistics for one legacy-database job."""

import argparse

import dldb

import wt_sdk._time as sdk_time
from scripts.trajectory_stats.backfill_legacy_trajectory_stats import (
    DEFAULT_SCAN_BATCH_SIZE,
    DEFAULT_SESSION_QUERY_BATCH_SIZE,
    LEGACY_DB_URI,
    LEGACY_LANDING_TABLE,
    LEGACY_SERVING_TABLE,
    _backfill_delivered_sessions,
    _delivered_session_keys,
    _escape_sql,
    _read_rows,
)
from wt_sdk.config import TableConfig, storage_options_for
from wt_sdk.trajectory_stats.service import (
    TrajectoryStatsUpdate,
    rebuild_category_table,
)
from wt_sdk.trajectory_stats.store import TrajectoryStatsStore


def refresh_job(job_id: str, *, batch_size: int = 500) -> TrajectoryStatsUpdate:
    """Recompute one legacy job without reading or writing new landing/serving."""
    if not isinstance(job_id, str) or not job_id.strip():
        raise ValueError("job_id must be a non-empty string")
    if isinstance(batch_size, bool) or not isinstance(batch_size, int) or batch_size <= 0:
        raise ValueError("batch_size must be a positive integer")
    job_id = job_id.strip()

    tables = TableConfig(profile="production")
    legacy = dldb.connect(
        LEGACY_DB_URI,
        storage_options=storage_options_for(LEGACY_DB_URI),
    )
    try:
        store = TrajectoryStatsStore(tables.serving_db_uri)
    except Exception:
        legacy.shutdown()
        raise

    try:
        store.verify_ready()
        serving_rows = _read_rows(
            legacy,
            LEGACY_SERVING_TABLE,
            ["id", "job_id", "session_id"],
            query=f"job_id = '{_escape_sql(job_id)}'",
        )
        delivered = _delivered_session_keys(serving_rows)
        print(
            f"Job {job_id}: read {len(serving_rows)} legacy serving rows and "
            f"{len(delivered)} distinct delivered sessions.",
            flush=True,
        )
        if not delivered:
            return TrajectoryStatsUpdate()

        updated_at_ms = sdk_time.now_ms()
        sessions_updated = _backfill_delivered_sessions(
            legacy,
            LEGACY_LANDING_TABLE,
            delivered,
            store,
            updated_at_ms=updated_at_ms,
            batch_size=batch_size,
            session_query_batch_size=DEFAULT_SESSION_QUERY_BATCH_SIZE,
            scan_batch_size=DEFAULT_SCAN_BATCH_SIZE,
        )
        category_update = rebuild_category_table(store, updated_at_ms=updated_at_ms)
        result = TrajectoryStatsUpdate(
            sessions_updated=sessions_updated,
            categories_upserted=category_update.categories_upserted,
            categories_deleted=category_update.categories_deleted,
        )
        print(
            f"Job {job_id}: updated {result.sessions_updated} session rows; "
            f"upserted {result.categories_upserted} categories; deleted "
            f"{result.categories_deleted} stale categories.",
            flush=True,
        )
        return result
    finally:
        try:
            store.close()
        finally:
            legacy.shutdown()


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(
        description=(
            "Refresh production session and category trajectory statistics for one "
            "legacy job using old serving and landing. Does not run ETL, migrate "
            "serving, or change landing/serving/checkpoint data."
        )
    )
    parser.add_argument("--job-id", required=True)
    parser.add_argument(
        "--batch-size",
        type=int,
        default=500,
        help="Session upsert batch size (landing pages: 100; session queries: 500).",
    )
    args = parser.parse_args(argv)
    if not args.job_id.strip():
        parser.error("--job-id must be a non-empty string")
    if args.batch_size <= 0:
        parser.error("--batch-size must be a positive integer")
    refresh_job(args.job_id, batch_size=args.batch_size)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
