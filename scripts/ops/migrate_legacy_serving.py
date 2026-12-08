#!/usr/bin/env python3
"""One-shot, resumable migration from legacy serving to the new serving table.

The legacy table is read-only. Jobs are processed serially, sessions are queried
in bounded batches, and only one small ID page of JSON payloads is materialized
at a time. Dry-run reads and transforms every source row without creating a
target client. Execute mode upserts complete records using the SDK default
``(job_id, id)`` match keys and verifies target IDs after each job.

Safe commands:
    python scripts/ops/migrate_legacy_serving.py --profile test
    python scripts/ops/migrate_legacy_serving.py --profile test --execute
    python scripts/ops/migrate_legacy_serving.py --profile production
    python scripts/ops/migrate_legacy_serving.py --profile production --execute --confirm-production
"""

from __future__ import annotations

import argparse
import json
from typing import Iterator, Mapping, Optional, Sequence

import dldb
from dldb.utils import stable_hash

from scripts.trajectory_stats.backfill_legacy_trajectory_stats import (
    _escape_sql,
    _none_if_missing,
    _read_rows,
)
from wt_sdk.client import WTGatewayClient
from wt_sdk.config import (
    DEFAULT_SERVING_DB_URI,
    DEFAULT_SERVING_TABLE,
    TEST_SERVING_TABLE,
    GatewayConfig,
    TableConfig,
    storage_options_for,
)
from wt_sdk.core import SERVING_SCHEMA
from wt_sdk.models import ServingRecord


LEGACY_DB_URI = "s3://wind-tunnel-dldb"
LEGACY_SERVING_TABLE = "wind_tunnel_serving"
LEGACY_SERVING_PARTITIONS = 128
DEFAULT_SCAN_BATCH_SIZE = 100
DEFAULT_SESSION_BATCH_SIZE = 500
METADATA_COLUMNS = ["id", "job_id", "session_id"]

# These fields were introduced in the new stack and must not inherit legacy
# values. The other derived fields are populated separately below.
NEW_BUSINESS_FIELDS = (
    "gateway_metrics",
    "eval",
    "role",
    "training_results",
    "analysis",
    "weight_version",
    "group_id",
    "tokens_info",
)
OVERWRITTEN_FIELDS = frozenset(
    (*NEW_BUSINESS_FIELDS, "job_name", "dataset", "harness")
)


def target_table_for_profile(profile: str) -> str:
    if profile == "test":
        return TEST_SERVING_TABLE
    if profile == "production":
        return DEFAULT_SERVING_TABLE
    raise ValueError("profile must be one of: test, production")


def build_target_config(profile: str) -> GatewayConfig:
    """Pin the canonical serving database/table and skip landing entirely."""
    target_table = target_table_for_profile(profile)
    return GatewayConfig(
        tables=TableConfig(
            profile=profile,
            serving_db_uri=DEFAULT_SERVING_DB_URI,
            serving_table=target_table,
        ),
        serving_only=True,
    )


def _validate_options(
    *,
    profile: str,
    execute: bool,
    confirm_production: bool,
    scan_batch_size: int,
    session_batch_size: int,
) -> None:
    target_table_for_profile(profile)
    for name, value in (
        ("scan_batch_size", scan_batch_size),
        ("session_batch_size", session_batch_size),
    ):
        if type(value) is not int or value <= 0:
            raise ValueError(f"{name} must be a positive integer")
    if profile == "production" and execute and not confirm_production:
        raise ValueError(
            "production execute requires --confirm-production; "
            "run a production dry-run first"
        )


def _validate_job_id(job_id: str) -> None:
    parts = job_id.split("#")
    if len(parts) < 2 or any(not part for part in parts):
        raise ValueError(
            f"legacy job_id must contain at least two non-empty '#' segments: "
            f"{job_id!r}"
        )


def discover_legacy_jobs(legacy) -> dict[str, list[str]]:
    """Read only row identity metadata and return sorted, deduplicated sessions."""
    rows = _read_rows(
        legacy,
        LEGACY_SERVING_TABLE,
        METADATA_COLUMNS,
        query="id IS NULL OR id IS NOT NULL",
    )
    sessions_by_job: dict[str, set[str]] = {}
    ids_by_job: dict[str, set[str]] = {}
    for row in rows:
        row_id = row.get("id")
        job_id = row.get("job_id")
        session_id = row.get("session_id")
        for field, value in (
            ("id", row_id),
            ("job_id", job_id),
            ("session_id", session_id),
        ):
            if not isinstance(value, str) or not value:
                raise ValueError(
                    f"legacy serving {field} must be a non-empty string; "
                    f"row={row!r}"
                )
        _validate_job_id(job_id)
        job_ids = ids_by_job.setdefault(job_id, set())
        if row_id in job_ids:
            raise ValueError(
                f"duplicate legacy serving id {row_id!r} within job {job_id!r}"
            )
        job_ids.add(row_id)
        sessions_by_job.setdefault(job_id, set()).add(session_id)
    return {
        job_id: sorted(sessions_by_job[job_id])
        for job_id in sorted(sessions_by_job)
    }


def legacy_source_columns(legacy) -> list[str]:
    """Intersect schemas while excluding fields populated by this migration."""
    legacy_names = set(legacy.get_schema(LEGACY_SERVING_TABLE).names)
    return [
        name
        for name in SERVING_SCHEMA.names
        if name in legacy_names and name not in OVERWRITTEN_FIELDS
    ]


def _iter_legacy_serving_pages(
    legacy,
    *,
    job_id: str,
    session_ids: Sequence[str],
    columns: Sequence[str],
    scan_batch_size: int,
) -> Iterator[list[dict[str, object]]]:
    """Yield aligned payload pages using an ID-only keyset scan per page."""
    if type(scan_batch_size) is not int or scan_batch_size <= 0:
        raise ValueError("scan_batch_size must be a positive integer")
    if not session_ids:
        return

    session_literals = ", ".join(
        f"'{_escape_sql(session_id)}'" for session_id in session_ids
    )
    base_query = (
        f"job_id = '{_escape_sql(job_id)}' "
        f"AND session_id IN ({session_literals}) AND id IS NOT NULL"
    )
    partitions = [stable_hash(job_id) % LEGACY_SERVING_PARTITIONS]
    cursor: Optional[str] = None
    checkout_latest = True
    while True:
        id_query = base_query
        if cursor is not None:
            id_query += f" AND id > '{_escape_sql(cursor)}'"
        # Sorting a JSON-projected query can materialize all matching payloads.
        # Sort only IDs, then fetch exactly this page without an order_by scan.
        id_rows = _read_rows(
            legacy,
            LEGACY_SERVING_TABLE,
            ["id"],
            query=id_query,
            limit=scan_batch_size,
            partitions=partitions,
            order_by="id",
            ascending=True,
            checkout_latest=checkout_latest,
        )
        checkout_latest = False
        if not id_rows:
            break

        page_ids: list[str] = []
        for row in id_rows:
            row_id = row.get("id")
            if not isinstance(row_id, str) or not row_id:
                raise ValueError(
                    "legacy serving pagination requires non-empty string ids"
                )
            if cursor is not None and row_id <= cursor:
                raise ValueError(
                    f"legacy serving ids are not strictly increasing: "
                    f"{row_id!r} after {cursor!r}"
                )
            cursor = row_id
            page_ids.append(row_id)

        id_literals = ", ".join(f"'{_escape_sql(row_id)}'" for row_id in page_ids)
        payload_rows = _read_rows(
            legacy,
            LEGACY_SERVING_TABLE,
            list(columns),
            query=f"{base_query} AND id IN ({id_literals})",
            limit=scan_batch_size,
            partitions=partitions,
            checkout_latest=False,
        )
        rows_by_id = {row.get("id"): row for row in payload_rows}
        if (
            len(rows_by_id) != len(payload_rows)
            or set(rows_by_id) != set(page_ids)
        ):
            raise ValueError("legacy serving payload page does not match its id page")
        aligned_page = [rows_by_id.pop(row_id) for row_id in page_ids]
        payload_rows.clear()
        yield aligned_page
        # Drop the generator's page reference before starting the next ID scan;
        # migrate_job drops its converted records before requesting that scan.
        del aligned_page
        if len(page_ids) < scan_batch_size:
            break


def _row_context(row: Mapping[str, object]) -> str:
    return (
        f"job_id={row.get('job_id')!r}, session_id={row.get('session_id')!r}, "
        f"id={row.get('id')!r}"
    )


def transform_legacy_row(row: Mapping[str, object]) -> ServingRecord:
    """Preserve legacy values and populate only the migration-owned fields."""
    raw_meta = _none_if_missing(row.get("meta_json"))
    if raw_meta is None:
        meta = {}
    else:
        if not isinstance(raw_meta, str):
            raise ValueError(
                f"legacy meta_json must be a JSON object string or null; "
                f"{_row_context(row)}"
            )
        try:
            decoded = json.loads(raw_meta)
        except (json.JSONDecodeError, TypeError) as exc:
            raise ValueError(
                f"invalid legacy meta_json; {_row_context(row)}: {exc}"
            ) from exc
        if decoded is None:
            meta = {}
        elif isinstance(decoded, dict):
            meta = decoded
        else:
            raise ValueError(
                f"legacy meta_json must decode to an object or null; "
                f"{_row_context(row)}"
            )

    dataset_value = meta.get("dataset")
    meta["is_from_legacy_db"] = True
    values = {name: row.get(name) for name in SERVING_SCHEMA.names}
    for field in ("tags", "blob_manifest"):
        value = values[field]
        if value is not None and not isinstance(value, list):
            if hasattr(value, "as_py"):
                value = value.as_py()
            elif hasattr(value, "tolist"):
                value = value.tolist()
            elif isinstance(value, tuple):
                value = list(value)
            values[field] = value
    values.update(
        meta_json=json.dumps(meta, ensure_ascii=False),
        dataset=(
            json.dumps(dataset_value, ensure_ascii=False)
            if dataset_value is not None
            else None
        ),
        job_name=row.get("job_id"),
        harness=row.get("job_id").split("#")[1],
        **{name: None for name in NEW_BUSINESS_FIELDS},
    )
    if not values.get("sub_job_id"):
        values["sub_job_id"] = row.get("job_id")
    # Explicitly supply every schema field so no model default or validator can
    # regenerate legacy dt/source_updated_at/blob_manifest values.
    return ServingRecord.model_construct(**values)


def _target_ids_for_job(client, job_id: str) -> list[str]:
    rows = client.query_data(
        filter_query=f"job_id = '{_escape_sql(job_id)}'",
        columns=["id"],
        partition=job_id,
        table=client.config.tables.serving_table,
        exclude_none=False,
        deserialize_json=False,
        checkout_latest=True,
    )
    target_ids = []
    for row in rows:
        row_id = row.get("id")
        if not isinstance(row_id, str) or not row_id:
            raise RuntimeError(
                f"target job {job_id!r} contains an invalid id: {row_id!r}"
            )
        target_ids.append(row_id)
    return target_ids


def _verify_target_job(client, job_id: str, source_ids: set[str]) -> None:
    target_ids = _target_ids_for_job(client, job_id)
    if len(target_ids) != len(set(target_ids)):
        raise RuntimeError(f"target job {job_id!r} contains duplicate ids")
    missing = sorted(source_ids.difference(target_ids))
    if missing:
        raise RuntimeError(
            f"target job {job_id!r} is missing source ids; "
            f"sample: {missing[:10]}"
        )
    # Extra target rows are intentionally retained and are not compared.


def migrate_job(
    legacy,
    target,
    *,
    job_id: str,
    session_ids: Sequence[str],
    columns: Sequence[str],
    scan_batch_size: int,
    session_batch_size: int,
) -> int:
    """Migrate one job completely, then verify its target ID coverage."""
    if type(session_batch_size) is not int or session_batch_size <= 0:
        raise ValueError("session_batch_size must be a positive integer")
    source_ids: set[str] = set()
    rows_migrated = 0
    for start in range(0, len(session_ids), session_batch_size):
        session_batch = session_ids[start : start + session_batch_size]
        for payload_page in _iter_legacy_serving_pages(
            legacy,
            job_id=job_id,
            session_ids=session_batch,
            columns=columns,
            scan_batch_size=scan_batch_size,
        ):
            records = [transform_legacy_row(row) for row in payload_page]
            page_ids = [record.id for record in records]
            duplicate_ids = source_ids.intersection(page_ids)
            if duplicate_ids:
                raise RuntimeError(
                    f"legacy job {job_id!r} produced duplicate ids; "
                    f"sample: {sorted(duplicate_ids)[:10]}"
                )
            source_ids.update(page_ids)
            if target is not None and records:
                # Keep the SDK defaults: full upsert matched on (job_id, id).
                target.upsert_serving_batch(records)
            rows_migrated += len(records)
            del records
            del payload_page

    if target is not None:
        _verify_target_job(target, job_id, source_ids)
    return rows_migrated


def run_migration(
    *,
    profile: str = "test",
    execute: bool = False,
    confirm_production: bool = False,
    scan_batch_size: int = DEFAULT_SCAN_BATCH_SIZE,
    session_batch_size: int = DEFAULT_SESSION_BATCH_SIZE,
) -> int:
    _validate_options(
        profile=profile,
        execute=execute,
        confirm_production=confirm_production,
        scan_batch_size=scan_batch_size,
        session_batch_size=session_batch_size,
    )
    target_table = target_table_for_profile(profile)
    print(f"Legacy read-only table: {LEGACY_DB_URI}/{LEGACY_SERVING_TABLE}")
    print(f"Target table: {DEFAULT_SERVING_DB_URI}/{target_table}")
    print(f"Mode: {'EXECUTE' if execute else 'DRY RUN'}", flush=True)

    connect_kwargs = {}
    storage_options = storage_options_for(LEGACY_DB_URI)
    if storage_options is not None:
        connect_kwargs["storage_options"] = storage_options
    legacy = dldb.connect(LEGACY_DB_URI, **connect_kwargs)
    target = None
    try:
        jobs = discover_legacy_jobs(legacy)
        columns = legacy_source_columns(legacy)
        print(
            f"Discovered {len(jobs)} jobs; source projection has "
            f"{len(columns)} columns.",
            flush=True,
        )
        if execute:
            target = WTGatewayClient(build_target_config(profile))

        total_rows = 0
        for job_id, session_ids in jobs.items():
            count = migrate_job(
                legacy,
                target,
                job_id=job_id,
                session_ids=session_ids,
                columns=columns,
                scan_batch_size=scan_batch_size,
                session_batch_size=session_batch_size,
            )
            total_rows += count
            print(
                f"Finished job {job_id!r}: {count} rows, "
                f"{len(session_ids)} sessions"
                + ("; target IDs verified." if execute else "."),
                flush=True,
            )
        print(
            f"Finished {len(jobs)} jobs and {total_rows} rows; "
            + ("target writes complete." if execute else "no target client created."),
            flush=True,
        )
        return 0
    finally:
        try:
            if target is not None:
                target.close()
        finally:
            legacy.shutdown()


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description=(
            "Migrate legacy serving rows serially with bounded ID/payload pages. "
            "Without --execute, all rows are read and transformed but no target "
            "client is created."
        ),
        epilog=(
            "Production write requires: --profile production --execute "
            "--confirm-production. Freeze legacy and same-job target writes first."
        ),
        allow_abbrev=False,
    )
    parser.add_argument("--profile", choices=["test", "production"], default="test")
    parser.add_argument("--execute", action="store_true")
    parser.add_argument("--confirm-production", action="store_true")
    parser.add_argument(
        "--scan-batch-size",
        type=int,
        default=DEFAULT_SCAN_BATCH_SIZE,
        help="IDs/payload rows per page (default: 100).",
    )
    parser.add_argument(
        "--session-batch-size",
        type=int,
        default=DEFAULT_SESSION_BATCH_SIZE,
        help="Sessions per same-job source query (default: 500).",
    )
    args = parser.parse_args(argv)
    try:
        _validate_options(
            profile=args.profile,
            execute=args.execute,
            confirm_production=args.confirm_production,
            scan_batch_size=args.scan_batch_size,
            session_batch_size=args.session_batch_size,
        )
    except ValueError as exc:
        parser.error(str(exc))
    return run_migration(
        profile=args.profile,
        execute=args.execute,
        confirm_production=args.confirm_production,
        scan_batch_size=args.scan_batch_size,
        session_batch_size=args.session_batch_size,
    )


if __name__ == "__main__":
    raise SystemExit(main())
