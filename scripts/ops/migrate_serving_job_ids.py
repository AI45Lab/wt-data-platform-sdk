#!/usr/bin/env python3
"""Migrate serving rows from incorrect job_id values to corrected job_id values.

job_id is the HASH partition key of the serving table and cannot be updated in
place. This script implements the safe copy-verify-delete workflow:

1. read every full row under the old job_id;
2. rewrite ``job_id``, ``sub_job_id``, and ``job_name``, recompute ``tags``
   from the new job_id, and rebuild ``search_text`` with the same join algorithm
   as the ETL ``BuildSearchTextStage`` (tags are appended line-by-line into
   search_text, so a job_id fix must also rebuild search_text);
3. ``upsert_serving_batch`` the migrated rows into the new job's HASH bucket;
4. verify every new row field-by-field against the transformed source, except
   the SDK-managed ``serving_updated_at`` write timestamp;
5. optionally migrate the old job's session metrics and only the affected
   category aggregates with ``--migrate-stats`` (production only);
6. optionally delete the old stats and serving rows (only with
   --delete-old --confirm-delete).

Historical ``search_text`` mismatches are counted and reported. Source fields such
as ``meta_json`` may have been enriched after the original search text was built;
the migrated value is therefore rebuilt from the current source fields. Every
copied row is subsequently compared field-by-field with that explicit transform.

``--seed-test-from-production`` copies the old job rows verbatim from
production serving into ``serving_test`` first so the whole workflow can be
rehearsed against the disposable test table.
"""

from __future__ import annotations

import argparse
import json
import sys
from typing import Dict, Iterable, List, Mapping, Sequence, Set

import wt_sdk._time as sdk_time
from wt_sdk.client import WTGatewayClient
from wt_sdk.config import (
    DEFAULT_LANDING_TABLE,
    DEFAULT_SERVING_TABLE,
    TEST_LANDING_TABLE,
    TEST_SERVING_TABLE,
    GatewayConfig,
    TableConfig,
    db_uri_for_table,
    default_config,
)
from wt_sdk.models import ServingRecord
from wt_sdk.trajectory_stats.aggregation import aggregate_category_metrics
from wt_sdk.trajectory_stats.categories import parse_delivery_category
from wt_sdk.trajectory_stats.schemas import (
    CATEGORY_TRAJECTORY_STATS_UPSERT_KEYS,
    CLASSIFICATION_STATUS_INVALID_JOB_ID,
    CLASSIFICATION_STATUS_VALID,
)
from wt_sdk.trajectory_stats.store import TrajectoryStatsStore
from wt_sdk.utils import dataframe_to_serving_records


# Fill this mapping for the real production migration: k is incorrect job_id,
# v is the fixed job_id.
JOB_ID_MAPPING: Dict[str, str] = {}

DEFAULT_BATCH_SIZE = 100

# Mirrors wt_sdk/etl/stages/search_text.py SEARCH_TEXT_SOURCE_FIELDS ordering.
SEARCH_TEXT_SOURCE_FIELDS = (
    "chosen_trace",
    "rejected_trace",
    "agent_model",
    "meta_json",
    "dataset_type",
    "eval",
    "role",
    "dataset",
    "analysis",
)


def escape_sql_string(value: str) -> str:
    return value.replace("'", "''")


def quote_sql_string(value: str) -> str:
    return f"'{escape_sql_string(value)}'"


def exact_job_filter(job_id: str) -> str:
    return f"job_id = {quote_sql_string(job_id)}"


def normalize_profile(profile: str) -> str:
    value = profile.strip().lower()
    if value in {"prod", "production"}:
        return "production"
    if value == "test":
        return "test"
    raise ValueError("profile must be one of: test, prod, production")


def serving_table_for_profile(profile: str) -> str:
    return TEST_SERVING_TABLE if normalize_profile(profile) == "test" else DEFAULT_SERVING_TABLE


def landing_table_for_profile(profile: str) -> str:
    return TEST_LANDING_TABLE if normalize_profile(profile) == "test" else DEFAULT_LANDING_TABLE


def build_config(profile: str) -> GatewayConfig:
    """Build a profile-pinned config that ignores table-name env overrides."""
    canonical_profile = normalize_profile(profile)
    tables = TableConfig(
        profile=canonical_profile,
        db_uri=db_uri_for_table(serving_table_for_profile(canonical_profile)),
        landing_table=landing_table_for_profile(canonical_profile),
        serving_table=serving_table_for_profile(canonical_profile),
    )
    return GatewayConfig(
        s3=default_config.s3,
        tables=tables,
        dldb_model=default_config.dldb_model,
        enable_dldb_timing_logs=default_config.enable_dldb_timing_logs,
        log_dldb_metrics_summary_on_close=default_config.log_dldb_metrics_summary_on_close,
        dldb_metrics_log_path=default_config.dldb_metrics_log_path,
        serving_only=True,
    )


def parse_mapping_json(raw_mapping: str) -> Dict[str, str]:
    try:
        parsed = json.loads(raw_mapping)
    except json.JSONDecodeError as exc:
        raise ValueError(f"mapping JSON is invalid: {exc.msg}") from exc
    if not isinstance(parsed, dict):
        raise ValueError("mapping JSON must be an object of old_job_id -> new_job_id")
    return {str(old): str(new) for old, new in parsed.items()}


def load_mapping(args: argparse.Namespace) -> Dict[str, str]:
    mapping = dict(JOB_ID_MAPPING)
    if args.mapping_file:
        from pathlib import Path

        path = Path(args.mapping_file).expanduser()
        mapping.update(parse_mapping_json(path.read_text(encoding="utf-8")))
    if args.mapping_json:
        mapping.update(parse_mapping_json(args.mapping_json))
    return mapping


def derive_tags(job_id: str) -> List[str] | None:
    """Same best-effort rule as the ETL DeriveJobTagsStage."""
    parts = [part.strip() for part in job_id.split("#")]
    return parts[:4] if len(parts) >= 4 and all(parts[:4]) else None


def build_search_text(record: ServingRecord, tags: Sequence[str] | None) -> str | None:
    """Rebuild search_text exactly like the ETL BuildSearchTextStage."""
    parts: List[str] = []
    for field_name in SEARCH_TEXT_SOURCE_FIELDS:
        value = getattr(record, field_name, None)
        if value is None:
            continue
        if not isinstance(value, str):
            raise RuntimeError(
                f"record {getattr(record, 'id', '?')!r}: field {field_name} is "
                f"{type(value).__name__}, expected str or None"
            )
        if value.strip():
            parts.append(value)
    for tag in tags or []:
        if isinstance(tag, str) and tag.strip():
            parts.append(tag)
    return "\n".join(parts) if parts else None


def validate_new_job_id(job_id: str) -> None:
    parts = job_id.split("#")
    if len(parts) < 5 or any(not part.strip() for part in parts[:5]):
        raise ValueError(
            "new job_id must include at least 5 non-empty parts: "
            "dataset#harness#model#task_type#date; "
            f"got {job_id!r}"
        )
    if derive_tags(job_id) is None:
        raise ValueError(f"new job_id {job_id!r} cannot derive tags")


def validate_mapping(mapping: Mapping[str, str]) -> None:
    if not mapping:
        raise ValueError(
            "JOB_ID_MAPPING is empty. Fill it in the script or pass "
            "--mapping-json/--mapping-file."
        )
    for old_job_id, new_job_id in mapping.items():
        if not old_job_id or not old_job_id.strip():
            raise ValueError("old job_id values must be non-empty strings")
        if not new_job_id or not new_job_id.strip():
            raise ValueError(f"new job_id for {old_job_id!r} must be non-empty")
        if old_job_id == new_job_id:
            raise ValueError(f"old and new job_id are identical: {old_job_id!r}")
        validate_new_job_id(new_job_id)


def fetch_ids_for_job(
    client: WTGatewayClient,
    job_id: str,
) -> List[str]:
    try:
        rows = client.query_data(
            filter_query=exact_job_filter(job_id),
            columns=["id"],
            partition=job_id,
            table=client.config.tables.serving_table,
            checkout_latest=True,
            exclude_none=False,
            deserialize_json=False,
        )
    except ValueError as exc:
        # The job may hash to a bucket that has no physical table yet.
        if "partition" in str(exc) and "does not exist" in str(exc):
            return []
        raise
    ids: List[str] = []
    for row in rows:
        record_id = row.get("id") if isinstance(row, dict) else getattr(row, "id", None)
        if not isinstance(record_id, str) or not record_id:
            raise RuntimeError(f"row under job_id {job_id!r} has invalid id: {record_id!r}")
        ids.append(record_id)
    return ids


def assert_unique_ids(ids: Sequence[str], *, label: str) -> None:
    unique_ids = set(ids)
    if len(unique_ids) == len(ids):
        return
    seen: Set[str] = set()
    duplicates = []
    for record_id in ids:
        if record_id in seen:
            duplicates.append(record_id)
        seen.add(record_id)
    sample = ", ".join(sorted(set(duplicates))[:10])
    raise RuntimeError(f"{label} contains duplicate ids; sample: {sample}")


def iter_source_batches(
    client: WTGatewayClient,
    table_name: str,
    job_id: str,
    batch_size: int,
):
    yield from client.export_data_batches(
        table=table_name,
        filter_query=exact_job_filter(job_id),
        batch_size=batch_size,
        deserialize_json=False,
    )


def verify_and_migrate_batch(
    records: Iterable[ServingRecord],
    *,
    old_job_id: str,
    new_job_id: str,
    new_tags: List[str] | None,
    already_present_ids: Set[str],
    verify_only: bool,
) -> tuple[List[ServingRecord], int, int]:
    """Build migrated records and count historical search_text mismatches.

    Returns (migrated_records, skipped_already_present, processed,
    search_text_mismatches).
    """
    migrated: List[ServingRecord] = []
    skipped = 0
    processed = 0
    search_text_mismatches = 0
    for record in records:
        if record.job_id != old_job_id:
            raise RuntimeError(
                f"export returned row {record.id!r} with unexpected job_id "
                f"{record.job_id!r}; expected {old_job_id!r}"
            )
        rebuilt_old = build_search_text(record, getattr(record, "tags", None))
        if rebuilt_old != getattr(record, "search_text", None):
            search_text_mismatches += 1
        processed += 1
        if verify_only:
            continue
        if record.id in already_present_ids:
            skipped += 1
            continue
        new_search_text = build_search_text(record, new_tags)
        migrated.append(
            record.model_copy(
                update={
                    "job_id": new_job_id,
                    "sub_job_id": new_job_id,
                    "job_name": new_job_id,
                    "tags": list(new_tags) if new_tags is not None else None,
                    "search_text": new_search_text,
                }
            )
        )
    return migrated, skipped, processed, search_text_mismatches


def scan_job(
    client: WTGatewayClient,
    table_name: str,
    old_job_id: str,
    new_job_id: str,
    new_tags: List[str] | None,
    batch_size: int,
    already_present_ids: Set[str],
    execute: bool,
) -> Dict[str, int]:
    copied = 0
    verified = 0
    search_text_mismatches = 0
    for batch_index, frame in enumerate(
        iter_source_batches(client, table_name, old_job_id, batch_size),
        start=1,
    ):
        source_records = dataframe_to_serving_records(frame)
        migrated_records, skipped, processed, mismatches = verify_and_migrate_batch(
            source_records,
            old_job_id=old_job_id,
            new_job_id=new_job_id,
            new_tags=new_tags,
            already_present_ids=already_present_ids,
            verify_only=not execute,
        )
        verified += processed
        search_text_mismatches += mismatches
        if execute and migrated_records:
            client.upsert_serving_batch(migrated_records)
            copied += len(migrated_records)
            already_present_ids.update(record.id for record in migrated_records)
        print(
            f"  Batch {batch_index}: read={len(source_records)}, "
            f"verified={processed}, copied={len(migrated_records) if execute else 0}, "
            f"historical_search_text_mismatches={mismatches}"
            f"{f', skipped(already present)={skipped}' if skipped else ''}"
        )
    return {
        "verified": verified,
        "copied": copied,
        "search_text_mismatches": search_text_mismatches,
    }


def verify_migrated_rows(
    client: WTGatewayClient,
    table_name: str,
    old_job_id: str,
    new_job_id: str,
    new_tags: List[str] | None,
    batch_size: int,
) -> int:
    """Compare copied fields without holding all payload rows in memory.

    ``upsert_serving_batch`` refreshes serving_updated_at, so that one field is
    validated as a positive integer instead of compared with the old timestamp.
    """
    source_batches = iter_source_batches(client, table_name, old_job_id, batch_size)
    target_batches = iter_source_batches(client, table_name, new_job_id, batch_size)
    verified = 0
    while True:
        source_frame = next(source_batches, None)
        target_frame = next(target_batches, None)
        if source_frame is None or target_frame is None:
            if source_frame is not None or target_frame is not None:
                raise RuntimeError("source and target exports returned different page counts")
            break
        source_records = dataframe_to_serving_records(source_frame)
        expected, skipped, _, _ = verify_and_migrate_batch(
            source_records,
            old_job_id=old_job_id,
            new_job_id=new_job_id,
            new_tags=new_tags,
            already_present_ids=set(),
            verify_only=False,
        )
        if skipped:
            raise RuntimeError("full verification unexpectedly skipped source rows")
        actual = dataframe_to_serving_records(target_frame)
        expected.sort(key=lambda record: record.id)
        actual.sort(key=lambda record: record.id)
        expected_ids = [record.id for record in expected]
        actual_ids = [record.id for record in actual]
        if actual_ids != expected_ids:
            raise RuntimeError(
                f"copied payload page ids do not match: expected {expected_ids[:3]}, "
                f"got {actual_ids[:3]}"
            )
        for expected_record, actual_record in zip(expected, actual):
            expected_values = expected_record.model_dump()
            actual_values = actual_record.model_dump()
            timestamp = actual_values.get("serving_updated_at")
            if (
                isinstance(timestamp, bool)
                or not isinstance(timestamp, int)
                or timestamp <= 0
            ):
                raise RuntimeError(
                    f"copied row {expected_record.id!r} has invalid serving_updated_at"
                )
            fields = [
                field
                for field in expected_values
                if field != "serving_updated_at"
                and expected_values[field] != actual_values.get(field)
            ]
            if fields:
                raise RuntimeError(
                    f"copied row {expected_record.id!r} has field mismatches: {fields}"
                )
        verified += len(expected)
    print(f"Full field-by-field verification passed for {verified} copied serving rows.")
    return verified


def _session_rows_by_id(
    rows: Iterable[Mapping[str, object]],
    *,
    job_id: str,
) -> Dict[str, dict[str, object]]:
    result: Dict[str, dict[str, object]] = {}
    for raw_row in rows:
        row = dict(raw_row)
        if row.get("job_id") != job_id:
            raise RuntimeError(f"session query for {job_id!r} returned another job")
        session_id = row.get("session_id")
        if not isinstance(session_id, str) or not session_id:
            raise RuntimeError(f"session row under {job_id!r} has an invalid session_id")
        if session_id in result:
            raise RuntimeError(f"duplicate session metric row: {(job_id, session_id)!r}")
        result[session_id] = row
    return result


def _category_row_key(row: Mapping[str, object]) -> tuple[object, ...]:
    return tuple(row.get(column) for column in CATEGORY_TRAJECTORY_STATS_UPSERT_KEYS)


def _category_rows_by_key(
    rows: Iterable[Mapping[str, object]],
) -> Dict[tuple[object, ...], dict[str, object]]:
    result = {}
    for raw_row in rows:
        row = dict(raw_row)
        key = _category_row_key(row)
        if key in result:
            raise RuntimeError(f"duplicate category statistics row: {key!r}")
        result[key] = row
    return result


def _transform_session_row(
    row: Mapping[str, object],
    *,
    old_job_id: str,
    new_job_id: str,
) -> dict[str, object]:
    old_category = parse_delivery_category(old_job_id)
    expected_old_fields = (
        old_category.as_dict()
        if old_category is not None
        else {"dataset": None, "harness": None, "model": None, "task_type": None, "level": ""}
    )
    expected_old_status = (
        CLASSIFICATION_STATUS_VALID
        if old_category is not None
        else CLASSIFICATION_STATUS_INVALID_JOB_ID
    )
    old_fields = {
        column: row.get(column)
        for column in ("classification_status", *CATEGORY_TRAJECTORY_STATS_UPSERT_KEYS)
    }
    if old_fields != {"classification_status": expected_old_status, **expected_old_fields}:
        raise RuntimeError(
            f"source session {row.get('session_id')!r} has inconsistent category fields"
        )
    new_category = parse_delivery_category(new_job_id)
    if new_category is None:
        raise ValueError(f"new job_id {new_job_id!r} has no valid delivery category")
    return {
        **dict(row),
        "job_id": new_job_id,
        "classification_status": CLASSIFICATION_STATUS_VALID,
        **new_category.as_dict(),
    }


def migrate_trajectory_stats(
    store: TrajectoryStatsStore,
    *,
    old_job_id: str,
    new_job_id: str,
    execute: bool,
    delete_old: bool,
    updated_at_ms: int | None = None,
) -> Dict[str, int]:
    """Copy exact session metrics, then update only old/new category aggregates."""
    old_rows = store.list_session_rows_for_job(old_job_id)
    new_rows_before = store.list_session_rows_for_job(new_job_id)
    all_session_rows = store.list_session_rows()
    category_rows_before = store.list_category_rows()
    old_by_id = _session_rows_by_id(old_rows, job_id=old_job_id)
    new_before_by_id = _session_rows_by_id(new_rows_before, job_id=new_job_id)
    foreign_new = sorted(set(new_before_by_id).difference(old_by_id))
    if foreign_new:
        raise RuntimeError(
            f"new job_id {new_job_id!r} already has foreign session metrics; "
            f"sample: {foreign_new[:10]}"
        )
    expected_new_by_id = {
        session_id: _transform_session_row(
            row,
            old_job_id=old_job_id,
            new_job_id=new_job_id,
        )
        for session_id, row in sorted(old_by_id.items())
    }
    already_present = set(new_before_by_id).intersection(expected_new_by_id)
    print(
        f"Trajectory stats: old sessions={len(old_by_id)}, "
        f"already present under new job={len(already_present)}"
    )
    if not execute:
        print("Trajectory stats dry run only; no session or category rows changed.")
        return {
            "old_count": len(old_by_id),
            "already_present": len(already_present),
            "upserted": 0,
            "deleted_old": 0,
            "categories_upserted": 0,
            "categories_deleted": 0,
        }

    expected_new_rows = list(expected_new_by_id.values())
    if expected_new_rows:
        store.upsert_session_rows(expected_new_rows)
    actual_new_by_id = _session_rows_by_id(
        store.list_session_rows_for_job(new_job_id),
        job_id=new_job_id,
    )
    if set(actual_new_by_id) != set(expected_new_by_id):
        raise RuntimeError("new job's session metric keys do not match the old job")
    for session_id, expected in expected_new_by_id.items():
        if actual_new_by_id[session_id] != expected:
            raise RuntimeError(
                f"copied session metrics do not match for session {session_id!r}"
            )
    print(f"Verified {len(actual_new_by_id)} copied session metric rows.")

    deleted_old = 0
    if delete_old and old_by_id:
        store.delete_session_rows_for_job(old_job_id)
        if store.list_session_rows_for_job(old_job_id):
            raise RuntimeError(f"old session metric rows remain for {old_job_id!r}")
        deleted_old = len(old_by_id)
        print(f"Deleted and verified {deleted_old} old session metric rows.")

    final_sessions = {}
    for raw_row in all_session_rows:
        row = dict(raw_row)
        job_id = row.get("job_id")
        session_id = row.get("session_id")
        if job_id == new_job_id and session_id in expected_new_by_id:
            continue
        if delete_old and job_id == old_job_id:
            continue
        final_sessions[(job_id, session_id)] = row
    final_sessions.update(
        {(new_job_id, session_id): row for session_id, row in expected_new_by_id.items()}
    )

    timestamp = sdk_time.now_ms() if updated_at_ms is None else updated_at_ms
    affected_categories = {
        category.key
        for category in (
            parse_delivery_category(old_job_id),
            parse_delivery_category(new_job_id),
        )
        if category is not None
    }
    aggregates = aggregate_category_metrics(
        final_sessions.values(),
        updated_at_ms=timestamp,
    )
    desired_category_rows = [
        row for row in aggregates if _category_row_key(row) in affected_categories
    ]
    desired_category_keys = {_category_row_key(row) for row in desired_category_rows}
    stale_category_keys = affected_categories - desired_category_keys
    if desired_category_rows:
        store.upsert_category_rows(desired_category_rows)
    if stale_category_keys:
        store.delete_category_rows(stale_category_keys)

    before_by_key = _category_rows_by_key(category_rows_before)
    after_by_key = _category_rows_by_key(store.list_category_rows())
    for key in affected_categories:
        if key in desired_category_keys:
            expected = next(row for row in desired_category_rows if _category_row_key(row) == key)
            if after_by_key.get(key) != expected:
                raise RuntimeError(f"category aggregate verification failed for {key!r}")
        elif key in after_by_key:
            raise RuntimeError(f"stale category aggregate remains for {key!r}")
    for key, before in before_by_key.items():
        if key not in affected_categories and after_by_key.get(key) != before:
            raise RuntimeError(f"unrelated category aggregate changed: {key!r}")
    unexpected_keys = set(after_by_key).difference(before_by_key, affected_categories)
    if unexpected_keys:
        raise RuntimeError(f"unexpected category aggregates appeared: {sorted(unexpected_keys)[:3]}")
    print(
        f"Verified affected category aggregates: upserted={len(desired_category_rows)}, "
        f"deleted={len(stale_category_keys)}"
    )
    return {
        "old_count": len(old_by_id),
        "already_present": len(already_present),
        "upserted": len(expected_new_rows),
        "deleted_old": deleted_old,
        "categories_upserted": len(desired_category_rows),
        "categories_deleted": len(stale_category_keys),
    }

def run_one_mapping(
    client: WTGatewayClient,
    *,
    old_job_id: str,
    new_job_id: str,
    batch_size: int,
    execute: bool,
    delete_old: bool,
    stats_store: TrajectoryStatsStore | None = None,
    updated_at_ms: int | None = None,
) -> Dict[str, object]:
    table_name = client.config.tables.serving_table
    print("=" * 80)
    print(f"Serving table: {table_name}")
    print(f"Old job_id: {old_job_id}")
    print(f"New job_id: {new_job_id}")

    old_ids = fetch_ids_for_job(client, old_job_id)
    assert_unique_ids(old_ids, label=f"old job_id {old_job_id!r}")
    old_id_set = set(old_ids)

    new_ids_before = fetch_ids_for_job(client, new_job_id)
    assert_unique_ids(new_ids_before, label=f"new job_id {new_job_id!r} before migration")
    foreign_ids = set(new_ids_before).difference(old_id_set)
    if foreign_ids:
        raise RuntimeError(
            f"new job_id {new_job_id!r} already contains ids that do not belong "
            f"to the old job; sample: {sorted(foreign_ids)[:10]}"
        )
    already_present_ids = set(new_ids_before).intersection(old_id_set)

    new_tags = derive_tags(new_job_id)
    print(f"Rows under old job_id: {len(old_ids)}")
    print(f"Rows already present under new job_id with same ids: {len(already_present_ids)}")
    print(f"New tags: {new_tags}")

    print(f"Phase 1 ({'EXECUTE copy' if execute else 'DRY RUN verify'}):")
    counts = scan_job(
        client,
        table_name,
        old_job_id,
        new_job_id,
        new_tags,
        batch_size,
        already_present_ids,
        execute,
    )
    if counts["verified"] != len(old_ids):
        raise RuntimeError(
            f"scan verified {counts['verified']} rows but the old job_id has "
            f"{len(old_ids)} rows; aborting before any conclusion"
        )
    stats_summary = None
    if not execute:
        if stats_store is not None:
            stats_summary = migrate_trajectory_stats(
                stats_store,
                old_job_id=old_job_id,
                new_job_id=new_job_id,
                execute=False,
                delete_old=False,
                updated_at_ms=updated_at_ms,
            )
        print(
            "Dry run only: all source rows were readable; "
            f"historical search_text mismatches={counts['search_text_mismatches']}; "
            "no rows were copied or deleted."
        )
        return {
            "old_job_id": old_job_id,
            "new_job_id": new_job_id,
            "old_count": len(old_ids),
            "already_present": len(already_present_ids),
            "copied": 0,
            "search_text_mismatches": counts["search_text_mismatches"],
            "deleted_old": 0,
            "trajectory_stats": stats_summary,
        }

    new_ids_after = fetch_ids_for_job(client, new_job_id)
    assert_unique_ids(new_ids_after, label=f"new job_id {new_job_id!r} after migration")
    missing_after_copy = sorted(old_id_set.difference(new_ids_after))
    if missing_after_copy:
        raise RuntimeError(
            "new job_id does not contain every old id after copy; "
            f"missing sample: {missing_after_copy[:10]}"
        )
    print(
        f"Copy verification passed: all {len(old_ids)} old ids exist under the "
        f"new job_id (copied this run: {counts['copied']})."
    )
    full_verified = verify_migrated_rows(
        client,
        table_name,
        old_job_id,
        new_job_id,
        new_tags,
        batch_size,
    )
    if full_verified != len(old_ids):
        raise RuntimeError("full serving verification count does not match the source")

    if stats_store is not None:
        stats_summary = migrate_trajectory_stats(
            stats_store,
            old_job_id=old_job_id,
            new_job_id=new_job_id,
            execute=True,
            delete_old=delete_old,
            updated_at_ms=updated_at_ms,
        )

    deleted_old = 0
    if delete_old:
        remaining = fetch_ids_for_job(client, old_job_id)
        if remaining:
            print(f"Deleting {len(remaining)} old rows under {old_job_id!r}...")
            client.delete_serving(exact_job_filter(old_job_id))
            deleted_old = len(remaining)
            leftovers = fetch_ids_for_job(client, old_job_id)
            if leftovers:
                raise RuntimeError(
                    f"old job_id still has {len(leftovers)} rows after deletion"
                )
            print("Old rows deleted and re-verified as absent.")
        else:
            print("Old rows already absent; nothing to delete.")
    else:
        print("Old rows were NOT deleted (pass --delete-old --confirm-delete).")

    return {
        "old_job_id": old_job_id,
        "new_job_id": new_job_id,
        "old_count": len(old_ids),
        "already_present": len(already_present_ids),
        "copied": counts["copied"],
        "search_text_mismatches": counts["search_text_mismatches"],
        "deleted_old": deleted_old,
        "trajectory_stats": stats_summary,
    }


def seed_test_from_production(
    mapping: Mapping[str, str],
    batch_size: int,
    execute: bool,
) -> None:
    """Copy the old job rows verbatim from production serving into serving_test."""
    prod_client = WTGatewayClient(build_config("production"))
    test_client = WTGatewayClient(build_config("test"))
    prod_table = prod_client.config.tables.serving_table
    test_table = test_client.config.tables.serving_table
    print(f"Seeding {test_table} from {prod_table}")
    print(f"Old job_ids: {sorted(mapping)}")
    try:
        for old_job_id in mapping:
            expected = fetch_ids_for_job(prod_client, old_job_id)
            print(f"  {old_job_id}: {len(expected)} rows in production")
            if not execute:
                continue
            copied = 0
            for frame in iter_source_batches(prod_client, prod_table, old_job_id, batch_size):
                records = dataframe_to_serving_records(frame)
                test_client.upsert_serving_batch(records)
                copied += len(records)
            seeded = fetch_ids_for_job(test_client, old_job_id)
            if set(seeded) != set(expected):
                raise RuntimeError(
                    f"seed verification failed for {old_job_id!r}: "
                    f"expected {len(expected)} ids, found {len(seeded)}"
                )
            print(f"  seeded and verified {copied} rows into {test_table}")
        if not execute:
            print("Dry run only; no rows were seeded.")
    finally:
        prod_client.close()
        test_client.close()


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(
        description=(
            "Safely fix wrong serving job identity via copy-verify-delete: rewrite "
            "job_id/sub_job_id/job_name, recompute tags, and rebuild search_text."
        )
    )
    parser.add_argument(
        "--profile",
        default="test",
        choices=["test", "prod", "production"],
        help="Serving table profile. Defaults to test.",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=DEFAULT_BATCH_SIZE,
        help=f"Rows per copy batch. Defaults to {DEFAULT_BATCH_SIZE}.",
    )
    parser.add_argument(
        "--mapping-json",
        default=None,
        help='JSON object of old_job_id to new_job_id, e.g. \'{"old":"new"}\'.',
    )
    parser.add_argument(
        "--mapping-file",
        default=None,
        help="Path to a JSON object of old_job_id to new_job_id.",
    )
    parser.add_argument(
        "--execute",
        action="store_true",
        help="Actually copy rows. Without this flag the script is dry-run only.",
    )
    parser.add_argument(
        "--delete-old",
        action="store_true",
        help="After a verified copy, also delete the rows under the old job_id.",
    )
    parser.add_argument(
        "--confirm-delete",
        action="store_true",
        help="Required together with --delete-old to actually delete.",
    )
    parser.add_argument(
        "--migrate-stats",
        action="store_true",
        help=(
            "Also copy the job's production session metrics and recompute only "
            "its old/new category aggregates. Not allowed with the test profile."
        ),
    )
    parser.add_argument(
        "--seed-test-from-production",
        action="store_true",
        help=(
            "Rehearsal helper: copy the old job rows verbatim from production "
            "serving into serving_test, then exit."
        ),
    )
    args = parser.parse_args(argv)
    if args.batch_size <= 0:
        parser.error("--batch-size must be a positive integer")
    if args.delete_old and not args.confirm_delete:
        parser.error("--delete-old also requires --confirm-delete")
    if args.delete_old and not args.execute:
        parser.error("--delete-old also requires --execute")
    if args.migrate_stats and normalize_profile(args.profile) != "production":
        parser.error("--migrate-stats is restricted to --profile production")
    if args.migrate_stats and args.seed_test_from_production:
        parser.error("--migrate-stats cannot be combined with --seed-test-from-production")

    try:
        mapping = load_mapping(args)
        validate_mapping(mapping)
    except Exception as exc:
        print(f"Invalid mapping: {exc}", file=sys.stderr)
        return 2

    if args.seed_test_from_production:
        seed_test_from_production(mapping, args.batch_size, args.execute)
        return 0

    print(f"Profile: {normalize_profile(args.profile)}")
    print(f"Mode: {'EXECUTE' if args.execute else 'DRY RUN'}"
          + (" + DELETE OLD" if args.delete_old else ""))

    client = WTGatewayClient(build_config(args.profile))
    stats_store = None
    summaries = []
    try:
        if args.migrate_stats:
            stats_store = TrajectoryStatsStore(
                client.config.tables.serving_db_uri,
                s3=client.config.s3,
            )
            stats_store.verify_ready()
        for old_job_id, new_job_id in mapping.items():
            summaries.append(
                run_one_mapping(
                    client,
                    old_job_id=old_job_id,
                    new_job_id=new_job_id,
                    batch_size=args.batch_size,
                    execute=args.execute,
                    delete_old=args.delete_old,
                    stats_store=stats_store,
                )
            )
    finally:
        try:
            if stats_store is not None:
                stats_store.close()
        finally:
            client.close()

    print("=" * 80)
    print("Summary:")
    print(json.dumps(summaries, ensure_ascii=False, indent=2, sort_keys=True))
    print(
        "Index maintenance for the affected buckets (run separately):\n"
        "  python scripts/ops/maintain_table_indexes.py \\\n"
        f"    --table {serving_table_for_profile(args.profile)} --partition '<new job_id>'"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
