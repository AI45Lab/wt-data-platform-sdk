import json
import re
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest
from dldb.utils import stable_hash

from scripts.ops import migrate_legacy_serving as script
from wt_sdk.core import SERVING_SCHEMA
from wt_sdk.models import ServingRecord


JOB_A = "dataset-a#harness-a#model-a"
JOB_B = "dataset-b#harness-b#model-b"


def legacy_row(row_id="row-1", job_id=JOB_A, session_id="session-1", **updates):
    row = {
        "id": row_id,
        "job_id": job_id,
        "session_id": session_id,
        "dataset_type": "rlhf",
        "dt": "2024-01-02",
        "created_at": 123,
        "source_updated_at": 456,
        "serving_updated_at": 789,
        "messages": '[{"role":"user"}]',
        "response": '{"content":"old"}',
        "meta_json": '{"dataset":"legacy-dataset","keep":{"value":1}}',
        "search_text": "stored legacy search text",
        "tags": ["legacy", "tags"],
        "blob_manifest": ["s3://legacy/blob"],
        "sub_job_id": "legacy-sub-job",
        "gateway_metrics": "must-be-cleared",
        "eval": "must-be-cleared",
        "role": "must-be-cleared",
        "training_results": "must-be-cleared",
        "analysis": "must-be-cleared",
        "weight_version": 10,
        "group_id": "must-be-cleared",
        "tokens_info": "must-be-cleared",
    }
    row.update(updates)
    return row


def _unquote_sql(value):
    return value.replace("''", "'")


def _quoted_values(clause):
    return {
        _unquote_sql(value)
        for value in re.findall(r"'((?:''|[^'])*)'", clause)
    }


class FakeLegacySession:
    def __init__(
        self,
        rows,
        *,
        schema_names=None,
        sort_id_rows=True,
        drop_payload_ids=(),
    ):
        self.rows = list(rows)
        self.schema_names = list(schema_names or SERVING_SCHEMA.names)
        self.sort_id_rows = sort_id_rows
        self.drop_payload_ids = set(drop_payload_ids)
        self.calls = []
        self.shutdown_calls = 0

    def get_schema(self, table_name):
        assert table_name == script.LEGACY_SERVING_TABLE
        return SimpleNamespace(names=self.schema_names)

    def filter(
        self,
        table_name,
        *,
        query,
        columns,
        limit,
        partitions=None,
        order_by=None,
        ascending=True,
        checkout_latest=True,
    ):
        assert table_name == script.LEGACY_SERVING_TABLE
        self.calls.append(
            {
                "query": query,
                "columns": list(columns),
                "limit": limit,
                "partitions": partitions,
                "order_by": order_by,
                "ascending": ascending,
                "checkout_latest": checkout_latest,
            }
        )
        if query == "id IS NULL OR id IS NOT NULL":
            selected = list(self.rows)
        else:
            selected = [row for row in self.rows if row.get("id") is not None]
        job_match = re.search(r"\bjob_id = '((?:''|[^'])*)'", query)
        if job_match:
            expected_job = _unquote_sql(job_match.group(1))
            assert partitions == [
                stable_hash(expected_job) % script.LEGACY_SERVING_PARTITIONS
            ]
            selected = [row for row in selected if row.get("job_id") == expected_job]
        session_match = re.search(r"\bsession_id IN \((.*?)\)", query)
        if session_match:
            expected_sessions = _quoted_values(session_match.group(1))
            selected = [
                row for row in selected if row.get("session_id") in expected_sessions
            ]
        cursor_match = re.search(r"\bid > '((?:''|[^'])*)'", query)
        if cursor_match:
            cursor = _unquote_sql(cursor_match.group(1))
            selected = [row for row in selected if row["id"] > cursor]
        id_page_match = re.search(r"\bid IN \((.*?)\)", query)
        if id_page_match:
            expected_ids = _quoted_values(id_page_match.group(1))
            selected = [row for row in selected if row.get("id") in expected_ids]
            selected = [
                row for row in selected if row.get("id") not in self.drop_payload_ids
            ]
            # Deliberately return payload rows out of order; the helper aligns
            # them in Python rather than requesting a JSON payload sort.
            selected.reverse()
        if order_by == "id" and self.sort_id_rows:
            selected.sort(key=lambda row: row["id"])
        assert ascending is True
        if limit is not None:
            selected = selected[:limit]
        return pd.DataFrame(
            [{column: row.get(column) for column in columns} for row in selected]
        )

    def shutdown(self):
        self.shutdown_calls += 1


class FakeTargetClient:
    def __init__(self, config=None, *, rows=None, query_rows=None, fail_upsert=False):
        self.config = config or SimpleNamespace(
            tables=SimpleNamespace(serving_table="serving_test")
        )
        self.rows = rows if rows is not None else {}
        self.query_rows = query_rows
        self.fail_upsert = fail_upsert
        self.batches = []
        self.query_calls = []
        self.close_calls = 0

    def upsert_serving_batch(self, records):
        materialized = list(records)
        self.batches.append(materialized)
        if self.fail_upsert:
            raise RuntimeError("injected upsert failure")
        for record in materialized:
            self.rows[(record.job_id, record.id)] = record

    def query_data(self, **kwargs):
        self.query_calls.append(kwargs)
        if self.query_rows is not None:
            return list(self.query_rows)
        assert kwargs["columns"] == ["id"]
        assert kwargs["exclude_none"] is False
        assert kwargs["deserialize_json"] is False
        assert kwargs["checkout_latest"] is True
        job_match = re.search(
            r"\bjob_id = '((?:''|[^'])*)'", kwargs["filter_query"]
        )
        assert job_match is not None
        job_id = _unquote_sql(job_match.group(1))
        assert kwargs["partition"] == job_id
        assert kwargs["table"] == self.config.tables.serving_table
        return [
            {"id": row_id}
            for row_job_id, row_id in self.rows
            if row_job_id == job_id
        ]

    def close(self):
        self.close_calls += 1


def install_legacy(monkeypatch, legacy):
    connect_calls = []

    def connect(db_uri, **kwargs):
        connect_calls.append((db_uri, kwargs))
        return legacy

    monkeypatch.setattr(script.dldb, "connect", connect)
    monkeypatch.setattr(
        script, "storage_options_for", lambda db_uri: {"allow_http": "true"}
    )
    return connect_calls


def test_discovery_reads_only_metadata_and_deduplicates_in_sorted_job_order():
    rows = [
        legacy_row("same", JOB_B, "s2"),
        legacy_row("a2", JOB_A, "s2"),
        legacy_row("a3", JOB_A, "s1"),
        legacy_row("a1", JOB_A, "s2"),
        legacy_row("a4", JOB_A, "s1"),
        legacy_row("same", JOB_A, "s3"),
    ]
    legacy = FakeLegacySession(rows)

    assert script.discover_legacy_jobs(legacy) == {
        JOB_A: ["s1", "s2", "s3"],
        JOB_B: ["s2"],
    }
    assert len(legacy.calls) == 1
    assert legacy.calls[0]["columns"] == ["id", "job_id", "session_id"]
    assert legacy.calls[0]["query"] == "id IS NULL OR id IS NOT NULL"


@pytest.mark.parametrize(
    ("updates", "match"),
    [
        ({"id": ""}, "id must be a non-empty string"),
        ({"id": None}, "id must be a non-empty string"),
        ({"job_id": ""}, "job_id must be a non-empty string"),
        ({"session_id": ""}, "session_id must be a non-empty string"),
        ({"job_id": "missing-harness"}, "at least two non-empty"),
        ({"job_id": "dataset##model"}, "at least two non-empty"),
    ],
)
def test_discovery_rejects_invalid_metadata(updates, match):
    with pytest.raises(ValueError, match=match):
        script.discover_legacy_jobs(FakeLegacySession([legacy_row(**updates)]))


def test_discovery_rejects_duplicate_id_only_within_the_same_job():
    rows = [
        legacy_row("duplicate", JOB_A, "s1"),
        legacy_row("duplicate", JOB_A, "s2"),
    ]
    with pytest.raises(ValueError, match="duplicate legacy serving id"):
        script.discover_legacy_jobs(FakeLegacySession(rows))


def test_source_projection_intersects_schema_and_excludes_overwritten_fields():
    legacy_names = [
        "id",
        "job_id",
        "session_id",
        "meta_json",
        "messages",
        "dataset",
        "harness",
        "job_name",
        *script.NEW_BUSINESS_FIELDS,
        "legacy_only",
    ]
    legacy = FakeLegacySession([], schema_names=legacy_names)

    columns = script.legacy_source_columns(legacy)

    assert columns == [
        name
        for name in SERVING_SCHEMA.names
        if name in {"id", "job_id", "session_id", "meta_json", "messages"}
    ]
    assert not set(columns).intersection(script.OVERWRITTEN_FIELDS)
    assert "legacy_only" not in columns


def test_two_phase_pages_prune_hash_escape_sql_and_align_payloads():
    job_id = "dataset#ha'rness"
    session_id = "s'1"
    rows = [
        legacy_row("c", job_id, session_id),
        legacy_row("a", job_id, session_id),
        legacy_row("b'2", job_id, session_id),
    ]
    legacy = FakeLegacySession(rows)

    pages = list(
        script._iter_legacy_serving_pages(
            legacy,
            job_id=job_id,
            session_ids=[session_id],
            columns=["id", "job_id", "session_id", "meta_json"],
            scan_batch_size=2,
        )
    )

    assert [[row["id"] for row in page] for page in pages] == [
        ["a", "b'2"],
        ["c"],
    ]
    assert len(legacy.calls) == 4
    assert [call["columns"] for call in legacy.calls] == [
        ["id"],
        ["id", "job_id", "session_id", "meta_json"],
        ["id"],
        ["id", "job_id", "session_id", "meta_json"],
    ]
    assert [call["order_by"] for call in legacy.calls] == ["id", None, "id", None]
    assert [call["checkout_latest"] for call in legacy.calls] == [
        True,
        False,
        False,
        False,
    ]
    assert "job_id = 'dataset#ha''rness'" in legacy.calls[0]["query"]
    assert "session_id IN ('s''1')" in legacy.calls[0]["query"]
    assert "id IN ('a', 'b''2')" in legacy.calls[1]["query"]
    assert "id > 'b''2'" in legacy.calls[2]["query"]
    expected_partition = stable_hash(job_id) % script.LEGACY_SERVING_PARTITIONS
    assert all(call["partitions"] == [expected_partition] for call in legacy.calls)


def test_pagination_rejects_non_increasing_ids():
    legacy = FakeLegacySession(
        [legacy_row("same"), legacy_row("same")], sort_id_rows=False
    )
    with pytest.raises(ValueError, match="not strictly increasing"):
        list(
            script._iter_legacy_serving_pages(
                legacy,
                job_id=JOB_A,
                session_ids=["session-1"],
                columns=["id"],
                scan_batch_size=2,
            )
        )


def test_pagination_rejects_payload_page_mismatch():
    legacy = FakeLegacySession(
        [legacy_row("a"), legacy_row("b")], drop_payload_ids={"a"}
    )
    with pytest.raises(ValueError, match="payload page does not match"):
        list(
            script._iter_legacy_serving_pages(
                legacy,
                job_id=JOB_A,
                session_ids=["session-1"],
                columns=["id", "meta_json"],
                scan_batch_size=2,
            )
        )


def test_transform_preserves_legacy_fields_and_populates_migration_fields():
    dataset = {"name": "object-dataset", "version": 2}
    row = legacy_row(
        meta_json=json.dumps(
            {"dataset": dataset, "is_from_legacy_db": False, "keep": [1, 2]}
        )
    )

    record = script.transform_legacy_row(row)

    assert isinstance(record, ServingRecord)
    assert record.job_name == JOB_A
    assert record.harness == "harness-a"
    assert json.loads(record.dataset) == dataset
    meta = json.loads(record.meta_json)
    assert meta == {
        "dataset": dataset,
        "is_from_legacy_db": True,
        "keep": [1, 2],
    }
    for field in (
        "id",
        "session_id",
        "created_at",
        "source_updated_at",
        "serving_updated_at",
        "dt",
        "messages",
        "response",
        "search_text",
        "tags",
        "blob_manifest",
        "sub_job_id",
    ):
        assert getattr(record, field) == row[field]
    for field in script.NEW_BUSINESS_FIELDS:
        assert getattr(record, field) is None


def test_transform_normalizes_numpy_list_columns_for_sdk_writes():
    record = script.transform_legacy_row(
        legacy_row(
            tags=np.array(["legacy", "tags"]),
            blob_manifest=np.array([]),
        )
    )

    assert record.tags == ["legacy", "tags"]
    assert record.blob_manifest == []


@pytest.mark.parametrize(
    "dataset",
    ["plain-string", {"nested": [1, 2]}, ["list", 3], None],
)
def test_transform_serializes_dataset_exactly_once(dataset):
    record = script.transform_legacy_row(
        legacy_row(meta_json=json.dumps({"dataset": dataset, "retained": True}))
    )

    assert record.dataset == (
        json.dumps(dataset, ensure_ascii=False) if dataset is not None else None
    )
    assert json.loads(record.meta_json)["dataset"] == dataset
    assert json.loads(record.meta_json)["retained"] is True


def test_transform_handles_missing_and_null_meta_without_model_default_rewrite():
    for raw_meta in (None, "null"):
        record = script.transform_legacy_row(
            legacy_row(
                meta_json=raw_meta,
                dt=None,
                source_updated_at=None,
                blob_manifest=None,
                sub_job_id="",
            )
        )
        assert json.loads(record.meta_json) == {"is_from_legacy_db": True}
        assert record.dataset is None
        assert record.dt is None
        assert record.source_updated_at is None
        assert record.blob_manifest is None
        assert record.sub_job_id == JOB_A


@pytest.mark.parametrize("raw_meta", ["", "{bad-json", "[]", '"scalar"', "1"])
def test_transform_rejects_invalid_meta_with_row_context(raw_meta):
    with pytest.raises(ValueError) as exc_info:
        script.transform_legacy_row(legacy_row(meta_json=raw_meta))

    message = str(exc_info.value)
    assert JOB_A in message
    assert "session-1" in message
    assert "row-1" in message


def test_execute_upserts_every_page_and_rerun_is_idempotent(monkeypatch):
    legacy = FakeLegacySession(
        [legacy_row("c"), legacy_row("a"), legacy_row("b")]
    )
    install_legacy(monkeypatch, legacy)
    shared_rows = {
        (JOB_A, "target-extra"): script.transform_legacy_row(
            legacy_row("target-extra")
        )
    }
    targets = []

    def make_target(config):
        target = FakeTargetClient(config, rows=shared_rows)
        targets.append(target)
        return target

    monkeypatch.setattr(script, "WTGatewayClient", make_target)

    for _ in range(2):
        assert script.run_migration(execute=True, scan_batch_size=2) == 0

    assert len(shared_rows) == 4
    assert [[record.id for record in batch] for batch in targets[0].batches] == [
        ["a", "b"],
        ["c"],
    ]
    assert all(
        isinstance(record, ServingRecord)
        for target in targets
        for batch in target.batches
        for record in batch
    )
    assert [target.close_calls for target in targets] == [1, 1]
    assert all(len(target.query_calls) == 1 for target in targets)
    assert all(target.config.serving_only for target in targets)
    assert legacy.shutdown_calls == 2


def test_default_500_session_batching_and_strict_job_serialization(monkeypatch):
    rows = [legacy_row(f"a-{index}", JOB_A, f"s-{index}") for index in range(501)]
    rows.append(legacy_row("b-1", JOB_B, "other-session"))
    legacy = FakeLegacySession(rows)
    install_legacy(monkeypatch, legacy)
    monkeypatch.setattr(
        script, "WTGatewayClient", lambda config: pytest.fail("dry-run target")
    )
    events = []

    def fake_pages(legacy, *, job_id, session_ids, columns, scan_batch_size):
        events.append(("start", job_id, len(session_ids)))
        if False:
            yield []
        events.append(("end", job_id, len(session_ids)))

    monkeypatch.setattr(script, "_iter_legacy_serving_pages", fake_pages)

    assert script.run_migration() == 0
    assert events == [
        ("start", JOB_A, 500),
        ("end", JOB_A, 500),
        ("start", JOB_A, 1),
        ("end", JOB_A, 1),
        ("start", JOB_B, 1),
        ("end", JOB_B, 1),
    ]


def test_dry_run_reads_and_transforms_everything_without_target(monkeypatch):
    legacy = FakeLegacySession([legacy_row("a"), legacy_row("b")])
    install_legacy(monkeypatch, legacy)
    transformed = []
    original_transform = script.transform_legacy_row

    def recording_transform(row):
        transformed.append(row["id"])
        return original_transform(row)

    monkeypatch.setattr(script, "transform_legacy_row", recording_transform)
    monkeypatch.setattr(
        script, "WTGatewayClient", lambda config: pytest.fail("dry-run target")
    )

    assert script.run_migration(profile="production") == 0
    assert sorted(transformed) == ["a", "b"]
    assert legacy.shutdown_calls == 1


@pytest.mark.parametrize(
    "kwargs",
    [
        {"profile": "production", "execute": True},
        {"scan_batch_size": 0},
        {"scan_batch_size": True},
        {"session_batch_size": 0},
        {"session_batch_size": -1},
    ],
)
def test_preflight_rejections_happen_before_any_connection(monkeypatch, kwargs):
    monkeypatch.setattr(
        script.dldb, "connect", lambda *args, **kw: pytest.fail("unexpected connect")
    )
    monkeypatch.setattr(
        script, "WTGatewayClient", lambda config: pytest.fail("unexpected target")
    )

    with pytest.raises(ValueError):
        script.run_migration(**kwargs)


def test_cli_production_confirmation_and_invalid_batch_do_not_connect(monkeypatch):
    monkeypatch.setattr(
        script.dldb, "connect", lambda *args, **kw: pytest.fail("unexpected connect")
    )
    for argv in (
        ["--profile", "production", "--execute"],
        ["--scan-batch-size", "0"],
        ["--session-batch-size", "-1"],
    ):
        with pytest.raises(SystemExit) as exc_info:
            script.main(argv)
        assert exc_info.value.code == 2


def test_target_verification_rejects_missing_and_duplicate_ids_but_allows_extras():
    missing_target = FakeTargetClient(query_rows=[{"id": "other"}])
    with pytest.raises(RuntimeError, match="missing source ids"):
        script._verify_target_job(missing_target, JOB_A, {"expected"})

    duplicate_target = FakeTargetClient(
        query_rows=[{"id": "expected"}, {"id": "expected"}]
    )
    with pytest.raises(RuntimeError, match="duplicate ids"):
        script._verify_target_job(duplicate_target, JOB_A, {"expected"})

    extra_target = FakeTargetClient(
        query_rows=[{"id": "expected"}, {"id": "extra"}]
    )
    script._verify_target_job(extra_target, JOB_A, {"expected"})


def test_transform_failure_closes_target_and_legacy(monkeypatch):
    legacy = FakeLegacySession([legacy_row(meta_json="not-json")])
    install_legacy(monkeypatch, legacy)
    target = FakeTargetClient()
    monkeypatch.setattr(script, "WTGatewayClient", lambda config: target)

    with pytest.raises(ValueError, match="invalid legacy meta_json"):
        script.run_migration(execute=True)

    assert target.close_calls == 1
    assert legacy.shutdown_calls == 1


def test_write_failure_closes_target_and_legacy(monkeypatch):
    legacy = FakeLegacySession([legacy_row()])
    install_legacy(monkeypatch, legacy)
    target = FakeTargetClient(fail_upsert=True)
    monkeypatch.setattr(script, "WTGatewayClient", lambda config: target)

    with pytest.raises(RuntimeError, match="injected upsert failure"):
        script.run_migration(execute=True)

    assert target.close_calls == 1
    assert legacy.shutdown_calls == 1


def test_target_initialization_failure_shuts_down_legacy(monkeypatch):
    legacy = FakeLegacySession([legacy_row()])
    install_legacy(monkeypatch, legacy)

    def fail_target(config):
        raise RuntimeError("injected target initialization failure")

    monkeypatch.setattr(script, "WTGatewayClient", fail_target)

    with pytest.raises(RuntimeError, match="target initialization failure"):
        script.run_migration(execute=True)

    assert legacy.shutdown_calls == 1


def test_target_config_is_profile_pinned_and_serving_only(monkeypatch):
    monkeypatch.setenv("WT_SDK_SERVING_TABLE", "environment-override")
    monkeypatch.setenv("WT_SDK_SERVING_DB_URI", "s3://environment-override")

    test_config = script.build_target_config("test")
    production_config = script.build_target_config("production")

    assert test_config.serving_only is True
    assert production_config.serving_only is True
    assert test_config.tables.serving_table == "serving_test"
    assert production_config.tables.serving_table == "wt_serving"
    assert test_config.tables.serving_db_uri == "s3://wt-data-platform"
    assert production_config.tables.serving_db_uri == "s3://wt-data-platform"
    with pytest.raises(ValueError, match="profile"):
        script.build_target_config("other")
