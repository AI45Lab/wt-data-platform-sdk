import json
import re
from datetime import timedelta
from pathlib import Path
from typing import Any, Dict, List, Optional

import pandas as pd
import pytest
from dldb.utils import stable_hash

import wt_sdk._time as sdk_time
import wt_sdk.client as client_module
import wt_sdk.env_config_client as env_manager_module
from wt_sdk import (
    EnvConfigManager,
    GatewayConfig,
    LandingRecord,
    LandingRecordBatch,
    ServingRecord,
    ServingRecordBatch,
    TableConfig,
    WTGatewayClient,
)
from wt_sdk.core.schemas import JSON_STRING_TYPE as JSON_TYPE, SERVING_SCHEMA

class FakeSession:
    def __init__(self, *, attach_df_timing: bool, shutdown_result: Optional[Dict[str, Any]] = None):
        self.attach_df_timing = attach_df_timing
        self.shutdown_result = shutdown_result
        self.last_call: Optional[Dict[str, Any]] = None
        self.last_filter_kwargs: Optional[Dict[str, Any]] = None
        self.last_count_kwargs: Optional[Dict[str, Any]] = None
        self.last_delete_kwargs: Optional[Dict[str, Any]] = None
        self.last_update_kwargs: Optional[Dict[str, Any]] = None
        self.last_upsert_kwargs: Optional[Dict[str, Any]] = None
        self.upsert_calls: List[Dict[str, Any]] = []
        self.filter_calls: List[Dict[str, Any]] = []
        self.created_indexes: List[Dict[str, Any]] = []
        self.optimized_partitions: List[Dict[str, Any]] = []
        self.cleaned_up_partitions: List[Dict[str, Any]] = []
        self.indexes: Dict[tuple, set] = {}
        self.rows: Dict[str, List[Dict[str, Any]]] = {}
        # Bucket ids whose physical tables exist (models lazy HASH bucket
        # creation in dldb: buckets materialize on first write only).
        self.existing_partitions: List[int] = []

    def _get_table(self, table_name: str):
        return self

    def list_partitions(self) -> List[int]:
        return sorted(self.existing_partitions)

    @staticmethod
    def _filter_conditions(df: pd.DataFrame, query: str) -> pd.DataFrame:
        for condition in query.split(" AND "):
            condition = condition.strip().strip("()")
            if " IN (" in condition:
                key, raw_values = condition.split(" IN ", 1)
                values = re.findall(r"'((?:''|[^'])*)'", raw_values)
                values = [value.replace("''", "'") for value in values]
                df = df[df[key.strip()].astype(str).isin(values)]
            elif " = '" in condition:
                key, raw_value = condition.split(" = ", 1)
                value = raw_value.strip().strip("'")
                df = df[df[key.strip()] == value]
            elif " > " in condition:
                key, raw_value = condition.split(" > ", 1)
                df = df[df[key.strip()].astype(int) > int(raw_value.strip())]
            elif " IS NOT NULL" in condition:
                key = condition.replace(" IS NOT NULL", "").strip()
                df = df[df[key].notna()]
        return df

    def _set_last_call(self, api: str, rows: Optional[int] = None) -> Dict[str, Any]:
        timing = {
            "api": api,
            "elapsed_ms": 12.5,
            "ok": True,
            "rows": rows,
            "bytes": 256,
            "rows_per_s": 80.0 if rows is not None else None,
            "mb_per_s": 1.5,
        }
        self.last_call = timing
        return timing

    def add(self, table_name: str, df: pd.DataFrame, partition=None):
        _ = partition
        records = df.to_dict("records")
        self.rows.setdefault(table_name, []).extend(records)
        self._set_last_call("add", len(records))

    def filter(
        self,
        table_name: str,
        query: str,
        limit: int = None,
        columns: List[str] = None,
        offset: int = None,
        *,
        partitions: list = None,
        partition_cond: str = None,
        order_by: str = None,
        ascending: bool = True,
        checkout_latest: bool = False,
    ) -> pd.DataFrame:
        _ = partition_cond
        self.last_filter_kwargs = {
            "table_name": table_name,
            "query": query,
            "partitions": partitions,
            "partition_cond": partition_cond,
            "limit": limit,
            "order_by": order_by,
            "ascending": ascending,
            "checkout_latest": checkout_latest,
            "columns": columns,
            "offset": offset,
        }
        self.filter_calls.append(dict(self.last_filter_kwargs))
        df = pd.DataFrame(self.rows.get(table_name, []))
        if not df.empty and partitions and "__partition" in df.columns:
            df = df[df["__partition"].isin(partitions)]
        if not df.empty and query:
            if " OR " in query:
                branches = [self._filter_conditions(df, branch) for branch in query.split(" OR ")]
                non_empty = [branch for branch in branches if not branch.empty]
                df = pd.concat(non_empty).drop_duplicates() if non_empty else df.iloc[0:0]
            else:
                df = self._filter_conditions(df, query)

        if order_by and not df.empty:
            df = df.sort_values(order_by, ascending=ascending)
        if offset is not None:
            df = df.iloc[offset:]
        if columns is not None and not df.empty:
            df = df[columns]
        if limit is not None:
            df = df.head(limit)

        df = df.reset_index(drop=True)
        timing = self._set_last_call("filter", len(df))
        if self.attach_df_timing:
            df.attrs["dldb"] = timing
        return df

    def count_rows(self, table_name: str, partition=None) -> int:
        self.last_count_kwargs = {
            "table_name": table_name,
            "partition": partition,
        }
        count = len(self.rows.get(table_name, []))
        self._set_last_call("count_rows", count)
        return count

    def delete(self, table_name: str, where: str, partition=None):
        if partition is not None and partition not in self.existing_partitions:
            # Mirrors dldb open_table(): opening a never-materialized HASH
            # bucket raises instead of being a no-op.
            raise ValueError(f"Table {table_name} partition {partition} does not exist")
        self.last_delete_kwargs = {
            "table_name": table_name,
            "where": where,
            "partition": partition,
        }
        records = self.rows.get(table_name, [])
        if " = '" in where:
            key, raw_value = where.split(" = ", 1)
            value = raw_value.strip().strip("'")
            self.rows[table_name] = [row for row in records if row.get(key.strip()) != value]
        elif "IS NOT NULL" in where:
            self.rows[table_name] = []
        self._set_last_call("delete")

    def update(self, table_name: str, where: str, values: Dict[str, Any], partition=None):
        self.last_update_kwargs = {
            "table_name": table_name,
            "where": where,
            "values": values,
            "partition": partition,
        }
        records = self.rows.get(table_name, [])
        if " = '" in where:
            key, raw_value = where.split(" = ", 1)
            value = raw_value.strip().strip("'")
            for record in records:
                if record.get(key.strip()) == value:
                    record.update(values)
        self._set_last_call("update", len(values))

    def upsert(
        self,
        table_name: str,
        columns: List[str],
        datas: pd.DataFrame,
        partition=None,
        insert_missing=None,
    ):
        records = datas.to_dict("records")
        self.last_upsert_kwargs = {
            "table_name": table_name,
            "columns": columns,
            "datas": datas,
            "partition": partition,
            "insert_missing": insert_missing,
        }
        self.upsert_calls.append(dict(self.last_upsert_kwargs))
        existing = self.rows.setdefault(table_name, [])
        for incoming in records:
            match = next(
                (
                    row
                    for row in existing
                    if all(row.get(column) == incoming.get(column) for column in columns)
                ),
                None,
            )
            if match is None:
                if insert_missing is False:
                    # Partial mode: unmatched rows are ignored, not inserted.
                    continue
                existing.append(incoming)
            elif insert_missing is False:
                # Partial mode: update only the submitted non-match columns.
                match.update(
                    {c: incoming.get(c) for c in datas.columns if c not in columns}
                )
            else:
                match.clear()
                match.update(incoming)
        self._set_last_call("upsert", len(records))

    def create_scalar_index(self, table_name: str, column: str, *, partition=None, index_type: str = "BTREE"):
        self.created_indexes.append(
            {
                "table_name": table_name,
                "column": column,
                "partition": partition,
                "index_type": index_type,
            }
        )
        self.indexes.setdefault((table_name, partition), set()).add(f"{column}_idx")
        self._set_last_call("create_scalar_index")

    def list_indices(self, table_name: str, partition=None):
        class _Index:
            def __init__(self, name: str):
                self.name = name

        return [
            _Index(name)
            for name in sorted(self.indexes.get((table_name, partition), set()))
        ]

    def optimize(self, table_name: str, *, partition=None, **kwargs):
        self.optimized_partitions.append(
            {
                "table_name": table_name,
                "partition": partition,
                "kwargs": kwargs,
            }
        )
        self._set_last_call("optimize")

    def cleanup_old_versions(self, table_name: str, *, partition=None, **kwargs):
        self.cleaned_up_partitions.append(
            {
                "table_name": table_name,
                "partition": partition,
                "kwargs": kwargs,
            }
        )
        self._set_last_call("cleanup_old_versions")

    def shutdown(self):
        return self.shutdown_result

    def table_exists(self, table_name: str) -> bool:
        return table_name in self.rows


class _FakeSchemaRecord:
    def __init__(self, partition_column: str, partition_type: str = "VALUE", partitions: int = -1):
        self.partition_column = partition_column
        self.partition_type = partition_type
        self.partitions = partitions


class _FakeSchemaTable:
    def __init__(
        self,
        partition_column: str,
        partition_type: str = "VALUE",
        partitions: int = -1,
        landing_partition_column: Optional[str] = None,
    ):
        self._record = _FakeSchemaRecord(partition_column, partition_type, partitions)
        # Job splitting: landing tables partition on sub_job_id while serving
        # keeps the constructor column (job_id). When set, landing-table
        # lookups (any table name containing "landing") report that column.
        self._landing_partition_column = landing_partition_column

    def get(self, table_name: str):
        column = self._record.partition_column
        if self._landing_partition_column and "landing" in table_name:
            column = self._landing_partition_column
        return _FakeSchemaRecord(
            column, self._record.partition_type, self._record.partitions
        )


def test_table_cache_invalidation_removes_dldb_wrapper(monkeypatch):
    fake_session = FakeSession(attach_df_timing=False)
    fake_session.schema_table = _FakeSchemaTable("job_id", "HASH", 128, landing_partition_column="sub_job_id")
    fake_session.db_conn = object()
    fake_session.tables = {}
    monkeypatch.setattr(client_module.dldb, "connect", lambda db_uri, **kwargs: fake_session)
    client = WTGatewayClient(
        GatewayConfig(tables=TableConfig(landing_table="landing_test"))
    )
    fake_session.tables["landing_test"] = object()

    client.invalidate_table_cache("landing_test")

    assert "landing_test" not in fake_session.tables


def _capture_logger(monkeypatch, module):
    messages: List[str] = []
    monkeypatch.setattr(module.logger, "info", lambda message: messages.append(str(message)))
    monkeypatch.setattr(module.logger, "debug", lambda message: None)
    monkeypatch.setattr(module.logger, "warning", lambda message: None)
    monkeypatch.setattr(module.logger, "error", lambda message: None)
    return messages


class _FakeEnvManager:
    """Fake env-config manager for sub_job_id resolution.

    Jobs absent from the mapping are non-split (get_sub_job_ids -> None).
    """

    def __init__(self, sub_job_ids: Optional[Dict[str, List[str]]] = None):
        self.sub_job_ids = dict(sub_job_ids or {})
        self.requested_job_ids: List[str] = []

    def get_sub_job_ids(self, job_id: str, *, checkout_latest: bool = True):
        self.requested_job_ids.append(job_id)
        return self.sub_job_ids.get(job_id)

    def close(self):
        return None


def _install_sub_job_env(monkeypatch, sub_job_ids=None) -> _FakeEnvManager:
    """Route client._get_env_manager() to a fake without touching S3."""
    fake = _FakeEnvManager(sub_job_ids)
    monkeypatch.setattr(
        env_manager_module, "EnvConfigManager", lambda *args, **kwargs: fake
    )
    return fake


def _make_landing_record(record_id: str = "rec-1") -> LandingRecord:
    return LandingRecord(
        dataset_type="SFT",
        dt="2025-01-12",
        id=record_id,
        session_id="session-1",
        created_at=1736640000,
        job_id="job-123",
        messages='[{"role":"user","content":"hello"}]',
        response='{"role":"assistant","content":"world"}',
    )


def test_gateway_config_resolves_env_overrides(monkeypatch):
    monkeypatch.setenv("WT_SDK_DLDB_MODEL", "metrics")
    monkeypatch.setenv("WT_SDK_LOG_DLDB_TIMING", "1")

    config = GatewayConfig(dldb_model="debug", enable_dldb_timing_logs=False)

    assert config.to_dldb_config()["model"] == "metrics"
    assert config.resolved_enable_dldb_timing_logs() is True


def test_wt_gateway_client_debug_logs_df_attrs_and_last_call(monkeypatch):
    fake_session = FakeSession(attach_df_timing=True)
    captured = _capture_logger(monkeypatch, client_module)
    connect_kwargs = {}

    def fake_connect(db_uri, **kwargs):
        connect_kwargs["db_uri"] = db_uri
        connect_kwargs.update(kwargs)
        return fake_session

    monkeypatch.setattr(client_module.dldb, "connect", fake_connect)

    client = WTGatewayClient(
        GatewayConfig(
            tables=TableConfig(landing_table="landing_test"),
            dldb_model="debug",
            enable_dldb_timing_logs=True,
        )
    )

    client.ingest_landing(_make_landing_record())
    df = client.pull_data("SFT", limit=10)

    assert connect_kwargs["model"] == "debug"
    assert len(df) == 1
    assert any("dldb_timing api=add" in message for message in captured)
    assert any("dldb_timing api=filter" in message and "table_name=landing_test" in message for message in captured)


def test_wt_gateway_client_close_returns_metrics_summary(monkeypatch):
    summary = {
        "model": "metrics",
        "total_calls": 3,
        "total_errors": 0,
        "total_latency_seconds_sum": 0.12,
        "total_rows": 10,
        "total_bytes": 2048,
        "by_api": {"filter": {"calls_total": 1}},
    }
    fake_session = FakeSession(attach_df_timing=False, shutdown_result=summary)
    captured = _capture_logger(monkeypatch, client_module)

    monkeypatch.setattr(client_module.dldb, "connect", lambda db_uri, **kwargs: fake_session)

    client = WTGatewayClient(
        GatewayConfig(
            dldb_model="metrics",
            enable_dldb_timing_logs=True,
        )
    )

    returned = client.close()

    assert returned == summary
    assert any("dldb_metrics_summary" in message for message in captured)


def test_wt_gateway_client_writes_metrics_log_file(monkeypatch):
    summary = {
        "model": "metrics",
        "total_calls": 2,
        "total_errors": 0,
        "total_latency_seconds_sum": 0.05,
        "total_rows": 1,
        "total_bytes": 256,
        "by_api": {"add": {"calls_total": 1}, "filter": {"calls_total": 1}},
    }
    fake_session = FakeSession(attach_df_timing=False, shutdown_result=summary)
    monkeypatch.setattr(client_module.dldb, "connect", lambda db_uri, **kwargs: fake_session)

    log_path = Path(__file__).parents[1] / "artifacts" / "metrics_log.txt"
    log_path.unlink(missing_ok=True)

    client = WTGatewayClient(
        GatewayConfig(
            tables=TableConfig(landing_table="landing_test"),
            dldb_model="metrics",
            enable_dldb_timing_logs=False,
            dldb_metrics_log_path=str(log_path),
        )
    )

    client.ingest_landing(_make_landing_record())
    client.pull_data("SFT", limit=10)
    returned = client.close()

    assert returned == summary

    events = [json.loads(line) for line in log_path.read_text().splitlines()]
    event_types = [event["event"] for event in events]

    assert event_types.count("dldb_timing") == 2
    assert "dldb_metrics_summary" in event_types
    assert events[-1]["payload"] == summary
    assert any(event["payload"].get("api") == "add" for event in events)
    assert any(event["payload"].get("api") == "filter" for event in events)


def test_pull_data_prunes_job_id_partition_from_where_sql(monkeypatch):
    fake_session = FakeSession(attach_df_timing=False)
    fake_session.schema_table = _FakeSchemaTable("job_id", "HASH", 128, landing_partition_column="sub_job_id")
    _install_sub_job_env(monkeypatch)
    fake_session.rows["landing_test"] = [
        {
            "dataset_type": "RL",
            "job_id": "job-123",
            "sub_job_id": "job-123",
            "is_terminal": True,
            "created_at": 100,
            "id": "rec-1",
        }
    ]
    monkeypatch.setattr(client_module.dldb, "connect", lambda db_uri, **kwargs: fake_session)

    client = WTGatewayClient(
        GatewayConfig(
            tables=TableConfig(landing_table="landing_test"),
            dldb_model="metrics",
        )
    )

    client.pull_data(
        "RL",
        where_sql="job_id = 'job-123' AND is_terminal = True",
        limit=100,
        checkout_latest=True,
    )

    assert fake_session.last_filter_kwargs["partitions"] == [stable_hash("job-123") % 128]
    # Non-split job: the SDK rewrites the job_id filter to sub_job_id IN (job_id).
    assert "sub_job_id IN ('job-123')" in fake_session.last_filter_kwargs["query"]
    assert fake_session.last_filter_kwargs["partition_cond"] is None


def test_pull_and_iter_data_batches_can_read_named_serving_table(monkeypatch):
    fake_session = FakeSession(attach_df_timing=False)
    fake_session.schema_table = _FakeSchemaTable("job_id", "HASH", 128, landing_partition_column="sub_job_id")
    fake_session.rows["serving_test"] = [
        {
            "dataset_type": "RL",
            "job_id": "job-123",
            "created_at": 100,
            "id": "serving-1",
        }
    ]
    monkeypatch.setattr(client_module.dldb, "connect", lambda db_uri, **kwargs: fake_session)

    client = WTGatewayClient(
        GatewayConfig(tables=TableConfig(landing_table="landing_test", serving_table="serving_test"))
    )

    page = client.pull_data(
        "RL",
        where_sql="job_id = 'job-123'",
        table="serving_test",
    )
    assert list(page["id"]) == ["serving-1"]
    assert fake_session.last_filter_kwargs["table_name"] == "serving_test"
    assert fake_session.last_filter_kwargs["partitions"] == [stable_hash("job-123") % 128]

    batches = list(
        client.iter_data_batches(
            "RL",
            where_sql="job_id = 'job-123'",
            chunk_size=10,
            table="serving_test",
        )
    )
    assert len(batches) == 1
    assert list(batches[0]["id"]) == ["serving-1"]
    assert fake_session.last_filter_kwargs["table_name"] == "serving_test"
    assert fake_session.last_filter_kwargs["partitions"] == [stable_hash("job-123") % 128]


def test_export_data_batches_builds_fixed_manifest_and_defaults_to_serving(monkeypatch):
    fake_session = FakeSession(attach_df_timing=False)
    fake_session.schema_table = _FakeSchemaTable("job_id", "HASH", 128, landing_partition_column="sub_job_id")
    fake_session.rows["serving_test"] = [
        {
            "dataset_type": "RL",
            "job_id": "job-a",
            "created_at": 100,
            "id": "serving-2",
            "__partition": 2,
        },
        {
            "dataset_type": "RL",
            "job_id": "job-b",
            "created_at": 100,
            "id": "serving-1",
            "__partition": 1,
        },
        {
            "dataset_type": "SFT",
            "job_id": "job-b",
            "created_at": 101,
            "id": "serving-ignored",
            "__partition": 1,
        },
    ]
    monkeypatch.setattr(client_module.dldb, "connect", lambda db_uri, **kwargs: fake_session)

    client = WTGatewayClient(
        GatewayConfig(tables=TableConfig(landing_table="landing_test", serving_table="serving_test"))
    )
    monkeypatch.setattr(client, "_list_existing_partitions_for_table", lambda table_name: [1, 2])

    batches = list(
        client.export_data_batches(
            filter_query="dataset_type = 'RL'",
            batch_size=1,
            columns=["created_at"],
        )
    )

    assert [value for batch in batches for value in batch["created_at"].tolist()] == [100, 100]
    assert all(list(batch.columns) == ["created_at"] for batch in batches)
    assert all(batch.attrs["wt_export"]["table"] == "serving_test" for batch in batches)
    assert [call["columns"] for call in fake_session.filter_calls[:2]] == [["id"], ["id"]]
    assert all(call["checkout_latest"] is True for call in fake_session.filter_calls)
    assert all(call["table_name"] == "serving_test" for call in fake_session.filter_calls)


def test_export_data_batches_rejects_duplicate_ids_before_yielding(monkeypatch):
    fake_session = FakeSession(attach_df_timing=False)
    fake_session.schema_table = _FakeSchemaTable("job_id", "HASH", 128, landing_partition_column="sub_job_id")
    fake_session.rows["serving_test"] = [
        {"dataset_type": "RL", "id": "duplicate", "__partition": 1},
        {"dataset_type": "RL", "id": "duplicate", "__partition": 2},
    ]
    monkeypatch.setattr(client_module.dldb, "connect", lambda db_uri, **kwargs: fake_session)

    client = WTGatewayClient(GatewayConfig(tables=TableConfig(serving_table="serving_test")))
    monkeypatch.setattr(client, "_list_existing_partitions_for_table", lambda table_name: [1, 2])

    with pytest.raises(RuntimeError, match="globally unique IDs"):
        list(client.export_data_batches(filter_query="dataset_type = 'RL'", batch_size=1))

    assert len(fake_session.filter_calls) == 2


def test_query_data_converts_job_id_partition_string_to_hash_bucket(monkeypatch):
    fake_session = FakeSession(attach_df_timing=False)
    fake_session.schema_table = _FakeSchemaTable("job_id", "HASH", 128, landing_partition_column="sub_job_id")
    _install_sub_job_env(monkeypatch)
    fake_session.rows["landing_test"] = [
        {
            "dataset_type": "RL",
            "job_id": "job-123",
            "sub_job_id": "job-123",
            "session_id": "session-1",
            "created_at": 100,
            "id": "rec-1",
        }
    ]
    monkeypatch.setattr(client_module.dldb, "connect", lambda db_uri, **kwargs: fake_session)

    client = WTGatewayClient(GatewayConfig(tables=TableConfig(landing_table="landing_test")))

    client.query_data(
        filter_query="job_id = 'job-123' AND session_id = 'session-1'",
        partition="job-123",
    )

    assert fake_session.last_filter_kwargs["partitions"] == [stable_hash("job-123") % 128]


def test_query_data_supports_production_job_id_with_hash_separators(monkeypatch):
    job_id = "dataset#harness#model#task-type#20260804#owner#integration-run"
    bucket = stable_hash(job_id) % 128
    fake_session = FakeSession(attach_df_timing=False)
    fake_session.schema_table = _FakeSchemaTable("job_id", "HASH", 128, landing_partition_column="sub_job_id")
    _install_sub_job_env(monkeypatch)
    fake_session.rows["landing_test"] = [
        {
            "dataset_type": "RL",
            "job_id": job_id,
            "sub_job_id": job_id,
            "session_id": "session-production-job-id",
            "created_at": 100,
            "id": "rec-production-job-id",
            "__partition": bucket,
        }
    ]
    monkeypatch.setattr(client_module.dldb, "connect", lambda db_uri, **kwargs: fake_session)

    client = WTGatewayClient(GatewayConfig(tables=TableConfig(landing_table="landing_test")))
    result = client.query_data(
        filter_query=f"job_id = '{job_id}' AND session_id = 'session-production-job-id'",
        partition=job_id,
    )

    assert [record["id"] for record in result] == ["rec-production-job-id"]
    assert fake_session.last_filter_kwargs["partitions"] == [bucket]
    assert f"job_id = '{job_id}'" in fake_session.last_filter_kwargs["query"]


def test_query_data_adds_partition_filter_when_partition_string_is_raw_sub_job_id(monkeypatch):
    fake_session = FakeSession(attach_df_timing=False)
    fake_session.schema_table = _FakeSchemaTable("job_id", "HASH", 128, landing_partition_column="sub_job_id")
    fake_session.rows["landing_test"] = [
        {
            "dataset_type": "RL",
            "job_id": "job-123",
            "sub_job_id": "job-123",
            "session_id": "session-1",
            "created_at": 100,
            "id": "rec-1",
        },
        {
            "dataset_type": "RL",
            "job_id": "job-collision",
            "sub_job_id": "job-collision",
            "session_id": "session-1",
            "created_at": 101,
            "id": "rec-2",
        },
    ]
    monkeypatch.setattr(client_module.dldb, "connect", lambda db_uri, **kwargs: fake_session)

    client = WTGatewayClient(GatewayConfig(tables=TableConfig(landing_table="landing_test")))

    client.query_data(
        filter_query="session_id = 'session-1'",
        partition="job-123",
    )

    assert fake_session.last_filter_kwargs["partitions"] == [stable_hash("job-123") % 128]
    assert "sub_job_id = 'job-123'" in fake_session.last_filter_kwargs["query"]


def test_count_landing_with_raw_partition_filters_within_sub_job_id_hash_bucket(monkeypatch):
    fake_session = FakeSession(attach_df_timing=False)
    fake_session.schema_table = _FakeSchemaTable("job_id", "HASH", 128, landing_partition_column="sub_job_id")
    fake_session.rows["landing_test"] = [
        {
            "dataset_type": "RL",
            "job_id": "job-123",
            "sub_job_id": "job-123",
            "created_at": 100,
            "id": "rec-1",
        }
    ]
    monkeypatch.setattr(client_module.dldb, "connect", lambda db_uri, **kwargs: fake_session)

    client = WTGatewayClient(GatewayConfig(tables=TableConfig(landing_table="landing_test")))

    count = client.count_landing(partition="job-123")

    assert count == 1
    assert fake_session.last_filter_kwargs["partitions"] == [stable_hash("job-123") % 128]
    assert fake_session.last_filter_kwargs["query"] == "sub_job_id = 'job-123'"


def test_count_serving_uses_the_same_job_id_hash_collision_filter(monkeypatch):
    fake_session = FakeSession(attach_df_timing=False)
    fake_session.schema_table = _FakeSchemaTable("job_id", "HASH", 128, landing_partition_column="sub_job_id")
    fake_session.rows["serving_test"] = [
        {
            "dataset_type": "RL",
            "job_id": "job-123",
            "created_at": 100,
            "id": "rec-1",
        }
    ]
    monkeypatch.setattr(client_module.dldb, "connect", lambda db_uri, **kwargs: fake_session)

    client = WTGatewayClient(GatewayConfig(tables=TableConfig(serving_table="serving_test")))
    count = client.count_serving(partition="job-123")

    assert count == 1
    assert fake_session.last_filter_kwargs["partitions"] == [stable_hash("job-123") % 128]
    assert fake_session.last_filter_kwargs["query"] == "job_id = 'job-123'"


def test_query_data_can_query_named_serving_table(monkeypatch):
    fake_session = FakeSession(attach_df_timing=False)
    fake_session.schema_table = _FakeSchemaTable("job_id", "HASH", 128, landing_partition_column="sub_job_id")
    fake_session.rows["serving_test"] = [
        {
            "dataset_type": "RL",
            "job_id": "job-123",
            "session_id": "session-1",
            "created_at": 100,
            "id": "rec-1",
            "tags": None,
            "messages": '[{"role":"user","content":"hello"}]',
        }
    ]
    monkeypatch.setattr(client_module.dldb, "connect", lambda db_uri, **kwargs: fake_session)

    client = WTGatewayClient(GatewayConfig(tables=TableConfig(serving_table="serving_test")))
    result = client.query_data(
        filter_query="session_id = 'session-1'",
        partition="job-123",
        order_by="created_at",
        table="serving_test",
    )

    assert result == [
        {
            "dataset_type": "RL",
            "job_id": "job-123",
            "session_id": "session-1",
            "created_at": 100,
            "id": "rec-1",
            "messages": '[{"role":"user","content":"hello"}]',
        }
    ]
    assert fake_session.last_filter_kwargs["partitions"] == [stable_hash("job-123") % 128]
    assert "job_id = 'job-123'" in fake_session.last_filter_kwargs["query"]
    assert fake_session.last_filter_kwargs["order_by"] == "created_at"


def test_keyword_search_only_targets_search_text(monkeypatch):
    fake_session = FakeSession(attach_df_timing=False)
    fake_session.schema_table = _FakeSchemaTable("job_id", "HASH", 128, landing_partition_column="sub_job_id")
    monkeypatch.setattr(client_module.dldb, "connect", lambda db_uri, **kwargs: fake_session)

    client = WTGatewayClient(GatewayConfig(tables=TableConfig(serving_table="serving_test")))

    client.search("example")
    assert fake_session.last_filter_kwargs["query"] == (
        "(search_text LIKE '%example%' ESCAPE '\\')"
    )
    assert fake_session.last_filter_kwargs["checkout_latest"] is True
    assert fake_session.last_filter_kwargs["columns"] is None

    client.search("100%_done\\now", checkout_latest=False)
    assert fake_session.last_filter_kwargs["query"] == (
        "(search_text LIKE '%100\\%\\_done\\\\now%' ESCAPE '\\')"
    )
    assert fake_session.last_filter_kwargs["checkout_latest"] is False

    client.search("")
    assert fake_session.last_filter_kwargs["query"] == "id IS NOT NULL"

    client.search("", columns=["id", "job_id", "job_name"])
    assert fake_session.last_filter_kwargs["columns"] == ["id", "job_id", "job_name"]


def test_public_row_read_apis_can_deserialize_json_columns(monkeypatch):
    fake_session = FakeSession(attach_df_timing=False)
    fake_session.schema_table = _FakeSchemaTable("job_id", "HASH", 128, landing_partition_column="sub_job_id")
    _install_sub_job_env(monkeypatch)
    bucket = stable_hash("job-json") % 128
    row = {
        "dataset_type": "RL",
        "job_id": "job-json",
        "sub_job_id": "job-json",
        "session_id": "session-json",
        "created_at": 100,
        "id": "record-json",
        "search_text": "json payload",
        "messages": '[{"role":"user","content":null}]',
        "response": '{"role":"assistant","content":"answer"}',
        "chosen_trace": '[{"role":"assistant","content":"chosen"}]',
        "rejected_trace": None,
        "meta_json": '{"provider":"openai","optional":null}',
        "__partition": bucket,
    }
    fake_session.rows["landing_test"] = [dict(row)]
    fake_session.rows["serving_test"] = [dict(row)]
    monkeypatch.setattr(client_module.dldb, "connect", lambda db_uri, **kwargs: fake_session)

    client = WTGatewayClient(
        GatewayConfig(tables=TableConfig(landing_table="landing_test", serving_table="serving_test"))
    )

    query_result = client.query_data(
        "job_id = 'job-json'",
        deserialize_json=True,
    )[0]
    pull_result = client.pull_data(
        "RL",
        where_sql="job_id = 'job-json'",
        deserialize_json=True,
    ).iloc[0]
    iter_result = list(
        client.iter_data_batches(
            "RL",
            where_sql="job_id = 'job-json'",
            deserialize_json=True,
        )
    )[0].iloc[0]
    search_result = client.search(
        "json",
        where_sql="job_id = 'job-json'",
        table="landing_test",
        deserialize_json=True,
    ).iloc[0]
    by_id_result = client.get_by_id(
        "record-json",
        deserialize_json=True,
        checkout_latest=True,
    )
    assert fake_session.last_filter_kwargs["checkout_latest"] is True
    max_result = client.get_max_created_at(
        "dataset_type = 'RL' AND job_id = 'job-json'",
        deserialize_json=True,
    )

    monkeypatch.setattr(client, "_list_existing_partitions_for_table", lambda table_name: [bucket])
    export_result = list(
        client.export_data_batches(
            filter_query="job_id = 'job-json'",
            batch_size=1,
            columns=["id", "messages", "meta_json"],
            deserialize_json=True,
        )
    )[0].iloc[0]

    for result in (
        query_result,
        pull_result,
        iter_result,
        search_result,
        by_id_result,
        max_result,
        export_result,
    ):
        assert result["messages"] == [{"role": "user", "content": None}]
        assert result["meta_json"] == {"provider": "openai", "optional": None}

    # deserialize_json changes only the presentation boundary; stored source rows stay strings.
    assert isinstance(fake_session.rows["landing_test"][0]["messages"], str)
    assert isinstance(fake_session.rows["serving_test"][0]["meta_json"], str)


def test_get_tags_distribution_uses_non_empty_filter(monkeypatch):
    fake_session = FakeSession(attach_df_timing=False)
    fake_session.schema_table = _FakeSchemaTable("job_id", "HASH", 128, landing_partition_column="sub_job_id")
    fake_session.rows["serving_test"] = [
        {"id": "serving-1", "tags": ["safe", "trainable"]},
        {"id": "serving-2", "tags": ["safe"]},
    ]
    monkeypatch.setattr(client_module.dldb, "connect", lambda db_uri, **kwargs: fake_session)

    client = WTGatewayClient(GatewayConfig(tables=TableConfig(serving_table="serving_test")))

    assert client.get_tags_distribution() == {"safe": 2, "trainable": 1}
    assert fake_session.last_filter_kwargs["query"] == "id IS NOT NULL"


def test_get_by_id_defaults_to_serving_and_never_falls_back(monkeypatch):
    fake_session = FakeSession(attach_df_timing=False)
    fake_session.schema_table = _FakeSchemaTable("job_id", "HASH", 128, landing_partition_column="sub_job_id")
    fake_session.rows["landing_test"] = [
        {
            "dataset_type": "RL",
            "job_id": "job-123",
            "created_at": 100,
            "id": "landing-only",
            "tags": None,
        }
    ]
    fake_session.rows["serving_test"] = []
    monkeypatch.setattr(client_module.dldb, "connect", lambda db_uri, **kwargs: fake_session)

    client = WTGatewayClient(
        GatewayConfig(tables=TableConfig(landing_table="landing_test", serving_table="serving_test"))
    )

    assert client.get_by_id("landing-only") is None
    assert fake_session.last_filter_kwargs["table_name"] == "serving_test"

    record = client.get_by_id("landing-only", table="landing_test")
    assert record["id"] == "landing-only"
    assert fake_session.last_filter_kwargs["table_name"] == "landing_test"

    record_with_nulls = client.get_by_id(
        "landing-only",
        table="landing_test",
        exclude_none=False,
    )
    assert record_with_nulls["tags"] is None


def test_landing_ingest_then_explicit_index_maintenance_optimizes(monkeypatch):
    fake_session = FakeSession(attach_df_timing=False)
    fake_session.schema_table = _FakeSchemaTable("job_id", "HASH", 128, landing_partition_column="sub_job_id")
    monkeypatch.setattr(client_module.dldb, "connect", lambda db_uri, **kwargs: fake_session)

    client = WTGatewayClient(GatewayConfig(tables=TableConfig(landing_table="landing_test")))
    client.ingest_landing(_make_landing_record())

    bucket = stable_hash("job-123") % 128
    assert len(fake_session.rows["landing_test"]) == 1

    summary = client.maintain_table_indexes(
        "landing_test",
        partitions=["job-123"],
    )

    assert summary["table_name"] == "landing_test"
    assert summary["table_role"] == "landing"
    assert summary["partitions"] == [bucket]
    assert [item["column"] for item in summary["indexes_created"]] == [
        "id",
        "job_id",
        "sub_job_id",
        "session_id",
        "created_at",
        "source_updated_at",
        "is_terminal",
        "is_trainable",
        "is_session_completed",
        "group_id",
        "role",
        "harness",
        "weight_version",
    ]
    assert summary["cleanup_only"] is False
    assert summary["cleaned_up_partitions"] == []
    assert fake_session.optimized_partitions == [
        {
            "table_name": "landing_test",
            "partition": bucket,
            "kwargs": {
                "cleanup_older_than": None,
                "delete_unverified": False,
                "retrain": False,
            },
        }
    ]


def test_index_maintenance_uses_dldb_table_resolution(monkeypatch):
    fake_session = FakeSession(attach_df_timing=False)
    fake_session.schema_table = _FakeSchemaTable("job_id", "HASH", 128, landing_partition_column="sub_job_id")
    monkeypatch.setattr(client_module.dldb, "connect", lambda db_uri, **kwargs: fake_session)

    client = WTGatewayClient(GatewayConfig(tables=TableConfig(landing_table="landing_test")))
    calls = []
    original_list_indices = fake_session.list_indices

    def list_indices(table_name, partition=None):
        calls.append(("list_indices", table_name))
        return original_list_indices(table_name, partition=partition)

    monkeypatch.setattr(fake_session, "list_indices", list_indices)

    client.maintain_table_indexes(
        "landing_test",
        partitions=["job-123"],
        columns=["id"],
        optimize=False,
    )

    assert calls[0] == ("list_indices", "landing_test")


def test_serving_index_maintenance_uses_serving_indexes_and_optimizes(monkeypatch):
    fake_session = FakeSession(attach_df_timing=False)
    fake_session.schema_table = _FakeSchemaTable("job_id", "HASH", 128, landing_partition_column="sub_job_id")
    monkeypatch.setattr(client_module.dldb, "connect", lambda db_uri, **kwargs: fake_session)

    client = WTGatewayClient(GatewayConfig(tables=TableConfig(serving_table="serving_test")))
    bucket = stable_hash("serving-job-123") % 128
    monkeypatch.setattr(
        client,
        "_list_existing_partitions_for_table",
        lambda table_name: [bucket],
    )

    summary = client.maintain_table_indexes("serving_test", all_partitions=True)

    assert summary["table_name"] == "serving_test"
    assert summary["table_role"] == "serving"
    assert summary["partitions"] == [bucket]
    assert [(item["column"], item["index_type"]) for item in summary["indexes_created"]] == [
        ("id", "BTREE"),
        ("job_id", "BTREE"),
        ("session_id", "BTREE"),
        ("created_at", "BTREE"),
        ("source_updated_at", "BTREE"),
        ("serving_updated_at", "BTREE"),
        ("dataset_type", "BITMAP"),
        ("is_terminal", "BITMAP"),
        ("is_trainable", "BITMAP"),
        ("is_session_completed", "BITMAP"),
        ("step_reward", "BTREE"),
        ("reward", "BTREE"),
        ("agent_model", "BTREE"),
        ("env_name", "BTREE"),
        ("tags", "LABEL_LIST"),
        ("group_id", "BTREE"),
        ("role", "BITMAP"),
        ("harness", "BITMAP"),
        ("weight_version", "BTREE"),
    ]
    assert fake_session.optimized_partitions == [
        {
            "table_name": "serving_test",
            "partition": bucket,
            "kwargs": {
                "cleanup_older_than": None,
                "delete_unverified": False,
                "retrain": False,
            },
        }
    ]


def test_landing_cleanup_only_skips_indexes_and_full_optimize(monkeypatch):
    fake_session = FakeSession(attach_df_timing=False)
    fake_session.schema_table = _FakeSchemaTable("job_id", "HASH", 128, landing_partition_column="sub_job_id")
    monkeypatch.setattr(client_module.dldb, "connect", lambda db_uri, **kwargs: fake_session)
    client = WTGatewayClient(GatewayConfig(tables=TableConfig(landing_table="landing_test")))
    bucket = stable_hash("job-123") % 128
    index_calls = []
    timing_logs = []

    def list_indices(table_name, partition=None):
        index_calls.append((table_name, partition))
        return []

    def capture_timing(api_name, timing, **kwargs):
        timing_logs.append({"api_name": api_name, "timing": timing, **kwargs})

    monkeypatch.setattr(fake_session, "list_indices", list_indices)
    monkeypatch.setattr(client, "_log_dldb_timing", capture_timing)
    retention = timedelta(hours=6)

    summary = client.maintain_table_indexes(
        "landing_test",
        partitions=["job-123"],
        cleanup_only=True,
        cleanup_older_than=retention,
        delete_unverified=True,
    )

    assert summary["partitions"] == [bucket]
    assert summary["cleanup_only"] is True
    assert summary["cleaned_up_partitions"] == [bucket]
    assert summary["optimized_partitions"] == []
    assert summary["indexes_created"] == []
    assert summary["errors"] == []
    assert index_calls == []
    assert fake_session.created_indexes == []
    assert fake_session.optimized_partitions == []
    assert fake_session.cleaned_up_partitions == [
        {
            "table_name": "landing_test",
            "partition": bucket,
            "kwargs": {
                "cleanup_older_than": retention,
                "delete_unverified": True,
            },
        }
    ]
    assert timing_logs == [
        {
            "api_name": "cleanup_old_versions",
            "timing": fake_session.last_call,
            "table_name": "landing_test",
            "extra": {
                "partition": bucket,
                "api": "maintain_table_indexes",
                "table_role": "landing",
                "cleanup_only": True,
            },
        }
    ]


def test_serving_cleanup_only_supports_all_materialized_partitions(monkeypatch):
    fake_session = FakeSession(attach_df_timing=False)
    fake_session.schema_table = _FakeSchemaTable("job_id", "HASH", 128)
    fake_session.existing_partitions = [7, 3]
    monkeypatch.setattr(client_module.dldb, "connect", lambda db_uri, **kwargs: fake_session)
    client = WTGatewayClient(GatewayConfig(tables=TableConfig(serving_table="serving_test")))

    summary = client.maintain_table_indexes("serving_test", all_partitions=True, cleanup_only=True)

    assert summary["partitions"] == [3, 7]
    assert summary["cleaned_up_partitions"] == [3, 7]
    assert [call["partition"] for call in fake_session.cleaned_up_partitions] == [3, 7]
    assert fake_session.created_indexes == []
    assert fake_session.optimized_partitions == []


def test_cleanup_only_records_partition_errors_and_continues(monkeypatch):
    fake_session = FakeSession(attach_df_timing=False)
    fake_session.schema_table = _FakeSchemaTable("job_id", "HASH", 128)
    fake_session.existing_partitions = [3, 7]
    monkeypatch.setattr(client_module.dldb, "connect", lambda db_uri, **kwargs: fake_session)
    client = WTGatewayClient(GatewayConfig(tables=TableConfig(serving_table="serving_test")))
    original_cleanup = fake_session.cleanup_old_versions

    def cleanup_old_versions(table_name, *, partition=None, **kwargs):
        if partition == 3:
            raise RuntimeError("cleanup failed")
        return original_cleanup(table_name, partition=partition, **kwargs)

    monkeypatch.setattr(fake_session, "cleanup_old_versions", cleanup_old_versions)

    summary = client.maintain_table_indexes("serving_test", all_partitions=True, cleanup_only=True)

    assert summary["cleaned_up_partitions"] == [7]
    assert summary["errors"] == [
        {
            "partition": 3,
            "action": "cleanup_old_versions",
            "error": "cleanup failed",
        }
    ]


def test_serving_index_maintenance_requires_explicit_partition_scope(monkeypatch):
    fake_session = FakeSession(attach_df_timing=False)
    fake_session.schema_table = _FakeSchemaTable("job_id", "HASH", 128, landing_partition_column="sub_job_id")
    monkeypatch.setattr(client_module.dldb, "connect", lambda db_uri, **kwargs: fake_session)

    client = WTGatewayClient(GatewayConfig(tables=TableConfig(serving_table="serving_test")))

    with pytest.raises(ValueError, match="explicit partitions or all_partitions=True"):
        client.maintain_table_indexes("serving_test")


def test_index_maintenance_rejects_custom_table(monkeypatch):
    fake_session = FakeSession(attach_df_timing=False)
    fake_session.schema_table = _FakeSchemaTable("job_id", "HASH", 128, landing_partition_column="sub_job_id")
    monkeypatch.setattr(client_module.dldb, "connect", lambda db_uri, **kwargs: fake_session)

    client = WTGatewayClient()

    with pytest.raises(ValueError, match="Unsupported index-maintenance table"):
        client.maintain_table_indexes("custom_trajectory_table", all_partitions=True)


def test_get_max_created_at_prunes_landing_hash_partition(monkeypatch):
    fake_session = FakeSession(attach_df_timing=False)
    fake_session.schema_table = _FakeSchemaTable("job_id", "HASH", 128, landing_partition_column="sub_job_id")
    _install_sub_job_env(monkeypatch)
    fake_session.rows["landing_test"] = [
        {
            "dataset_type": "RL",
            "job_id": "job-123",
            "sub_job_id": "job-123",
            "created_at": 100,
            "id": "rec-1",
        }
    ]
    monkeypatch.setattr(client_module.dldb, "connect", lambda db_uri, **kwargs: fake_session)

    client = WTGatewayClient(GatewayConfig(tables=TableConfig(landing_table="landing_test")))

    client.get_max_created_at("dataset_type = 'RL' AND job_id = 'job-123'")

    assert fake_session.last_filter_kwargs["partitions"] == [stable_hash("job-123") % 128]
    assert fake_session.last_filter_kwargs["order_by"] == "created_at"


def test_search_landing_prunes_job_id_hash_partition(monkeypatch):
    fake_session = FakeSession(attach_df_timing=False)
    fake_session.schema_table = _FakeSchemaTable("job_id", "HASH", 128, landing_partition_column="sub_job_id")
    _install_sub_job_env(monkeypatch)
    fake_session.rows["landing_test"] = [
        {
            "dataset_type": "RL",
            "job_id": "job-123",
            "sub_job_id": "job-123",
            "created_at": 100,
            "id": "rec-1",
        }
    ]
    monkeypatch.setattr(client_module.dldb, "connect", lambda db_uri, **kwargs: fake_session)

    client = WTGatewayClient(GatewayConfig(tables=TableConfig(landing_table="landing_test")))

    client.search("", table="landing_test", dataset_type="RL", where_sql="job_id = 'job-123'", limit=10)

    assert fake_session.last_filter_kwargs["partitions"] == [stable_hash("job-123") % 128]


def test_delete_landing_prunes_job_id_hash_partition(monkeypatch):
    fake_session = FakeSession(attach_df_timing=False)
    fake_session.schema_table = _FakeSchemaTable("job_id", "HASH", 128, landing_partition_column="sub_job_id")
    _install_sub_job_env(monkeypatch)
    fake_session.rows["landing_test"] = [
        {
            "dataset_type": "RL",
            "job_id": "job-123",
            "sub_job_id": "job-123",
            "created_at": 100,
            "id": "rec-1",
        }
    ]
    fake_session.existing_partitions = [stable_hash("job-123") % 128]
    monkeypatch.setattr(client_module.dldb, "connect", lambda db_uri, **kwargs: fake_session)

    client = WTGatewayClient(GatewayConfig(tables=TableConfig(landing_table="landing_test")))

    client.delete_landing("job_id = 'job-123'")

    assert fake_session.last_filter_kwargs["partitions"] == [stable_hash("job-123") % 128]
    assert fake_session.last_delete_kwargs["partition"] == stable_hash("job-123") % 128


def test_delete_landing_skips_never_materialized_buckets(monkeypatch):
    """A filter covering a job_id whose bucket was never written must not raise."""
    fake_session = FakeSession(attach_df_timing=False)
    fake_session.schema_table = _FakeSchemaTable("job_id", "HASH", 128, landing_partition_column="sub_job_id")
    _install_sub_job_env(monkeypatch)
    fake_session.rows["landing_test"] = [
        {
            "dataset_type": "RL",
            "job_id": "job-a",
            "sub_job_id": "job-a",
            "created_at": 100,
            "id": "rec-1",
        }
    ]
    fake_session.existing_partitions = [stable_hash("job-a") % 128]
    monkeypatch.setattr(client_module.dldb, "connect", lambda db_uri, **kwargs: fake_session)

    client = WTGatewayClient(GatewayConfig(tables=TableConfig(landing_table="landing_test")))

    # job-b's bucket was never materialized (e.g. only ever touched by a
    # partial upsert, which does not create buckets).
    client.delete_landing("job_id = 'job-a' OR job_id = 'job-b'")

    assert fake_session.last_delete_kwargs["partition"] == stable_hash("job-a") % 128
    assert fake_session.last_delete_kwargs["partition"] != stable_hash("job-b") % 128


def test_update_landing_converts_sub_job_id_partition_string_to_hash_bucket(monkeypatch):
    fake_session = FakeSession(attach_df_timing=False)
    fake_session.schema_table = _FakeSchemaTable("job_id", "HASH", 128, landing_partition_column="sub_job_id")
    fake_session.rows["landing_test"] = [
        {
            "dataset_type": "RL",
            "job_id": "job-123",
            "sub_job_id": "job-123",
            "created_at": 100,
            "id": "rec-1",
            "is_terminal": False,
        }
    ]
    monkeypatch.setattr(client_module.dldb, "connect", lambda db_uri, **kwargs: fake_session)

    client = WTGatewayClient(GatewayConfig(tables=TableConfig(landing_table="landing_test")))

    client.update_landing(
        filter_query="id = 'rec-1'",
        updates={"is_terminal": True},
        partition="job-123",
    )

    assert fake_session.last_update_kwargs["partition"] == stable_hash("job-123") % 128


def test_update_landing_adds_sub_job_id_filter_when_partition_string_is_raw_sub_job_id(monkeypatch):
    fake_session = FakeSession(attach_df_timing=False)
    fake_session.schema_table = _FakeSchemaTable("job_id", "HASH", 128, landing_partition_column="sub_job_id")
    fake_session.rows["landing_test"] = [
        {
            "dataset_type": "RL",
            "job_id": "job-123",
            "sub_job_id": "job-123",
            "created_at": 100,
            "id": "rec-1",
            "is_terminal": False,
        }
    ]
    monkeypatch.setattr(client_module.dldb, "connect", lambda db_uri, **kwargs: fake_session)

    client = WTGatewayClient(GatewayConfig(tables=TableConfig(landing_table="landing_test")))

    client.update_landing(
        filter_query="id = 'rec-1'",
        updates={"is_terminal": True},
        partition="job-123",
    )

    assert fake_session.last_update_kwargs["partition"] == stable_hash("job-123") % 128
    assert "sub_job_id = 'job-123'" in fake_session.last_update_kwargs["where"]


def test_update_landing_touches_source_time_without_mutating_input(monkeypatch):
    fake_session = FakeSession(attach_df_timing=False)
    fake_session.schema_table = _FakeSchemaTable("job_id", "HASH", 128, landing_partition_column="sub_job_id")
    monkeypatch.setattr(client_module.dldb, "connect", lambda db_uri, **kwargs: fake_session)
    monkeypatch.setattr(sdk_time, "now_ms", lambda: 1_800_000_000_123)
    _install_sub_job_env(monkeypatch)
    updates = {"is_trainable": True}

    client = WTGatewayClient(GatewayConfig(tables=TableConfig(landing_table="landing_test")))
    result = client.update_landing(
        "job_id = 'job-123' AND id = 'rec-1'",
        updates,
    )

    assert updates == {"is_trainable": True}
    assert fake_session.last_update_kwargs["values"] == {
        "is_trainable": True,
        "source_updated_at": 1_800_000_000_123,
    }
    assert result["updated_fields"] == ["is_trainable"]
    assert result["effective_updated_fields"] == ["is_trainable", "source_updated_at"]
    assert result["source_updated_at_touched"] is True


def test_update_landing_can_skip_source_touch_and_strictly_validates_flag(monkeypatch):
    fake_session = FakeSession(attach_df_timing=False)
    fake_session.schema_table = _FakeSchemaTable("job_id", "HASH", 128, landing_partition_column="sub_job_id")
    _install_sub_job_env(monkeypatch)
    monkeypatch.setattr(client_module.dldb, "connect", lambda db_uri, **kwargs: fake_session)
    client = WTGatewayClient(GatewayConfig(tables=TableConfig(landing_table="landing_test")))

    result = client.update_landing(
        "job_id = 'job-123' AND id = 'rec-1'",
        {"is_terminal": True},
        touch_source_updated_at=False,
    )
    assert fake_session.last_update_kwargs["values"] == {"is_terminal": True}
    assert result["source_updated_at_touched"] is False

    for invalid in (1, 0, "true", None):
        with pytest.raises(TypeError, match="must be a bool"):
            client.update_landing(
                "job_id = 'job-123' AND id = 'rec-1'",
                {"is_terminal": True},
                touch_source_updated_at=invalid,
            )


@pytest.mark.parametrize("field", ["source_updated_at", "serving_updated_at"])
def test_update_landing_rejects_sdk_managed_timestamp_fields(monkeypatch, field):
    fake_session = FakeSession(attach_df_timing=False)
    monkeypatch.setattr(client_module.dldb, "connect", lambda db_uri, **kwargs: fake_session)
    client = WTGatewayClient(GatewayConfig(tables=TableConfig(landing_table="landing_test")))

    with pytest.raises(ValueError, match="protected columns"):
        client.update_landing("id = 'rec-1'", {field: 123})

    assert fake_session.last_update_kwargs is None


def test_serving_ingest_stamps_copy_and_preserves_source_time(monkeypatch):
    fake_session = FakeSession(attach_df_timing=False)
    monkeypatch.setattr(client_module.dldb, "connect", lambda db_uri, **kwargs: fake_session)
    monkeypatch.setattr(sdk_time, "now_ms", lambda: 1_900_000_000_456)
    records = [
        ServingRecord(
            dataset_type="RL",
            id=f"serving-{index}",
            created_at=100 + index,
            source_updated_at=1_800_000_000_000 + index,
            serving_updated_at=99,
            job_id="job-123",
            messages='[{"role":"user","content":"hello"}]',
        )
        for index in range(2)
    ]
    client = WTGatewayClient(GatewayConfig(tables=TableConfig(serving_table="serving_test")))

    client.ingest_serving_batch(records)

    stored = fake_session.rows["serving_test"]
    assert [row["source_updated_at"] for row in stored] == [
        1_800_000_000_000,
        1_800_000_000_001,
    ]
    assert {row["serving_updated_at"] for row in stored} == {1_900_000_000_456}
    assert [record.serving_updated_at for record in records] == [99, 99]


def test_landing_ingest_validates_shard_binding_without_changing_valid_writes(
    monkeypatch,
):
    fake_session = FakeSession(attach_df_timing=False)
    monkeypatch.setattr(client_module.dldb, "connect", lambda db_uri, **kwargs: fake_session)
    client = WTGatewayClient(GatewayConfig(tables=TableConfig(landing_table="landing_test")))
    invalid = _make_landing_record().model_copy(
        update={"sub_job_id": "another-job#shard-1"}
    )

    with pytest.raises(ValueError, match="landing ingest requires sub_job_id"):
        client.ingest_landing(invalid)
    assert fake_session.rows == {}

    valid = _make_landing_record().model_copy(
        update={"sub_job_id": "job-123#shard-1"}
    )
    client.ingest_landing(valid)
    assert fake_session.rows["landing_test"][0]["sub_job_id"] == "job-123#shard-1"


def test_landing_ingest_enforces_null_serving_time_without_mutating_input(monkeypatch):
    fake_session = FakeSession(attach_df_timing=False)
    monkeypatch.setattr(client_module.dldb, "connect", lambda db_uri, **kwargs: fake_session)
    record = LandingRecord(
        dataset_type="RL",
        id="landing-1",
        created_at=100,
        source_updated_at=1_800_000_000_000,
        serving_updated_at=123,
        job_id="job-123",
    )
    client = WTGatewayClient(GatewayConfig(tables=TableConfig(landing_table="landing_test")))

    client.ingest_landing(record)

    assert fake_session.rows["landing_test"][0]["serving_updated_at"] is None
    assert record.serving_updated_at == 123


@pytest.mark.parametrize(
    ("method_name", "is_batch"),
    [
        ("ingest_landing", False),
        ("ingest_landing_batch", True),
        ("upsert_landing", False),
        ("upsert_landing_batch", True),
    ],
)
@pytest.mark.parametrize("touch_source_updated_at", [True, False])
def test_landing_writes_manage_source_time_without_mutating_inputs(
    monkeypatch,
    method_name,
    is_batch,
    touch_source_updated_at,
):
    fake_session = FakeSession(attach_df_timing=False)
    monkeypatch.setattr(client_module.dldb, "connect", lambda db_uri, **kwargs: fake_session)
    old_source_time = 1_800_000_000_000
    write_time = 1_900_000_000_456
    records = [
        LandingRecord(
            dataset_type="RL",
            id=f"landing-{index}",
            created_at=100,
            source_updated_at=old_source_time + index,
            serving_updated_at=123,
            job_id="job-123",
        )
        for index in range(2 if is_batch else 1)
    ]
    monkeypatch.setattr(sdk_time, "now_ms", lambda: write_time)
    client = WTGatewayClient(GatewayConfig(tables=TableConfig(landing_table="landing_test")))

    write_kwargs = (
        {} if touch_source_updated_at else {"touch_source_updated_at": False}
    )
    getattr(client, method_name)(
        records if is_batch else records[0],
        **write_kwargs,
    )

    stored = fake_session.rows["landing_test"]
    expected_source_times = (
        [write_time] * len(records)
        if touch_source_updated_at
        else [old_source_time + index for index in range(len(records))]
    )
    assert [row["source_updated_at"] for row in stored] == expected_source_times
    assert all(row["serving_updated_at"] is None for row in stored)
    assert [record.source_updated_at for record in records] == [
        old_source_time + index for index in range(len(records))
    ]
    assert all(record.serving_updated_at == 123 for record in records)


def test_landing_batch_object_refreshes_source_time(monkeypatch):
    fake_session = FakeSession(attach_df_timing=False)
    monkeypatch.setattr(client_module.dldb, "connect", lambda db_uri, **kwargs: fake_session)
    monkeypatch.setattr(sdk_time, "now_ms", lambda: 1_900_000_000_456)
    record = LandingRecord(
        dataset_type="RL",
        id="landing-1",
        created_at=100,
        source_updated_at=123,
        job_id="job-123",
    )
    batch = LandingRecordBatch(records=[record])
    client = WTGatewayClient(GatewayConfig(tables=TableConfig(landing_table="landing_test")))

    client.ingest_landing_batch(batch)

    assert fake_session.rows["landing_test"][0]["source_updated_at"] == 1_900_000_000_456
    assert batch.records[0].source_updated_at == 123


def test_landing_publish_time_normalization_reuses_already_clean_inputs(monkeypatch):
    fake_session = FakeSession(attach_df_timing=False)
    monkeypatch.setattr(client_module.dldb, "connect", lambda db_uri, **kwargs: fake_session)
    client = WTGatewayClient(GatewayConfig(tables=TableConfig(landing_table="landing_test")))
    record = LandingRecord(
        dataset_type="RL",
        id="landing-clean",
        created_at=100,
        source_updated_at=1_800_000_000_000,
        job_id="job-123",
    )
    records = [record]
    batch = LandingRecordBatch(records=records)

    assert client._without_serving_publish_time(record) is record
    assert client._without_serving_publish_time(records) is records
    assert client._without_serving_publish_time(batch) is batch


def test_landing_upsert_defaults_to_composite_match_key(monkeypatch):
    fake_session = FakeSession(attach_df_timing=False)
    monkeypatch.setattr(client_module.dldb, "connect", lambda db_uri, **kwargs: fake_session)
    client = WTGatewayClient(GatewayConfig(tables=TableConfig(landing_table="landing_test")))
    record = LandingRecord(
        dataset_type="RL",
        id="landing-1",
        created_at=100,
        source_updated_at=1_800_000_000_000,
        job_id="job-123",
        response='{"content":"first"}',
    )

    client.upsert_landing_batch([record])

    assert fake_session.last_upsert_kwargs["table_name"] == "landing_test"
    assert fake_session.last_upsert_kwargs["columns"] == ["job_id", "id"]
    assert fake_session.last_upsert_kwargs["datas"]["job_id"].iloc[0] == "job-123"


def test_landing_upsert_passes_through_custom_match_columns(monkeypatch):
    fake_session = FakeSession(attach_df_timing=False)
    monkeypatch.setattr(client_module.dldb, "connect", lambda db_uri, **kwargs: fake_session)
    client = WTGatewayClient(GatewayConfig(tables=TableConfig(landing_table="landing_test")))
    record = LandingRecord(
        dataset_type="RL",
        id="landing-1",
        session_id="session-1",
        created_at=100,
        source_updated_at=1_800_000_000_000,
        job_id="job-123",
    )

    client.upsert_landing(record, match_columns=("job_id", "session_id", "id"))

    assert fake_session.last_upsert_kwargs["columns"] == ["job_id", "session_id", "id"]


@pytest.mark.parametrize(
    ("touch_source_updated_at", "expected_source_updated_at"),
    [(True, 1_900_000_000_456), (False, 123)],
)
def test_landing_partial_upsert_submits_only_provided_columns(
    monkeypatch,
    touch_source_updated_at,
    expected_source_updated_at,
):
    fake_session = FakeSession(attach_df_timing=False)
    monkeypatch.setattr(client_module.dldb, "connect", lambda db_uri, **kwargs: fake_session)
    monkeypatch.setattr(sdk_time, "now_ms", lambda: 1_900_000_000_456)
    client = WTGatewayClient(GatewayConfig(tables=TableConfig(landing_table="landing_test")))
    fake_session.rows["landing_test"] = [
        {
            "job_id": "job-123",
            "id": "landing-1",
            "dataset_type": "RL",
            "dt": "1970-01-01",
            "created_at": 100,
            "source_updated_at": 1_700_000_000_000,
            "messages": '{"content":"wide"}',
            "is_terminal": False,
            "step_reward": 0.1,
        }
    ]
    record = LandingRecord(
        dataset_type="RL",
        id="landing-1",
        created_at=100,
        source_updated_at=123,
        job_id="job-123",
        is_terminal=True,
        step_reward=0.5,
    )
    other_key_record = LandingRecord(
        dataset_type="RL",
        id="landing-missing",
        created_at=100,
        source_updated_at=123,
        job_id="job-123",
        is_terminal=True,
        step_reward=0.5,
    )

    write_kwargs = (
        {} if touch_source_updated_at else {"touch_source_updated_at": False}
    )
    client.upsert_landing_batch(
        [record, other_key_record],
        insert_missing=False,
        **write_kwargs,
    )

    kwargs = fake_session.last_upsert_kwargs
    assert kwargs["insert_missing"] is False
    # Only explicitly provided columns plus match keys / source_updated_at are
    # submitted; created_at, dt, serving_updated_at and wide payload columns
    # (messages) are absent. sub_job_id rides along: the auto-derive validator
    # backfills it into model_fields_set so partial frames can hash-route.
    assert set(kwargs["datas"].columns) == {
        "dataset_type",
        "id",
        "job_id",
        "sub_job_id",
        "is_terminal",
        "step_reward",
        "source_updated_at",
    }
    # FakeSession models partial semantics: matched row keeps its wide column,
    # unmatched key is not inserted.
    stored = fake_session.rows["landing_test"]
    assert len(stored) == 1
    assert stored[0]["messages"] == '{"content":"wide"}'
    assert stored[0]["is_terminal"] is True
    assert stored[0]["step_reward"] == 0.5
    assert stored[0]["created_at"] == 100
    assert stored[0]["source_updated_at"] == expected_source_updated_at
    assert record.source_updated_at == 123
    assert other_key_record.source_updated_at == 123


@pytest.mark.parametrize("updated_reward", [0.5, None])
def test_landing_partial_upsert_groups_heterogeneous_field_sets(
    monkeypatch,
    updated_reward,
):
    fake_session = FakeSession(attach_df_timing=False)
    monkeypatch.setattr(client_module.dldb, "connect", lambda db_uri, **kwargs: fake_session)
    monkeypatch.setattr(sdk_time, "now_ms", lambda: 1_900_000_000_456)
    client = WTGatewayClient(GatewayConfig(tables=TableConfig(landing_table="landing_test")))
    fake_session.rows["landing_test"] = [
        {
            "job_id": "job-1",
            "id": "landing-1",
            "created_at": 100,
            "messages": '{"content":"first"}',
            "is_terminal": False,
            "step_reward": 0.1,
        },
        {
            "job_id": "job-1",
            "id": "landing-2",
            "created_at": 100,
            "messages": '{"content":"second"}',
            "is_terminal": False,
            "step_reward": 0.1,
        },
    ]
    records = [
        LandingRecord(
            dataset_type="RL",
            id="landing-1",
            created_at=999,
            source_updated_at=123,
            job_id="job-1",
            is_terminal=True,
        ),
        LandingRecord(
            dataset_type="RL",
            id="landing-2",
            created_at=999,
            source_updated_at=123,
            job_id="job-1",
            step_reward=updated_reward,
        ),
    ]

    client.upsert_landing_batch(records, insert_missing=False)

    assert len(fake_session.upsert_calls) == 2
    calls_by_id = {
        str(call["datas"]["id"].iloc[0]): call
        for call in fake_session.upsert_calls
    }
    terminal_columns = set(calls_by_id["landing-1"]["datas"].columns)
    reward_columns = set(calls_by_id["landing-2"]["datas"].columns)
    assert "is_terminal" in terminal_columns
    assert "step_reward" not in terminal_columns
    assert "step_reward" in reward_columns
    assert "is_terminal" not in reward_columns
    for columns in (terminal_columns, reward_columns):
        assert {"id", "job_id", "sub_job_id", "source_updated_at"} <= columns
        assert "created_at" not in columns
        assert "messages" not in columns

    stored = {row["id"]: row for row in fake_session.rows["landing_test"]}
    assert stored["landing-1"]["is_terminal"] is True
    assert stored["landing-1"]["step_reward"] == 0.1
    assert stored["landing-2"]["is_terminal"] is False
    if updated_reward is None:
        assert pd.isna(stored["landing-2"]["step_reward"])
    else:
        assert stored["landing-2"]["step_reward"] == updated_reward
    assert stored["landing-1"]["messages"] == '{"content":"first"}'
    assert stored["landing-2"]["messages"] == '{"content":"second"}'
    assert stored["landing-1"]["created_at"] == 100
    assert stored["landing-2"]["created_at"] == 100
    assert {row["source_updated_at"] for row in stored.values()} == {1_900_000_000_456}
    assert [record.source_updated_at for record in records] == [123, 123]


def test_landing_partial_upsert_rejects_duplicate_keys_across_field_sets(monkeypatch):
    fake_session = FakeSession(attach_df_timing=False)
    monkeypatch.setattr(client_module.dldb, "connect", lambda db_uri, **kwargs: fake_session)
    client = WTGatewayClient(GatewayConfig(tables=TableConfig(landing_table="landing_test")))
    records = [
        LandingRecord(
            dataset_type="RL", id="landing-1", created_at=100, job_id="job-1",
            is_terminal=True,
        ),
        LandingRecord(
            dataset_type="RL", id="landing-1", created_at=100, job_id="job-1",
            step_reward=0.5,
        ),
    ]

    with pytest.raises(ValueError, match="duplicate match keys"):
        client.upsert_landing_batch(records, insert_missing=False)

    assert fake_session.upsert_calls == []


def test_serving_partial_upsert_patches_only_provided_columns(monkeypatch):
    fake_session = FakeSession(attach_df_timing=False)
    monkeypatch.setattr(client_module.dldb, "connect", lambda db_uri, **kwargs: fake_session)
    monkeypatch.setattr(sdk_time, "now_ms", lambda: 1_900_000_000_789)
    client = WTGatewayClient(GatewayConfig(tables=TableConfig(serving_table="serving_test")))
    fake_session.rows["serving_test"] = [
        {
            "dataset_type": "RL",
            "id": "serving-1",
            "job_id": "job-123",
            "sub_job_id": "job-123#original",
            "created_at": 100,
            "dt": "1970-01-01",
            "source_updated_at": 1_700_000_000_000,
            "serving_updated_at": 1_800_000_000_000,
            "analysis": '{"score":0.1}',
            "training_results": '{"status":"old"}',
            "response": '{"content":"wide response"}',
            "messages": '{"content":"wide messages"}',
        }
    ]
    record = ServingRecord(
        dataset_type="RL",
        id="serving-1",
        created_at=999,
        dt="2099-01-01",
        source_updated_at=123,
        serving_updated_at=456,
        job_id="job-123",
        sub_job_id="job-123#placeholder",
        analysis='{"score":0.9}',
        training_results='{"status":"complete"}',
    )

    client.upsert_serving(record, insert_missing=False)

    kwargs = fake_session.last_upsert_kwargs
    assert kwargs["insert_missing"] is False
    assert set(kwargs["datas"].columns) == {
        "dataset_type",
        "id",
        "job_id",
        "analysis",
        "training_results",
        "serving_updated_at",
    }
    stored = fake_session.rows["serving_test"][0]
    assert stored["analysis"] == '{"score":0.9}'
    assert stored["training_results"] == '{"status":"complete"}'
    assert stored["response"] == '{"content":"wide response"}'
    assert stored["messages"] == '{"content":"wide messages"}'
    assert stored["created_at"] == 100
    assert stored["dt"] == "1970-01-01"
    assert stored["source_updated_at"] == 1_700_000_000_000
    assert stored["sub_job_id"] == "job-123#original"
    assert stored["serving_updated_at"] == 1_900_000_000_789
    assert record.created_at == 999
    assert record.source_updated_at == 123
    assert record.serving_updated_at == 456
    assert record.sub_job_id == "job-123#placeholder"


def test_serving_partial_upsert_batch_ignores_missing_keys(monkeypatch):
    fake_session = FakeSession(attach_df_timing=False)
    monkeypatch.setattr(client_module.dldb, "connect", lambda db_uri, **kwargs: fake_session)
    monkeypatch.setattr(sdk_time, "now_ms", lambda: 1_900_000_000_790)
    client = WTGatewayClient(GatewayConfig(tables=TableConfig(serving_table="serving_test")))
    fake_session.rows["serving_test"] = [
        {
            "dataset_type": "RL",
            "id": f"serving-{index}",
            "job_id": "job-123",
            "analysis": '{"score":0.1}',
            "training_results": '{"status":"old"}',
            "response": '{"content":"wide"}',
        }
        for index in range(2)
    ]
    records = [
        ServingRecord(
            dataset_type="RL",
            id=record_id,
            created_at=100,
            job_id="job-123",
            analysis='{"score":0.9}',
            training_results=None,
            serving_updated_at=456,
        )
        for record_id in ("serving-0", "serving-1", "serving-missing")
    ]

    client.upsert_serving_batch(records, insert_missing=False)

    stored = fake_session.rows["serving_test"]
    assert len(stored) == 2
    assert {row["id"] for row in stored} == {"serving-0", "serving-1"}
    assert {row["analysis"] for row in stored} == {'{"score":0.9}'}
    assert all(row["training_results"] is None for row in stored)
    assert {row["serving_updated_at"] for row in stored} == {1_900_000_000_790}
    assert all(row["response"] == '{"content":"wide"}' for row in stored)
    assert [record.serving_updated_at for record in records] == [456, 456, 456]


def test_serving_partial_upsert_rejects_heterogeneous_field_sets(monkeypatch):
    fake_session = FakeSession(attach_df_timing=False)
    monkeypatch.setattr(client_module.dldb, "connect", lambda db_uri, **kwargs: fake_session)
    client = WTGatewayClient(GatewayConfig(tables=TableConfig(serving_table="serving_test")))
    records = [
        ServingRecord(
            dataset_type="RL",
            id="serving-1",
            created_at=100,
            job_id="job-123",
            analysis='{"score":0.9}',
        ),
        ServingRecord(
            dataset_type="RL",
            id="serving-2",
            created_at=100,
            job_id="job-123",
            training_results='{"status":"complete"}',
        ),
    ]

    with pytest.raises(ValueError, match="partial serving upsert.*same set of fields"):
        client.upsert_serving_batch(records, insert_missing=False)

    assert fake_session.last_upsert_kwargs is None


def test_landing_full_upsert_default_keeps_legacy_contract(monkeypatch):
    fake_session = FakeSession(attach_df_timing=False)
    monkeypatch.setattr(client_module.dldb, "connect", lambda db_uri, **kwargs: fake_session)
    client = WTGatewayClient(GatewayConfig(tables=TableConfig(landing_table="landing_test")))
    record = LandingRecord(
        dataset_type="RL",
        id="landing-1",
        created_at=100,
        source_updated_at=1_800_000_000_000,
        job_id="job-123",
    )

    client.upsert_landing(record)

    kwargs = fake_session.last_upsert_kwargs
    # insert_missing kwarg not passed through on the default path.
    assert kwargs["insert_missing"] is None
    # Full-schema frame: unset optional columns are submitted as nulls.
    assert "messages" in kwargs["datas"].columns
    assert "created_at" in kwargs["datas"].columns


def test_serving_upsert_uses_composite_match_key_and_refreshes_publish_time(monkeypatch):
    fake_session = FakeSession(attach_df_timing=False)
    monkeypatch.setattr(client_module.dldb, "connect", lambda db_uri, **kwargs: fake_session)
    publish_times = iter([1_900_000_000_001, 1_900_000_000_002])
    monkeypatch.setattr(sdk_time, "now_ms", lambda: next(publish_times))
    client = WTGatewayClient(GatewayConfig(tables=TableConfig(serving_table="serving_test")))

    original = ServingRecord(
        dataset_type="RL",
        id="serving-1",
        created_at=100,
        source_updated_at=1_800_000_000_000,
        serving_updated_at=123,
        job_id="job-123",
        response='{"content":"first"}',
    )
    replacement = original.model_copy(update={"response": '{"content":"second"}'})

    client.upsert_serving(original)
    client.upsert_serving(replacement)

    assert fake_session.last_upsert_kwargs["table_name"] == "serving_test"
    assert fake_session.last_upsert_kwargs["columns"] == ["job_id", "id"]
    assert fake_session.last_upsert_kwargs["insert_missing"] is None
    assert list(fake_session.last_upsert_kwargs["datas"].columns) == SERVING_SCHEMA.names
    assert (
        fake_session.last_upsert_kwargs["datas"]["response"].dtype.pyarrow_dtype
        == JSON_TYPE
    )
    assert len(fake_session.rows["serving_test"]) == 1
    stored = fake_session.rows["serving_test"][0]
    assert stored["response"] == '{"content":"second"}'
    assert stored["source_updated_at"] == 1_800_000_000_000
    assert stored["serving_updated_at"] == 1_900_000_000_002
    assert original.serving_updated_at == replacement.serving_updated_at == 123


def test_serving_upsert_batch_uses_one_publish_time(monkeypatch):
    fake_session = FakeSession(attach_df_timing=False)
    captured = _capture_logger(monkeypatch, client_module)
    monkeypatch.setattr(client_module.dldb, "connect", lambda db_uri, **kwargs: fake_session)
    monkeypatch.setattr(sdk_time, "now_ms", lambda: 1_900_000_000_456)
    client = WTGatewayClient(
        GatewayConfig(
            tables=TableConfig(serving_table="serving_test"),
            enable_dldb_timing_logs=True,
        )
    )
    records = [
        ServingRecord(
            dataset_type="RL",
            id=f"serving-{index}",
            created_at=100 + index,
            source_updated_at=1_800_000_000_000 + index,
            serving_updated_at=index,
            job_id="job-123",
        )
        for index in range(2)
    ]

    client.upsert_serving_batch(ServingRecordBatch(records=records))

    stored = fake_session.rows["serving_test"]
    assert {row["serving_updated_at"] for row in stored} == {1_900_000_000_456}
    assert [record.serving_updated_at for record in records] == [0, 1]
    assert any(
        "dldb_timing api=upsert" in message
        and "table_name=serving_test" in message
        and "input_rows=2" in message
        for message in captured
    )


@pytest.mark.parametrize("legacy_blob_manifest", [None, []])
def test_serving_upsert_does_not_revalidate_constructed_legacy_records(
    monkeypatch, legacy_blob_manifest
):
    fake_session = FakeSession(attach_df_timing=False)
    monkeypatch.setattr(client_module.dldb, "connect", lambda db_uri, **kwargs: fake_session)
    monkeypatch.setattr(sdk_time, "now_ms", lambda: 1_900_000_000_456)
    client = WTGatewayClient(
        GatewayConfig(
            tables=TableConfig(serving_table="serving_test"),
            serving_only=True,
        )
    )
    record = ServingRecord.model_construct(
        dataset_type="RL",
        id="legacy-serving",
        created_at=100,
        job_id="dataset#harness",
        sub_job_id="dataset#harness",
        dt=None,
        source_updated_at=None,
        serving_updated_at=123,
        messages='{"image_url":{"url":"s3://legacy/blob"}}',
        blob_manifest=legacy_blob_manifest,
        tags=[],
    )

    client.upsert_serving_batch([record])

    stored = fake_session.rows["serving_test"][0]
    assert pd.isna(stored["dt"])
    assert pd.isna(stored["source_updated_at"])
    if legacy_blob_manifest is None:
        assert pd.isna(stored["blob_manifest"])
    else:
        assert list(stored["blob_manifest"]) == []
    assert stored["serving_updated_at"] == 1_900_000_000_456


def test_serving_upsert_batch_validates_job_id_duplicate_ids_and_empty_input(monkeypatch):
    fake_session = FakeSession(attach_df_timing=False)
    monkeypatch.setattr(client_module.dldb, "connect", lambda db_uri, **kwargs: fake_session)
    client = WTGatewayClient(GatewayConfig(tables=TableConfig(serving_table="serving_test")))
    valid = ServingRecord(
        dataset_type="RL",
        id="serving-1",
        created_at=100,
        source_updated_at=1_800_000_000_000,
        job_id="job-123",
    )

    client.upsert_serving_batch([])
    assert fake_session.last_upsert_kwargs is None

    missing_job = valid.model_copy(update={"id": "missing-job", "job_id": None})
    with pytest.raises(ValueError, match="non-empty job_id"):
        client.upsert_serving(missing_job)

    with pytest.raises(ValueError, match="duplicate match keys"):
        client.upsert_serving_batch(
            ServingRecordBatch(records=[valid, valid.model_copy()])
        )

    assert fake_session.last_upsert_kwargs is None


def test_pull_data_keeps_dt_partition_cond_for_dt_tables(monkeypatch):
    fake_session = FakeSession(attach_df_timing=False)
    fake_session.schema_table = _FakeSchemaTable("dt")
    monkeypatch.setattr(client_module.dldb, "connect", lambda db_uri, **kwargs: fake_session)

    client = WTGatewayClient(
        GatewayConfig(
            tables=TableConfig(landing_table="landing_test"),
            dldb_model="metrics",
        )
    )

    client.pull_data(
        "RL",
        where_sql="job_id = 'job-123' AND is_terminal = True",
        start_time=1773772800,
        end_time=1773859200,
        limit=100,
    )

    assert fake_session.last_filter_kwargs["partitions"] is None
    assert "dt >=" in fake_session.last_filter_kwargs["partition_cond"]


def test_env_config_manager_logs_timing_and_returns_summary(monkeypatch):
    summary = {
        "model": "metrics",
        "total_calls": 4,
        "total_errors": 0,
        "total_latency_seconds_sum": 0.2,
        "total_rows": 4,
        "total_bytes": 1024,
        "by_api": {"add": {"calls_total": 1}, "filter": {"calls_total": 1}},
    }
    fake_session = FakeSession(attach_df_timing=True, shutdown_result=summary)
    captured = _capture_logger(monkeypatch, env_manager_module)
    connect_kwargs = {}

    def fake_connect(db_uri, **kwargs):
        connect_kwargs["db_uri"] = db_uri
        connect_kwargs.update(kwargs)
        return fake_session

    monkeypatch.setattr(env_manager_module.dldb, "connect", fake_connect)
    monkeypatch.setenv("WT_SDK_ENV_CONFIG_DB_URI", "s3://test-env-config")

    manager = EnvConfigManager(
        table_name="wt_env_config",
        dldb_model="metrics",
        enable_dldb_timing_logs=True,
    )

    manager.save_config(
        {
            "env_name": "CartPole-v1",
            "env_id": "env-001",
            "job_id": "job-001",
            "group_id": "group-1",
            "env_params": {"gravity": 9.8},
            "image": "cartpole:latest",
            "finished": False,
        }
    )
    configs = manager.get_env_configs(limit=10, offset=0)
    manager.update_config("env-001", {"finished": True})
    manager.delete_config("env-001")
    returned = manager.close()

    assert connect_kwargs["model"] == "metrics"
    assert connect_kwargs["db_uri"] == "s3://test-env-config"
    assert len(configs) == 1
    assert returned == summary
    assert fake_session.filter_calls
    assert all(call["checkout_latest"] is True for call in fake_session.filter_calls)
    assert any("dldb_timing api=add" in message for message in captured)
    assert any("dldb_timing api=filter" in message for message in captured)
    assert any("dldb_timing api=update" in message for message in captured)
    assert any("dldb_timing api=delete" in message for message in captured)
    assert any("dldb_metrics_summary" in message for message in captured)


def test_env_config_manager_allows_stale_snapshot_override(monkeypatch):
    fake_session = FakeSession(attach_df_timing=True)

    monkeypatch.setattr(
        env_manager_module.dldb,
        "connect",
        lambda db_uri, **kwargs: fake_session,
    )

    manager = EnvConfigManager(table_name="wt_env_config")
    manager.save_config(
        {
            "env_name": "CartPole-v1",
            "env_id": "env-001",
            "job_id": "job-001",
            "finished": False,
        }
    )

    configs = manager.get_env_configs(
        limit=10,
        offset=0,
        filter_query="env_id = 'env-001'",
        checkout_latest=False,
    )

    assert len(configs) == 1
    assert fake_session.filter_calls[-1]["checkout_latest"] is False


def test_env_config_manager_round_trips_metadata_fields(monkeypatch):
    fake_session = FakeSession(attach_df_timing=False)
    monkeypatch.setattr(
        env_manager_module.dldb,
        "connect",
        lambda db_uri, **kwargs: fake_session,
    )
    manager = EnvConfigManager(table_name="env_test")
    metadata = {
        "description": "CartPole control environment",
        "primary_category": "control",
        "secondary_category": "classic",
        "env_meta_data": '{"version":"v1"}',
        "is_successed": True,
    }

    manager.save_config(
        {
            "env_name": "CartPole-v1",
            "env_id": "env-001",
            "job_id": "job-001",
            **metadata,
        }
    )

    paged = manager.get_env_configs(limit=10)
    all_configs = manager.get_all_env_configs()
    assert paged[0]["description"] == metadata["description"]
    assert all_configs[0]["primary_category"] == "control"
    assert all_configs[0]["secondary_category"] == "classic"
    assert all_configs[0]["env_meta_data"] == '{"version":"v1"}'
    assert all_configs[0]["is_successed"] is True

    manager.upsert_config(
        {
            "env_name": "CartPole-v1",
            "env_id": "env-001",
            "description": "Updated description",
            "primary_category": "rl",
            "secondary_category": "control",
            "env_meta_data": "updated-metadata",
            "is_successed": False,
        }
    )
    updated = manager.get_env_configs(limit=1)[0]
    assert updated["description"] == "Updated description"
    assert updated["primary_category"] == "rl"
    assert updated["secondary_category"] == "control"
    assert updated["env_meta_data"] == "updated-metadata"
    assert updated["is_successed"] is False


# ==================== Job splitting: sub_job_id behavior ====================


def _make_split_landing_client(monkeypatch, sub_job_ids):
    fake_session = FakeSession(attach_df_timing=False)
    fake_session.schema_table = _FakeSchemaTable("job_id", "HASH", 128, landing_partition_column="sub_job_id")
    env = _install_sub_job_env(monkeypatch, sub_job_ids)
    monkeypatch.setattr(client_module.dldb, "connect", lambda db_uri, **kwargs: fake_session)
    client = WTGatewayClient(GatewayConfig(tables=TableConfig(landing_table="landing_test")))
    return fake_session, env, client


def test_query_data_rewrites_split_job_filter_to_all_shard_buckets(monkeypatch):
    shards = ["job-split#a1", "job-split#b2"]
    fake_session, _, client = _make_split_landing_client(
        monkeypatch, {"job-split": shards}
    )
    fake_session.rows["landing_test"] = [
        {
            "dataset_type": "RL",
            "job_id": "job-split",
            "sub_job_id": shard,
            "created_at": 100,
            "id": f"rec-{index}",
        }
        for index, shard in enumerate(shards)
    ]

    result = client.query_data("job_id = 'job-split'")

    assert [record["id"] for record in result] == ["rec-0", "rec-1"]
    assert fake_session.last_filter_kwargs["partitions"] == sorted(
        stable_hash(shard) % 128 for shard in shards
    )
    assert "sub_job_id IN ('job-split#a1', 'job-split#b2')" in (
        fake_session.last_filter_kwargs["query"]
    )
    assert "job_id = 'job-split'" in fake_session.last_filter_kwargs["query"]


def test_query_data_leaves_explicit_sub_job_id_filters_untouched(monkeypatch):
    fake_session, env, client = _make_split_landing_client(
        monkeypatch, {"job-split": ["job-split#a1", "job-split#b2"]}
    )
    fake_session.rows["landing_test"] = [
        {
            "dataset_type": "RL",
            "job_id": "job-split",
            "sub_job_id": "job-split#a1",
            "created_at": 100,
            "id": "rec-0",
        }
    ]

    client.query_data("job_id = 'job-split' AND sub_job_id = 'job-split#a1'")

    # An explicit shard predicate must skip env resolution entirely.
    assert env.requested_job_ids == []
    assert fake_session.last_filter_kwargs["partitions"] == [
        stable_hash("job-split#a1") % 128
    ]
    assert "sub_job_id IN" not in fake_session.last_filter_kwargs["query"]


def test_resolve_sub_jobs_returns_and_caches_shards(monkeypatch):
    _, env, client = _make_split_landing_client(
        monkeypatch, {"job-split": ["job-split#a1", "job-split#b2"]}
    )

    assert client.resolve_sub_jobs("job-split") == ["job-split#a1", "job-split#b2"]
    # Cached: the second call must not hit the env manager again.
    assert client.resolve_sub_jobs("job-split") == ["job-split#a1", "job-split#b2"]
    assert env.requested_job_ids == ["job-split"]

    # Non-split jobs (no env row) resolve to a self-referencing list.
    assert client.resolve_sub_jobs("job-plain") == ["job-plain"]

    with pytest.raises(ValueError, match="non-empty string"):
        client.resolve_sub_jobs("  ")


def test_landing_record_auto_derives_sub_job_id(monkeypatch):
    record = _make_landing_record()
    assert record.sub_job_id == "job-123"

    explicit = _make_landing_record().model_copy(update={"sub_job_id": "job-123#s9"})
    assert explicit.sub_job_id == "job-123#s9"


def test_upsert_landing_rejects_foreign_sub_job_id(monkeypatch):
    fake_session = FakeSession(attach_df_timing=False)
    monkeypatch.setattr(client_module.dldb, "connect", lambda db_uri, **kwargs: fake_session)
    client = WTGatewayClient(GatewayConfig(tables=TableConfig(landing_table="landing_test")))

    foreign = _make_landing_record().model_copy(update={"sub_job_id": "other-job#s1"})
    with pytest.raises(ValueError, match="sub_job_id"):
        client.upsert_landing(foreign)

    missing = _make_landing_record().model_copy(update={"sub_job_id": None})
    with pytest.raises(ValueError, match="sub_job_id"):
        client.upsert_landing(missing)

    assert fake_session.last_upsert_kwargs is None


def test_update_landing_protects_sub_job_id(monkeypatch):
    fake_session = FakeSession(attach_df_timing=False)
    monkeypatch.setattr(client_module.dldb, "connect", lambda db_uri, **kwargs: fake_session)
    client = WTGatewayClient(GatewayConfig(tables=TableConfig(landing_table="landing_test")))

    with pytest.raises(ValueError, match="protected columns"):
        client.update_landing("id = 'rec-1'", {"sub_job_id": "job-123#s1"})

    assert fake_session.last_update_kwargs is None
