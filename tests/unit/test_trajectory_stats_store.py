from types import SimpleNamespace

import pandas as pd
import pyarrow as pa
import pytest
from dldb.utils import stable_hash

from wt_sdk.config import (
    DEFAULT_CATEGORY_TRAJECTORY_STATS_TABLE,
    DEFAULT_SESSION_TRAJECTORY_METRICS_TABLE,
)
from wt_sdk.trajectory_stats.schemas import (
    CATEGORY_TRAJECTORY_STATS_SCHEMA,
    SESSION_TRAJECTORY_METRICS_SCHEMA,
)
from wt_sdk.trajectory_stats.store import TrajectoryStatsStore


class FakeSession:
    def __init__(self):
        session_record = SimpleNamespace(
            partition_column="job_id",
            partition_type="HASH",
            partitions=128,
        )
        category_record = SimpleNamespace(
            partition_column="",
            partition_type="",
            partitions=-1,
        )
        self.schema_table = {
            DEFAULT_SESSION_TRAJECTORY_METRICS_TABLE: session_record,
            DEFAULT_CATEGORY_TRAJECTORY_STATS_TABLE: category_record,
        }
        self.schemas = {
            DEFAULT_SESSION_TRAJECTORY_METRICS_TABLE: SESSION_TRAJECTORY_METRICS_SCHEMA,
            DEFAULT_CATEGORY_TRAJECTORY_STATS_TABLE: CATEGORY_TRAJECTORY_STATS_SCHEMA,
        }
        self.upserts = []
        self.deletes = []
        self.filter_rows = []
        self.filter_calls = []
        self.filter_error = None
        self.shutdown_called = False

    def table_exists(self, table_name):
        return table_name in self.schemas

    def get_schema(self, table_name):
        return self.schemas[table_name]

    def filter(
        self,
        table_name,
        *,
        query,
        limit=None,
        checkout_latest,
        columns=None,
        partitions=None,
    ):
        self.filter_calls.append(
            {
                "table_name": table_name,
                "query": query,
                "limit": limit,
                "checkout_latest": checkout_latest,
                "columns": columns,
                "partitions": partitions,
            }
        )
        if self.filter_error is not None:
            raise self.filter_error
        return pd.DataFrame(self.filter_rows)

    def upsert(self, table_name, *, columns, datas):
        self.upserts.append((table_name, columns, datas))

    def delete(self, table_name, query):
        self.deletes.append((table_name, query))

    def shutdown(self):
        self.shutdown_called = True


def make_store(monkeypatch, session=None, db_uri="s3://stats"):
    fake = session or FakeSession()
    captured = {}

    def connect(uri, **kwargs):
        captured["uri"] = uri
        captured["kwargs"] = kwargs
        return fake

    monkeypatch.setattr("wt_sdk.trajectory_stats.store.dldb.connect", connect)
    monkeypatch.setattr(
        "wt_sdk.trajectory_stats.store.storage_options_for",
        lambda uri, s3: {"endpoint": "test"} if uri.startswith("s3://") else None,
    )
    return TrajectoryStatsStore(db_uri), fake, captured


def test_store_uses_one_serving_db_and_never_creates_tables(monkeypatch):
    store, session, captured = make_store(monkeypatch)

    store.verify_ready()

    assert captured["uri"] == "s3://stats"
    assert captured["kwargs"] == {"storage_options": {"endpoint": "test"}}
    assert store.session_table == DEFAULT_SESSION_TRAJECTORY_METRICS_TABLE
    assert store.category_table == DEFAULT_CATEGORY_TRAJECTORY_STATS_TABLE
    assert not hasattr(session, "create_table")


def test_session_and_category_upserts_use_their_composite_keys(monkeypatch):
    store, session, _ = make_store(monkeypatch)
    session_row = {
        "job_id": "job-a",
        "session_id": "s1",
        "classification_status": "INVALID_JOB_ID",
        "dataset": None,
        "harness": None,
        "model": None,
        "task_type": None,
        "level": "",
        "total_tokens": None,
        "total_tokens_status": "MISSING",
        "total_tokens_reason": "TOKEN_USAGE_MISSING",
        "total_steps": 1,
        "total_steps_status": "VALID",
        "total_steps_reason": None,
        "tool_calls": 0,
        "tool_calls_status": "VALID",
        "tool_calls_reason": None,
        "updated_at_ms": 10,
    }

    assert store.upsert_session_rows([session_row]) == 1
    assert store.upsert_session_rows([]) == 0

    table_name, keys, frame = session.upserts[0]
    assert table_name == DEFAULT_SESSION_TRAJECTORY_METRICS_TABLE
    assert keys == ["job_id", "session_id"]
    assert (
        pa.Table.from_pandas(
            frame,
            schema=SESSION_TRAJECTORY_METRICS_SCHEMA,
            preserve_index=False,
        ).schema
        == SESSION_TRAJECTORY_METRICS_SCHEMA
    )
    assert frame.iloc[0]["tool_calls"] == 0


def test_delete_categories_escapes_exact_keys_without_full_table_delete(monkeypatch):
    store, session, _ = make_store(monkeypatch)

    deleted = store.delete_category_rows(
        [("cybergym", "claudecode", "model'o", "挖掘", "level1")]
    )

    assert deleted == 1
    table_name, query = session.deletes[0]
    assert table_name == DEFAULT_CATEGORY_TRAJECTORY_STATS_TABLE
    assert "model = 'model''o'" in query
    assert query.startswith("(dataset = 'cybergym'")
    assert "1 = 1" not in query


def test_job_scoped_session_read_and_delete_use_exact_escaped_job_id(monkeypatch):
    store, session, _ = make_store(monkeypatch)
    session.filter_rows = [{"job_id": "job'o", "session_id": "s1"}]

    assert store.list_session_rows_for_job(" job'o ") == [
        {"job_id": "job'o", "session_id": "s1"}
    ]
    assert session.filter_calls[-1] == {
        "table_name": DEFAULT_SESSION_TRAJECTORY_METRICS_TABLE,
        "query": "job_id = 'job''o'",
        "limit": None,
        "checkout_latest": True,
        "columns": None,
        "partitions": [stable_hash("job'o") % 128],
    }

    store.delete_session_rows_for_job(" job'o ")
    assert session.deletes[-1] == (
        DEFAULT_SESSION_TRAJECTORY_METRICS_TABLE,
        "job_id = 'job''o'",
    )


def test_selected_session_reads_use_exact_ids_and_job_buckets(monkeypatch):
    store, session, _ = make_store(monkeypatch)

    store.list_session_rows_for_sessions(
        [("job'o", "s2"), ("job'o", "s1"), ("job-b", "s3")]
    )

    assert [call["query"] for call in session.filter_calls] == [
        "job_id = 'job''o' AND session_id IN ('s1', 's2')",
        "job_id = 'job-b' AND session_id IN ('s3')",
    ]
    assert [call["partitions"] for call in session.filter_calls] == [
        [stable_hash("job'o") % 128],
        [stable_hash("job-b") % 128],
    ]


def test_category_scoped_read_filters_exact_escaped_keys(monkeypatch):
    store, session, _ = make_store(monkeypatch)
    key = ("cybergym", "claudecode", "model'o", "挖掘", "level1")

    store.list_session_rows_for_categories([key])

    assert len(session.filter_calls) == 1
    call = session.filter_calls[0]
    assert "model = 'model''o'" in call["query"]
    assert call["query"].startswith("(dataset = 'cybergym'")
    assert call["partitions"] is None
    assert call["checkout_latest"] is True


def test_job_scoped_session_read_treats_unmaterialized_bucket_as_empty(monkeypatch):
    store, session, _ = make_store(monkeypatch)
    session.filter_error = ValueError("partition 42 does not exist")

    assert store.list_session_rows_for_job("missing") == []
    assert session.deletes == []


@pytest.mark.parametrize("job_id", ["", "  ", None])
def test_job_scoped_session_mutation_rejects_blank_job_id(monkeypatch, job_id):
    store, session, _ = make_store(monkeypatch)

    with pytest.raises(ValueError, match="non-empty"):
        store.delete_session_rows_for_job(job_id)
    assert session.deletes == []


def test_list_session_rows_normalizes_pandas_nulls(monkeypatch):
    store, session, _ = make_store(monkeypatch)
    session.filter_rows = [
        {
            "job_id": "job-a",
            "session_id": "s1",
            "total_tokens": pd.NA,
            "total_steps": 2,
        }
    ]

    assert store.list_session_rows() == [
        {
            "job_id": "job-a",
            "session_id": "s1",
            "total_tokens": None,
            "total_steps": 2,
        }
    ]


def test_get_session_metrics_prunes_bucket_and_filters_exact_ids(monkeypatch):
    store, session, _ = make_store(monkeypatch)
    session.filter_rows = [
        {
            "job_id": "job'o",
            "session_id": "session'1",
            "total_tokens": pd.NA,
            "total_steps": 0,
            "tool_calls": pd.NA,
        }
    ]

    assert store.get_session_metrics(" job'o ", " session'1 ") == {
        "job_id": "job'o",
        "session_id": "session'1",
        "total_tokens": None,
        "total_steps": 0,
        "tool_calls": None,
    }
    assert session.filter_calls == [
        {
            "table_name": DEFAULT_SESSION_TRAJECTORY_METRICS_TABLE,
            "query": "job_id = 'job''o' AND session_id = 'session''1'",
            "columns": [
                "job_id",
                "session_id",
                "total_tokens",
                "total_steps",
                "tool_calls",
            ],
            "limit": 1,
            "checkout_latest": True,
            "partitions": [stable_hash("job'o") % 128],
        }
    ]


def test_get_session_metrics_returns_none_for_empty_or_unmaterialized_bucket(
    monkeypatch,
):
    store, session, _ = make_store(monkeypatch)

    assert store.get_session_metrics("job-a", "missing") is None

    session.filter_error = ValueError("partition 42 does not exist")
    assert store.get_session_metrics("job-a", "missing") is None


@pytest.mark.parametrize(
    "error",
    [
        RuntimeError("storage unavailable"),
        ValueError("partition metadata is invalid"),
    ],
)
def test_get_session_metrics_propagates_real_query_errors(monkeypatch, error):
    store, session, _ = make_store(monkeypatch)
    session.filter_error = error

    with pytest.raises(type(error), match=str(error)):
        store.get_session_metrics("job-a", "session-a")


@pytest.mark.parametrize("job_id, session_id", [("", "s1"), ("job", "  ")])
def test_get_session_metrics_rejects_blank_ids(monkeypatch, job_id, session_id):
    store, session, _ = make_store(monkeypatch)

    with pytest.raises(ValueError, match="must not be blank"):
        store.get_session_metrics(job_id, session_id)
    assert session.filter_calls == []


def test_trajectory_stats_store_is_publicly_exported():
    from wt_sdk.trajectory_stats import TrajectoryStatsStore as PublicStore

    assert PublicStore is TrajectoryStatsStore


def test_missing_or_mismatched_table_fails_closed(monkeypatch):
    store, session, _ = make_store(monkeypatch)
    del session.schemas[DEFAULT_CATEGORY_TRAJECTORY_STATS_TABLE]

    with pytest.raises(ValueError, match="does not exist"):
        store.verify_ready()

    session.schemas[DEFAULT_CATEGORY_TRAJECTORY_STATS_TABLE] = (
        CATEGORY_TRAJECTORY_STATS_SCHEMA
    )
    session.schemas[DEFAULT_SESSION_TRAJECTORY_METRICS_TABLE] = (
        CATEGORY_TRAJECTORY_STATS_SCHEMA
    )
    with pytest.raises(ValueError, match="schema does not match"):
        store.verify_ready()


def test_close_shuts_down_shared_connection(monkeypatch):
    store, session, _ = make_store(monkeypatch)

    store.close()

    assert session.shutdown_called is True
