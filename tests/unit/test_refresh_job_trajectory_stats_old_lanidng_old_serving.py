import pytest

from scripts.trajectory_stats import (
    refresh_job_trajectory_stats_old_lanidng_old_serving as script,
)
from wt_sdk.trajectory_stats.service import TrajectoryStatsUpdate


JOB_ID = "cybergym#claudecode#glm-5.3#挖掘#level1"
UPDATED_AT_MS = 1_700_000_000_000
PRODUCTION_DB_URI = "s3://new-production"
STORAGE_OPTIONS = {"endpoint": "legacy-endpoint"}


def _install_fakes(
    monkeypatch,
    *,
    serving_rows=(),
    sessions_updated=0,
    category_update=None,
    backfill_error=None,
    store_error=None,
):
    events = []
    profiles = []
    connections = []
    read_calls = []
    backfill_calls = []
    category_calls = []
    timestamp_calls = []
    stores = []

    class FakeTables:
        def __init__(self, *, profile):
            profiles.append(profile)
            self.serving_db_uri = PRODUCTION_DB_URI

    class FakeLegacy:
        def __init__(self):
            self.shutdown_called = False

        def shutdown(self):
            self.shutdown_called = True
            events.append("shutdown_legacy")

    legacy = FakeLegacy()

    class FakeStore:
        def __init__(self, db_uri):
            if store_error is not None:
                raise store_error
            self.db_uri = db_uri
            self.ready = False
            self.closed = False
            stores.append(self)

        def verify_ready(self):
            self.ready = True
            events.append("verify_ready")

        def close(self):
            self.closed = True
            events.append("close_store")

    def connect(db_uri, *, storage_options):
        connections.append((db_uri, storage_options))
        return legacy

    def read_rows(session, table_name, columns, **kwargs):
        assert session is legacy
        read_calls.append((table_name, columns, kwargs))
        events.append("read_serving")
        return list(serving_rows)

    def backfill(session, table_name, delivered, store, **kwargs):
        assert session is legacy
        backfill_calls.append((table_name, list(delivered), store, kwargs))
        events.append("backfill")
        if backfill_error is not None:
            raise backfill_error
        return sessions_updated

    def rebuild(store, *, updated_at_ms):
        category_calls.append((store, updated_at_ms))
        events.append("rebuild_category")
        return category_update or TrajectoryStatsUpdate()

    def now_ms():
        timestamp_calls.append(None)
        return UPDATED_AT_MS

    monkeypatch.setattr(script, "TableConfig", FakeTables)
    monkeypatch.setattr(script, "TrajectoryStatsStore", FakeStore)
    monkeypatch.setattr(script.dldb, "connect", connect)
    monkeypatch.setattr(
        script,
        "storage_options_for",
        lambda db_uri: STORAGE_OPTIONS if db_uri == script.LEGACY_DB_URI else None,
    )
    monkeypatch.setattr(script, "_read_rows", read_rows)
    monkeypatch.setattr(script, "_backfill_delivered_sessions", backfill)
    monkeypatch.setattr(script, "rebuild_category_table", rebuild)
    monkeypatch.setattr(script.sdk_time, "now_ms", now_ms)
    return {
        "legacy": legacy,
        "stores": stores,
        "profiles": profiles,
        "connections": connections,
        "read_calls": read_calls,
        "backfill_calls": backfill_calls,
        "category_calls": category_calls,
        "timestamp_calls": timestamp_calls,
        "events": events,
    }


def test_refresh_job_uses_legacy_source_production_store_and_fixed_pages(
    monkeypatch, capsys
):
    serving_rows = [
        {"id": "2", "job_id": JOB_ID, "session_id": "s2"},
        {"id": "1", "job_id": JOB_ID, "session_id": "s1"},
        {"id": "1-duplicate", "job_id": JOB_ID, "session_id": "s1"},
    ]
    fakes = _install_fakes(
        monkeypatch,
        serving_rows=serving_rows,
        sessions_updated=2,
        category_update=TrajectoryStatsUpdate(
            categories_upserted=3,
            categories_deleted=1,
        ),
    )

    result = script.refresh_job(f"  {JOB_ID}  ", batch_size=25)

    assert result == TrajectoryStatsUpdate(
        sessions_updated=2,
        categories_upserted=3,
        categories_deleted=1,
    )
    assert fakes["profiles"] == ["production"]
    assert script.LEGACY_DB_URI == "s3://wind-tunnel-dldb"
    assert script.LEGACY_SERVING_TABLE == "wind_tunnel_serving"
    assert script.LEGACY_LANDING_TABLE == "wind_tunnel_landing"
    assert fakes["connections"] == [(script.LEGACY_DB_URI, STORAGE_OPTIONS)]
    assert fakes["read_calls"] == [
        (
            script.LEGACY_SERVING_TABLE,
            ["id", "job_id", "session_id"],
            {"query": f"job_id = '{JOB_ID}'"},
        )
    ]
    store = fakes["stores"][0]
    assert store.db_uri == PRODUCTION_DB_URI
    assert store.ready is True
    assert fakes["backfill_calls"] == [
        (
            script.LEGACY_LANDING_TABLE,
            [(JOB_ID, "s1"), (JOB_ID, "s2")],
            store,
            {
                "updated_at_ms": UPDATED_AT_MS,
                "batch_size": 25,
                "session_query_batch_size": 500,
                "scan_batch_size": 100,
            },
        )
    ]
    assert fakes["category_calls"] == [(store, UPDATED_AT_MS)]
    assert fakes["events"] == [
        "verify_ready",
        "read_serving",
        "backfill",
        "rebuild_category",
        "close_store",
        "shutdown_legacy",
    ]
    assert store.closed is True
    assert fakes["legacy"].shutdown_called is True
    output = capsys.readouterr().out
    assert "2 distinct delivered sessions" in output
    assert "updated 2 session rows" in output
    assert "upserted 3 categories" in output
    assert "deleted 1 stale categories" in output


def test_empty_delivered_set_skips_landing_and_category(monkeypatch):
    fakes = _install_fakes(
        monkeypatch,
        serving_rows=[{"id": "1", "job_id": JOB_ID, "session_id": None}],
    )
    monkeypatch.setattr(
        script,
        "_backfill_delivered_sessions",
        lambda *args, **kwargs: pytest.fail("empty delivery must not scan landing"),
    )
    monkeypatch.setattr(
        script,
        "rebuild_category_table",
        lambda *args, **kwargs: pytest.fail("empty delivery must not rebuild categories"),
    )

    result = script.refresh_job(JOB_ID)

    assert result == TrajectoryStatsUpdate()
    assert fakes["backfill_calls"] == []
    assert fakes["category_calls"] == []
    assert fakes["timestamp_calls"] == []
    assert fakes["events"] == [
        "verify_ready",
        "read_serving",
        "close_store",
        "shutdown_legacy",
    ]


def test_processing_failure_closes_store_and_legacy(monkeypatch):
    fakes = _install_fakes(
        monkeypatch,
        serving_rows=[{"id": "1", "job_id": JOB_ID, "session_id": "s1"}],
        backfill_error=RuntimeError("legacy landing failed"),
    )

    with pytest.raises(RuntimeError, match="legacy landing failed"):
        script.refresh_job(JOB_ID)

    assert fakes["category_calls"] == []
    assert fakes["stores"][0].closed is True
    assert fakes["legacy"].shutdown_called is True


def test_store_construction_failure_shuts_down_legacy(monkeypatch):
    fakes = _install_fakes(
        monkeypatch,
        store_error=RuntimeError("store unavailable"),
    )

    with pytest.raises(RuntimeError, match="store unavailable"):
        script.refresh_job(JOB_ID)

    assert fakes["stores"] == []
    assert fakes["read_calls"] == []
    assert fakes["legacy"].shutdown_called is True


@pytest.mark.parametrize(
    "argv",
    [
        ["--job-id", "   "],
        ["--job-id", JOB_ID, "--batch-size", "0"],
        ["--job-id", JOB_ID, "--batch-size", "-1"],
    ],
)
def test_invalid_cli_arguments_fail_before_connecting(monkeypatch, argv):
    def fail(*args, **kwargs):
        raise AssertionError("invalid arguments must not connect or refresh")

    monkeypatch.setattr(script.dldb, "connect", fail)
    monkeypatch.setattr(script, "refresh_job", fail)

    with pytest.raises(SystemExit) as exc_info:
        script.main(argv)

    assert exc_info.value.code == 2
