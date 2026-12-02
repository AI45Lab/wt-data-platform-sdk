from types import SimpleNamespace

import pandas as pd
import pytest

from scripts.ops import migrate_serving_job_ids as script
from wt_sdk.models import ServingRecord
from wt_sdk.trajectory_stats.aggregation import aggregate_category_metrics
from wt_sdk.trajectory_stats.categories import parse_delivery_category
from wt_sdk.trajectory_stats.schemas import CATEGORY_TRAJECTORY_STATS_UPSERT_KEYS
from wt_sdk.trajectory_stats.session_metrics import compute_session_metrics


OLD_JOB = "cvefactory_0918_claude_glm53a3#claude-code#glm-5.3-a3#202611191724"
NEW_JOB = "selfdev#claudecode#glm-5.3#exploit#202611191724#nisonghao0918"


def serving_record(row_id="row-1"):
    record = ServingRecord(
        id=row_id,
        dataset_type="rlhf",
        created_at=123,
        source_updated_at=456,
        serving_updated_at=789,
        job_id=OLD_JOB,
        sub_job_id=OLD_JOB,
        job_name=OLD_JOB,
        meta_json='{"retained":true}',
        tags=script.derive_tags(OLD_JOB),
    )
    return record.model_copy(
        update={"search_text": script.build_search_text(record, record.tags)}
    )


def session_row(job_id, session_id, tokens):
    return compute_session_metrics(
        job_id,
        session_id,
        [
            {
                "job_id": job_id,
                "session_id": session_id,
                "step_id": 1,
                "meta_json": {"prompt_tokens": tokens, "completion_tokens": 0},
                "response": {"role": "assistant", "content": []},
                "messages": [{"role": "user", "content": "request"}],
            }
        ],
        updated_at_ms=123,
    )


def category_key(row):
    return tuple(row[column] for column in CATEGORY_TRAJECTORY_STATS_UPSERT_KEYS)


class FakeServingClient:
    def __init__(self, rows):
        self.config = SimpleNamespace(tables=SimpleNamespace(serving_table="wt_serving"))
        self.rows = rows

    def export_data_batches(
        self, *, table, filter_query, batch_size, deserialize_json
    ):
        assert table == "wt_serving"
        assert deserialize_json is False
        matching = [
            job_id for job_id in self.rows if filter_query == script.exact_job_filter(job_id)
        ]
        assert len(matching) == 1
        rows = sorted(self.rows[matching[0]], key=lambda record: record.id)
        for start in range(0, len(rows), batch_size):
            yield pd.DataFrame(
                [record.model_dump() for record in rows[start : start + batch_size]]
            )


class FakeStatsStore:
    def __init__(self, session_rows):
        self.session_rows = [dict(row) for row in session_rows]
        self.category_rows = aggregate_category_metrics(
            self.session_rows, updated_at_ms=1
        )
        self.session_writes = []
        self.category_writes = []
        self.category_deletes = []
        self.session_deletes = []

    def list_session_rows_for_job(self, job_id):
        return [
            dict(row) for row in self.session_rows if row["job_id"] == job_id
        ]

    def list_session_rows(self):
        return [dict(row) for row in self.session_rows]

    def list_category_rows(self):
        return [dict(row) for row in self.category_rows]

    def upsert_session_rows(self, rows):
        materialized = [dict(row) for row in rows]
        self.session_writes.append(materialized)
        by_key = {
            (row["job_id"], row["session_id"]): row for row in self.session_rows
        }
        by_key.update(
            {(row["job_id"], row["session_id"]): row for row in materialized}
        )
        self.session_rows = list(by_key.values())
        return len(materialized)

    def delete_session_rows_for_job(self, job_id):
        self.session_deletes.append(job_id)
        self.session_rows = [
            row for row in self.session_rows if row["job_id"] != job_id
        ]

    def upsert_category_rows(self, rows):
        materialized = [dict(row) for row in rows]
        self.category_writes.append(materialized)
        by_key = {category_key(row): row for row in self.category_rows}
        by_key.update({category_key(row): row for row in materialized})
        self.category_rows = list(by_key.values())
        return len(materialized)

    def delete_category_rows(self, keys):
        materialized = list(keys)
        self.category_deletes.append(materialized)
        self.category_rows = [
            row for row in self.category_rows if category_key(row) not in materialized
        ]
        return len(materialized)


def test_serving_transform_rewrites_all_job_identity_fields_and_derived_text():
    source = serving_record()

    migrated, skipped, matches, mismatches = script.verify_and_migrate_batch(
        [source],
        old_job_id=OLD_JOB,
        new_job_id=NEW_JOB,
        new_tags=script.derive_tags(NEW_JOB),
        already_present_ids=set(),
        verify_only=False,
    )

    assert skipped == 0
    assert matches == 1
    assert mismatches == 0
    assert len(migrated) == 1
    result = migrated[0]
    assert result.job_id == NEW_JOB
    assert result.sub_job_id == NEW_JOB
    assert result.job_name == NEW_JOB
    assert result.tags == ["selfdev", "claudecode", "glm-5.3", "exploit"]
    assert result.search_text == '{"retained":true}\nrlhf\n' + "\n".join(result.tags)
    assert result.meta_json == source.meta_json
    assert result.created_at == source.created_at
    assert result.source_updated_at == source.source_updated_at


def test_stale_historical_search_text_is_reported_and_rebuilt_from_current_fields():
    source = serving_record().model_copy(
        update={
            "meta_json": '{"retained":true,"eval":{"new":true}}',
            "search_text": "stale derived text",
        }
    )

    migrated, _, processed, mismatches = script.verify_and_migrate_batch(
        [source],
        old_job_id=OLD_JOB,
        new_job_id=NEW_JOB,
        new_tags=script.derive_tags(NEW_JOB),
        already_present_ids=set(),
        verify_only=False,
    )

    assert processed == 1
    assert mismatches == 1
    assert migrated[0].meta_json == source.meta_json
    assert migrated[0].search_text.startswith(source.meta_json)


def test_full_serving_verification_detects_any_changed_field():
    source = serving_record()
    migrated, _, _, _ = script.verify_and_migrate_batch(
        [source],
        old_job_id=OLD_JOB,
        new_job_id=NEW_JOB,
        new_tags=script.derive_tags(NEW_JOB),
        already_present_ids=set(),
        verify_only=False,
    )
    client = FakeServingClient({OLD_JOB: [source], NEW_JOB: migrated})

    assert script.verify_migrated_rows(
        client,
        "wt_serving",
        OLD_JOB,
        NEW_JOB,
        script.derive_tags(NEW_JOB),
        20,
    ) == 1

    client.rows[NEW_JOB] = [
        migrated[0].model_copy(update={"serving_updated_at": 1000})
    ]
    assert script.verify_migrated_rows(
        client,
        "wt_serving",
        OLD_JOB,
        NEW_JOB,
        script.derive_tags(NEW_JOB),
        20,
    ) == 1

    client.rows[NEW_JOB] = [
        migrated[0].model_copy(update={"job_name": "incorrect"})
    ]
    with pytest.raises(RuntimeError, match="job_name"):
        script.verify_migrated_rows(
            client,
            "wt_serving",
            OLD_JOB,
            NEW_JOB,
            script.derive_tags(NEW_JOB),
            20,
        )


def test_stats_migration_copies_metrics_and_converges_only_affected_categories():
    other_new_job = NEW_JOB + "#other"
    unrelated_job = "other#claudecode#model#task#20261101"
    rows = [
        session_row(OLD_JOB, "s1", 10),
        session_row(OLD_JOB, "s2", 20),
        session_row(other_new_job, "retained", 30),
        session_row(unrelated_job, "unrelated", 40),
    ]
    store = FakeStatsStore(rows)
    unrelated_key = parse_delivery_category(unrelated_job).key
    unrelated_before = next(
        row for row in store.category_rows if category_key(row) == unrelated_key
    )

    result = script.migrate_trajectory_stats(
        store,
        old_job_id=OLD_JOB,
        new_job_id=NEW_JOB,
        execute=True,
        delete_old=True,
        updated_at_ms=999,
    )

    assert result == {
        "old_count": 2,
        "already_present": 0,
        "upserted": 2,
        "deleted_old": 2,
        "categories_upserted": 1,
        "categories_deleted": 1,
    }
    assert store.list_session_rows_for_job(OLD_JOB) == []
    new_rows = store.list_session_rows_for_job(NEW_JOB)
    assert {row["session_id"] for row in new_rows} == {"s1", "s2"}
    assert all(row["classification_status"] == "VALID" for row in new_rows)
    assert all(row["dataset"] == "selfdev" for row in new_rows)
    assert all(row["harness"] == "claudecode" for row in new_rows)
    assert all(row["model"] == "glm-5.3" for row in new_rows)
    assert all(row["task_type"] == "exploit" for row in new_rows)
    assert all(row["updated_at_ms"] == 123 for row in new_rows)
    assert store.session_deletes == [OLD_JOB]

    categories = {category_key(row): row for row in store.category_rows}
    assert parse_delivery_category(OLD_JOB).key not in categories
    new_category = categories[parse_delivery_category(NEW_JOB).key]
    assert new_category["delivered_session_count"] == 3
    assert new_category["total_tokens_mean"] == 20.0
    assert new_category["updated_at_ms"] == 999
    assert categories[unrelated_key] == unrelated_before


def test_stats_dry_run_and_foreign_target_fail_without_writes():
    rows = [session_row(OLD_JOB, "s1", 10)]
    dry_store = FakeStatsStore(rows)

    result = script.migrate_trajectory_stats(
        dry_store,
        old_job_id=OLD_JOB,
        new_job_id=NEW_JOB,
        execute=False,
        delete_old=False,
        updated_at_ms=999,
    )

    assert result["old_count"] == 1
    assert dry_store.session_writes == []
    assert dry_store.session_deletes == []
    assert dry_store.category_writes == []
    assert dry_store.category_deletes == []

    foreign_store = FakeStatsStore(rows + [session_row(NEW_JOB, "foreign", 20)])
    with pytest.raises(RuntimeError, match="foreign session metrics"):
        script.migrate_trajectory_stats(
            foreign_store,
            old_job_id=OLD_JOB,
            new_job_id=NEW_JOB,
            execute=True,
            delete_old=True,
            updated_at_ms=999,
        )
    assert foreign_store.session_writes == []
    assert foreign_store.session_deletes == []
    assert foreign_store.category_writes == []
    assert foreign_store.category_deletes == []


def test_stats_migration_is_never_allowed_for_test_profile():
    with pytest.raises(SystemExit) as exc_info:
        script.main(["--profile", "test", "--migrate-stats"])
    assert exc_info.value.code == 2
