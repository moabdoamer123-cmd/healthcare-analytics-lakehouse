"""Incremental extraction (Issue 4) and incremental Silver (Issue 17).

These tests exercise the production helpers directly:

* ``lakehouse_io.source_query`` builds the watermark predicate;
* ``lakehouse_io.watermark_boundary`` implements the first-run fallback and the
  overlap window;
* ``lakehouse_io.read_watermark`` / ``record_watermark`` keep an append-only,
  newest-wins watermark history;
* ``lakehouse_io.latest_bronze(..., run_id=...)`` restricts Silver to the keys
  of the current Bronze batch, and returns zero rows when that batch is empty;
* ``lakehouse_io.stale_keys`` / ``prune_to_keys`` only delete keys that were
  reprocessed and are no longer valid;
* ``02_silver_ingestion.reconcile_counts`` accounts by key set instead of row
  arithmetic, which is the only valid check once Silver is incremental.
"""

from datetime import datetime, timedelta
from pathlib import Path

import pytest
from pyspark.sql import functions as F

PROJECT_ROOT = Path(__file__).resolve().parents[1]

BRONZE_SCHEMA = (
    "patient_id int, first_name string, _ingestion_run_id string, "
    "_ingested_at timestamp, _row_hash long"
)


def bronze_frame(spark, rows):
    return spark.createDataFrame(rows, BRONZE_SCHEMA)


class TestSourceQuery:
    def test_full_extract_has_no_watermark_predicate(self, lakehouse_io):
        query = lakehouse_io.source_query("patients")
        assert "WHERE" not in query
        assert "_source_updated_at" not in query

    def test_incremental_extract_bounds_the_window_and_projects_the_watermark(
        self, lakehouse_io
    ):
        query = lakehouse_io.source_query(
            "patients",
            since=datetime(2026, 1, 2, 3, 4, 5),
            until=datetime(2026, 1, 2, 4, 0, 0),
            include_watermark=True,
        )
        assert '"updated_at" >= TIMESTAMP \'2026-01-02 03:04:05.000000\'' in query
        assert '"updated_at" <  TIMESTAMP \'2026-01-02 04:00:00.000000\'' in query
        assert '"updated_at" AS "_source_updated_at"' in query
        assert '"raw"."patients"' in query

    def test_watermark_is_not_part_of_the_projection_by_default(self, lakehouse_io):
        query = lakehouse_io.source_query("billing", since="2026-02-01T00:00:00")
        assert '"updated_at" >= TIMESTAMP \'2026-02-01 00:00:00.000000\'' in query
        assert "_source_updated_at" not in query

    def test_until_only_bounds_the_upper_edge(self, lakehouse_io):
        query = lakehouse_io.source_query(
            "patients", until=datetime(2026, 3, 1, 0, 0, 0)
        )
        assert '"updated_at" <  TIMESTAMP \'2026-03-01 00:00:00.000000\'' in query


class TestWatermarkBoundary:
    def test_first_run_returns_none_so_the_caller_reads_everything(self, lakehouse_io):
        assert lakehouse_io.watermark_boundary(None) is None

    def test_lookback_starts_the_window_before_the_recorded_watermark(self, lakehouse_io):
        boundary = lakehouse_io.watermark_boundary(
            datetime(2026, 5, 10, 12, 0, 0), lookback_seconds=300
        )
        assert boundary == datetime(2026, 5, 10, 11, 55, 0)

    def test_zero_lookback_is_a_strict_boundary(self, lakehouse_io):
        marker = datetime(2026, 5, 10, 12, 0, 0)
        assert lakehouse_io.watermark_boundary(marker, lookback_seconds=0) == marker

    def test_iso_string_is_accepted(self, lakehouse_io):
        boundary = lakehouse_io.watermark_boundary("2026-05-10T12:00:00", lookback_seconds=60)
        assert boundary == datetime(2026, 5, 10, 11, 59, 0)


WATERMARK_SCHEMA = (
    "table_name string, watermark timestamp, run_id string, recorded_at timestamp"
)


class TestWatermarkStore:
    """Read side of the append-only watermark history.

    A Spark temp view is used because the local Windows Hadoop install cannot
    create a filesystem-backed table; ``tableExists`` and the ordering SQL under
    test are still the production code.
    """

    @pytest.fixture
    def store(self, spark, lakehouse_io, monkeypatch):
        view = "watermarks_probe"
        monkeypatch.setattr(lakehouse_io, "qualified", lambda namespace, name: view)
        spark.createDataFrame([], WATERMARK_SCHEMA).createOrReplaceTempView(view)

        def seed(rows):
            spark.createDataFrame(rows, WATERMARK_SCHEMA).createOrReplaceTempView(view)

        yield lakehouse_io, seed
        spark.catalog.dropTempView(view)

    def test_read_returns_none_when_nothing_recorded(self, store, spark):
        lakehouse_io, _ = store

        assert lakehouse_io.read_watermark(spark, "patients") is None

    def test_newest_recorded_watermark_wins(self, store, spark):
        lakehouse_io, seed = store
        seed(
            [
                ("patients", datetime(2026, 1, 1), "run-1", datetime(2026, 1, 1, 0, 5)),
                ("patients", datetime(2026, 1, 2), "run-2", datetime(2026, 1, 2, 0, 5)),
            ]
        )

        assert lakehouse_io.read_watermark(spark, "patients") == datetime(2026, 1, 2)

    def test_history_is_per_table(self, store, spark):
        lakehouse_io, seed = store
        seed([("patients", datetime(2026, 1, 1), "run-1", datetime(2026, 1, 1, 0, 5))])

        assert lakehouse_io.read_watermark(spark, "billing") is None


class TestWatermarkWrite:
    """Write side: `record_watermark` must append, never overwrite."""

    class RecordingSpark:
        def __init__(self):
            self.statements = []

        def sql(self, statement):
            self.statements.append(statement)

    def test_none_watermark_is_not_stored(self, lakehouse_io, monkeypatch):
        monkeypatch.setattr(lakehouse_io, "ensure_watermark_table", lambda *a, **k: None)
        recorder = self.RecordingSpark()

        lakehouse_io.record_watermark(recorder, "patients", None, "run-1")

        assert recorder.statements == []

    def test_watermark_is_appended_to_the_shared_table(self, lakehouse_io, monkeypatch):
        monkeypatch.setattr(lakehouse_io, "ensure_watermark_table", lambda *a, **k: None)
        recorder = self.RecordingSpark()

        lakehouse_io.record_watermark(
            recorder, "patients", datetime(2026, 1, 2, 3, 4, 5), "run-1"
        )

        statement = recorder.statements[0]
        assert statement.startswith("INSERT INTO")
        assert lakehouse_io.WATERMARKS_TABLE in statement
        assert "'patients'" in statement
        assert "TIMESTAMP '2026-01-02 03:04:05.000000'" in statement
        assert "current_timestamp()" in statement
        assert "OVERWRITE" not in statement

    def test_quotes_in_names_are_escaped(self, lakehouse_io, monkeypatch):
        monkeypatch.setattr(lakehouse_io, "ensure_watermark_table", lambda *a, **k: None)
        recorder = self.RecordingSpark()

        lakehouse_io.record_watermark(
            recorder, "pat'ients", datetime(2026, 1, 2), "run-'1"
        )

        assert "'pat''ients'" in recorder.statements[0]
        assert "'run-''1'" in recorder.statements[0]


class TestRunScopedBronze:
    @pytest.fixture
    def latest(self, spark, lakehouse_io, catalog, monkeypatch):
        monkeypatch.setattr(lakehouse_io, "qualified", catalog.qualified)

        def load(df, run_id=None):
            catalog.register(lakehouse_io.BRONZE, "patients", df)
            return lakehouse_io.latest_bronze(spark, "patients", "patient_id", run_id=run_id)

        return load

    def test_only_keys_from_the_batch_are_returned(self, latest, spark):
        df = bronze_frame(
            spark,
            [
                (1, "Old", "run-001", datetime(2026, 1, 1), 10),
                (1, "New", "run-002", datetime(2026, 1, 2), 10),
                (2, "Untouched", "run-001", datetime(2026, 1, 1), 20),
            ],
        )

        rows = latest(df, run_id="run-002").collect()

        assert [r["patient_id"] for r in rows] == [1]
        assert rows[0]["first_name"] == "New"

    def test_unknown_run_returns_no_rows(self, latest, spark):
        df = bronze_frame(
            spark,
            [
                (1, "Old", "run-001", datetime(2026, 1, 1), 10),
                (1, "New", "run-002", datetime(2026, 1, 2), 10),
                (2, "Other", "run-001", datetime(2026, 1, 1), 20),
            ],
        )

        result = latest(df, run_id="run-999")

        assert result.count() == 0

    def test_full_snapshot_when_no_run_id_is_given(self, latest, spark):
        df = bronze_frame(
            spark,
            [
                (1, "Old", "run-001", datetime(2026, 1, 1), 10),
                (1, "New", "run-002", datetime(2026, 1, 2), 10),
            ],
        )

        assert latest(df, run_id=None).count() == 1


class TestScopedPruning:
    def test_stale_keys_are_affected_minus_still_valid(self, spark, lakehouse_io):
        affected = spark.createDataFrame([(1,), (2,), (3,)], ["patient_id"])
        valid = spark.createDataFrame([(1,), (3,)], ["patient_id"])

        stale = {r[0] for r in lakehouse_io.stale_keys(affected, valid, "patient_id").collect()}

        assert stale == {2}

    def test_nothing_is_stale_when_every_affected_key_is_valid(self, spark, lakehouse_io):
        affected = spark.createDataFrame([(1,), (2,)], ["patient_id"])

        assert lakehouse_io.stale_keys(affected, affected, "patient_id").count() == 0

    def test_null_keys_never_prune(self, spark, lakehouse_io):
        affected = spark.createDataFrame([(None,), (1,)], ["patient_id"])
        valid = spark.createDataFrame([(1,)], ["patient_id"])

        assert lakehouse_io.stale_keys(affected, valid, "patient_id").count() == 0


class TestBronzeWindowDedup:
    """Step 4: a shared `_source_updated_at` must not re-append the same rows."""

    def _frame(self, spark, rows):
        return spark.createDataFrame(
            rows, "patient_id int, _source_updated_at timestamp, _row_hash long"
        )

    def test_same_window_is_appended_once_and_replayed_window_appends_zero(
        self, spark, bronze, lakehouse_io, monkeypatch
    ):
        table = "patients"
        view = "bronze_patients_step4"
        columns = ["patient_id", lakehouse_io.WATERMARK_ALIAS, "_row_hash"]
        monkeypatch.setattr(bronze.lh, "qualified", lambda namespace, name: view)
        monkeypatch.setattr(bronze.lh, "table_exists", lambda s, namespace, name: True)
        monkeypatch.setattr(bronze.lh, "table_columns", lambda s, namespace, name: columns)

        same_instant = datetime(2026, 1, 1, 0, 0, 0)
        until = datetime(2026, 1, 2, 0, 0, 0)
        query = lakehouse_io.source_query(
            table,
            since=same_instant,
            until=until,
            include_watermark=True,
        )
        assert '"updated_at" >= TIMESTAMP \'2026-01-01 00:00:00.000000\'' in query
        assert '"updated_at" <  TIMESTAMP \'2026-01-02 00:00:00.000000\'' in query

        # Bronze table exists but is empty: the first window appends both rows.
        spark.createDataFrame(
            [],
            "patient_id int, _source_updated_at timestamp, _row_hash long",
        ).createOrReplaceTempView(view)
        first_batch = self._frame(
            spark,
            [(1, same_instant, 100), (2, same_instant, 200)],
        )
        first_new = bronze.filter_already_ingested(
            first_batch, bronze.existing_versions(spark, table)
        )
        assert first_new.count() == 2
        first_new.createOrReplaceTempView(view)

        # Second read of the same window: both rows are already in Bronze.
        replay_batch = self._frame(
            spark,
            [(1, same_instant, 100), (2, same_instant, 200)],
        )
        second_new = bronze.filter_already_ingested(
            replay_batch, bronze.existing_versions(spark, table)
        )
        assert second_new.count() == 0
        spark.catalog.dropTempView(view)


def test_append_evolves_an_existing_bronze_schema(spark, lakehouse_io, monkeypatch):
    target = "lakehouse.bronze.patients"
    incoming_schema = "patient_id STRING, deleted_at TIMESTAMP"

    class InMemoryCatalog:
        def __init__(self):
            self.tables = {
                target: spark.createDataFrame([("existing",)], "patient_id STRING")
            }
            self.alters = []

        def table(self, name):
            return self.tables[name]

        def sql(self, statement):
            self.alters.append(statement)
            column = statement.split(" ADD COLUMN `", 1)[1].split("`", 1)[0]
            data_type = next(
                field.dataType
                for field in incoming.schema.fields
                if field.name == column
            )
            self.tables[target] = self.tables[target].withColumn(
                column, F.lit(None).cast(data_type)
            )

    catalog = InMemoryCatalog()

    class InMemoryWriter:
        def __init__(self, frame, name):
            self.frame = frame
            self.name = name

        def using(self, provider):
            return self

        def option(self, name, value):
            return self

        def append(self):
            existing = catalog.table(self.name)
            missing = set(self.frame.columns) - set(existing.columns)
            if missing:
                raise ValueError(f"INSERT_COLUMN_ARITY_MISMATCH: {sorted(missing)}")
            catalog.tables[self.name] = existing.unionByName(self.frame)

    monkeypatch.setattr(lakehouse_io, "qualified", lambda namespace, name: target)
    monkeypatch.setattr(lakehouse_io, "table_exists", lambda *args: True)
    monkeypatch.setattr(
        type(spark.createDataFrame([], "patient_id STRING")),
        "writeTo",
        lambda frame, name: InMemoryWriter(frame, name),
    )

    incoming = spark.createDataFrame(
        [("TEST_DELETE_E2E_20261227", datetime(2026, 12, 27, 15, 25))],
        incoming_schema,
    )

    lakehouse_io.append_table(catalog, incoming, lakehouse_io.BRONZE, "patients")
    bronze = catalog.table(target)
    assert "deleted_at" in bronze.columns
    assert bronze.count() == 2
    assert bronze.where("patient_id = 'TEST_DELETE_E2E_20261227'").first()["deleted_at"] == datetime(
        2026, 12, 27, 15, 25
    )

    second_batch = spark.createDataFrame(
        [("TEST_DELETE_E2E_20261228", None)], incoming_schema
    )
    lakehouse_io.append_table(catalog, second_batch, lakehouse_io.BRONZE, "patients")
    assert catalog.table(target).count() == 3
    assert len(catalog.alters) == 1


def test_upsert_evolves_silver_schema_without_replacing_existing_rows(
    spark, lakehouse_io, monkeypatch
):
    target = "lakehouse.silver.patients"
    incoming = spark.createDataFrame(
        [("new", "new row", datetime(2026, 12, 27, 15, 25))],
        "patient_id STRING, description STRING, deleted_at TIMESTAMP",
    )
    read_table = spark.table

    class InMemoryCatalog:
        def __init__(self):
            self.tables = {
                target: spark.createDataFrame(
                    [("existing", "retained row")],
                    "patient_id STRING, description STRING",
                )
            }

        def table(self, name):
            if name == target:
                return self.tables[name]
            return read_table(name)

        def sql(self, statement):
            if statement.startswith(f"ALTER TABLE {target} ADD COLUMN "):
                column = statement.split(" ADD COLUMN `", 1)[1].split("`", 1)[0]
                data_type = incoming.schema[column].dataType
                self.tables[target] = self.tables[target].withColumn(
                    column, F.lit(None).cast(data_type)
                )
                return

            view_name = statement.split("USING ", 1)[1].split()[0]
            batch = read_table(view_name)
            existing = self.tables[target]
            retained = existing.join(
                batch.select("patient_id").distinct(),
                on="patient_id",
                how="left_anti",
            )
            self.tables[target] = retained.unionByName(batch)

    catalog = InMemoryCatalog()

    class InMemoryWriter:
        def __init__(self, frame, name):
            self.frame = frame
            self.name = name

        def using(self, provider):
            return self

        def createOrReplace(self):
            catalog.tables[self.name] = self.frame

    monkeypatch.setattr(lakehouse_io, "qualified", lambda namespace, name: target)
    monkeypatch.setattr(lakehouse_io, "table_exists", lambda *args: True)
    monkeypatch.setattr(
        type(incoming),
        "writeTo",
        lambda frame, name: InMemoryWriter(frame, name),
    )
    monkeypatch.setattr(spark, "table", catalog.table)
    monkeypatch.setattr(spark, "sql", catalog.sql)

    lakehouse_io.upsert_table(spark, incoming, lakehouse_io.SILVER, "patients", "patient_id")

    silver = spark.table(target)
    assert "deleted_at" in silver.columns
    assert silver.count() == 2
    assert silver.where("patient_id = 'existing'").first()["description"] == "retained row"
    assert silver.where("patient_id = 'new'").first()["deleted_at"] == datetime(
        2026, 12, 27, 15, 25
    )


class TestKeyBasedSilverReconciliation:
    def _prepare(self, spark, silver, catalog, monkeypatch, bronze_rows, silver_rows, quarantine_rows):
        catalog.register(silver.lh.SILVER, "patients", spark.createDataFrame(silver_rows, "patient_id int"))
        catalog.register(
            silver.lh.SILVER,
            "quarantine_patients",
            spark.createDataFrame(quarantine_rows, "patient_id int, _run_id string"),
        )
        catalog.register_latest_bronze(
            "patients", spark.createDataFrame(bronze_rows, "patient_id int")
        )
        catalog.install(monkeypatch, silver)
        return silver.reconcile_counts(spark, "patients", "patient_id")

    def test_rows_moved_to_quarantine_are_accounted_for(
        self, spark, silver, catalog, monkeypatch
    ):
        balanced = self._prepare(
            spark, silver, catalog, monkeypatch,
            bronze_rows=[(1,), (2,), (3,)],
            silver_rows=[(1,), (2,)],
            quarantine_rows=[(3, "an-earlier-run")],
        )

        assert balanced is True

    def test_unaccounted_bronze_key_fails_the_check(
        self, spark, silver, catalog, monkeypatch
    ):
        balanced = self._prepare(
            spark, silver, catalog, monkeypatch,
            bronze_rows=[(1,), (2,), (4,)],
            silver_rows=[(1,), (2,)],
            quarantine_rows=[],
        )

        assert balanced is False

    def test_silver_key_without_bronze_source_fails_the_check(
        self, spark, silver, catalog, monkeypatch
    ):
        balanced = self._prepare(
            spark, silver, catalog, monkeypatch,
            bronze_rows=[(1,)],
            silver_rows=[(1,), (9,)],
            quarantine_rows=[],
        )

        assert balanced is False


class TestMigration:
    def test_migration_adds_the_column_and_trigger_for_every_raw_table(self):
        sql = (PROJECT_ROOT / "scripts" / "migrations" / "001_raw_incremental_watermark.sql").read_text(
            encoding="utf-8"
        )

        for table in ("patients", "doctors", "appointments", "treatments", "billing"):
            assert f"'{table}'" in sql
        assert "ADD COLUMN IF NOT EXISTS updated_at timestamptz NOT NULL DEFAULT now()" in sql
        assert "CREATE OR REPLACE FUNCTION raw.set_updated_at()" in sql
        assert "BEFORE UPDATE ON raw.%I" in sql
        assert "NEW.updated_at := now();" in sql
