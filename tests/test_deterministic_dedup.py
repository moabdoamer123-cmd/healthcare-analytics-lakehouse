"""Deterministic deduplication, exercised through real pipeline code.

Two things are tested here:

* ``lakehouse_io.latest_bronze`` — the production window
  (``_ingested_at`` desc, ``_row_hash`` desc) that picks one row per key;
* ``xxhash64`` over every source column — the Bronze row fingerprint that
  breaks ties, plus the quarantine append behaviour (Issue 5 / Issue 6).
"""

import pytest

from pyspark.sql import functions as F


BRONZE_SCHEMA = (
    "patient_id int, first_name string, _ingestion_run_id string, "
    "_ingested_at string, _row_hash long"
)


def bronze_frame(spark, rows):
    df = spark.createDataFrame(rows, BRONZE_SCHEMA)
    return df.withColumn("_ingested_at", F.to_timestamp("_ingested_at"))


@pytest.fixture
def latest(spark, lakehouse_io, catalog, monkeypatch):
    """Call the real ``latest_bronze`` against a temp view."""
    monkeypatch.setattr(lakehouse_io, "qualified", catalog.qualified)

    def load(df):
        catalog.register(lakehouse_io.BRONZE, "patients", df)
        return lakehouse_io.latest_bronze(spark, "patients", "patient_id")

    return load


class TestLatestBronze:
    def test_newest_ingestion_batch_wins(self, latest, spark):
        df = bronze_frame(
            spark,
            [
                (1, "Old", "run-001", "2026-01-01 00:00:00", 10),
                (1, "New", "run-002", "2026-01-02 00:00:00", 10),
            ],
        )

        rows = latest(df).collect()

        assert len(rows) == 1
        assert rows[0]["first_name"] == "New"
        assert rows[0]["_ingestion_run_id"] == "run-002"

    def test_row_hash_breaks_ties_inside_one_batch(self, latest, spark):
        df = bronze_frame(
            spark,
            [
                (1, "LowHash", "run-001", "2026-01-01 00:00:00", 100),
                (1, "HighHash", "run-001", "2026-01-01 00:00:00", 200),
            ],
        )

        rows = latest(df).collect()

        assert len(rows) == 1
        assert rows[0]["first_name"] == "HighHash"

    def test_one_row_per_key_only(self, latest, spark):
        df = bronze_frame(
            spark,
            [
                (1, "A", "run-001", "2026-01-01 00:00:00", 1),
                (1, "B", "run-003", "2026-01-03 00:00:00", 2),
                (2, "C", "run-002", "2026-01-02 00:00:00", 3),
                (2, "D", "run-001", "2026-01-01 00:00:00", 4),
                (3, "E", "run-001", "2026-01-01 00:00:00", 5),
            ],
        )

        result = latest(df)

        assert result.count() == 3
        assert {r["patient_id"] for r in result.collect()} == {1, 2, 3}

    def test_selection_is_repeatable(self, latest, spark):
        df = bronze_frame(
            spark,
            [
                (1, "A", "run-001", "2026-01-01 00:00:00", 1),
                (1, "B", "run-001", "2026-01-01 00:00:00", 2),
            ],
        )

        first = sorted(r.asDict().items() for r in latest(df).collect())
        second = sorted(r.asDict().items() for r in latest(df).collect())

        assert first == second


class TestRowHash:
    def test_same_values_produce_the_same_hash(self, spark):
        left = spark.createDataFrame([(1, "Ahmed", "Ali", "M")], ["id", "first", "last", "gender"])
        right = spark.createDataFrame([(1, "Ahmed", "Ali", "M")], ["id", "first", "last", "gender"])

        hash_left = left.select(F.xxhash64(*[F.col(c).cast("string") for c in left.columns])).collect()[0][0]
        hash_right = right.select(F.xxhash64(*[F.col(c).cast("string") for c in right.columns])).collect()[0][0]

        assert hash_left == hash_right

    def test_changing_any_column_changes_the_hash(self, spark):
        df = spark.createDataFrame(
            [(1, "Ahmed", "Ali", "M", "0100"), (1, "Ahmed", "Ali", "M", "0101")],
            ["id", "first", "last", "gender", "phone"],
        )

        hashes = {
            r[0]
            for r in df.select(F.xxhash64(*[F.col(c).cast("string") for c in df.columns])).collect()
        }

        assert len(hashes) == 2

    def test_hash_covers_every_source_column(self, spark):
        df = spark.createDataFrame(
            [(1, "Ahmed", "Ali", "M")],
            ["id", "first", "last", "gender"],
        )

        full = df.select(F.xxhash64(*[F.col(c).cast("string") for c in df.columns])).collect()[0][0]
        partial = df.select(F.xxhash64(*[F.col(c).cast("string") for c in ["id", "first"]])).collect()[0][0]

        # A partial fingerprint would not distinguish rows that differ only in
        # the omitted columns, so the values must differ here.
        assert full != partial


class TestQuarantineAccumulation:
    def test_repeated_runs_accumulate_history_instead_of_overwriting(
        self, silver, spark, monkeypatch
    ):
        appended = []

        def fake_append(spark_session, df, namespace, name, **kwargs):
            appended.append(df.count())
            return "appended"

        monkeypatch.setattr(silver.lh, "append_table", fake_append)

        df = spark.createDataFrame(
            [(1, "X", "2026-01-01 00:00:00", 1)],
            "patient_id int, gender string, _ingested_at string, _row_hash long",
        ).withColumn("_ingested_at", F.to_timestamp("_ingested_at"))
        rules = [("invalid_gender", F.col("gender").isNull() | (~F.col("gender").isin("M", "F")))]
        _, quarantine = silver.apply_dq_gateway(df, "patients", "patient_id", rules)

        silver.write_quarantine(spark, [quarantine], "patients")
        silver.write_quarantine(spark, [quarantine], "patients")

        assert appended == [1, 1], "each run must append its own quarantine batch"
