"""Run-scoped Bronze reads: an empty batch must not widen to the full snapshot.

``lakehouse_io.latest_bronze`` is the only place that decides "one row per key"
for Silver. Passing ``run_id`` narrows the window to the keys the current Bronze
batch touched, so an incremental run only reprocesses what it actually
extracted.

The defect these tests pin down: when that batch was empty - a quiet source, or
a window Bronze had already ingested - the helper quietly dropped the scope and
returned the whole history instead. That makes the cheapest run of the day the
most expensive one, and it hides a stuck extract behind a green DAG.

The contract is now:

1. run id with an empty batch -> zero rows, never the full snapshot;
2. run id with rows           -> only that batch's keys, one row per key,
                                 newest by ``_source_updated_at``, then
                                 ``_ingested_at``, then ``_row_hash``;
3. no run id (``None``)       -> the full snapshot, the manual full-load path;
4. the empty frame            -> the input schema, unchanged.
"""

import pytest
from pyspark.sql import functions as F


BRONZE_SCHEMA = (
    "patient_id int, first_name string, _ingestion_run_id string, "
    "_source_updated_at string, _ingested_at string, _row_hash long"
)

UNSEEN_RUN_ID = "run-404"   # a run id Bronze has never seen: an empty batch


def bronze_frame(spark, rows):
    df = spark.createDataFrame(rows, BRONZE_SCHEMA)
    return df.withColumn(
        "_source_updated_at", F.to_timestamp("_source_updated_at")
    ).withColumn("_ingested_at", F.to_timestamp("_ingested_at"))


@pytest.fixture
def latest(spark, lakehouse_io, catalog, monkeypatch):
    """Call the real ``latest_bronze`` against the catalog stub's temp view."""
    monkeypatch.setattr(lakehouse_io, "qualified", catalog.qualified)

    def load(df, run_id=None):
        catalog.register(lakehouse_io.BRONZE, "patients", df)
        return lakehouse_io.latest_bronze(spark, "patients", "patient_id", run_id=run_id)

    return load


@pytest.fixture
def bronze_history(spark):
    """Bronze history for one table, where ``run-002`` touched three keys.

    Each key isolates one step of the ordering, so a broken tie-breaker shows up
    as a wrong name rather than as a row count:

    * patient 1 - the same key in two ingestion runs, the later run wins;
    * patient 2 - ``_source_updated_at`` outranks ``_ingested_at``: the row
      ingested first is still the newest version of the record;
    * patient 3 - identical timestamps inside one run, ``_row_hash`` decides;
    * patient 4 - not in ``run-002`` at all, so it must stay out of that batch.
    """
    return bronze_frame(
        spark,
        [
            (1, "Old", "run-001", "2026-01-01 00:00:00", "2026-01-01 00:00:00", 10),
            (1, "New", "run-002", "2026-01-02 00:00:00", "2026-01-02 00:00:00", 10),
            (2, "Stale", "run-002", "2026-01-01 00:00:00", "2026-01-05 00:00:00", 50),
            (2, "Fresh", "run-001", "2026-01-03 00:00:00", "2026-01-02 00:00:00", 50),
            (3, "LowHash", "run-002", "2026-01-02 00:00:00", "2026-01-02 00:00:00", 100),
            (3, "HighHash", "run-002", "2026-01-02 00:00:00", "2026-01-02 00:00:00", 200),
            (4, "Untouched", "run-001", "2026-01-01 00:00:00", "2026-01-01 00:00:00", 20),
        ],
    )


class TestLatestBronzeRunId:
    @pytest.mark.unit
    def test_empty_batch_returns_no_rows_instead_of_the_full_snapshot(
        self, latest, bronze_history
    ):
        """Case 1: a run that extracted nothing has nothing to reprocess."""
        result = latest(bronze_history, run_id=UNSEEN_RUN_ID)

        assert result.count() == 0, (
            "an empty Bronze batch must stay empty; falling back to the full "
            "snapshot makes a quiet run the most expensive run"
        )

    @pytest.mark.unit
    def test_batch_returns_its_keys_only_one_row_each_newest_first(
        self, latest, bronze_history
    ):
        """Case 2: scope to the batch's keys, then the full dedup ordering."""
        rows = {
            row["patient_id"]: row
            for row in latest(bronze_history, run_id="run-002").collect()
        }

        # patient 4 was not in run-002 and must not be dragged in.
        assert set(rows) == {1, 2, 3}
        assert rows[1]["first_name"] == "New"        # later ingestion run
        assert rows[2]["first_name"] == "Fresh"      # newer _source_updated_at
        assert rows[3]["first_name"] == "HighHash"   # _row_hash breaks the tie

    @pytest.mark.unit
    def test_no_run_id_still_returns_the_full_snapshot(self, latest, bronze_history):
        """Case 3: the manual full load keeps working, one row per key."""
        rows = {
            row["patient_id"]: row["first_name"]
            for row in latest(bronze_history, run_id=None).collect()
        }

        assert rows == {1: "New", 2: "Fresh", 3: "HighHash", 4: "Untouched"}

    @pytest.mark.unit
    def test_empty_result_keeps_the_input_schema(self, latest, bronze_history):
        """Case 4: an empty frame Silver can read without special-casing.

        The row count is case 1's job, so this test only guards the shape: same
        columns in the same order, same types, and no ``_rn`` helper column
        leaking out of the window.
        """
        result = latest(bronze_history, run_id=UNSEEN_RUN_ID)

        assert result.schema == bronze_history.schema
