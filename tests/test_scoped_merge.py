"""Step 6: Gold MERGE deletes only keys inside this run's scope."""

import pytest


class RecordingCatalog:
    def __init__(self):
        self.dropped = []

    def dropTempView(self, name):
        self.dropped.append(name)


class RecordingSpark:
    """Wrap the real Spark session so temp views are real and SQL is captured."""

    def __init__(self, spark):
        self._spark = spark
        self.catalog = RecordingCatalog()
        self.statements = []

    def sql(self, statement):
        self.statements.append(statement)

    def table(self, *args, **kwargs):
        return self._spark.table(*args, **kwargs)


@pytest.fixture
def existing_gold(spark, lakehouse_io, monkeypatch):
    view = "gold_dim_patients_scoped_merge"
    spark.createDataFrame(
        [("P1", "Old 1"), ("P2", "Old 2"), ("P3", "Old 3")],
        ["patient_id", "gender"],
    ).createOrReplaceTempView(view)
    monkeypatch.setattr(lakehouse_io, "qualified", lambda namespace, name: view)
    monkeypatch.setattr(lakehouse_io, "table_exists", lambda s, namespace, name: True)
    monkeypatch.setattr(
        lakehouse_io,
        "table_columns",
        lambda s, namespace, name: ["patient_id", "gender"],
    )
    yield view
    spark.catalog.dropTempView(view)


def test_delete_clause_is_scoped_to_the_changed_keys(spark, lakehouse_io, existing_gold):
    recording = RecordingSpark(spark)
    source = spark.createDataFrame([("P1", "New 1")], ["patient_id", "gender"])
    scope = spark.createDataFrame([("P1",)], ["_key"])

    lakehouse_io.upsert_table(
        recording, source, lakehouse_io.GOLD, "dim_patients", "patient_id",
        delete_scope_df=scope,
    )

    statement = recording.statements[0]
    assert "WHEN NOT MATCHED BY SOURCE AND t.`patient_id` IN " in statement
    assert "(SELECT _key FROM _del_gold_dim_patients) THEN DELETE" in statement
    # P1 is in this run's scope and is matched; P2/P3 are outside the scope so
    # the scoped delete clause must never be allowed to remove them.
    scoped_keys = {row["_key"] for row in spark.table("_del_gold_dim_patients").collect()}
    assert scoped_keys == {"P1"}


def test_no_delete_clause_without_a_scope(spark, lakehouse_io, existing_gold):
    recording = RecordingSpark(spark)
    source = spark.createDataFrame([("P1", "New 1")], ["patient_id", "gender"])

    lakehouse_io.upsert_table(
        recording, source, lakehouse_io.GOLD, "dim_patients", "patient_id"
    )

    statement = recording.statements[0]
    assert "THEN DELETE" not in statement
    assert "WHEN NOT MATCHED THEN INSERT" in statement

