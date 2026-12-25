"""Step 5: change log records only rows whose non-key columns changed."""

import json

import pytest


SCHEMA = "patient_id string, first_name string, address string"


@pytest.fixture
def silver_view(spark, silver, monkeypatch):
    captured = []

    monkeypatch.setattr(
        silver.lh, "table_exists", lambda s, namespace, name: name == "patients"
    )
    monkeypatch.setattr(silver.lh, "qualified", lambda namespace, name: "silver_patients_view")

    def fake_append(spark_session, df, namespace, name, **kwargs):
        captured.append({"namespace": namespace, "name": name, "rows": df.collect()})
        return "created"

    monkeypatch.setattr(silver.lh, "append_table", fake_append)
    return captured


def _seed_old(spark, rows):
    spark.createDataFrame(rows, SCHEMA).createOrReplaceTempView("silver_patients_view")


def test_only_the_changed_column_is_logged(spark, silver, silver_view):
    _seed_old(spark, [("P1", "Ahmed", "Street 1")])
    new = spark.createDataFrame([("P1", "Ahmed", "Street 2")], SCHEMA)

    count = silver.record_changes(spark, new, "patients", "patient_id", "run-1")

    assert count == 1
    assert silver_view[0]["name"] == "_change_log"
    row = silver_view[0]["rows"][0]
    assert row["table_name"] == "patients"
    assert row["key_value"] == "P1"
    assert row["changed_columns"] == ["address"]
    old_values = json.loads(row["old_values"])
    new_values = json.loads(row["new_values"])
    assert old_values == {"first_name": "Ahmed", "address": "Street 1"}
    assert new_values == {"first_name": "Ahmed", "address": "Street 2"}
    assert [k for k in old_values if old_values[k] != new_values[k]] == ["address"]


def test_unchanged_batch_records_nothing(spark, silver, silver_view):
    _seed_old(spark, [("P1", "Ahmed", "Street 1")])
    new = spark.createDataFrame([("P1", "Ahmed", "Street 1")], SCHEMA)

    count = silver.record_changes(spark, new, "patients", "patient_id", "run-1")

    assert count == 0
    assert silver_view == []


def test_new_key_has_no_old_row_to_compare(spark, silver, silver_view):
    _seed_old(spark, [("P1", "Ahmed", "Street 1")])
    new = spark.createDataFrame([("P2", "Sara", "Street 9")], SCHEMA)

    assert silver.record_changes(spark, new, "patients", "patient_id", "run-1") == 0


def test_rerun_with_identical_business_values_ignores_lineage_changes(
    spark, silver, silver_view
):
    schema = (
        "patient_id string, first_name string, address string, "
        "_ingested_at string, _ingestion_run_id string, _source_updated_at string"
    )
    spark.createDataFrame(
        [("P1", "Ahmed", "Street 1", "2026-01-01 00:00:00", "run-1", "2026-01-01 00:00:00")],
        schema,
    ).createOrReplaceTempView("silver_patients_view")
    new = spark.createDataFrame(
        [("P1", "Ahmed", "Street 1", "2026-01-02 00:00:00", "run-2", "2026-01-02 00:00:00")],
        schema,
    )

    assert silver.record_changes(spark, new, "patients", "patient_id", "run-2") == 0
    assert silver_view == []
