"""Soft delete (migration 002): a DELETE at the source becomes a flag that
Bronze appends, Silver keeps, and Gold and the Neon serving tables exclude.

Chosen rule for an update after a delete: it is IGNORED. The trigger only sets
deleted_at and never clears it, so a later update to the row keeps the flag and
the key stays deleted in Gold and Neon.

Tests use the real pipeline functions on the local Spark session and the catalog
stub (Bronze/Silver/Gold tables mapped to temp views). No catalog, MinIO, Neon
or Docker is needed.
"""

from datetime import date, datetime
from pathlib import Path

import pytest
from pyspark.sql import functions as F

PROJECT_ROOT = Path(__file__).resolve().parents[1]
MIGRATION = PROJECT_ROOT / "scripts" / "migrations" / "002_raw_soft_delete.sql"

BRONZE_SCHEMA = (
    "patient_id string, first_name string, _ingestion_run_id string, "
    "_source_updated_at string, _ingested_at string, _row_hash long, deleted_at string"
)


def _install_lakehouse(monkeypatch, lakehouse_io, catalog, stub_latest_bronze=True):
    """Point the lakehouse_io catalog helpers at the temp-view stub."""
    monkeypatch.setattr(lakehouse_io, "qualified", catalog.qualified)
    monkeypatch.setattr(lakehouse_io, "table_exists", catalog.table_exists)
    monkeypatch.setattr(lakehouse_io, "table_names", catalog.table_names)
    monkeypatch.setattr(lakehouse_io, "row_count", catalog.row_count)
    if stub_latest_bronze:
        monkeypatch.setattr(lakehouse_io, "latest_bronze", catalog.latest_bronze)


def _register_views(spark, lakehouse_io, catalog):
    """Silver tables where patient P1 is soft-deleted and P2 is live."""
    deleted_at = datetime(2026, 12, 27, 1, 0, 0)
    catalog.register(
        lakehouse_io.SILVER,
        "patients",
        spark.createDataFrame(
            [
                ("P1", "Ali", "Omar", "ali@example.com", "M", date(1990, 1, 1), 30,
                 "INS-A", date(2020, 1, 1), deleted_at),
                ("P2", "Nour", "Sami", "nour@example.com", "F", date(1991, 2, 2), 31,
                 "INS-B", date(2020, 1, 2), None),
            ],
            "patient_id string, first_name string, last_name string, email string, "
            "gender string, date_of_birth date, age int, insurance_provider string, "
            "registration_date date, deleted_at timestamp",
        ),
    )
    catalog.register(
        lakehouse_io.SILVER,
        "doctors",
        spark.createDataFrame(
            [("D1", "Hassan", "Ali", "h@example.com", "Cardiology", "Branch A", 12, None)],
            "doctor_id string, first_name string, last_name string, email string, "
            "specialization string, hospital_branch string, years_experience int, "
            "deleted_at timestamp",
        ),
    )
    catalog.register(
        lakehouse_io.SILVER,
        "appointments",
        spark.createDataFrame(
            [
                ("A1", "P1", "D1", date(2026, 1, 5), datetime(2026, 1, 5, 9, 0, 0),
                 "Completed", False, None),
                ("A2", "P2", "D1", date(2026, 1, 6), datetime(2026, 1, 6, 10, 0, 0),
                 "Completed", False, None),
            ],
            "appointment_id string, patient_id string, doctor_id string, "
            "appointment_date date, appointment_timestamp timestamp, status string, "
            "is_noshow boolean, deleted_at timestamp",
        ),
    )
    catalog.register(
        lakehouse_io.SILVER,
        "treatments",
        spark.createDataFrame(
            [
                ("T1", "A1", "Checkup", "desc1", 100.0, "STANDARD_COST",
                 datetime(2026, 1, 5, 11, 0, 0), None),
                ("T2", "A2", "X-ray", "desc2", 200.0, "STANDARD_COST",
                 datetime(2026, 1, 6, 11, 0, 0), None),
            ],
            "treatment_id string, appointment_id string, treatment_type string, "
            "description string, cost double, treatment_cost_status string, "
            "treatment_date timestamp, deleted_at timestamp",
        ),
    )
    catalog.register(
        lakehouse_io.SILVER,
        "billing",
        spark.createDataFrame(
            [
                ("B1", "P1", "T1", datetime(2026, 1, 5, 12, 0, 0), "Card", "Paid", 100.0,
                 "STANDARD_BILL", None),
                ("B2", "P2", "T2", datetime(2026, 1, 6, 12, 0, 0), "Card", "Paid", 200.0,
                 "STANDARD_BILL", None),
            ],
            "bill_id string, patient_id string, treatment_id string, bill_date timestamp, "
            "payment_method string, payment_status string, amount double, "
            "billing_status string, deleted_at timestamp",
        ),
    )


class TestMigration:
    def test_adds_deleted_at_and_a_before_delete_trigger_for_every_raw_table(self):
        sql = MIGRATION.read_text(encoding="utf-8")

        for table in ("patients", "doctors", "appointments", "treatments", "billing"):
            assert f"'{table}'" in sql
        assert "ADD COLUMN IF NOT EXISTS deleted_at timestamptz" in sql
        assert "CREATE OR REPLACE FUNCTION raw.set_deleted_at()" in sql
        assert "BEFORE DELETE ON raw.%I" in sql
        assert "COALESCE(deleted_at, now())" in sql
        assert "updated_at = now() WHERE ctid = $1" in sql
        assert "REPLICA IDENTITY FULL" in sql
        # Returning NEW would let the DELETE go ahead; only NULL cancels it.
        assert "RETURN NULL;" in sql
        assert "RETURN NEW;" not in sql


class TestSourceQuery:
    def test_deleted_at_is_projected_when_the_source_has_it(self, lakehouse_io):
        query = lakehouse_io.source_query("patients", include_deleted_at=True)

        assert '"deleted_at" AS "deleted_at"' in query

    def test_deleted_at_is_not_projected_by_default(self, lakehouse_io):
        assert "deleted_at" not in lakehouse_io.source_query("patients")


class TestDeletedKeySets:
    def test_patient_delete_cascades_to_appointments_and_treatments_but_not_billing(
        self, spark, lakehouse_io, catalog, monkeypatch
    ):
        _register_views(spark, lakehouse_io, catalog)
        _install_lakehouse(monkeypatch, lakehouse_io, catalog)

        deleted = lakehouse_io.deleted_key_sets(spark)

        def keys(table):
            return {row["_key"] for row in deleted[table].collect()}

        assert keys("patients") == {"P1"}
        assert keys("doctors") == set()
        assert keys("appointments") == {"A1"}
        assert keys("treatments") == {"T1"}
        # Billing is a financial record: the cascade stops at treatments.
        assert keys("billing") == set()

    def test_a_bill_marked_deleted_itself_is_still_removed(
        self, spark, lakehouse_io, catalog, monkeypatch
    ):
        _register_views(spark, lakehouse_io, catalog)
        billing = spark.createDataFrame(
            [
                ("B1", "P2", "T2", datetime(2026, 1, 6, 12, 0, 0), "Card", "Paid", 200.0,
                 "STANDARD_BILL", datetime(2026, 12, 27, 1, 0, 0)),
                ("B2", "P2", "T2", datetime(2026, 1, 6, 12, 0, 0), "Card", "Paid", 50.0,
                 "STANDARD_BILL", None),
            ],
            "bill_id string, patient_id string, treatment_id string, bill_date timestamp, "
            "payment_method string, payment_status string, amount double, "
            "billing_status string, deleted_at timestamp",
        )
        catalog.register(lakehouse_io.SILVER, "billing", billing)
        _install_lakehouse(monkeypatch, lakehouse_io, catalog)

        deleted = lakehouse_io.deleted_key_sets(spark)

        assert {row["_key"] for row in deleted["billing"].collect()} == {"B1"}


class TestUpdateAfterDeleteIsIgnored:
    def test_later_update_keeps_deleted_at_and_the_key_stays_deleted(
        self, spark, lakehouse_io, catalog, monkeypatch
    ):
        rows = [
            ("P1", "Ali", "run-1", "2026-01-01 00:00:00", "2026-01-01 00:00:00", 1, None),
            ("P1", "Ali", "run-2", "2026-01-02 00:00:00", "2026-01-02 00:00:00", 2,
             "2026-01-02 00:00:00"),
            # An update after the delete: the trigger only fills deleted_at, so
            # the new source version still carries the flag.
            ("P1", "Ali Updated", "run-3", "2026-01-03 00:00:00", "2026-01-03 00:00:00", 3,
             "2026-01-02 00:00:00"),
        ]
        bronze = spark.createDataFrame(rows, BRONZE_SCHEMA)
        for column in ("_source_updated_at", "_ingested_at", "deleted_at"):
            bronze = bronze.withColumn(column, F.to_timestamp(column))

        catalog.register(lakehouse_io.BRONZE, "patients", bronze)
        # Keep the real run-scoped latest_bronze; only the catalog lookups are stubbed.
        _install_lakehouse(monkeypatch, lakehouse_io, catalog, stub_latest_bronze=False)

        latest = lakehouse_io.latest_bronze(spark, "patients", "patient_id", run_id="run-3")
        row = latest.collect()[0]

        assert row["first_name"] == "Ali Updated"   # the newer version is the one Silver reads
        assert row["deleted_at"] is not None        # but the row stays deleted

        # Silver keeps the flag, so the deleted-key set still holds P1.
        catalog.register(
            lakehouse_io.SILVER,
            "patients",
            spark.createDataFrame(
                [(row["patient_id"], row["deleted_at"])],
                "patient_id string, deleted_at timestamp",
            ),
        )
        deleted = lakehouse_io.deleted_key_sets(spark)
        assert {r["_key"] for r in deleted["patients"].collect()} == {"P1"}

    def test_silver_keeps_the_deleted_flag_on_the_row(self, spark, silver):
        df = spark.createDataFrame(
            [("P1", "Ali", datetime(2026, 12, 27), datetime(2026, 12, 27), 1)],
            "patient_id string, first_name string, deleted_at timestamp, "
            "_ingested_at timestamp, _row_hash long",
        )

        valid, quarantine = silver.apply_dq_gateway(df, "patients", "patient_id", [])

        assert "deleted_at" in valid.columns
        assert valid.collect()[0]["deleted_at"] is not None
        assert quarantine.count() == 0


class TestGoldExcludesDeletedKeys:
    def test_deleted_patient_leaves_the_frames_and_is_deleted_from_gold_and_neon(
        self, spark, gold, lakehouse_io, catalog, monkeypatch
    ):
        _register_views(spark, lakehouse_io, catalog)
        _install_lakehouse(monkeypatch, lakehouse_io, catalog)
        deleted = lakehouse_io.deleted_key_sets(spark)

        live_patients = gold.live_silver(spark, "patients", deleted)
        live_treatments = gold.live_silver(spark, "treatments", deleted)
        live_billing = gold.live_silver(spark, "billing", deleted)

        assert {r["patient_id"] for r in live_patients.collect()} == {"P2"}
        assert {r["treatment_id"] for r in live_treatments.collect()} == {"T2"}
        # Billing survives: both bills stay in the live billing frame.
        assert {r["bill_id"] for r in live_billing.collect()} == {"B1", "B2"}

        facts = gold.build_fact_frames(spark, live_treatments, live_billing, deleted["patients"])
        assert {r["treatment_id"] for r in facts["fact_treatments"].collect()} == {"T2"}
        assert {r["treatment_id"] for r in facts["fact_treatment_financials"].collect()} == {"T2"}
        assert {r["bill_id"] for r in facts["fact_billing"].collect()} == {"B1", "B2"}
        assert {r["bill_id"] for r in facts["fact_billing_treatments"].collect()} == {"B1", "B2"}

        billing_rows = {r["bill_id"]: r for r in facts["fact_billing"].collect()}
        assert billing_rows["B1"]["patient_id"] == "-1"
        assert billing_rows["B2"]["patient_id"] == "P2"

        # Existing Gold still holds the deleted patient; the write removes it
        # from Gold and from the Neon serving table (stale_keys).
        catalog.register(
            lakehouse_io.GOLD,
            "dim_patients",
            spark.createDataFrame([("P1",), ("P2",)], "patient_id string"),
        )
        monkeypatch.setattr(gold, "spark", spark)
        scopes = {}

        def fake_upsert(spark_session, df, namespace, name, pk_cols, delete_scope_df=None, **kwargs):
            scopes[name] = delete_scope_df
            return "merged (incremental upsert)"

        monkeypatch.setattr(lakehouse_io, "upsert_table", fake_upsert)
        published = {}

        def fake_publish(df, table_name, pk_col=None, stale_keys=None, full_df=None):
            published[table_name] = sorted(stale_keys or [])
            staged = df.count()
            return {
                "mode": "incremental_merge",
                "staged_rows": staged,
                "deleted_rows": len(stale_keys or []),
                "merged_rows": staged,
                "served_before": 2,
                "served_after": 1,
            }

        monkeypatch.setattr(gold, "publish_to_neon_atomic", fake_publish)

        dim_patients = live_patients.select(
            "patient_id",
            "gender",
            F.year("date_of_birth").alias("birth_year"),
            "age",
            F.lit("Adult").alias("age_group"),
            "insurance_provider",
            "registration_date",
        )
        gold.write_gold_table(
            dim_patients,
            "dim_patients",
            delete_scope_df=None,
            deleted_keys=deleted["patients"],
        )

        # Only the deleted key is sent to Neon as a stale key.
        assert published["dim_patients"] == ["P1"]
        # The delete scope is non-empty on a full load, so Gold's MERGE deletes P1.
        assert scopes["dim_patients"] is not None
        scope_keys = {r["_key"] for r in scopes["dim_patients"].collect()}
        assert "P1" in scope_keys


class TestDeletedKeyReconciliation:
    @pytest.fixture(autouse=True)
    def _clean_checks(self, reconciliation):
        reconciliation.CHECKS_FAILED.clear()
        yield
        reconciliation.CHECKS_FAILED.clear()

    def _silver_with_deleted_patient(self, spark, lakehouse_io, catalog):
        catalog.register(
            lakehouse_io.SILVER,
            "patients",
            spark.createDataFrame(
                [("P1", datetime(2026, 12, 27)), ("P2", None)],
                "patient_id string, deleted_at timestamp",
            ),
        )

    def test_deleted_key_still_in_gold_fails_the_run(
        self, spark, reconciliation, lakehouse_io, catalog, monkeypatch
    ):
        self._silver_with_deleted_patient(spark, lakehouse_io, catalog)
        catalog.register(
            lakehouse_io.GOLD,
            "dim_patients",
            spark.createDataFrame([("P1",), ("P2",)], "patient_id string"),
        )
        _install_lakehouse(monkeypatch, lakehouse_io, catalog)

        violations = reconciliation.deleted_keys_in_gold_check(spark)

        assert violations == {"dim_patients.patient_id": ["P1"]}
        assert reconciliation.CHECKS_FAILED == ["Deleted keys absent from Gold"]

    def test_deleted_key_absent_from_gold_passes(
        self, spark, reconciliation, lakehouse_io, catalog, monkeypatch
    ):
        self._silver_with_deleted_patient(spark, lakehouse_io, catalog)
        catalog.register(
            lakehouse_io.GOLD,
            "dim_patients",
            spark.createDataFrame([("P2",)], "patient_id string"),
        )
        _install_lakehouse(monkeypatch, lakehouse_io, catalog)

        violations = reconciliation.deleted_keys_in_gold_check(spark)

        assert violations == {}
        assert reconciliation.CHECKS_FAILED == []

    def test_deleted_key_still_in_neon_serving_table_fails_the_run(
        self, spark, reconciliation, lakehouse_io, catalog, monkeypatch
    ):
        self._silver_with_deleted_patient(spark, lakehouse_io, catalog)
        _install_lakehouse(monkeypatch, lakehouse_io, catalog)
        deleted = lakehouse_io.deleted_key_sets(spark)
        calls = []

        def fake_present(table, pk_col, keys):
            calls.append((table, sorted(keys)))
            return ["P1"] if table == "dim_patients" else []

        violations = reconciliation.deleted_keys_in_serving_check(
            deleted, list_present_keys=fake_present
        )

        assert violations == {"dim_patients.patient_id": ["P1"]}
        assert ("dim_patients", ["P1"]) in calls
        assert reconciliation.CHECKS_FAILED == [
            "Deleted keys absent from Neon serving tables"
        ]

    def test_deleted_key_absent_from_neon_serving_tables_passes(
        self, spark, reconciliation, lakehouse_io, catalog, monkeypatch
    ):
        self._silver_with_deleted_patient(spark, lakehouse_io, catalog)
        _install_lakehouse(monkeypatch, lakehouse_io, catalog)
        deleted = lakehouse_io.deleted_key_sets(spark)

        violations = reconciliation.deleted_keys_in_serving_check(
            deleted, list_present_keys=lambda table, pk_col, keys: []
        )

        assert violations == {}
        assert reconciliation.CHECKS_FAILED == []


