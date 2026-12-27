"""TASK 3: the delete cascade stops at treatments; billing survives.

A deleted patient removes its appointments and treatments from Gold and from
the Neon serving tables. Its live bills stay, with patient_id = '-1' (the
unknown-member sentinel the erasure path uses), and their money is identical
before and after the delete.

Tests use the real pipeline functions on the local Spark session and the catalog
stub (Bronze/Silver/Gold tables mapped to temp views). No catalog, MinIO, Neon
or Docker is needed.
"""

from datetime import datetime

import pytest

from tests.test_soft_delete import _install_lakehouse, _register_views


class TestBillingSurvivesPatientDelete:
    def _capture_writes(self, spark, gold, lakehouse_io, monkeypatch):
        calls = {"upsert": {}, "publish": {}}

        def fake_upsert(spark_session, df, namespace, name, pk_cols, delete_scope_df=None, **kwargs):
            calls["upsert"][name] = {
                "rows": df.collect(),
                "scope": None if delete_scope_df is None else sorted(
                    str(r["_key"]) for r in delete_scope_df.select("_key").distinct().collect()
                ),
            }
            return "merged (incremental upsert)"

        def fake_publish(df, table_name, pk_col=None, stale_keys=None, full_df=None):
            rows = df.collect()
            calls["publish"][table_name] = {
                "rows": rows,
                "stale_keys": sorted(stale_keys or []),
            }
            return {
                "mode": "incremental_merge",
                "staged_rows": len(rows),
                "deleted_rows": len(stale_keys or []),
                "merged_rows": len(rows),
                "served_before": 2,
                "served_after": len(rows),
            }

        monkeypatch.setattr(lakehouse_io, "upsert_table", fake_upsert)
        monkeypatch.setattr(gold, "publish_to_neon_atomic", fake_publish)
        monkeypatch.setattr(gold, "spark", spark)
        return calls

    def test_delete_removes_appointments_and_treatments_and_keeps_bills(
        self, spark, gold, lakehouse_io, catalog, monkeypatch
    ):
        _register_views(spark, lakehouse_io, catalog)
        _install_lakehouse(monkeypatch, lakehouse_io, catalog)
        deleted = lakehouse_io.deleted_key_sets(spark)

        live_appointments = gold.live_silver(spark, "appointments", deleted)
        live_treatments = gold.live_silver(spark, "treatments", deleted)
        billing_silver = gold.live_silver(spark, "billing", deleted)
        facts = gold.build_fact_frames(spark, live_treatments, billing_silver, deleted["patients"])

        # Existing Gold holds every row before the delete.
        catalog.register(
            lakehouse_io.GOLD, "fact_appointments",
            spark.createDataFrame([("A1",), ("A2",)], "appointment_id string"),
        )
        catalog.register(
            lakehouse_io.GOLD, "fact_treatments",
            spark.createDataFrame([("T1",), ("T2",)], "treatment_id string"),
        )
        catalog.register(
            lakehouse_io.GOLD, "fact_billing",
            spark.createDataFrame([("B1",), ("B2",)], "bill_id string"),
        )
        catalog.register(
            lakehouse_io.GOLD, "fact_billing_treatments",
            spark.createDataFrame([("B1",), ("B2",)], "bill_id string"),
        )
        calls = self._capture_writes(spark, gold, lakehouse_io, monkeypatch)

        before_total = sum(
            r["amount"]
            for r in spark.table(catalog.qualified(lakehouse_io.SILVER, "billing")).collect()
        )

        gold.write_gold_table(
            live_appointments.select("appointment_id"),
            "fact_appointments",
            delete_scope_df=None,
            deleted_keys=deleted["appointments"],
        )
        gold.write_gold_table(
            live_treatments.select("treatment_id"),
            "fact_treatments",
            delete_scope_df=None,
            deleted_keys=deleted["treatments"],
        )
        gold.write_gold_table(
            facts["fact_billing"],
            "fact_billing",
            delete_scope_df=None,
            deleted_keys=deleted["billing"],
        )
        gold.write_gold_table(
            facts["fact_billing_treatments"],
            "fact_billing_treatments",
            delete_scope_df=None,
            deleted_keys=deleted["billing"],
        )

        # Appointments and treatments leave Gold (delete scope) and Neon (stale keys).
        assert "A1" in calls["upsert"]["fact_appointments"]["scope"]
        assert calls["publish"]["fact_appointments"]["stale_keys"] == ["A1"]
        assert [r["appointment_id"] for r in calls["publish"]["fact_appointments"]["rows"]] == ["A2"]
        assert "T1" in calls["upsert"]["fact_treatments"]["scope"]
        assert calls["publish"]["fact_treatments"]["stale_keys"] == ["T1"]
        assert [r["treatment_id"] for r in calls["publish"]["fact_treatments"]["rows"]] == ["T2"]

        # Billing is never sent as a stale key; both bills stay in Gold and Neon.
        for table in ("fact_billing", "fact_billing_treatments"):
            assert calls["publish"][table]["stale_keys"] == []
            rows = {r["bill_id"]: r for r in calls["publish"][table]["rows"]}
            assert set(rows) == {"B1", "B2"}
            assert rows["B1"]["patient_id"] == "-1"
            assert rows["B2"]["patient_id"] == "P2"

        # Money is identical before and after the delete.
        after_total = sum(
            r["billed_amount"] for r in calls["publish"]["fact_billing"]["rows"]
        )
        assert before_total == 300.0
        assert after_total == before_total

        # Every non-patient billing column of B1 stays exactly as it was.
        bill = {r["bill_id"]: r for r in calls["publish"]["fact_billing"]["rows"]}["B1"]
        assert bill["treatment_id"] == "T1"
        assert bill["doctor_id"] == "D1"
        assert str(bill["date_key"]) == "2026-01-05"
        assert bill["payment_method"] == "Card"
        assert bill["payment_status"] == "Paid"
        assert bill["billed_amount"] == 100.0
        assert bill["billing_status"] == "STANDARD_BILL"
        assert bill["is_paid"] is True
        bill_bt = {
            r["bill_id"]: r for r in calls["publish"]["fact_billing_treatments"]["rows"]
        }["B1"]
        assert bill_bt["appointment_id"] == "A1"
        assert bill_bt["doctor_id"] == "D1"


class TestDeletedPatientBillingReconciliation:
    """Cascade absence, billing kept as -1, and no false key-set failures."""

    @pytest.fixture(autouse=True)
    def _clean_checks(self, reconciliation):
        reconciliation.CHECKS_FAILED.clear()
        yield
        reconciliation.CHECKS_FAILED.clear()

    def _register_medallion(self, spark, lakehouse_io, catalog):
        deleted_at = datetime(2026, 12, 27, 1, 0, 0)
        catalog.register(
            lakehouse_io.SILVER, "patients",
            spark.createDataFrame(
                [("P1", deleted_at), ("P2", None)],
                "patient_id string, deleted_at timestamp",
            ),
        )
        catalog.register(
            lakehouse_io.SILVER, "appointments",
            spark.createDataFrame(
                [("A1", "P1", "D1", None), ("A2", "P2", "D1", None)],
                "appointment_id string, patient_id string, doctor_id string, deleted_at timestamp",
            ),
        )
        catalog.register(
            lakehouse_io.SILVER, "treatments",
            spark.createDataFrame(
                [("T1", "A1", None), ("T2", "A2", None)],
                "treatment_id string, appointment_id string, deleted_at timestamp",
            ),
        )
        catalog.register(
            lakehouse_io.SILVER, "billing",
            spark.createDataFrame(
                [
                    ("B1", "P1", "T1", 100.0, datetime(2026, 1, 5, 12, 0, 0)),
                    ("B2", "P2", "T2", 200.0, datetime(2026, 1, 6, 12, 0, 0)),
                ],
                "bill_id string, patient_id string, treatment_id string, amount double, "
                "bill_date timestamp",
            ),
        )
        # Gold after the delete: appointments/treatments gone, bills kept as -1.
        catalog.register(
            lakehouse_io.GOLD, "fact_appointments",
            spark.createDataFrame([("A2",)], "appointment_id string"),
        )
        catalog.register(
            lakehouse_io.GOLD, "fact_treatments",
            spark.createDataFrame([("T2",)], "treatment_id string"),
        )
        catalog.register(
            lakehouse_io.GOLD, "dim_treatments",
            spark.createDataFrame([("T2",)], "treatment_id string"),
        )
        catalog.register(
            lakehouse_io.GOLD, "fact_treatment_financials",
            spark.createDataFrame(
                [("T2", 200.0)], "treatment_id string, total_billed_amount double"
            ),
        )
        for table in ("fact_billing", "fact_billing_treatments"):
            catalog.register(
                lakehouse_io.GOLD, table,
                spark.createDataFrame(
                    [("B1", "-1"), ("B2", "P2")],
                    "bill_id string, patient_id string",
                ),
            )

    def _neon_ok(self, table, keys):
        return [("B1", "-1")]

    def test_check_passes_when_appointments_and_treatments_are_gone_and_bills_kept(
        self, spark, reconciliation, lakehouse_io, catalog, monkeypatch
    ):
        self._register_medallion(spark, lakehouse_io, catalog)
        _install_lakehouse(monkeypatch, lakehouse_io, catalog)

        violations = reconciliation.deleted_patient_cascade_check(
            spark,
            list_present_keys=lambda table, pk_col, keys: [],
            list_billing_rows=self._neon_ok,
        )

        assert violations == {}
        assert reconciliation.CHECKS_FAILED == []

    def test_check_fails_on_leftover_rows_and_bad_bill_attribution(
        self, spark, reconciliation, lakehouse_io, catalog, monkeypatch
    ):
        self._register_medallion(spark, lakehouse_io, catalog)
        # Gold still holds A1, keeps B1 under its old patient key, and has
        # dropped B1 from fact_billing_treatments.
        catalog.register(
            lakehouse_io.GOLD, "fact_appointments",
            spark.createDataFrame([("A1",), ("A2",)], "appointment_id string"),
        )
        catalog.register(
            lakehouse_io.GOLD, "fact_billing",
            spark.createDataFrame(
                [("B1", "P1"), ("B2", "P2")], "bill_id string, patient_id string"
            ),
        )
        catalog.register(
            lakehouse_io.GOLD, "fact_billing_treatments",
            spark.createDataFrame([("B2", "P2")], "bill_id string, patient_id string"),
        )
        _install_lakehouse(monkeypatch, lakehouse_io, catalog)

        def fake_billing_rows(table, keys):
            return [("B1", "P2")] if table == "fact_billing" else []

        violations = reconciliation.deleted_patient_cascade_check(
            spark,
            list_present_keys=lambda table, pk_col, keys: (
                ["A1"] if table == "fact_appointments" else []
            ),
            list_billing_rows=fake_billing_rows,
        )

        assert violations["gold.fact_appointments.appointment_id"] == ["A1"]
        assert violations["gold.fact_billing.patient_not_unknown_member"] == ["B1"]
        assert violations["gold.fact_billing_treatments.missing_bills"] == ["B1"]
        assert violations["neon.fact_appointments.appointment_id"] == ["A1"]
        assert violations["neon.fact_billing.patient_not_unknown_member"] == ["B1"]
        assert violations["neon.fact_billing_treatments.missing_bills"] == ["B1"]
        assert reconciliation.CHECKS_FAILED == [
            "Deleted patient cascade [appointments/treatments removed, billing kept as -1]"
        ]

    def test_existing_deleted_key_check_does_not_flag_surviving_bills(
        self, spark, reconciliation, lakehouse_io, catalog, monkeypatch
    ):
        self._register_medallion(spark, lakehouse_io, catalog)
        _install_lakehouse(monkeypatch, lakehouse_io, catalog)
        deleted = lakehouse_io.deleted_key_sets(spark)

        violations = reconciliation.deleted_keys_in_gold_check(spark, deleted)

        assert violations == {}
        assert reconciliation.CHECKS_FAILED == []

        serving_violations = reconciliation.deleted_keys_in_serving_check(
            deleted, list_present_keys=lambda table, pk_col, keys: []
        )
        assert serving_violations == {}

    def test_billing_value_parity_expects_unknown_member_for_deleted_patient(
        self, spark, reconciliation, lakehouse_io, catalog, monkeypatch
    ):
        self._register_medallion(spark, lakehouse_io, catalog)
        catalog.register(
            lakehouse_io.GOLD, "fact_billing",
            spark.createDataFrame(
                [("B1", "-1", 100.0), ("B2", "P2", 200.0)],
                "bill_id string, patient_id string, billed_amount double",
            ),
        )
        _install_lakehouse(monkeypatch, lakehouse_io, catalog)

        mismatched = reconciliation.silver_to_gold_value_parity_check(
            spark, "billing", "fact_billing", "bill_id", "bill_id",
            (("patient_id", "patient_id"), ("amount", "billed_amount")),
        )

        assert mismatched == []
        assert reconciliation.CHECKS_FAILED == []

    def test_treatment_grain_billing_sum_ignores_bills_of_deleted_treatments(
        self, spark, reconciliation, lakehouse_io, catalog, monkeypatch
    ):
        self._register_medallion(spark, lakehouse_io, catalog)
        _install_lakehouse(monkeypatch, lakehouse_io, catalog)

        reconciliation.treatment_financials_billing_check(spark)

        assert reconciliation.CHECKS_FAILED == []
