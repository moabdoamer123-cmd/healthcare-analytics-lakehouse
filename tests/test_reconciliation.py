"""Reconciliation checks executed through the real
``scripts/04_reconciliation_checks.py`` functions.

The module's catalog access is redirected to local temp views (``catalog``
fixture), so the key accounting, money conservation and Zero-tolerance parity
logic under test is the same code that runs at the end of every Airflow run.
"""

import pytest

from pyspark.sql import functions as F


@pytest.fixture(autouse=True)
def reset_failure_list(reconciliation):
    reconciliation.CHECKS_FAILED.clear()
    yield
    reconciliation.CHECKS_FAILED.clear()


def _keys(spark, values, column="patient_id"):
    # An explicit DDL schema also allows an empty key set (no schema inference).
    return spark.createDataFrame([(v,) for v in values], f"{column} long")


class TestBronzeToSilverKeyAccounting:
    """Issue 9: key-level accounting, not count-only."""

    def test_keys_accounted_by_quarantine_pass(self, reconciliation, catalog, monkeypatch, spark):
        catalog.register_latest_bronze("patients", _keys(spark, [1, 2, 3]))
        catalog.register(reconciliation.lh.SILVER, "patients", _keys(spark, [1, 2]))
        catalog.register(reconciliation.lh.SILVER, "quarantine_patients", _keys(spark, [3]))
        catalog.install(monkeypatch, reconciliation)

        silver_count = reconciliation.bronze_to_silver_check(spark, "patients")

        assert silver_count == 2
        assert reconciliation.CHECKS_FAILED == []

    def test_key_present_nowhere_is_reported(self, reconciliation, catalog, monkeypatch, spark):
        catalog.register_latest_bronze("patients", _keys(spark, [1, 2, 3]))
        catalog.register(reconciliation.lh.SILVER, "patients", _keys(spark, [1, 2]))
        catalog.register(reconciliation.lh.SILVER, "quarantine_patients", _keys(spark, []))
        catalog.install(monkeypatch, reconciliation)

        reconciliation.bronze_to_silver_check(spark, "patients")

        assert reconciliation.CHECKS_FAILED == ["Bronze->Silver keys [patients]"]

    def test_key_without_quarantine_table_is_reported(self, reconciliation, catalog, monkeypatch, spark):
        catalog.register_latest_bronze("doctors", _keys(spark, [10, 11], "doctor_id"))
        catalog.register(reconciliation.lh.SILVER, "doctors", _keys(spark, [10], "doctor_id"))
        # No quarantine_doctors view at all.
        catalog.install(monkeypatch, reconciliation)

        reconciliation.bronze_to_silver_check(spark, "doctors")

        assert reconciliation.CHECKS_FAILED, "an unaccounted key must fail the check"

    def test_orphan_silver_key_is_reported(self, reconciliation, catalog, monkeypatch, spark):
        catalog.register_latest_bronze("patients", _keys(spark, [1, 2]))
        catalog.register(reconciliation.lh.SILVER, "patients", _keys(spark, [1, 2, 3]))
        catalog.register(reconciliation.lh.SILVER, "quarantine_patients", _keys(spark, []))
        catalog.install(monkeypatch, reconciliation)

        reconciliation.bronze_to_silver_check(spark, "patients")

        assert reconciliation.CHECKS_FAILED == ["Bronze->Silver keys [patients]"]


class TestMoneyConservation:
    """Quoted numeric strings from Bronze must reconcile exactly."""

    def _quoted(self, spark, rows, column):
        return spark.createDataFrame(rows, f"{column} string")

    def test_rejected_rows_are_excluded_from_the_expected_total(
        self, reconciliation, catalog, monkeypatch, spark
    ):
        catalog.register_latest_bronze(
            "treatments",
            spark.createDataFrame(
                [("1001", '"500.00"'), ("1002", '"300.00"'), ("1003", '"100.00"')],
                ["treatment_id", "cost"],
            ),
        )
        catalog.register(
            reconciliation.lh.SILVER,
            "treatments",
            spark.createDataFrame([("1001", '"500.00"'), ("1002", '"300.00"')], ["treatment_id", "cost"]),
        )
        catalog.install(monkeypatch, reconciliation)

        reconciliation.bronze_to_silver_financial_check(spark, "treatments", "cost")

        assert reconciliation.CHECKS_FAILED == []

    def test_missing_money_is_reported(self, reconciliation, catalog, monkeypatch, spark):
        catalog.register_latest_bronze(
            "billing",
            spark.createDataFrame([("2001", '"100.00"'), ("2002", '"100.00"')], ["bill_id", "amount"]),
        )
        catalog.register(
            reconciliation.lh.SILVER,
            "billing",
            spark.createDataFrame([("2001", '"150.00"'), ("2002", '"100.00"')], ["bill_id", "amount"]),
        )
        catalog.install(monkeypatch, reconciliation)

        reconciliation.bronze_to_silver_financial_check(spark, "billing", "amount")

        assert reconciliation.CHECKS_FAILED == ["Bronze->Silver money [billing.amount]"]

    def test_sum_of_handles_quotes_nulls_and_negatives(self, reconciliation, spark):
        df = spark.createDataFrame(
            [('"10.50"',), (None,), ('"-2.25"',), ("7.75",)],
            ["amount"],
        )

        assert reconciliation._sum_of(df, "amount") == pytest.approx(16.0)

    def test_sum_of_empty_frame_is_zero(self, reconciliation, spark):
        df = spark.createDataFrame([], "amount string")

        assert reconciliation._sum_of(df, "amount") == 0.0


class TestSilverToGold:
    def test_row_count_parity(self, reconciliation, catalog, monkeypatch, spark):
        catalog.register(reconciliation.lh.SILVER, "patients", _keys(spark, [1, 2]))
        catalog.register(reconciliation.lh.GOLD, "dim_patients", _keys(spark, [1, 2]))
        catalog.install(monkeypatch, reconciliation)

        reconciliation.silver_to_gold_row_count_check(spark, "patients", "dim_patients")

        assert reconciliation.CHECKS_FAILED == []

    def test_row_count_mismatch_is_reported(self, reconciliation, catalog, monkeypatch, spark):
        catalog.register(reconciliation.lh.SILVER, "patients", _keys(spark, [1, 2]))
        catalog.register(reconciliation.lh.GOLD, "dim_patients", _keys(spark, [1]))
        catalog.install(monkeypatch, reconciliation)

        reconciliation.silver_to_gold_row_count_check(spark, "patients", "dim_patients")

        assert reconciliation.CHECKS_FAILED == ["Row count [Silver.patients -> Gold.dim_patients]"]

    def test_financial_sum_parity(self, reconciliation, catalog, monkeypatch, spark):
        catalog.register(
            reconciliation.lh.SILVER, "billing", spark.createDataFrame([(100.0,)], ["amount"])
        )
        catalog.register(
            reconciliation.lh.GOLD,
            "fact_billing_treatments",
            spark.createDataFrame([(100.0,)], ["billed_amount"]),
        )
        catalog.install(monkeypatch, reconciliation)

        reconciliation.silver_to_gold_financial_check(
            spark, "billing", "amount", "fact_billing_treatments", "billed_amount"
        )

        assert reconciliation.CHECKS_FAILED == []

    def test_key_parity_detects_gold_only_keys(self, reconciliation, catalog, monkeypatch, spark):
        catalog.register(
            reconciliation.lh.SILVER, "treatments", _keys(spark, [1, 2], "treatment_id")
        )
        catalog.register(
            reconciliation.lh.GOLD, "fact_treatments", _keys(spark, [1, 2, 3], "treatment_id")
        )
        catalog.install(monkeypatch, reconciliation)

        reconciliation.gold_key_difference_check(
            spark, "treatments", "fact_treatments", "treatment_id", "treatment_id"
        )

        assert reconciliation.CHECKS_FAILED == [
            "Key parity [Silver.treatments -> Gold.fact_treatments]"
        ]


class TestValueParity:
    """Step 1: a corrupted non-monetary value must fail the parity check."""

    COLUMNS = (
        ("patient_id", "patient_id"),
        ("doctor_id", "doctor_id"),
        ("appointment_date", "date_key"),
        ("appointment_timestamp", "appointment_timestamp"),
        ("status", "appointment_status"),
        ("is_noshow", "is_noshow"),
    )

    def _silver(self, spark, rows):
        return spark.createDataFrame(
            rows,
            ["appointment_id", "patient_id", "doctor_id", "appointment_date",
             "appointment_timestamp", "status", "is_noshow"],
        )

    def _gold(self, spark, rows):
        return spark.createDataFrame(
            rows,
            ["appointment_id", "patient_id", "doctor_id", "date_key",
             "appointment_timestamp", "appointment_status", "is_noshow"],
        )

    def test_matching_values_pass(self, reconciliation, catalog, monkeypatch, spark):
        rows = [
            ("A1", "P1", "D1", "2026-01-02", "2026-01-02 09:00:00", "Completed", False),
            ("A2", "P2", "D2", "2026-01-03", "2026-01-03 10:30:00", "Cancelled", True),
        ]
        catalog.register(reconciliation.lh.SILVER, "appointments", self._silver(spark, rows))
        catalog.register(reconciliation.lh.GOLD, "fact_appointments", self._gold(spark, rows))
        catalog.install(monkeypatch, reconciliation)

        mismatched = reconciliation.silver_to_gold_value_parity_check(
            spark, "appointments", "fact_appointments", "appointment_id", "appointment_id",
            self.COLUMNS,
        )

        assert mismatched == []
        assert reconciliation.CHECKS_FAILED == []

    def test_corrupted_business_value_fails_and_names_the_key(
        self, reconciliation, catalog, monkeypatch, spark, capsys
    ):
        silver_rows = [
            ("A1", "P1", "D1", "2026-01-02", "2026-01-02 09:00:00", "Completed", False),
            ("A2", "P2", "D2", "2026-01-03", "2026-01-03 10:30:00", "Cancelled", True),
        ]
        # Same keys, same row count, same money: only A2's status is corrupted.
        gold_rows = [
            ("A1", "P1", "D1", "2026-01-02", "2026-01-02 09:00:00", "Completed", False),
            ("A2", "P2", "D2", "2026-01-03", "2026-01-03 10:30:00", "Completed", True),
        ]
        catalog.register(reconciliation.lh.SILVER, "appointments", self._silver(spark, silver_rows))
        catalog.register(reconciliation.lh.GOLD, "fact_appointments", self._gold(spark, gold_rows))
        catalog.install(monkeypatch, reconciliation)

        mismatched = reconciliation.silver_to_gold_value_parity_check(
            spark, "appointments", "fact_appointments", "appointment_id", "appointment_id",
            self.COLUMNS,
        )

        assert mismatched == ["A2"]
        assert reconciliation.CHECKS_FAILED == [
            "Value parity [Silver.appointments -> Gold.fact_appointments]"
        ]
        output = capsys.readouterr().out
        assert "FAIL Value parity [Silver.appointments -> Gold.fact_appointments]" in output
        assert "A2" in output


class TestGoldStructure:
    def test_all_nine_gold_tables_present(self, reconciliation, catalog, monkeypatch, spark):
        expected = [
            "dim_patients",
            "dim_doctors",
            "dim_treatments",
            "dim_date",
            "fact_appointments",
            "fact_treatments",
            "fact_billing",
            "fact_billing_treatments",
            "fact_treatment_financials",
        ]
        for table in expected:
            catalog.register(reconciliation.lh.GOLD, table, _keys(spark, [1]))
        catalog.install(monkeypatch, reconciliation)

        reconciliation.gold_tables_present_check(spark)

        assert reconciliation.CHECKS_FAILED == []

    def test_missing_gold_table_is_reported(self, reconciliation, catalog, monkeypatch, spark):
        catalog.register(reconciliation.lh.GOLD, "dim_patients", _keys(spark, [1]))
        catalog.install(monkeypatch, reconciliation)

        reconciliation.gold_tables_present_check(spark)

        assert reconciliation.CHECKS_FAILED == ["Gold tables present"]

    def test_revenue_variance_formula(self, reconciliation, catalog, monkeypatch, spark):
        catalog.register(
            reconciliation.lh.GOLD,
            "fact_treatment_financials",
            spark.createDataFrame(
                [(1000.0, 400.0, 600.0)],
                ["total_billed_amount", "treatment_cost", "revenue_variance"],
            ),
        )
        catalog.install(monkeypatch, reconciliation)

        reconciliation.revenue_variance_sanity_check(spark)

        assert reconciliation.CHECKS_FAILED == []

    def test_double_counted_variance_is_reported(
        self, reconciliation, catalog, monkeypatch, spark
    ):
        catalog.register(
            reconciliation.lh.GOLD,
            "fact_treatment_financials",
            spark.createDataFrame(
                [(1000.0, 400.0, 1400.0)],
                ["total_billed_amount", "treatment_cost", "revenue_variance"],
            ),
        )
        catalog.install(monkeypatch, reconciliation)

        reconciliation.revenue_variance_sanity_check(spark)

        assert reconciliation.CHECKS_FAILED == ["Revenue variance formula sanity"]


class TestCheckReporter:
    def test_failed_checks_are_collected_once(self, reconciliation):
        reconciliation.check("first", True, "ok")
        reconciliation.check("second", False, "bad")

        assert reconciliation.CHECKS_FAILED == ["second"]
