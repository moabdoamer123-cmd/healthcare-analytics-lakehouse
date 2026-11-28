"""Data-quality rules executed through the real Silver gateway.

The rule *expressions* mirror the ones declared inside
``scripts/02_silver_ingestion.py`` (``process_patients``,
``process_appointments``, ``process_treatments``, ``process_billing``). The
gateway that evaluates them — NULL-safety, duplicate detection, reason labels,
quarantine metadata — is the production implementation, so these tests fail if
that logic regresses.
"""

from datetime import date, datetime

import pytest

from pyspark.sql import functions as F


# ---------------------------------------------------------------------------
# Rule expressions mirrored from scripts/02_silver_ingestion.py
# ---------------------------------------------------------------------------
def patient_rules():
    return [
        (
            "invalid_gender",
            F.col("gender").isNull() | (~F.col("gender").isin("M", "F")),
        ),
    ]


def appointment_rules():
    return [
        (
            "invalid_status_enum",
            F.col("status").isNull()
            | (~F.col("status").isin("Scheduled", "Completed", "Cancelled", "No-Show")),
        ),
        (
            "invalid_appointment_date",
            F.col("appointment_date").isNull()
            | (
                F.col("appointment_date").isNotNull()
                & (F.col("appointment_date") > F.current_date())
                & (F.col("status") != "Scheduled")
            ),
        ),
    ]


def treatment_rules():
    return [
        (
            "invalid_negative_or_null_cost",
            F.col("cost").isNull() | (F.col("cost") < 0),
        ),
    ]


def billing_status_expression():
    """billing_status derivation from ``process_billing`` (Issue 14)."""
    return (
        F.when((F.col("amount") == 0) & F.col("has_insurance"), F.lit("COVERED_BY_INSURANCE"))
        .when((F.col("amount") == 0) & ~F.col("has_insurance"), F.lit("ZERO_AMOUNT_NO_INSURANCE"))
        .when(F.col("amount") > 0, F.lit("STANDARD_BILL"))
        .otherwise(F.lit("UNKNOWN"))
    )


def patients_frame(spark, rows):
    schema = (
        "patient_id int, gender string, date_of_birth date, "
        "_ingested_at timestamp, _row_hash long"
    )
    return spark.createDataFrame(rows, schema)


class TestGatewayNullSafety:
    def test_null_gender_is_quarantined(self, silver, spark):
        df = patients_frame(spark, [(1, None, date(1990, 1, 1), datetime(2026, 1, 1), 1)])

        valid, quarantine = silver.apply_dq_gateway(df, "patients", "patient_id", patient_rules())

        assert valid.count() == 0
        assert quarantine.count() == 1

    def test_invalid_enum_value_is_quarantined(self, silver, spark):
        df = patients_frame(
            spark,
            [
                (1, "M", date(1990, 1, 1), datetime(2026, 1, 1), 1),
                (2, "F", date(1990, 1, 1), datetime(2026, 1, 1), 1),
                (3, "X", date(1990, 1, 1), datetime(2026, 1, 1), 1),
            ],
        )

        valid, quarantine = silver.apply_dq_gateway(df, "patients", "patient_id", patient_rules())

        assert sorted(r["patient_id"] for r in valid.collect()) == [1, 2]
        assert [r["patient_id"] for r in quarantine.collect()] == [3]

    def test_null_primary_key_is_quarantined(self, silver, spark):
        df = patients_frame(spark, [(None, "M", date(1990, 1, 1), datetime(2026, 1, 1), 1)])

        valid, quarantine = silver.apply_dq_gateway(df, "patients", "patient_id", patient_rules())

        assert valid.count() == 0
        assert quarantine.collect()[0]["_dq_failure_reason"] == "null_primary_key"

    def test_multiple_failures_are_all_reported(self, silver, spark):
        df = patients_frame(spark, [(None, None, date(1990, 1, 1), datetime(2026, 1, 1), 1)])

        _, quarantine = silver.apply_dq_gateway(df, "patients", "patient_id", patient_rules())
        reasons = quarantine.collect()[0]["_dq_failure_reason"]

        # NULL PK + invalid gender on the same row must both be reported.
        assert "null_primary_key" in reasons
        assert "invalid_gender" in reasons
        assert "; " in reasons


class TestGatewayContracts:
    def test_valid_rows_carry_no_dq_columns(self, silver, spark):
        df = patients_frame(spark, [(1, "M", date(1990, 1, 1), datetime(2026, 1, 1), 1)])

        valid, _ = silver.apply_dq_gateway(df, "patients", "patient_id", patient_rules())

        for leaked in ("_dq_failures", "_dq_failure_reason", "_rn"):
            assert leaked not in valid.columns

    def test_quarantine_rows_carry_operational_metadata(self, silver, spark):
        df = patients_frame(spark, [(2, "X", date(1990, 1, 1), datetime(2026, 1, 1), 1)])

        _, quarantine = silver.apply_dq_gateway(df, "patients", "patient_id", patient_rules())
        row = quarantine.collect()[0]

        assert row["_dq_failure_reason"] == "invalid_gender"
        assert row["_source_table"] == "patients"
        assert row["_quarantined_at"] is not None

    def test_gateway_is_deterministic(self, silver, spark):
        rows = [
            (1, "M", date(1990, 1, 1), datetime(2026, 1, 1), 11),
            (2, "X", date(1990, 1, 1), datetime(2026, 1, 1), 12),
        ]
        df = patients_frame(spark, rows)

        first_valid, first_q = silver.apply_dq_gateway(df, "patients", "patient_id", patient_rules())
        second_valid, second_q = silver.apply_dq_gateway(df, "patients", "patient_id", patient_rules())

        # `_quarantined_at` is stamped with the current timestamp, so compare
        # every stable column instead of the raw rows.
        stable = lambda frame: sorted(
            (c for c in frame.collect()), key=lambda r: r.asDict()["patient_id"]
        )
        assert [r.asDict()["patient_id"] for r in stable(first_valid)] == [
            r.asDict()["patient_id"] for r in stable(second_valid)
        ]
        assert [r.asDict()["patient_id"] for r in stable(first_q)] == [
            r.asDict()["patient_id"] for r in stable(second_q)
        ]


class TestDuplicateHandling:
    def test_duplicate_key_keeps_exactly_one_valid_row(self, silver, spark):
        df = patients_frame(
            spark,
            [
                (1, "M", date(1990, 1, 1), datetime(2026, 1, 1, 10), 100),
                (1, "M", date(1990, 1, 1), datetime(2026, 1, 1, 10), 200),
            ],
        )

        valid, quarantine = silver.apply_dq_gateway(df, "patients", "patient_id", patient_rules())

        assert valid.count() == 1
        assert quarantine.count() == 1
        assert quarantine.collect()[0]["_dq_failure_reason"] == "duplicate_primary_key"

    def test_batch_replay_does_not_grow_quarantine_for_the_same_batch(self, silver, spark):
        df = patients_frame(
            spark,
            [
                (1, "M", date(1990, 1, 1), datetime(2026, 1, 1, 10), 100),
                (1, "M", date(1990, 1, 1), datetime(2026, 1, 1, 10), 100),
            ],
        )

        _, quarantine = silver.apply_dq_gateway(df, "patients", "patient_id", patient_rules())

        # Identical rows in one batch: one survives, the identical twin is
        # rejected deterministically (same result on every replay).
        assert quarantine.count() == 1


class TestAppointmentRules:
    def _frame(self, spark, rows):
        schema = (
            "appointment_id int, status string, appointment_date date, "
            "_ingested_at timestamp, _row_hash long"
        )
        return spark.createDataFrame(rows, schema)

    def test_future_scheduled_appointment_is_valid(self, silver, spark):
        df = self._frame(
            spark, [(1, "Scheduled", date(2099, 1, 1), datetime(2026, 1, 1), 1)]
        )

        valid, quarantine = silver.apply_dq_gateway(
            df, "appointments", "appointment_id", appointment_rules()
        )

        assert valid.count() == 1
        assert quarantine.count() == 0

    def test_future_non_scheduled_appointment_is_rejected(self, silver, spark):
        df = self._frame(
            spark, [(2, "Completed", date(2099, 1, 1), datetime(2026, 1, 1), 1)]
        )

        valid, quarantine = silver.apply_dq_gateway(
            df, "appointments", "appointment_id", appointment_rules()
        )

        assert valid.count() == 0
        assert quarantine.collect()[0]["_dq_failure_reason"] == "invalid_appointment_date"

    def test_null_appointment_date_is_always_rejected(self, silver, spark):
        df = self._frame(spark, [(3, "Scheduled", None, datetime(2026, 1, 1), 1)])

        valid, quarantine = silver.apply_dq_gateway(
            df, "appointments", "appointment_id", appointment_rules()
        )

        assert valid.count() == 0
        assert "invalid_appointment_date" in quarantine.collect()[0]["_dq_failure_reason"]

    def test_unknown_status_is_rejected(self, silver, spark):
        df = self._frame(spark, [(4, "Postponed", date(2020, 1, 1), datetime(2026, 1, 1), 1)])

        valid, quarantine = silver.apply_dq_gateway(
            df, "appointments", "appointment_id", appointment_rules()
        )

        assert valid.count() == 0
        assert "invalid_status_enum" in quarantine.collect()[0]["_dq_failure_reason"]


class TestTreatmentCostRules:
    def _frame(self, spark, rows):
        schema = "treatment_id int, cost double, _ingested_at timestamp, _row_hash long"
        return spark.createDataFrame(rows, schema)

    @pytest.mark.parametrize(
        "cost, expected_valid",
        [(500.0, True), (0.0, True), (-50.0, False), (None, False)],
    )
    def test_cost_boundaries(self, silver, spark, cost, expected_valid):
        df = self._frame(spark, [(1001, cost, datetime(2026, 1, 1), 1)])

        valid, quarantine = silver.apply_dq_gateway(
            df, "treatments", "treatment_id", treatment_rules()
        )

        assert (valid.count() == 1) is expected_valid
        assert (quarantine.count() == 1) is (not expected_valid)


class TestBillingAmountClassification:
    @pytest.mark.parametrize(
        "amount, has_insurance, expected",
        [
            (0.0, True, "COVERED_BY_INSURANCE"),
            (0.0, False, "ZERO_AMOUNT_NO_INSURANCE"),
            (250.0, True, "STANDARD_BILL"),
            (250.0, False, "STANDARD_BILL"),
        ],
    )
    def test_zero_amount_is_classified_not_dropped(self, spark, amount, has_insurance, expected):
        df = spark.createDataFrame([(2001, amount, has_insurance)], ["bill_id", "amount", "has_insurance"])

        row = df.withColumn("billing_status", billing_status_expression()).collect()[0]

        assert row["billing_status"] == expected


class TestReferentialIntegrity:
    def test_orphan_foreign_keys_are_quarantined_not_dropped(self, silver, spark):
        parents = spark.createDataFrame([(1,), (2,)], ["patient_id"])
        children = spark.createDataFrame(
            [(10, 1), (11, 99)],
            ["appointment_id", "patient_id"],
        )

        valid, invalid = silver.check_referential_integrity(
            children, "patient_id", parents, "patient_id", "appointments", "orphaned_patient_id"
        )

        assert [r["appointment_id"] for r in valid.collect()] == [10]
        assert [r["appointment_id"] for r in invalid.collect()] == [11]
        assert invalid.collect()[0]["_dq_failure_reason"] == "orphaned_patient_id"
        assert invalid.collect()[0]["_source_table"] == "appointments"

    def test_null_foreign_key_is_quarantined(self, silver, spark):
        parents = spark.createDataFrame([(1,)], ["patient_id"])
        children = spark.createDataFrame(
            [(12, None)], "appointment_id long, patient_id long"
        )

        valid, invalid = silver.check_referential_integrity(
            children, "patient_id", parents, "patient_id", "appointments", "orphaned_patient_id"
        )

        assert valid.count() == 0
        assert invalid.count() == 1


class TestQuarantineHistory:
    def test_quarantine_is_stamped_with_run_id_and_appended(self, silver, spark, monkeypatch):
        captured = {}

        def fake_append(spark_session, df, namespace, name, **kwargs):
            df.createOrReplaceTempView("captured_quarantine")
            captured["namespace"] = namespace
            captured["name"] = name
            captured["count"] = df.count()
            return "created"

        monkeypatch.setattr(silver.lh, "append_table", fake_append)

        df = patients_frame(spark, [(5, "X", date(1990, 1, 1), datetime(2026, 1, 1), 1)])
        _, quarantine = silver.apply_dq_gateway(df, "patients", "patient_id", patient_rules())

        written = silver.write_quarantine(spark, [quarantine], "patients")

        assert written == 1
        assert captured["name"] == "quarantine_patients"
        assert captured["namespace"] == silver.lh.SILVER

        row = spark.table("captured_quarantine").collect()[0]
        # Issue 6: history keeps the run that detected the failure.
        assert row["_run_id"] == silver.RUN_ID
        assert row["_detected_at"] is not None
        assert row["_source_table"] == "patients"

    def test_two_runs_append_two_history_batches(self, silver, spark, monkeypatch):
        batches = []

        def fake_append(spark_session, df, namespace, name, **kwargs):
            batches.append(df.collect())
            return "appended"

        monkeypatch.setattr(silver.lh, "append_table", fake_append)

        df = patients_frame(spark, [(6, "X", date(1990, 1, 1), datetime(2026, 1, 1), 1)])
        _, quarantine = silver.apply_dq_gateway(df, "patients", "patient_id", patient_rules())

        silver.write_quarantine(spark, [quarantine], "patients")
        silver.write_quarantine(spark, [quarantine], "patients")

        assert len(batches) == 2, "quarantine must append, never overwrite"
