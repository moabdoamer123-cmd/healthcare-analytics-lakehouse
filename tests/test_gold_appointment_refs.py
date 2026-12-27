"""Gold dimension references must survive a treatment-only change.

When a treatment changes but its appointment does not, a scoped appointments
frame has no row for that appointment. The fact builds must resolve
patient_id/doctor_id from the FULL Silver appointments table instead, or the
scoped MERGE overwrites the correct values with NULL.
"""

APPT_SCHEMA = "appointment_id string, patient_id string, doctor_id string"
TRT_SCHEMA = (
    "treatment_id string, appointment_id string, treatment_type string, "
    "description string, cost double, treatment_cost_status string, "
    "treatment_date string"
)
BILL_SCHEMA = (
    "bill_id string, patient_id string, treatment_id string, bill_date string, "
    "payment_method string, payment_status string, amount double, "
    "billing_status string"
)


def test_treatment_change_without_appointment_change_keeps_patient_and_doctor(
    gold, spark, catalog, monkeypatch
):
    appointments = spark.createDataFrame(
        [("A1", "P1", "D1"), ("A2", "P2", "D2")], APPT_SCHEMA
    )
    # This run changed treatment T2 only; its appointment A2 is not in the run's
    # changed-key scope (only A1 was touched).
    treatments = spark.createDataFrame(
        [("T2", "A2", "X-ray", "desc", 120.0, "confirmed", "2026-01-02")],
        TRT_SCHEMA,
    )
    billing = spark.createDataFrame(
        [("B2", "P2", "T2", "2026-01-03", "Card", "Pending", 120.0, "Pending")],
        BILL_SCHEMA,
    )

    catalog.register(gold.lh.SILVER, "appointments", appointments)
    catalog.register(gold.lh.SILVER, "treatments", treatments).install(
        monkeypatch, gold
    )
    facts = gold.build_fact_frames(spark, treatments, billing)

    treatment_row = facts["fact_treatments"].select(
        "treatment_id", "appointment_id", "patient_id", "doctor_id"
    ).collect()[0]
    assert treatment_row["treatment_id"] == "T2"
    assert treatment_row["appointment_id"] == "A2"
    assert treatment_row["patient_id"] == "P2"
    assert treatment_row["doctor_id"] == "D2"

    financial_row = facts["fact_treatment_financials"].select(
        "treatment_id", "patient_id", "doctor_id"
    ).collect()[0]
    assert financial_row["patient_id"] == "P2"
    assert financial_row["doctor_id"] == "D2"

    billing_row = facts["fact_billing"].select("bill_id", "doctor_id").collect()[0]
    assert billing_row["doctor_id"] == "D2"

    billing_treatments_row = facts["fact_billing_treatments"].select(
        "bill_id", "doctor_id"
    ).collect()[0]
    assert billing_treatments_row["doctor_id"] == "D2"
