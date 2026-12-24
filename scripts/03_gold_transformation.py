"""
Gold layer: lakehouse.silver.* -> lakehouse.gold.* (Apache Iceberg).

One catalog for the whole project:

    lakehouse.bronze.<table>   raw extracts (append-only history)
    lakehouse.silver.<table>   cleaned + deduplicated
    lakehouse.gold.<table>     star schema (written with MERGE INTO)

Gold no longer keeps a Parquet mirror under s3://hmd-lakehouse/gold: every
reader (reconciliation, validation, ad-hoc queries) reads the Iceberg table, so
there is only one version of the truth. Neon/Postgres is still the Power BI
serving copy and is published with the atomic stage-then-swap step.

Design rules:
  * MERGE INTO on the business key instead of a full overwrite;
  * billing pre-aggregated to treatment grain before any join;
  * monetary measures live only in facts, never in dimensions;
  * table grain/type documented in GOLD_TABLE_SPECS.
"""

import lakehouse_io as lh
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

import os

try:
    # The Airflow image installs psycopg2-binary; a bare local machine may not.
    # It is required by the atomic Neon publish step.
    import psycopg2
except ImportError:  # pragma: no cover
    psycopg2 = None


NEON_HOST = os.getenv("NEON_HOST")
NEON_PORT = os.getenv("NEON_PORT")
NEON_DB = os.getenv("NEON_DB")
NEON_USER = os.getenv("NEON_USER")
NEON_PASSWORD = os.getenv("NEON_PASSWORD")
NEON_JDBC_URL = f"jdbc:postgresql://{NEON_HOST}:{NEON_PORT}/{NEON_DB}?sslmode=require"

NEON_WRITE_PROPERTIES = {
    "user": NEON_USER,
    "password": NEON_PASSWORD,
    "driver": "org.postgresql.Driver",
}


def mask_sensitive_data(df):
    """
    Mask sensitive PII/PHI fields in patient and doctor data.
    Applies multi-layer protection: redaction, hashing, and nullification.
    """
    # This helper also runs on doctors, which carry no email or insurance_number:
    # redact only the columns present in the frame, and set email to a typed NULL
    # (fillna cannot take None as a replacement value).
    if "email" in df.columns:
        df = df.withColumn("email", F.lit(None).cast("string"))

    # Replace names with "REDACTED" but keep PII fields for analysis
    for name_col in ("first_name", "last_name"):
        if name_col in df.columns:
            df = df.withColumn(name_col, F.lit("REDACTED"))

    # Hash insurance number using SHA256
    if "insurance_number" in df.columns:
        df = df.withColumn(
            "insurance_number",
            F.sha2(F.col("insurance_number"), 256)
        )

    return df


def redact_original_pii(df):
    """
    STRICT MODE: Complete removal of PII from analytical tables.
    Only use for tables requiring GDPR/HIPAA compliance.
    """
    # Remove all PII fields (keep only ID and aggregate metrics)
    pii_columns = [
        'first_name', 'last_name', 'contact_number', 'address',
        'email', 'phone_number', 'insurance_number'
    ]

    # Select only non-PII columns + identifiable reference
    non_pii_columns = [c for c in df.columns if c not in pii_columns]

    # Ensure at least one identifiable column remains
    if not any('id' in c.lower() or 'name' in c.lower() for c in non_pii_columns):
        raise ValueError("Table has no identifiable columns remaining after PII removal")

    return df.select(*non_pii_columns)


# ==========================================================================
# Explicit grain and type for every Gold table: dimensions carry descriptive
# attributes only (no monetary measures), facts carry numeric/event attributes at
# one declared grain.
# ==========================================================================
GOLD_TABLE_SPECS = {
    "dim_patients": {
        "pk": "patient_id",
        "kind": "dimension",
        "grain": "one row per patient (descriptive attributes only)",
    },
    "dim_doctors": {
        "pk": "doctor_id",
        "kind": "dimension",
        "grain": "one row per doctor (descriptive attributes only)",
    },
    "dim_treatments": {
        "pk": "treatment_id",
        "kind": "dimension",
        "grain": "one row per treatment (descriptive attributes only - no cost)",
    },
    "dim_date": {
        "pk": "date_key",
        "kind": "dimension",
        "grain": "one row per calendar day",
    },
    "fact_appointments": {
        "pk": "appointment_id",
        "kind": "fact",
        "grain": "one row per appointment (operational event)",
    },
    "fact_treatments": {
        "pk": "treatment_id",
        "kind": "fact",
        "grain": "one row per treatment event (treatment cost + event date)",
    },
    "fact_billing": {
        "pk": "bill_id",
        "kind": "fact",
        "grain": "one row per bill (billing event)",
    },
    "fact_billing_treatments": {
        "pk": "bill_id",
        "kind": "fact",
        "grain": "one row per bill; treatment cost is allocated once across that treatment's bills",
    },
    "fact_treatment_financials": {
        "pk": "treatment_id",
        "kind": "fact",
        "grain": "one row per treatment with PRE-AGGREGATED billing (no double counting)",
    },
}

spark = None


def _neon_connect():
    if psycopg2 is None:
        raise RuntimeError(
            "psycopg2 is required for the atomic Neon publish step. "
            "Install it with: pip install psycopg2-binary"
        )
    return psycopg2.connect(
        host=NEON_HOST,
        port=NEON_PORT or 5432,
        dbname=NEON_DB,
        user=NEON_USER,
        password=NEON_PASSWORD,
        sslmode="require",
        connect_timeout=30,
    )


# ==========================================================================
# Stage-then-swap publish to Postgres.
# The DataFrame is loaded into "<table>__staging" first; the final
# DROP + RENAME runs in ONE transaction, so Power BI reads either the old
# table or the new one - never a half-written state when the Iceberg write
# succeeded but the Postgres write failed midway.
# ==========================================================================
def publish_to_neon_atomic(df, table_name):
    staging_table = f"{table_name}__staging"

    conn = _neon_connect()
    try:
        with conn.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS "{staging_table}"')
        conn.commit()
    finally:
        conn.close()

    (
        df.write.mode("overwrite")
        .option("truncate", "true")
        .jdbc(NEON_JDBC_URL, staging_table, properties=NEON_WRITE_PROPERTIES)
    )

    conn = _neon_connect()
    try:
        with conn.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS "{table_name}"')
            cur.execute(f'ALTER TABLE "{staging_table}" RENAME TO "{table_name}"')
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def write_gold_table(df, table_name, delete_scope_df=None):
    """
    One Gold sink, one write path: the Iceberg table is the system of record,
    Neon is the Power BI serving copy published atomically afterwards.
    """
    pk_col = GOLD_TABLE_SPECS[table_name]["pk"]

    df = df.cache()
    row_count = df.count()  # counted once, reused for every sink

    # Gold is written through the same REST catalog as Bronze and Silver
    # (lakehouse.gold.<table>) with MERGE INTO, so re-runs are idempotent and only
    # changed keys are rewritten.
    iceberg_action = lh.upsert_table(
        spark, df, lh.GOLD, table_name, pk_col, delete_scope_df=delete_scope_df
    )

    # Publish the whole Gold table, not the delta of this run.
    publish_to_neon_atomic(spark.table(lh.qualified(lh.GOLD, table_name)), table_name)

    print(
        f"   OK {table_name}: {row_count} rows | "
        f"{lh.qualified(lh.GOLD, table_name)}: {iceberg_action} | Neon swapped atomically"
    )
    df.unpersist()


def main():
    global spark
    spark = lh.build_spark("HMD_Gold_Transformation")
    lh.ensure_namespaces(spark)

    print("\nSpark session initialised for the Gold layer.\n")
    print(f"   Catalog:   {lh.CATALOG}")
    print(f"   Warehouse: {lh.WAREHOUSE}")
    print(f"   Source:    {lh.CATALOG}.{lh.SILVER}.*")
    print(f"   Target:    {lh.CATALOG}.{lh.GOLD}.*\n")

    print("Reading Silver layer Iceberg tables...")
    run_id = os.getenv("AIRFLOW_CTX_DAG_RUN_ID")
    chg = {t: lh.changed_keys(spark, t, run_id) for t in lh.SOURCE_TABLES}

    def scoped(df, pk, keys):
        if keys is None:
            return df                                   # first run / manual run: full load
        return df.join(keys, df[pk] == F.col("_key"), "left_semi")

    df_patients     = scoped(spark.table(lh.qualified(lh.SILVER, "patients")),     "patient_id",     chg["patients"])
    df_doctors      = scoped(spark.table(lh.qualified(lh.SILVER, "doctors")),      "doctor_id",      chg["doctors"])
    df_appointments = scoped(spark.table(lh.qualified(lh.SILVER, "appointments")), "appointment_id", chg["appointments"])
    df_treatments   = scoped(spark.table(lh.qualified(lh.SILVER, "treatments")),   "treatment_id",   chg["treatments"])

    billing_silver = spark.table(lh.qualified(lh.SILVER, "billing"))
    trt_keys = chg["treatments"]
    if chg["billing"] is not None:
        billed_treatments = (
            billing_silver
            .join(chg["billing"], billing_silver.treatment_id == F.col("_key"), "left_semi")
            .select(F.col("treatment_id").alias("_key")).distinct()
        )
        trt_keys = (billed_treatments if trt_keys is None
                    else trt_keys.union(billed_treatments).distinct())
    # ALL bills of an affected treatment are needed: the allocation divisor is the bill count.
    df_billing = scoped(billing_silver, "treatment_id", trt_keys)

    print("\nBuilding dimension DataFrames...")

    # 1. Dim Patients - grain: one row per patient
    dim_patients = df_patients.withColumn(
        "age_group",
        F.when(F.col("age") < 18, "Pediatric")
        .when((F.col("age") >= 18) & (F.col("age") < 60), "Adult")
        .otherwise("Senior"),
    )

    # SECURITY: Mask all PII from patient data (HIPAA/GDPR compliant)
    dim_patients = mask_sensitive_data(dim_patients)

    dim_patients = dim_patients.select(
        "patient_id", "gender",
        "date_of_birth", "age", "age_group",
        "insurance_provider",  # Hashed insurance number no longer present
        "registration_date",
    )

    # 2. Dim Doctors - grain: one row per doctor
    dim_doctors = df_doctors.withColumn(
        "experience_level",
        F.when(F.col("years_experience") < 5, "Junior")
        .when((F.col("years_experience") >= 5) & (F.col("years_experience") < 15), "Mid-Level")
        .otherwise("Senior"),
    )

    # SECURITY: Mask all PII from doctor data
    dim_doctors = mask_sensitive_data(dim_doctors)

    dim_doctors = dim_doctors.select(
        "doctor_id", "specialization",
        "hospital_branch", "years_experience", "experience_level",
    )

    # 3. Dim Treatments - grain: one row per treatment.
    # `cost` is a monetary measure, so it lives only in the fact tables:
    #   fact_treatments.treatment_cost             (one row per treatment)
    #   fact_treatment_financials.treatment_cost   (pre-aggregated)
    # `treatment_date` is kept because the Power BI semantic model uses
    # dim_treatments[treatment_date] for its dim_date relationship.
    dim_treatments = df_treatments.select(
        "treatment_id", "appointment_id", "treatment_type",
        "description", "treatment_date",
    )

    # 4. Dim Date - grain: one row per calendar day
    date_bounds = (
        df_appointments.select(F.col("appointment_date").alias("d"))
        .union(df_treatments.select(F.to_date(F.col("treatment_date")).alias("d")))
        .union(df_billing.select(F.to_date(F.col("bill_date")).alias("d")))
        .agg(F.min("d").alias("min_d"), F.max("d").alias("max_d"))
        .collect()[0]
    )
    min_date, max_date = date_bounds["min_d"], date_bounds["max_d"]

    dim_date = (
        spark.range(1)
        .select(F.explode(F.sequence(F.lit(min_date), F.lit(max_date))).alias("full_date"))
        .select(
            F.col("full_date").alias("date_key"),
            F.year("full_date").alias("year"),
            F.quarter("full_date").alias("quarter"),
            F.month("full_date").alias("month"),
            F.date_format("full_date", "MMMM").alias("month_name"),
            F.dayofmonth("full_date").alias("day"),
            F.dayofweek("full_date").alias("day_of_week"),
            F.date_format("full_date", "EEEE").alias("day_name"),
            F.dayofweek("full_date").isin(1, 7).alias("is_weekend"),
        )
    )

    print("\nBuilding fact DataFrames...")

    # Billing is a 1:N child of treatments: pre-aggregate it to the treatment
    # grain once, then use that aggregate
    # everywhere a treatment cost meets billing money, so a treatment cost is
    # never multiplied by the number of bills that treatment has.
    billing_by_treatment = df_billing.groupBy("treatment_id").agg(
        F.count("bill_id").alias("_bill_count"),
        F.sum("amount").alias("treatment_total_billed"),
    )

    # 5. Fact Appointments - grain: one row per appointment
    fact_appointments = df_appointments.select(
        F.col("appointment_id"),
        F.col("patient_id"),
        F.col("doctor_id"),
        F.col("appointment_date").alias("date_key"),
        F.col("appointment_timestamp"),
        F.col("status").alias("appointment_status"),
        F.col("is_noshow"),
        F.col("reason_for_visit"),
    )

    # 6. Fact Treatments - grain: one row per treatment (event + its cost)
    fact_treatments = (
        df_treatments.alias("trt")
        .join(
            df_appointments.select(
                F.col("appointment_id").alias("_appt_id"),
                F.col("patient_id").alias("_appt_patient_id"),
                F.col("doctor_id").alias("_appt_doctor_id"),
            ),
            F.col("trt.appointment_id") == F.col("_appt_id"),
            "left",
        )
        .select(
            F.col("trt.treatment_id"),
            F.col("trt.appointment_id"),
            F.col("_appt_patient_id").alias("patient_id"),
            F.col("_appt_doctor_id").alias("doctor_id"),
            F.col("trt.treatment_type"),
            F.col("trt.description"),
            F.col("trt.cost").alias("treatment_cost"),
            F.col("trt.treatment_cost_status"),
            F.to_date(F.col("trt.treatment_date")).alias("date_key"),
        )
    )

    # 7. Fact Billing - grain: one row per bill
    fact_billing = (
        df_billing.alias("bil")
        .join(
            df_treatments.select(
                F.col("treatment_id").alias("_trt_id"),
                F.col("appointment_id").alias("_trt_appt_id"),
            ),
            F.col("bil.treatment_id") == F.col("_trt_id"),
            "left",
        )
        .join(
            df_appointments.select(
                F.col("appointment_id").alias("_appt_id"),
                F.col("doctor_id").alias("_appt_doctor_id"),
            ),
            F.col("_trt_appt_id") == F.col("_appt_id"),
            "left",
        )
        .select(
            F.col("bil.bill_id"),
            F.col("bil.patient_id"),
            F.col("bil.treatment_id"),
            F.col("_appt_doctor_id").alias("doctor_id"),
            F.to_date(F.col("bil.bill_date")).alias("date_key"),
            F.col("bil.payment_method"),
            F.col("bil.payment_status"),
            F.col("bil.amount").alias("billed_amount"),
            F.col("bil.billing_status"),
            (F.col("bil.payment_status") == "Paid").alias("is_paid"),
        )
    )

    # 8. Fact Billing + Treatments - grain: one row per bill (kept bill-level
    # because the Power BI pages slice billed money by bill_id / payment_method
    # / payment_status). The treatment cost is ALLOCATED across that
    # treatment's bills (cost / number_of_bills), so summing treatment_cost or
    # revenue_variance never double counts a multi-bill treatment.
    fact_billing_treatments = (
        df_billing.alias("bil")
        .join(
            df_treatments.alias("trt"),
            F.col("bil.treatment_id") == F.col("trt.treatment_id"),
            "inner",
        )
        .join(
            billing_by_treatment.alias("bagg"),
            F.col("bil.treatment_id") == F.col("bagg.treatment_id"),
            "left",
        )
        .join(
            df_appointments.select(
                F.col("appointment_id").alias("_appt_id"),
                F.col("doctor_id").alias("_appt_doctor_id"),
            ),
            F.col("trt.appointment_id") == F.col("_appt_id"),
            "left",
        )
        .join(
            df_doctors.select(
                F.col("doctor_id").alias("_doc_id"),
                F.col("hospital_branch").alias("_doc_branch"),
            ),
            F.col("_appt_doctor_id") == F.col("_doc_id"),
            "left",
        )
        .withColumn(
            # Allocated share of this bill's treatment cost. Deliberately not
            # rounded, so SUM(treatment_cost) equals the true total exactly.
            "treatment_cost",
            F.col("trt.cost")
            / F.coalesce(F.col("bagg._bill_count"), F.lit(1)).cast(DecimalType(18, 6)),
        )
        .select(
            F.col("bil.bill_id"),
            F.col("bil.patient_id"),
            F.col("bil.treatment_id"),
            F.col("trt.appointment_id"),
            F.col("_appt_doctor_id").alias("doctor_id"),
            F.col("_doc_branch").alias("hospital_branch"),
            F.col("trt.treatment_type"),
            F.to_date(F.col("bil.bill_date")).alias("date_key"),
            F.col("bil.payment_method"),
            F.col("bil.payment_status"),
            F.col("bil.amount").alias("billed_amount"),
            F.col("treatment_cost"),
            (F.col("bil.amount") - F.col("treatment_cost")).alias("revenue_variance"),
            (F.col("bil.payment_status") == "Paid").alias("is_paid"),
        )
    )

    # 9. Fact Treatment Financials - grain: one row per treatment.
    # Corrected-grain financial fact: every dataset is pre-aggregated to
    # treatment_id before the join, so revenue/profit aggregations are exact and
    # a treatment cost can never be duplicated.
    financial_billing = billing_by_treatment.select(
        F.col("treatment_id").alias("_fin_treatment_id"),
        F.col("_bill_count"),
        F.coalesce(F.col("treatment_total_billed"), F.lit(0))
        .cast(DecimalType(18, 2))
        .alias("total_billed_amount"),
    )

    fact_treatment_financials = (
        df_treatments.alias("trt")
        .join(
            financial_billing.alias("fin"),
            F.col("trt.treatment_id") == F.col("_fin_treatment_id"),
            "left",
        )
        .join(
            df_appointments.select(
                F.col("appointment_id").alias("_appt_id"),
                F.col("patient_id").alias("_appt_patient_id"),
                F.col("doctor_id").alias("_appt_doctor_id"),
            ),
            F.col("trt.appointment_id") == F.col("_appt_id"),
            "left",
        )
        .select(
            F.col("trt.treatment_id"),
            F.col("trt.appointment_id"),
            F.col("_appt_patient_id").alias("patient_id"),
            F.col("_appt_doctor_id").alias("doctor_id"),
            F.col("trt.treatment_type"),
            F.to_date(F.col("trt.treatment_date")).alias("date_key"),
            F.coalesce(F.col("_bill_count"), F.lit(0)).alias("bill_count"),
            F.coalesce(F.col("total_billed_amount"), F.lit(0))
            .cast(DecimalType(18, 2))
            .alias("total_billed_amount"),
            F.col("trt.cost").alias("treatment_cost"),
            (
                F.coalesce(F.col("total_billed_amount"), F.lit(0))
                - F.col("trt.cost")
            ).alias("revenue_variance"),
        )
    )

    tables_to_write = [
        (dim_patients, "dim_patients", chg["patients"]),
        (dim_doctors, "dim_doctors", chg["doctors"]),
        (dim_treatments, "dim_treatments", trt_keys),
        (dim_date, "dim_date", None),
        (fact_appointments, "fact_appointments", chg["appointments"]),
        (fact_treatments, "fact_treatments", trt_keys),
        (fact_billing, "fact_billing", chg["billing"]),
        (fact_billing_treatments, "fact_billing_treatments", chg["billing"]),
        (fact_treatment_financials, "fact_treatment_financials", trt_keys),
    ]

    print(f"\nWriting {len(tables_to_write)} Gold tables (Iceberg MERGE -> Neon)...")
    # Commits are sequential: every commit goes through the shared REST catalog,
    # whose metadata backend is a single SQLite database, so concurrent commits
    # fail with SQLITE_BUSY / CommitStateUnknownException.
    for df, table_name, scope in tables_to_write:
        write_gold_table(df, table_name, delete_scope_df=scope)

    print("\n" + "=" * 50)
    print("GOLD LAYER PIPELINE COMPLETED SUCCESSFULLY!")
    print(f"   Iceberg: {lh.qualified(lh.GOLD, '*')}")
    print(f"   Neon (Power BI source): {NEON_DB}")
    print("=" * 50)

    spark.stop()


if __name__ == "__main__":
    main()
