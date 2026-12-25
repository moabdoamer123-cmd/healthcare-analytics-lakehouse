"""
Silver layer: lakehouse.bronze.* -> lakehouse.silver.* (Apache Iceberg).

Everything happens inside the same `lakehouse` REST catalog as Bronze and Gold.

Key behaviours:
  * deterministic dedup: newest ingestion batch wins, `_row_hash` breaks ties
    inside a batch, so the same input always yields the same row;
  * NULL-safe data-quality rules;
  * quarantine is append-only history with a run id and detection timestamp;
  * age is computed at the event date, not at processing time;
  * future appointments are rejected only when their status is not SCHEDULED;
  * Silver is written with MERGE INTO (idempotent re-runs) and pruned to the
    current valid key set, so a record that becomes invalid stops appearing as
    valid data.
"""

import os
import uuid

from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType, IntegerType
from pyspark.sql.window import Window

import lakehouse_io as lh

RECONCILIATION_RESULTS = []
RUN_ID = os.getenv("AIRFLOW_CTX_DAG_RUN_ID") or f"manual-{uuid.uuid4().hex[:8]}"


# ---------------------------------------------------------------------------
# Bronze history -> latest snapshot per key
# ---------------------------------------------------------------------------
def latest_bronze(spark, table_name, pk_col):
    """One row per key, restricted to the keys in this Bronze batch.

    Falls back to the full Bronze snapshot when this run appended nothing (for
    example Bronze was executed outside the Airflow run).
    """
    return lh.latest_bronze(spark, table_name, pk_col, run_id=RUN_ID)


# ---------------------------------------------------------------------------
# Data-quality gateway
# ---------------------------------------------------------------------------
def apply_dq_gateway(df, table_name, pk_col, rules):
    null_pk_cond = F.col(pk_col).isNull()

    order = [F.col("_ingested_at").desc(), F.col("_row_hash").desc()]
    if "_source_updated_at" in df.columns:      # older Bronze tables do not have it yet
        order.insert(0, F.col("_source_updated_at").desc_nulls_last())
    window = Window.partitionBy(pk_col).orderBy(*order)
    df = df.withColumn("_rn", F.row_number().over(window))
    dup_cond = (F.col("_rn") > 1) & F.col(pk_col).isNotNull()

    all_rules = [
        ("null_primary_key", null_pk_cond),
        ("duplicate_primary_key", dup_cond),
    ] + rules

    reason_cols = []
    for reason, cond in all_rules:
        rc = f"_fail_{reason}"
        df = df.withColumn(rc, F.when(cond, F.lit(reason)))
        reason_cols.append(rc)

    df = df.withColumn(
        "_dq_failures",
        F.filter(F.array(*[F.col(c) for c in reason_cols]), lambda x: x.isNotNull()),
    )
    df = df.drop(*reason_cols, "_rn")

    valid_df = df.filter(F.size("_dq_failures") == 0).drop("_dq_failures")

    quarantine_df = (
        df.filter(F.size("_dq_failures") > 0)
        .withColumn("_dq_failure_reason", F.concat_ws("; ", F.col("_dq_failures")))
        .drop("_dq_failures")
        .withColumn("_quarantined_at", F.current_timestamp())
        .withColumn("_source_table", F.lit(table_name))
    )
    return valid_df, quarantine_df


def check_referential_integrity(df, fk_col, parent_valid_df, parent_key_col, table_name, reason_label):
    """
    Anti-join style FK check. Rows whose FK has no match among the parent's
    already-validated keys are quarantined with a clear reason instead of
    silently vanishing inside an inner join.
    """
    parent_keys = parent_valid_df.select(F.col(parent_key_col).alias("_parent_key")).distinct()
    joined = df.join(parent_keys, df[fk_col] == F.col("_parent_key"), "left")

    valid = joined.filter(F.col("_parent_key").isNotNull()).drop("_parent_key")
    invalid = (
        joined.filter(F.col("_parent_key").isNull())
        .drop("_parent_key")
        .withColumn("_dq_failure_reason", F.lit(reason_label))
        .withColumn("_quarantined_at", F.current_timestamp())
        .withColumn("_source_table", F.lit(table_name))
    )
    return valid, invalid


def write_quarantine(spark, quarantine_dfs, table_name):
    """
    Append quarantine records with full operational metadata. History from
    earlier runs is preserved instead of being overwritten.
    """
    combined = None
    for qdf in quarantine_dfs:
        if qdf is None:
            continue
        stamped = (
            qdf.withColumn("_run_id", F.lit(RUN_ID))
            .withColumn("_detected_at", F.current_timestamp())
        )
        combined = stamped if combined is None else combined.unionByName(stamped, allowMissingColumns=True)

    if combined is None:
        return 0

    combined = combined.cache()
    q_count = combined.count()
    target = lh.qualified(lh.SILVER, f"quarantine_{table_name}")
    lh.append_table(spark, combined, lh.SILVER, f"quarantine_{table_name}")

    if q_count > 0:
        print(f"   🚧 {q_count} record(s) quarantined -> {target}")
    else:
        print(f"   ✅ No records quarantined for {table_name} in this run")

    combined.unpersist()
    return q_count


def reconcile_counts(spark, table_name, pk_col):
    """
    Key-level accounting between the full Bronze snapshot, Silver and the
    append-only quarantine.

    Row arithmetic alone is no longer valid now that Silver only reprocesses the
    affected keys: a previously valid row can move to quarantine, leaving Silver
    smaller than the historic count. Every Bronze key must be either in Silver
    or quarantined *ever*, and Silver may not hold a key Bronze never produced.
    """
    bronze = lh.latest_bronze(spark, table_name, pk_col)
    bronze_count = bronze.count()
    silver_df = spark.table(lh.qualified(lh.SILVER, table_name))
    silver_count = silver_df.count()

    bronze_keys = (
        bronze.select(F.col(pk_col).alias("_key"))
        .where(F.col(pk_col).isNotNull())
        .distinct()
    )
    silver_keys = (
        silver_df.select(F.col(pk_col).alias("_key"))
        .where(F.col(pk_col).isNotNull())
        .distinct()
    )

    missing_keys = bronze_keys.subtract(silver_keys)
    orphan_keys = silver_keys.subtract(bronze_keys)
    missing_from_silver = missing_keys.count()
    silver_keys_not_in_bronze = orphan_keys.count()

    quarantine_table = f"quarantine_{table_name}"
    if lh.table_exists(spark, lh.SILVER, quarantine_table):
        quarantine_df = spark.table(lh.qualified(lh.SILVER, quarantine_table))
        quarantine_keys = (
            quarantine_df.select(F.col(pk_col).alias("_key"))
            .where(F.col(pk_col).isNotNull())
            .distinct()
        )
        quarantine_count = quarantine_df.filter(F.col("_run_id") == RUN_ID).count()
        unaccounted = missing_keys.subtract(quarantine_keys).count()
    else:
        quarantine_count = 0
        unaccounted = missing_from_silver

    is_balanced = unaccounted == 0 and silver_keys_not_in_bronze == 0
    status = "✅ MATCH" if is_balanced else "❌ MISMATCH"

    print(
        f"   🔍 Reconciliation [{table_name}]: bronze_latest={bronze_count} -> "
        f"silver={silver_count} | missing_from_silver={missing_from_silver} "
        f"quarantine(run)={quarantine_count} unaccounted={unaccounted} "
        f"silver_keys_not_in_bronze={silver_keys_not_in_bronze}  {status}"
    )
    if not is_balanced:
        print("      ⚠️  some Bronze keys are neither valid in Silver nor quarantined — investigate immediately!")

    RECONCILIATION_RESULTS.append(
        {
            "table": table_name,
            "bronze_count": bronze_count,
            "silver_count": silver_count,
            "missing_from_silver": missing_from_silver,
            "quarantine_count": quarantine_count,
            "unaccounted": unaccounted,
            "silver_keys_not_in_bronze": silver_keys_not_in_bronze,
            "balanced": is_balanced,
        }
    )
    return is_balanced


def record_changes(spark, valid_df, table_name, pk_col, run_id):
    """Append old -> new for every row whose non-key columns actually changed."""
    if not lh.table_exists(spark, lh.SILVER, table_name):
        return 0
    old = spark.table(lh.qualified(lh.SILVER, table_name))
    # Lineage columns change on every run; they are not business values.
    cols = [
        c for c in valid_df.columns
        if c in old.columns and c != pk_col and not c.startswith("_")
    ]
    if not cols:
        return 0

    j = old.alias("o").join(
        valid_df.alias("n"), F.col(f"o.{pk_col}") == F.col(f"n.{pk_col}"), "inner"
    )
    changed = F.filter(
        F.array(*[
            F.when(
                ~F.col(f"o.{c}").cast("string").eqNullSafe(F.col(f"n.{c}").cast("string")),
                F.lit(c),
            )
            for c in cols
        ]),
        lambda x: x.isNotNull(),
    )
    log = (
        j.select(
            F.lit(table_name).alias("table_name"),
            F.col(f"n.{pk_col}").cast("string").alias("key_value"),
            changed.alias("changed_columns"),
            F.to_json(F.struct(*[F.col(f"o.{c}").alias(c) for c in cols])).alias("old_values"),
            F.to_json(F.struct(*[F.col(f"n.{c}").alias(c) for c in cols])).alias("new_values"),
            F.lit(run_id).alias("run_id"),
            F.current_timestamp().alias("detected_at"),
        )
        .filter(F.size("changed_columns") > 0)
    )
    n = log.count()
    if n:
        lh.append_table(spark, log, lh.SILVER, "_change_log")
        print(f"   [NOTE] {n} changed row(s) recorded in silver._change_log")
    return n


def publish_silver(spark, valid_df, table_name, pk_col, affected_df):
    valid_df = valid_df.cache()
    # Record old -> new before the MERGE overwrites the old values.
    record_changes(spark, valid_df, table_name, pk_col, RUN_ID)
    action = lh.upsert_table(spark, valid_df, lh.SILVER, table_name, pk_col)
    # Only keys reprocessed in this batch may be pruned, otherwise an
    # incremental run would delete every key it did not touch.
    pruned = lh.prune_to_keys(
        spark, lh.SILVER, table_name, pk_col, valid_df, affected_keys_df=affected_df
    )
    lh.record_changed_keys(spark, table_name, affected_df, pk_col, RUN_ID)
    valid_count = valid_df.count()
    valid_df.unpersist()
    print(
        f"✅ {table_name}: {valid_count} valid rows -> {lh.qualified(lh.SILVER, table_name)} "
        f"({action}, pruned {pruned} stale row(s))"
    )


# ---------------------------------------------------------------------------
# Per-table cleaning
# ---------------------------------------------------------------------------
def process_patients(spark):
    print("\n🔄 Processing Silver: Patients...")
    df = latest_bronze(spark, "patients", "patient_id")
    affected_count = df.count()
    print(f"   📊 Bronze keys in this batch: {affected_count}")

    df_clean = (
        df.withColumn("patient_id", F.trim(F.col("patient_id")))
        .withColumn("first_name", F.initcap(F.trim(F.col("first_name"))))
        .withColumn("last_name", F.initcap(F.trim(F.col("last_name"))))
        .withColumn("gender", F.upper(F.trim(F.col("gender"))))
        .withColumn("date_of_birth", F.to_date(F.col("date_of_birth")))
        .withColumn("registration_date", F.to_date(F.col("registration_date")))
        .withColumn("email", F.trim(F.col("email")))
        .withColumn(
            "age",
            # Event date, not processing date — backfills cannot
            # rewrite the historical age of a patient.
            F.floor(
                F.datediff(F.col("registration_date"), F.col("date_of_birth")) / 365.25
            ).cast(IntegerType()),
        )
    )

    rules = [
        ("invalid_date_of_birth",
         F.col("date_of_birth").isNull() | (F.col("date_of_birth") > F.current_date())),
        ("age_out_of_range",
         F.col("age").isNull() | (F.col("age") < 0) | (F.col("age") > 120)),
        ("invalid_gender",
         F.col("gender").isNull() | (~F.col("gender").isin("M", "F"))),
    ]

    valid_df, dq_quarantine = apply_dq_gateway(df_clean, "patients", "patient_id", rules)
    write_quarantine(spark, [dq_quarantine], "patients")
    publish_silver(spark, valid_df, "patients", "patient_id", df)
    reconcile_counts(spark, "patients", "patient_id")
    return spark.table(lh.qualified(lh.SILVER, "patients")).cache()


def process_doctors(spark):
    print("\n🔄 Processing Silver: Doctors...")
    df = latest_bronze(spark, "doctors", "doctor_id")
    affected_count = df.count()
    print(f"   📊 Bronze keys in this batch: {affected_count}")

    df_clean = (
        df.withColumn("doctor_id", F.trim(F.col("doctor_id")))
        .withColumn("first_name", F.initcap(F.trim(F.col("first_name"))))
        .withColumn("last_name", F.initcap(F.trim(F.col("last_name"))))
        .withColumn("specialization", F.initcap(F.trim(F.col("specialization"))))
        .withColumn("hospital_branch", F.trim(F.col("hospital_branch")))
        .withColumn("years_experience", F.col("years_experience").cast(IntegerType()))
    )

    rules = [
        ("invalid_years_experience",
         F.col("years_experience").isNull() | (F.col("years_experience") < 0)),
    ]

    valid_df, dq_quarantine = apply_dq_gateway(df_clean, "doctors", "doctor_id", rules)
    write_quarantine(spark, [dq_quarantine], "doctors")
    publish_silver(spark, valid_df, "doctors", "doctor_id", df)
    reconcile_counts(spark, "doctors", "doctor_id")
    return spark.table(lh.qualified(lh.SILVER, "doctors")).cache()


def process_appointments(spark, valid_patients_df, valid_doctors_df):
    print("\n🔄 Processing Silver: Appointments...")
    df = latest_bronze(spark, "appointments", "appointment_id")
    affected_count = df.count()
    print(f"   📊 Bronze keys in this batch: {affected_count}")

    padded_time = F.regexp_replace(F.trim(F.col("appointment_time")), r"^(\d):", r"0$1:")

    status_lower = F.lower(F.trim(F.col("status")))
    status_clean = (
        F.when(status_lower.isin("no-show", "no show", "noshow"), F.lit("No-Show"))
        .when(status_lower == "scheduled", F.lit("Scheduled"))
        .when(status_lower == "completed", F.lit("Completed"))
        .when(status_lower == "cancelled", F.lit("Cancelled"))
        .otherwise(F.initcap(F.trim(F.col("status"))))
    )

    df_clean = (
        df.withColumn("appointment_id", F.trim(F.col("appointment_id")))
        .withColumn("patient_id", F.trim(F.col("patient_id")))
        .withColumn("doctor_id", F.trim(F.col("doctor_id")))
        .withColumn("status", status_clean)
        .withColumn("appointment_date", F.to_date(F.col("appointment_date")))
        .withColumn(
            "appointment_timestamp",
            F.to_timestamp(
                F.concat_ws(" ", F.col("appointment_date"), padded_time), "yyyy-MM-dd HH:mm:ss"
            ),
        )
        .withColumn("is_noshow", F.col("status") == "No-Show")
    )

    rules = [
        # NULL-safe enum validation.
        ("invalid_status_enum",
         F.col("status").isNull()
         | (~F.col("status").isin("Scheduled", "Completed", "Cancelled", "No-Show"))),

        # Future SCHEDULED appointments are valid business records.
        ("invalid_appointment_date",
         F.col("appointment_date").isNull()
         | (F.col("appointment_date").isNotNull()
            & (F.col("appointment_date") > F.current_date())
            & (F.col("status") != "Scheduled"))),
    ]

    valid_df, dq_quarantine = apply_dq_gateway(df_clean, "appointments", "appointment_id", rules)

    valid_df, fk_patient_q = check_referential_integrity(
        valid_df, "patient_id", valid_patients_df, "patient_id", "appointments", "orphaned_patient_id"
    )
    valid_df, fk_doctor_q = check_referential_integrity(
        valid_df, "doctor_id", valid_doctors_df, "doctor_id", "appointments", "orphaned_doctor_id"
    )

    write_quarantine(spark, [dq_quarantine, fk_patient_q, fk_doctor_q], "appointments")
    publish_silver(spark, valid_df, "appointments", "appointment_id", df)
    reconcile_counts(spark, "appointments", "appointment_id")
    return spark.table(lh.qualified(lh.SILVER, "appointments")).cache()


def process_treatments(spark, valid_appointments_df):
    print("\n🔄 Processing Silver: Treatments...")
    df = latest_bronze(spark, "treatments", "treatment_id")
    affected_count = df.count()
    print(f"   📊 Bronze keys in this batch: {affected_count}")

    df_clean = (
        df.withColumn("treatment_id", F.trim(F.col("treatment_id")))
        .withColumn("appointment_id", F.trim(F.col("appointment_id")))
        .withColumn("treatment_type", F.initcap(F.trim(F.col("treatment_type"))))
        .withColumn("cost", F.regexp_replace(F.col("cost"), '"', "").cast(DecimalType(10, 2)))
        .withColumn("treatment_date", F.to_timestamp(F.col("treatment_date")))
        .withColumn(
            "treatment_cost_status",
            F.when(F.col("cost") == 0, F.lit("FREE_OR_COVERED"))
            .when(F.col("cost") > 0, F.lit("STANDARD_COST"))
            .otherwise(F.lit("UNKNOWN")),
        )
    )

    rules = [
        ("invalid_negative_or_null_cost",
         F.col("cost").isNull() | (F.col("cost") < 0)),
    ]

    valid_df, dq_quarantine = apply_dq_gateway(df_clean, "treatments", "treatment_id", rules)

    valid_df, fk_appt_q = check_referential_integrity(
        valid_df, "appointment_id", valid_appointments_df, "appointment_id",
        "treatments", "orphaned_appointment_id"
    )

    write_quarantine(spark, [dq_quarantine, fk_appt_q], "treatments")
    publish_silver(spark, valid_df, "treatments", "treatment_id", df)
    reconcile_counts(spark, "treatments", "treatment_id")
    return spark.table(lh.qualified(lh.SILVER, "treatments")).cache()


def process_billing(spark, valid_patients_df, valid_treatments_df):
    print("\n🔄 Processing Silver: Billing...")
    df = latest_bronze(spark, "billing", "bill_id")
    affected_count = df.count()
    print(f"   📊 Bronze keys in this batch: {affected_count}")

    has_insurance_col = "insurance_provider" in df.columns

    if has_insurance_col:
        insurance_cond = (
            F.col("insurance_provider").isNotNull()
            & (F.trim(F.col("insurance_provider")) != "")
        )
    else:
        insurance_cond = F.lit(False)

    df_clean = (
        df.withColumn("bill_id", F.trim(F.col("bill_id")))
        .withColumn("patient_id", F.trim(F.col("patient_id")))
        .withColumn("treatment_id", F.trim(F.col("treatment_id")))
        .withColumn("amount", F.regexp_replace(F.col("amount"), '"', "").cast(DecimalType(10, 2)))
        .withColumn("payment_method", F.initcap(F.trim(F.col("payment_method"))))
        .withColumn("payment_status", F.initcap(F.trim(F.col("payment_status"))))
        .withColumn("bill_date", F.to_timestamp(F.col("bill_date")))
        .withColumn(
            "billing_status",
            F.when((F.col("amount") == 0) & insurance_cond, F.lit("COVERED_BY_INSURANCE"))
            .when((F.col("amount") == 0) & ~insurance_cond, F.lit("ZERO_AMOUNT_NO_INSURANCE"))
            .when(F.col("amount") > 0, F.lit("STANDARD_BILL"))
            .otherwise(F.lit("UNKNOWN")),
        )
    )

    rules = [
        ("invalid_negative_or_null_amount",
         F.col("amount").isNull() | (F.col("amount") < 0)),
        # NULL-safe enum validation.
        ("invalid_payment_status_enum",
         F.col("payment_status").isNull()
         | (~F.col("payment_status").isin("Paid", "Pending", "Failed", "Refunded"))),
    ]

    valid_df, dq_quarantine = apply_dq_gateway(df_clean, "billing", "bill_id", rules)

    valid_df, fk_patient_q = check_referential_integrity(
        valid_df, "patient_id", valid_patients_df, "patient_id", "billing", "orphaned_patient_id"
    )
    valid_df, fk_treatment_q = check_referential_integrity(
        valid_df, "treatment_id", valid_treatments_df, "treatment_id", "billing", "orphaned_treatment_id"
    )

    write_quarantine(spark, [dq_quarantine, fk_patient_q, fk_treatment_q], "billing")
    publish_silver(spark, valid_df, "billing", "bill_id", df)
    reconcile_counts(spark, "billing", "bill_id")


def main():
    spark = lh.build_spark("HMD_Silver_Ingestion")
    lh.ensure_namespaces(spark)

    print("\n" + "=" * 60)
    print("SILVER LAYER INGESTION — Iceberg")
    print("=" * 60)
    print(f"   Source: {lh.CATALOG}.{lh.BRONZE}.*")
    print(f"   Target: {lh.CATALOG}.{lh.SILVER}.*")
    print(f"   Run id: {RUN_ID}")
    print("=" * 60)

    patients_silver = process_patients(spark)
    doctors_silver = process_doctors(spark)
    appointments_silver = process_appointments(spark, patients_silver, doctors_silver)
    treatments_silver = process_treatments(spark, appointments_silver)
    process_billing(spark, patients_silver, treatments_silver)

    print("\n" + "=" * 60)
    print("RECONCILIATION SUMMARY (Bronze latest -> Silver + Quarantine)")
    print("=" * 60)
    all_balanced = True
    for result in RECONCILIATION_RESULTS:
        icon = "✅" if result["balanced"] else "❌"
        print(
            f"{icon} {result['table']:<15} bronze={result['bronze_count']:<6} "
            f"silver={result['silver_count']:<6} missing={result['missing_from_silver']:<4} "
            f"quarantine(run)={result['quarantine_count']:<4} unaccounted={result['unaccounted']}"
        )
        all_balanced = all_balanced and result["balanced"]

    if not all_balanced:
        raise ValueError(
            "Row-count reconciliation failed for one or more tables — "
            "possible silent data loss. See the mismatch details above."
        )

    print("\n" + "=" * 60)
    print("🎉 SILVER LAYER PIPELINE COMPLETED SUCCESSFULLY!")
    print("=" * 60)
    spark.stop()


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        print(f"\n❌ Pipeline failed with error: {e}")
        raise
