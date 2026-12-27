"""
Gold layer: lakehouse.silver.* -> lakehouse.gold.* (Apache Iceberg).

One catalog for the whole project:

    lakehouse.bronze.<table>   raw extracts (append-only history)
    lakehouse.silver.<table>   cleaned + deduplicated
    lakehouse.gold.<table>     star schema (written with MERGE INTO)

Gold no longer keeps a Parquet mirror under s3://hmd-lakehouse/gold: every
reader (reconciliation, validation, ad-hoc queries) reads the Iceberg table, so
there is only one version of the truth. Neon/Postgres is still the Power BI
serving copy. The first run (or a schema change) uses the atomic
stage-then-swap; later runs stage only the keys this run touched and MERGE
them into the serving table.

Design rules:
  * MERGE INTO on the business key instead of a full overwrite;
  * billing pre-aggregated to treatment grain before any join;
  * monetary measures live only in facts, never in dimensions;
  * table grain/type documented in GOLD_TABLE_SPECS;
  * soft-deleted keys (and rows that point at them) are excluded from every
    Gold table and removed from Neon by the same scoped-delta publish; the
    cascade stops at treatments. Billing rows survive a patient/doctor/
    appointment/treatment delete and are attributed to the unknown member
    (`patient_id = '-1'`), so historical revenue never changes.
"""

import lakehouse_io as lh
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

import os
import time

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
        "grain": "one row per bill (billed money only; treatment cost lives in fact_treatment_financials)",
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
# Publish to the Neon serving layer.
#
# First run (table absent) or a schema change: load "<table>__staging" and
# run DROP + RENAME in ONE transaction, so Power BI never reads a half-written
# table. Later runs: stage only the keys this run touched, remove scoped keys
# that left the valid set, and MERGE the staged rows into the serving table.
# ==========================================================================
def _serving_columns(conn, table_name):
    """Columns of the existing serving table, or [] when the table is absent."""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema = 'public' AND table_name = %s "
            "ORDER BY ordinal_position",
            (table_name,),
        )
        return [row[0] for row in cur.fetchall()]


def _load_staging(df, staging_table, attempts=3):
    """Load a DataFrame into the staging table through JDBC.

    A pooled Neon connection can drop with EOFException during a burst of
    staging writes, so a failed load is retried with a short backoff after
    recreating the staging table.
    """
    for attempt in range(1, attempts + 1):
        conn = _neon_connect()
        try:
            with conn.cursor() as cur:
                cur.execute(f'DROP TABLE IF EXISTS "{staging_table}"')
            conn.commit()
        finally:
            conn.close()

        try:
            (
                df.write.mode("overwrite")
                .option("truncate", "true")
                .jdbc(NEON_JDBC_URL, staging_table, properties=NEON_WRITE_PROPERTIES)
            )
            return
        except Exception:
            if attempt == attempts:
                raise
            time.sleep(5 * attempt)


def _serving_row_count(cur, table_name):
    cur.execute(f'SELECT COUNT(*) FROM "{table_name}"')
    return int(cur.fetchone()[0])


def publish_to_neon_atomic(df, table_name, pk_col=None, stale_keys=None, full_df=None):
    """Publish this run's Gold rows to the Neon serving table.

    ``df`` holds the rows this run touched (the scoped delta). ``stale_keys``
    are touched keys that no longer exist in Gold and must be deleted from the
    serving table. ``full_df`` is the full Iceberg table, used only for the
    first-run / schema-change stage-then-swap path.
    """
    staging_table = f"{table_name}__staging"
    pk_col = pk_col or GOLD_TABLE_SPECS[table_name]["pk"]
    stale_keys = list(stale_keys or [])

    conn = _neon_connect()
    try:
        serving_columns = _serving_columns(conn, table_name)
    finally:
        conn.close()

    if not serving_columns or set(serving_columns) != set(df.columns):
        # First run (table absent) or schema change: full stage-then-swap.
        load_df = full_df if full_df is not None else df
        staged_rows = load_df.count()
        _load_staging(load_df, staging_table)

        conn = _neon_connect()
        try:
            with conn.cursor() as cur:
                served_before = (
                    _serving_row_count(cur, table_name) if serving_columns else 0
                )
                cur.execute(f'DROP TABLE IF EXISTS "{table_name}"')
                cur.execute(f'ALTER TABLE "{staging_table}" RENAME TO "{table_name}"')
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()
        return {
            "mode": "full_swap",
            "staged_rows": staged_rows,
            "deleted_rows": 0,
            "merged_rows": staged_rows,
            "served_before": served_before,
            "served_after": staged_rows,
        }

    # Later runs: stage the delta, delete stale scoped keys, MERGE the delta.
    staged_rows = df.count()
    _load_staging(df, staging_table)

    columns = list(df.columns)
    update_cols = [c for c in columns if c != pk_col]
    set_clause = ", ".join(f'"{c}" = s."{c}"' for c in update_cols)
    insert_cols = ", ".join(f'"{c}"' for c in columns)
    insert_values = ", ".join(f's."{c}"' for c in columns)

    conn = _neon_connect()
    try:
        with conn.cursor() as cur:
            served_before = _serving_row_count(cur, table_name)
            # Serving tables have no primary key, and Neon publishes updates
            # through logical replication: without a replica identity, DELETE
            # and MERGE fail with ObjectNotInPrerequisiteState.
            cur.execute(f'ALTER TABLE "{table_name}" REPLICA IDENTITY FULL')
            deleted_rows = 0
            if stale_keys:
                cur.execute(
                    f'DELETE FROM "{table_name}" WHERE "{pk_col}"::text = ANY(%s)',
                    (stale_keys,),
                )
                deleted_rows = cur.rowcount
            cur.execute(
                f"""
                MERGE INTO "{table_name}" AS t
                USING "{staging_table}" AS s
                ON t."{pk_col}" = s."{pk_col}"
                WHEN MATCHED THEN UPDATE SET {set_clause}
                WHEN NOT MATCHED THEN INSERT ({insert_cols}) VALUES ({insert_values})
                """
            )
            merged_rows = cur.rowcount
            cur.execute(f'DROP TABLE IF EXISTS "{staging_table}"')
            served_after = _serving_row_count(cur, table_name)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()

    return {
        "mode": "incremental_merge",
        "staged_rows": staged_rows,
        "deleted_rows": deleted_rows,
        "merged_rows": merged_rows,
        "served_before": served_before,
        "served_after": served_after,
    }


def _has_rows(df):
    return df is not None and df.limit(1).count() > 0


def live_silver(spark, table_name, deleted):
    """Silver rows that are alive: soft-deleted keys (and their cascade) removed."""
    return lh.exclude_deleted_keys(
        spark.table(lh.qualified(lh.SILVER, table_name)),
        lh.PRIMARY_KEYS[table_name],
        deleted.get(table_name),
    )


def gold_delete_scope(spark, gold_table, pk_col, changed, deleted):
    """Keys this Gold write may delete: changed keys plus soft-deleted keys.

    ``changed`` is the run's changed-key scope (None on a full load). ``deleted``
    is the effective soft-delete key frame from ``lh.deleted_key_sets``. On a
    full load that has deleted keys the scope also holds the keys already in the
    Gold table, so a row that is no longer live is deleted instead of left behind.
    """
    deleted_frame = None
    if deleted is not None:
        deleted_frame = deleted.select(F.col("_key").cast("string").alias("_key")).distinct()
    if changed is not None:
        scope = changed.select(F.col("_key").cast("string").alias("_key")).distinct()
        if deleted_frame is not None:
            scope = scope.union(deleted_frame).distinct()
        return scope
    if deleted_frame is None or not _has_rows(deleted_frame):
        return None
    scope = deleted_frame
    if lh.table_exists(spark, lh.GOLD, gold_table):
        existing = (
            spark.table(lh.qualified(lh.GOLD, gold_table))
            .select(F.col(pk_col).cast("string").alias("_key"))
            .distinct()
        )
        scope = scope.union(existing).distinct()
    return scope


def write_gold_table(df, table_name, delete_scope_df=None, deleted_keys=None):
    """
    One Gold sink, one write path: the Iceberg table is the system of record,
    Neon is the Power BI serving copy updated with the same scoped delta.

    Soft-deleted keys are absent from ``df`` and included in the delete scope,
    so the same scoped-delta path removes them from Gold and from Neon
    (``stale_keys`` -> ``publish_to_neon_atomic``).
    """
    pk_col = GOLD_TABLE_SPECS[table_name]["pk"]
    delete_scope_df = gold_delete_scope(
        spark, table_name, pk_col, delete_scope_df, deleted_keys
    )

    df = df.cache()
    row_count = df.count()  # counted once, reused for every sink

    # Gold is written through the same REST catalog as Bronze and Silver
    # (lakehouse.gold.<table>) with MERGE INTO, so re-runs are idempotent and only
    # changed keys are rewritten.
    iceberg_action = lh.upsert_table(
        spark, df, lh.GOLD, table_name, pk_col, delete_scope_df=delete_scope_df
    )

    # Keys in this run's scope that left Gold (pruned in Silver / quarantine)
    # must be removed from the serving table as well.
    stale_keys = []
    if delete_scope_df is not None:
        stale_keys = [
            row["_key"]
            for row in (
                delete_scope_df.select(F.col("_key").cast("string").alias("_key"))
                .distinct()
                .join(
                    df.select(F.col(pk_col).cast("string").alias("_key")).distinct(),
                    "_key",
                    "left_anti",
                )
                .collect()
            )
        ]

    full_table = spark.table(lh.qualified(lh.GOLD, table_name))
    publish_stats = publish_to_neon_atomic(
        df, table_name, pk_col=pk_col, stale_keys=stale_keys, full_df=full_table
    )

    print(
        f"   OK {table_name}: {row_count} rows | "
        f"{lh.qualified(lh.GOLD, table_name)}: {iceberg_action} | "
        f"Neon {publish_stats['mode']} staged={publish_stats['staged_rows']} "
        f"deleted={publish_stats['deleted_rows']} merged={publish_stats['merged_rows']} "
        f"served {publish_stats['served_before']}->{publish_stats['served_after']}"
    )
    df.unpersist()


def appointment_dimension_lookup(appointments):
    """Patient/doctor references for the fact tables.

    Built from the FULL Silver appointments table, never from the run-scoped
    ``df_appointments``: a treatment or billing change whose appointment did
    not change this run must still resolve its existing patient_id/doctor_id,
    otherwise the scoped MERGE overwrites them with NULL.
    """
    return appointments.select(
        F.col("appointment_id").alias("_appt_id"),
        F.col("patient_id").alias("_appt_patient_id"),
        F.col("doctor_id").alias("_appt_doctor_id"),
    )


def build_fact_treatments(df_treatments, appointments):
    lookup = appointment_dimension_lookup(appointments)
    return (
        df_treatments.alias("trt")
        .join(
            lookup,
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


def build_fact_billing(df_billing, df_treatments, appointments, deleted_patients=None):
    """Bill-grain fact.

    Billing survives a deleted patient: the row stays, its ``patient_id``
    becomes the unknown member (``-1``), and amount, dates and every other
    column stay exactly as they were. ``df_treatments`` holds all Silver
    treatments, so ``doctor_id`` is kept even when the treatment left Gold.
    """
    lookup = appointment_dimension_lookup(appointments)
    bills = lh.attribute_to_unknown_patient(df_billing, deleted_patients)
    return (
        bills.alias("bil")
        .join(
            df_treatments.select(
                F.col("treatment_id").alias("_trt_id"),
                F.col("appointment_id").alias("_trt_appt_id"),
            ),
            F.col("bil.treatment_id") == F.col("_trt_id"),
            "left",
        )
        .join(
            lookup,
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


def build_fact_billing_treatments(df_billing, df_treatments, appointments, deleted_patients=None):
    """Bill-grain fact with treatment keys; billing survives a patient delete
    under the unknown member (``patient_id = '-1'``), same as fact_billing."""
    lookup = appointment_dimension_lookup(appointments)
    bills = lh.attribute_to_unknown_patient(df_billing, deleted_patients)
    return (
        bills.alias("bil")
        .join(
            df_treatments.alias("trt"),
            F.col("bil.treatment_id") == F.col("trt.treatment_id"),
            "inner",
        )
        .join(
            lookup,
            F.col("trt.appointment_id") == F.col("_appt_id"),
            "left",
        )
        .select(
            F.col("bil.bill_id"),
            F.col("bil.patient_id"),
            F.col("bil.treatment_id"),
            F.col("trt.appointment_id"),
            F.col("_appt_doctor_id").alias("doctor_id"),
            F.to_date(F.col("bil.bill_date")).alias("date_key"),
            F.col("bil.payment_method"),
            F.col("bil.payment_status"),
            F.col("bil.amount").alias("billed_amount"),
            (F.col("bil.payment_status") == "Paid").alias("is_paid"),
        )
    )


def build_fact_treatment_financials(df_treatments, df_billing, appointments):
    lookup = appointment_dimension_lookup(appointments)
    # Billing is a 1:N child of treatments: pre-aggregate it to the treatment
    # grain once, so a treatment cost is never multiplied by its bill count.
    billing_by_treatment = df_billing.groupBy("treatment_id").agg(
        F.count("bill_id").alias("_bill_count"),
        F.sum("amount").alias("treatment_total_billed"),
    )
    financial_billing = billing_by_treatment.select(
        F.col("treatment_id").alias("_fin_treatment_id"),
        F.col("_bill_count"),
        F.coalesce(F.col("treatment_total_billed"), F.lit(0))
        .cast(DecimalType(18, 2))
        .alias("total_billed_amount"),
    )
    return (
        df_treatments.alias("trt")
        .join(
            financial_billing.alias("fin"),
            F.col("trt.treatment_id") == F.col("_fin_treatment_id"),
            "left",
        )
        .join(
            lookup,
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


def build_fact_frames(spark, df_treatments, df_billing, deleted_patients=None):
    """Build the four facts that need appointment patient/doctor references.

    The lookup reads the FULL Silver appointments table, while the caller keeps
    each fact's MERGE scope on the changed keys only. Billing facts also read
    the FULL Silver treatments table: a bill whose patient or treatment was
    deleted survives and keeps its appointment_id/doctor_id. ``deleted_patients``
    is the soft-deleted patient key frame; their bills get patient_id '-1'.
    """
    appointments = spark.table(lh.qualified(lh.SILVER, "appointments"))
    all_treatments = spark.table(lh.qualified(lh.SILVER, "treatments"))
    return {
        "fact_treatments": build_fact_treatments(df_treatments, appointments),
        "fact_billing": build_fact_billing(
            df_billing, all_treatments, appointments, deleted_patients
        ),
        "fact_billing_treatments": build_fact_billing_treatments(
            df_billing, all_treatments, appointments, deleted_patients
        ),
        "fact_treatment_financials": build_fact_treatment_financials(
            df_treatments, df_billing, appointments
        ),
    }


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
    # Soft-deleted keys (plus rows pointing at them; the cascade stops at
    # treatments) are excluded from Gold and removed through the delete scope.
    # Billing rows are never cascaded: a deleted patient's bills survive.
    deleted = lh.deleted_key_sets(spark)
    deleted_patients = deleted.get("patients")

    def scoped(df, pk, keys):
        if keys is None:
            return df                                   # first run / manual run: full load
        return df.join(keys, df[pk] == F.col("_key"), "left_semi")

    df_patients     = scoped(live_silver(spark, "patients", deleted),     "patient_id",     chg["patients"])
    df_doctors      = scoped(live_silver(spark, "doctors", deleted),      "doctor_id",      chg["doctors"])
    df_appointments = scoped(live_silver(spark, "appointments", deleted), "appointment_id", chg["appointments"])

    billing_silver = live_silver(spark, "billing", deleted)
    trt_keys = chg["treatments"]
    if chg["billing"] is not None:
        billed_treatments = (
            billing_silver
            .join(chg["billing"], billing_silver.treatment_id == F.col("_key"), "left_semi")
            .select(F.col("treatment_id").alias("_key")).distinct()
        )
        trt_keys = (billed_treatments if trt_keys is None
                    else trt_keys.union(billed_treatments).distinct())
    # A deleted bill changes the treatment money totals, so the treatment facts
    # must be recomputed for that bill's treatment as well.
    deleted_billing = deleted.get("billing")
    if trt_keys is not None and _has_rows(deleted_billing):
        deleted_bill_treatments = (
            spark.table(lh.qualified(lh.SILVER, "billing"))
            .join(deleted_billing, F.col("bill_id").cast("string") == F.col("_key"), "left_semi")
            .select(F.col("treatment_id").cast("string").alias("_key")).distinct()
        )
        trt_keys = trt_keys.union(deleted_bill_treatments).distinct()
    # A deleted patient's bills survive under the unknown member (-1), so their
    # treatments must be in the scoped billing delta too; otherwise an
    # incremental run would leave the old patient_id in Gold and Neon.
    if trt_keys is not None and _has_rows(deleted_patients):
        billed_by_deleted_patients = (
            billing_silver
            .join(
                deleted_patients.select(F.col("_key").cast("string").alias("_key")),
                F.col("patient_id").cast("string") == F.col("_key"),
                "left_semi",
            )
            .select(F.col("treatment_id").cast("string").alias("_key"))
            .distinct()
        )
        trt_keys = trt_keys.union(billed_by_deleted_patients).distinct()
    df_treatments = scoped(live_silver(spark, "treatments", deleted), "treatment_id", trt_keys)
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

    # Dates more precise than a year are identifiers, so Gold keeps only the
    # birth year; the full date_of_birth stays in Bronze and Silver.
    dim_patients = dim_patients.withColumn("birth_year", F.year("date_of_birth")).select(
        "patient_id", "gender",
        "birth_year", "age", "age_group",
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

    # 4. Dim Date - grain: one row per calendar day.
    # Bounds come from the FULL Silver tables, not the scoped frames: a run
    # where only patients or doctors changed has no appointment/treatment/
    # billing rows in scope, and F.sequence(NULL, NULL) throws.
    date_bounds = (
        spark.table(lh.qualified(lh.SILVER, "appointments"))
        .select(F.col("appointment_date").alias("d"))
        .union(
            spark.table(lh.qualified(lh.SILVER, "treatments"))
            .select(F.to_date(F.col("treatment_date")).alias("d"))
        )
        .union(
            spark.table(lh.qualified(lh.SILVER, "billing"))
            .select(F.to_date(F.col("bill_date")).alias("d"))
        )
        .agg(F.min("d").alias("min_d"), F.max("d").alias("max_d"))
        .collect()[0]
    )
    min_date, max_date = date_bounds["min_d"], date_bounds["max_d"]

    dim_date = None
    if min_date is not None and max_date is not None:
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
    else:
        print("   Skipping dim_date: Silver has no appointment, treatment or billing dates")

    print("\nBuilding fact DataFrames...")

    # 5. Fact Appointments - grain: one row per appointment.
    # Free-text reason_for_visit stays in Bronze/Silver only: it can contain
    # health information and is not published to the Gold serving table.
    fact_appointments = df_appointments.select(
        F.col("appointment_id"),
        F.col("patient_id"),
        F.col("doctor_id"),
        F.col("appointment_date").alias("date_key"),
        F.col("appointment_timestamp"),
        F.col("status").alias("appointment_status"),
        F.col("is_noshow"),
    )

    # 6-9. Facts that derive patient_id/doctor_id from appointments. The
    # appointment lookup inside build_fact_frames reads the FULL Silver table;
    # the MERGE scope below stays on the keys this run changed.
    fact_frames = build_fact_frames(spark, df_treatments, df_billing, deleted_patients)
    fact_treatments = fact_frames["fact_treatments"]
    fact_billing = fact_frames["fact_billing"]
    fact_billing_treatments = fact_frames["fact_billing_treatments"]
    fact_treatment_financials = fact_frames["fact_treatment_financials"]

    tables_to_write = [
        (dim_patients, "dim_patients", chg["patients"], "patients"),
        (dim_doctors, "dim_doctors", chg["doctors"], "doctors"),
        (dim_treatments, "dim_treatments", trt_keys, "treatments"),
        (dim_date, "dim_date", None, None),
        (fact_appointments, "fact_appointments", chg["appointments"], "appointments"),
        (fact_treatments, "fact_treatments", trt_keys, "treatments"),
        (fact_billing, "fact_billing", chg["billing"], "billing"),
        (fact_billing_treatments, "fact_billing_treatments", chg["billing"], "billing"),
        (fact_treatment_financials, "fact_treatment_financials", trt_keys, "treatments"),
    ]
    tables_to_write = [entry for entry in tables_to_write if entry[0] is not None]

    print(f"\nWriting {len(tables_to_write)} Gold tables (Iceberg MERGE -> Neon)...")
    # Commits are sequential: every commit goes through the shared REST catalog,
    # whose metadata backend is a single SQLite database, so concurrent commits
    # fail with SQLITE_BUSY / CommitStateUnknownException.
    for df, table_name, scope, deleted_table in tables_to_write:
        write_gold_table(
            df,
            table_name,
            delete_scope_df=scope,
            deleted_keys=deleted.get(deleted_table) if deleted_table else None,
        )

    print("\n" + "=" * 50)
    print("GOLD LAYER PIPELINE COMPLETED SUCCESSFULLY!")
    print(f"   Iceberg: {lh.qualified(lh.GOLD, '*')}")
    print(f"   Neon (Power BI source): {NEON_DB}")
    print("=" * 50)

    spark.stop()


if __name__ == "__main__":
    main()
