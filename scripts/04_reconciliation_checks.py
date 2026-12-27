"""
End-to-end reconciliation over the unified Iceberg lakehouse.

Reads only Iceberg tables (no Parquet paths), so what is checked is exactly
what the pipeline wrote:

    lakehouse.bronze.<table>            append-only history -> latest per key
    lakehouse.silver.<table>            validated current state
    lakehouse.silver.quarantine_<table> append-only rejected history
    lakehouse.gold.<table>              star schema

The Bronze -> Silver check is key-level, not a row count: every business key in
the latest Bronze snapshot must be accounted for exactly once, either in Silver
or in quarantine. Row counts are then cross-checked against that accounting.

Soft deletes: Silver keeps a row with `deleted_at` set, Gold and the Neon
serving tables exclude deleted keys (and rows that point at them). The
Silver -> Gold checks compare Gold with the same live Silver view, and a
deleted key that is still present in Gold or in a Neon `public.*` serving table
fails the run.
"""

import os

try:
    import psycopg2
except ImportError:  # pragma: no cover
    psycopg2 = None

from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

import check_storage_budget
import lakehouse_io as lh

CHECKS_FAILED = []


def check(label, passed, detail):
    icon = "OK " if passed else "FAIL"
    print(f"{icon} {label}: {detail}")
    if not passed:
        CHECKS_FAILED.append(label)


def _table_or_none(spark, namespace, name):
    return spark.table(lh.qualified(namespace, name)) if lh.table_exists(spark, namespace, name) else None


def live_silver(spark, table_name, deleted=None):
    """Silver rows Gold is expected to hold: soft-deleted keys removed.

    Gold excludes a key whose current Silver row has ``deleted_at`` set, plus
    every row that points at that key. With no ``deleted_at`` column this is
    the full Silver table.
    """
    if deleted is None:
        deleted = lh.deleted_key_sets(spark)
    df = spark.table(lh.qualified(lh.SILVER, table_name))
    return lh.exclude_deleted_keys(df, lh.PRIMARY_KEYS[table_name], deleted.get(table_name))


def _sum_of(df, amount_col):
    """Amount columns may arrive from Bronze as quoted strings."""
    total = (
        df.select(
            F.sum(F.regexp_replace(F.col(amount_col).cast("string"), '"', "").cast(DecimalType(18, 2)))
        ).collect()[0][0]
    )
    return float(total or 0)


# ---------------------------------------------------------------------------
# Stage 1: Bronze (latest snapshot) -> Silver + Quarantine
# ---------------------------------------------------------------------------
def bronze_to_silver_check(spark, table_name):
    pk_col = lh.PRIMARY_KEYS[table_name]

    bronze = lh.latest_bronze(spark, table_name, pk_col)
    silver = spark.table(lh.qualified(lh.SILVER, table_name))
    quarantine = _table_or_none(spark, lh.SILVER, f"quarantine_{table_name}")

    bronze_count = bronze.count()
    silver_count = silver.count()

    bronze_keys = bronze.select(F.col(pk_col).alias("_key")).where(F.col("_key").isNotNull())
    silver_keys = silver.select(F.col(pk_col).alias("_key")).where(F.col("_key").isNotNull())

    missing = bronze_keys.exceptAll(silver_keys)
    orphan = silver_keys.exceptAll(bronze_keys)
    missing_count = missing.count()
    orphan_count = orphan.count()

    if quarantine is not None:
        q_keys = quarantine.select(F.col(pk_col).alias("_key")).where(F.col("_key").isNotNull())
        unaccounted = missing.exceptAll(q_keys).count()
        ever_quarantined = q_keys.distinct().count()
    else:
        unaccounted = missing_count
        ever_quarantined = 0

    counts_balance = silver_count + missing_count == bronze_count
    passed = counts_balance and unaccounted == 0 and orphan_count == 0

    check(
        f"Bronze->Silver keys [{table_name}]",
        passed,
        (
            f"bronze_latest={bronze_count} silver={silver_count} "
            f"missing_from_silver={missing_count} quarantined_keys_ever={ever_quarantined} "
            f"unaccounted={unaccounted} silver_keys_not_in_bronze={orphan_count} "
            f"counts_balance={counts_balance}"
        ),
    )
    return silver_count


def bronze_to_silver_financial_check(spark, table_name, amount_col):
    """
    Money must be conserved: sum(Bronze latest) - sum(Silver valid) must equal
    the amount held by the rows that did not make it into Silver. Computed from
    the Bronze side, so historical quarantine duplicates cannot distort it.
    """
    pk_col = lh.PRIMARY_KEYS[table_name]

    bronze = lh.latest_bronze(spark, table_name, pk_col)
    silver = spark.table(lh.qualified(lh.SILVER, table_name))

    bronze_total = _sum_of(bronze, amount_col)
    silver_total = _sum_of(silver, amount_col)

    rejected = bronze.join(
        silver.select(F.col(pk_col).alias("_keep_key")).distinct(),
        bronze[pk_col] == F.col("_keep_key"),
        "left_anti",
    )
    rejected_total = _sum_of(rejected, amount_col)

    expected = bronze_total - rejected_total
    diff = abs(silver_total - expected)

    check(
        f"Bronze->Silver money [{table_name}.{amount_col}]",
        diff <= 0.01,
        (
            f"bronze_latest={bronze_total:.2f} rejected={rejected_total:.2f} "
            f"expected_silver={expected:.2f} silver={silver_total:.2f} diff={diff:.2f}"
        ),
    )


# ---------------------------------------------------------------------------
# Stage 2: Silver -> Gold (lossless, zero tolerance)
# ---------------------------------------------------------------------------
def silver_to_gold_row_count_check(spark, silver_table, gold_table, silver_count=None):
    if silver_count is None:
        silver_count = live_silver(spark, silver_table).count()
    gold_count = lh.row_count(spark, lh.GOLD, gold_table)
    check(
        f"Row count [Silver.{silver_table} -> Gold.{gold_table}]",
        gold_count == silver_count,
        f"silver(live)={silver_count}  vs  gold={gold_count}",
    )


def silver_to_gold_financial_check(spark, silver_table, silver_col, gold_table, gold_col):
    silver_total = _sum_of(live_silver(spark, silver_table), silver_col)
    gold_total = _sum_of(spark.table(lh.qualified(lh.GOLD, gold_table)), gold_col)
    diff = abs(silver_total - gold_total)
    check(
        f"Financial sum [Silver.{silver_table}.{silver_col} -> Gold.{gold_table}.{gold_col}]",
        diff <= 0.01,
        f"silver={silver_total:.2f}  vs  gold={gold_total:.2f}, diff={diff:.2f}",
    )


def gold_key_difference_check(spark, silver_table, gold_table, silver_key, gold_key):
    """No Gold row may exist without its live Silver source and vice versa."""
    silver_keys = (
        live_silver(spark, silver_table)
        .select(F.col(silver_key).alias("_key"))
        .where(F.col("_key").isNotNull())
        .distinct()
    )
    gold_keys = (
        spark.table(lh.qualified(lh.GOLD, gold_table))
        .select(F.col(gold_key).alias("_key"))
        .where(F.col("_key").isNotNull())
        .distinct()
    )
    only_silver = silver_keys.exceptAll(gold_keys).count()
    only_gold = gold_keys.exceptAll(silver_keys).count()
    check(
        f"Key parity [Silver.{silver_table} -> Gold.{gold_table}]",
        only_silver == 0 and only_gold == 0,
        f"only_in_silver={only_silver} only_in_gold={only_gold}",
    )


# Columns copied unchanged from Silver into Gold. Renamed columns are mapped as
# (silver_column, gold_column). Derived columns (age_group, birth_year, is_paid,
# money aggregates) are checked by their own formulas, not by value parity.
VALUE_PARITY_SPECS = (
    (
        "patients", "dim_patients", "patient_id", "patient_id",
        (("gender", "gender"), ("insurance_provider", "insurance_provider"),
         ("registration_date", "registration_date")),
    ),
    (
        "doctors", "dim_doctors", "doctor_id", "doctor_id",
        (("specialization", "specialization"), ("hospital_branch", "hospital_branch"),
         ("years_experience", "years_experience")),
    ),
    (
        "treatments", "dim_treatments", "treatment_id", "treatment_id",
        (("appointment_id", "appointment_id"), ("treatment_type", "treatment_type"),
         ("description", "description"), ("treatment_date", "treatment_date")),
    ),
    (
        "appointments", "fact_appointments", "appointment_id", "appointment_id",
        (("patient_id", "patient_id"), ("doctor_id", "doctor_id"),
         ("appointment_date", "date_key"), ("appointment_timestamp", "appointment_timestamp"),
         ("status", "appointment_status"), ("is_noshow", "is_noshow")),
    ),
    (
        "treatments", "fact_treatments", "treatment_id", "treatment_id",
        (("appointment_id", "appointment_id"), ("treatment_type", "treatment_type"),
         ("description", "description"), ("cost", "treatment_cost"),
         ("treatment_cost_status", "treatment_cost_status")),
    ),
    (
        "billing", "fact_billing", "bill_id", "bill_id",
        (("patient_id", "patient_id"), ("treatment_id", "treatment_id"),
         ("bill_date", "date_key", "date"), ("payment_method", "payment_method"),
         ("payment_status", "payment_status"), ("amount", "billed_amount"),
         ("billing_status", "billing_status")),
    ),
    (
        "billing", "fact_billing_treatments", "bill_id", "bill_id",
        (("patient_id", "patient_id"), ("treatment_id", "treatment_id"),
         ("bill_date", "date_key", "date"), ("payment_method", "payment_method"),
         ("payment_status", "payment_status"), ("amount", "billed_amount")),
    ),
    (
        "treatments", "fact_treatment_financials", "treatment_id", "treatment_id",
        (("appointment_id", "appointment_id"), ("treatment_type", "treatment_type"),
         ("cost", "treatment_cost")),
    ),
)

MAX_MISMATCH_KEYS = 10


def _value_checksum(df, key_col, columns, side):
    """One SHA-256 fingerprint per key over the mapped business columns.

    Each column spec is (silver_col, gold_col[, cast]) where an optional cast
    (for example "date") normalises a Silver timestamp to a Gold date.
    """
    parts = []
    for column_spec in columns:
        silver_col, gold_col = column_spec[0], column_spec[1]
        cast_to = column_spec[2] if len(column_spec) > 2 else None
        source_col = silver_col if side == "silver" else gold_col
        value = F.col(source_col)
        if cast_to == "date":
            value = F.to_date(value)
        parts.append(F.coalesce(value.cast("string"), F.lit("<NULL>")))
    return df.select(
        F.col(key_col).cast("string").alias("_key"),
        F.sha2(F.concat_ws("\x1f", *parts), 256).alias("_checksum"),
    ).where(F.col("_key").isNotNull())


def silver_to_gold_value_parity_check(
    spark, silver_table, gold_table, silver_key, gold_key, columns
):
    """Per-key checksum of the business columns on Silver and on Gold.

    Row counts, key sets and money sums do not catch a corrupted non-monetary
    value (treatment_type, status, appointment_timestamp). This compares a
    checksum per business key and names the first mismatching keys.
    """
    silver = live_silver(spark, silver_table)
    gold = spark.table(lh.qualified(lh.GOLD, gold_table))

    silver_ck = _value_checksum(silver, silver_key, columns, "silver")
    gold_ck = _value_checksum(gold, gold_key, columns, "gold")

    joined = silver_ck.alias("s").join(gold_ck.alias("g"), "_key", "full_outer")
    mismatched = joined.where(
        F.col("s._checksum").isNull()
        | F.col("g._checksum").isNull()
        | (F.col("s._checksum") != F.col("g._checksum"))
    )
    mismatch_count = mismatched.count()
    sample_keys = [
        row["_key"]
        for row in mismatched.orderBy("_key").limit(MAX_MISMATCH_KEYS).collect()
    ]
    check(
        f"Value parity [Silver.{silver_table} -> Gold.{gold_table}]",
        mismatch_count == 0,
        f"mismatched_keys={mismatch_count} first_keys={sample_keys}",
    )
    return sample_keys


def revenue_variance_sanity_check(spark):
    """
    Verifies the revenue_variance FORMULA itself, not just data completeness:
    SUM(revenue_variance) must equal SUM(total_billed_amount) - SUM(treatment_cost)
    computed independently on the treatment-grain financial fact.
    """
    fact = spark.table(lh.qualified(lh.GOLD, "fact_treatment_financials"))
    totals = fact.select(
        F.sum("total_billed_amount").alias("total_billed"),
        F.sum("treatment_cost").alias("total_cost"),
        F.sum("revenue_variance").alias("total_variance"),
    ).collect()[0]

    expected_variance = float(totals["total_billed"] or 0) - float(totals["total_cost"] or 0)
    actual_variance = float(totals["total_variance"] or 0)
    diff = abs(expected_variance - actual_variance)
    check(
        "Revenue variance formula sanity",
        diff <= 0.01,
        f"expected(billed-cost)={expected_variance:.2f}  vs  actual sum(revenue_variance)={actual_variance:.2f}",
    )


def gold_tables_present_check(spark):
    gold_tables = set(lh.table_names(spark, lh.GOLD))
    expected = {
        "dim_patients", "dim_doctors", "dim_treatments", "dim_date",
        "fact_appointments", "fact_treatments", "fact_billing",
        "fact_billing_treatments", "fact_treatment_financials",
    }
    missing = sorted(expected - gold_tables)
    check(
        "Gold tables present",
        not missing,
        f"expected={len(expected)} found={len(gold_tables)} missing={missing or 'none'}",
    )


# ---------------------------------------------------------------------------
# Soft deletes: a deleted source key must not survive in Gold or in Neon
# ---------------------------------------------------------------------------
# Gold and Neon serving tables that hold a soft-deleted source key as their own
# business key. The key frame comes from lh.deleted_key_sets, which already
# includes the referential cascade (patients/doctors -> appointments ->
# treatments -> billing), so a cascaded key is checked as well.
DELETED_KEY_TARGETS = {
    "patients": (("dim_patients", "patient_id"),),
    "doctors": (("dim_doctors", "doctor_id"),),
    "appointments": (("fact_appointments", "appointment_id"),),
    "treatments": (
        ("dim_treatments", "treatment_id"),
        ("fact_treatments", "treatment_id"),
        ("fact_treatment_financials", "treatment_id"),
    ),
    "billing": (
        ("fact_billing", "bill_id"),
        ("fact_billing_treatments", "bill_id"),
    ),
}


def _deleted_key_violations(deleted, read_present):
    """{table.column: keys} for deleted keys that ``read_present`` still finds."""
    violations = {}
    for source_table, targets in DELETED_KEY_TARGETS.items():
        keys_frame = deleted.get(source_table) if deleted else None
        if keys_frame is None:
            continue
        keys = [str(row["_key"]) for row in keys_frame.select("_key").distinct().collect()]
        if not keys:
            continue
        for table, pk_col in targets:
            present = sorted(str(key) for key in read_present(table, pk_col, keys))
            if present:
                violations[f"{table}.{pk_col}"] = present[:MAX_MISMATCH_KEYS]
    return violations


def deleted_keys_in_gold_check(spark, deleted=None):
    """Fail when a key marked deleted in the source is still present in Gold."""
    if deleted is None:
        deleted = lh.deleted_key_sets(spark)

    def read_present(table, pk_col, keys):
        gold = _table_or_none(spark, lh.GOLD, table)
        if gold is None:
            return []
        return [
            row[0]
            for row in (
                gold.select(F.col(pk_col).cast("string").alias("_key"))
                .where(F.col("_key").isin(keys))
                .distinct()
                .collect()
            )
        ]

    violations = _deleted_key_violations(deleted, read_present)
    check(
        "Deleted keys absent from Gold",
        not violations,
        f"still_present={violations or 'none'}",
    )
    return violations


def _neon_present_keys(table, pk_col, keys):
    """Keys from ``keys`` still present in the Neon public.<table> serving table."""
    if psycopg2 is None:
        raise RuntimeError(
            "psycopg2 is required to check the Neon serving tables for deleted keys"
        )
    missing = [
        name
        for name in ("NEON_HOST", "NEON_DB", "NEON_USER", "NEON_PASSWORD")
        if not os.getenv(name)
    ]
    if missing:
        raise RuntimeError(
            "Cannot check the Neon serving tables: missing environment variables "
            f"{', '.join(missing)}"
        )
    conn = psycopg2.connect(
        host=os.getenv("NEON_HOST"),
        port=os.getenv("NEON_PORT") or 5432,
        dbname=os.getenv("NEON_DB"),
        user=os.getenv("NEON_USER"),
        password=os.getenv("NEON_PASSWORD"),
        sslmode="require",
        connect_timeout=30,
    )
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT to_regclass(%s)", (f'public."{table}"',))
            if cur.fetchone()[0] is None:
                return []
            cur.execute(
                f'SELECT DISTINCT "{pk_col}"::text FROM public."{table}" '
                f'WHERE "{pk_col}"::text = ANY(%s)',
                (list(keys),),
            )
            return [row[0] for row in cur.fetchall()]
    finally:
        conn.close()


def deleted_keys_in_serving_check(deleted, list_present_keys=_neon_present_keys):
    """Fail when a key marked deleted in the source is still in a Neon serving table."""
    violations = _deleted_key_violations(deleted or {}, list_present_keys)
    check(
        "Deleted keys absent from Neon serving tables",
        not violations,
        f"still_present={violations or 'none'}",
    )
    return violations


def storage_budget_check(size_bytes=None):
    """Storage guardrail: warn / fail when the Neon database size crosses a threshold.

    Reads ``pg_database_size(current_database())`` from Neon by default; tests
    pass ``size_bytes`` to evaluate the thresholds without a database. Thresholds
    live in ``scripts/check_storage_budget.py`` (70 % warn, 90 % fail of the
    Neon Free plan 1 GiB project cap).
    """
    if size_bytes is None:
        size_bytes = check_storage_budget.neon_database_size_bytes()
    level, detail = check_storage_budget.evaluate(size_bytes)
    check(
        "Storage guardrail [Neon database size]",
        level != "FAIL",
        f"{level} — {detail}",
    )
    return level


# ---------------------------------------------------------------------------
# Execution
# ---------------------------------------------------------------------------
def run_end_to_end_reconciliation():
    spark = lh.build_spark("HMD_End_To_End_Reconciliation")
    lh.ensure_namespaces(spark)

    print("\nEnd-to-end reconciliation over the Iceberg catalog "
          f"{lh.CATALOG} ({', '.join(lh.NAMESPACES)})\n")

    print("--- Stage 1: Bronze -> Silver (key accounting) ---")
    for t in lh.SOURCE_TABLES:
        bronze_to_silver_check(spark, t)

    print("\n--- Stage 1: Bronze -> Silver (money conservation) ---")
    bronze_to_silver_financial_check(spark, "treatments", "cost")
    bronze_to_silver_financial_check(spark, "billing", "amount")

    print("\n--- Stage 2: Silver -> Gold (row counts, live Silver rows) ---")
    silver_to_gold_row_count_check(spark, "patients", "dim_patients")
    silver_to_gold_row_count_check(spark, "doctors", "dim_doctors")
    silver_to_gold_row_count_check(spark, "treatments", "dim_treatments")
    silver_to_gold_row_count_check(spark, "appointments", "fact_appointments")
    silver_to_gold_row_count_check(spark, "billing", "fact_billing_treatments")

    print("\n--- Stage 2: Silver -> Gold (key parity) ---")
    gold_key_difference_check(spark, "patients", "dim_patients", "patient_id", "patient_id")
    gold_key_difference_check(spark, "doctors", "dim_doctors", "doctor_id", "doctor_id")
    gold_key_difference_check(spark, "treatments", "fact_treatments", "treatment_id", "treatment_id")
    gold_key_difference_check(spark, "appointments", "fact_appointments", "appointment_id", "appointment_id")
    gold_key_difference_check(spark, "billing", "fact_billing", "bill_id", "bill_id")

    print("\n--- Stage 2: Silver -> Gold (value-level parity) ---")
    for silver_table, gold_table, silver_key, gold_key, columns in VALUE_PARITY_SPECS:
        silver_to_gold_value_parity_check(
            spark, silver_table, gold_table, silver_key, gold_key, columns
        )

    print("\n--- Stage 2: Silver -> Gold (financial sums) ---")
    # `cost` is a monetary measure and lives in the treatment fact, not in
    # dim_treatments, so the treatment total is verified against the fact.
    silver_to_gold_financial_check(spark, "treatments", "cost", "fact_treatments", "treatment_cost")
    silver_to_gold_financial_check(spark, "billing", "amount", "fact_billing_treatments", "billed_amount")

    # The corrected-grain financial fact must agree with both Silver sources
    # (one row per treatment, no double counting).
    print("\n--- Stage 2: Corrected grain (treatment-level financials) ---")
    silver_to_gold_row_count_check(spark, "treatments", "fact_treatment_financials")
    silver_to_gold_financial_check(
        spark, "billing", "amount", "fact_treatment_financials", "total_billed_amount"
    )
    silver_to_gold_financial_check(
        spark, "treatments", "cost", "fact_treatment_financials", "treatment_cost"
    )

    print("\n--- Soft deletes: deleted keys absent from Gold and Neon ---")
    deleted = lh.deleted_key_sets(spark)
    deleted_keys_in_gold_check(spark, deleted)
    deleted_keys_in_serving_check(deleted)

    print("\n--- Storage guardrail (Neon Free plan ceiling) ---")
    storage_budget_check()

    print("\n--- Stage 2: Gold structure and formulas ---")
    gold_tables_present_check(spark)
    revenue_variance_sanity_check(spark)

    # the two treatment-grain cost totals must agree
    check(
        "Cost parity [fact_treatments == fact_treatment_financials]",
        abs(_sum_of(spark.table(lh.qualified(lh.GOLD, "fact_treatments")), "treatment_cost")
            - _sum_of(spark.table(lh.qualified(lh.GOLD, "fact_treatment_financials")), "treatment_cost")) <= 0.01,
        "treatment cost must be identical at treatment grain",
    )
    # the bill-grain fact must not fan out
    n_bill = lh.row_count(spark, lh.GOLD, "fact_billing")
    n_bt = lh.row_count(spark, lh.GOLD, "fact_billing_treatments")
    check("Row parity [fact_billing == fact_billing_treatments]", n_bill == n_bt, f"{n_bill} vs {n_bt}")

    print("\n" + "=" * 60)
    if CHECKS_FAILED:
        print(f"RECONCILIATION FAILED - {len(CHECKS_FAILED)} check(s) did not pass:")
        for c in CHECKS_FAILED:
            print(f"   - {c}")
        print("=" * 60)
        spark.stop()
        raise ValueError("End-to-end reconciliation failed - see failed checks above.")

    print("END-TO-END RECONCILIATION CHECKS COMPLETED SUCCESSFULLY - zero silent data loss confirmed.")
    print("=" * 60)
    spark.stop()


if __name__ == "__main__":
    run_end_to_end_reconciliation()
