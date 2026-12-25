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
"""

from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

import lakehouse_io as lh

CHECKS_FAILED = []


def check(label, passed, detail):
    icon = "OK " if passed else "FAIL"
    print(f"{icon} {label}: {detail}")
    if not passed:
        CHECKS_FAILED.append(label)


def _table_or_none(spark, namespace, name):
    return spark.table(lh.qualified(namespace, name)) if lh.table_exists(spark, namespace, name) else None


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
        silver_count = lh.row_count(spark, lh.SILVER, silver_table)
    gold_count = lh.row_count(spark, lh.GOLD, gold_table)
    check(
        f"Row count [Silver.{silver_table} -> Gold.{gold_table}]",
        gold_count == silver_count,
        f"silver={silver_count}  vs  gold={gold_count}",
    )


def silver_to_gold_financial_check(spark, silver_table, silver_col, gold_table, gold_col):
    silver_total = _sum_of(spark.table(lh.qualified(lh.SILVER, silver_table)), silver_col)
    gold_total = _sum_of(spark.table(lh.qualified(lh.GOLD, gold_table)), gold_col)
    diff = abs(silver_total - gold_total)
    check(
        f"Financial sum [Silver.{silver_table}.{silver_col} -> Gold.{gold_table}.{gold_col}]",
        diff <= 0.01,
        f"silver={silver_total:.2f}  vs  gold={gold_total:.2f}, diff={diff:.2f}",
    )


def gold_key_difference_check(spark, silver_table, gold_table, silver_key, gold_key):
    """No Gold row may exist without its Silver source and vice versa."""
    silver_keys = (
        spark.table(lh.qualified(lh.SILVER, silver_table))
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
# Execution
# ---------------------------------------------------------------------------
def run_end_to_end_reconciliation():
    spark = lh.build_spark("HMD_End_To_End_Reconciliation")
    lh.ensure_namespaces(spark)

    print("\nEnd-to-end reconciliation over the Iceberg catalog "
          f"{lh.CATALOG} ({', '.join(lh.NAMESPACES)})\n")

    print("--- Stage 1: Bronze -> Silver (key accounting) ---")
    silver_counts = {t: bronze_to_silver_check(spark, t) for t in lh.SOURCE_TABLES}

    print("\n--- Stage 1: Bronze -> Silver (money conservation) ---")
    bronze_to_silver_financial_check(spark, "treatments", "cost")
    bronze_to_silver_financial_check(spark, "billing", "amount")

    print("\n--- Stage 2: Silver -> Gold (row counts) ---")
    silver_to_gold_row_count_check(spark, "patients", "dim_patients", silver_counts["patients"])
    silver_to_gold_row_count_check(spark, "doctors", "dim_doctors", silver_counts["doctors"])
    silver_to_gold_row_count_check(spark, "treatments", "dim_treatments", silver_counts["treatments"])
    silver_to_gold_row_count_check(spark, "appointments", "fact_appointments", silver_counts["appointments"])
    silver_to_gold_row_count_check(spark, "billing", "fact_billing_treatments", silver_counts["billing"])

    print("\n--- Stage 2: Silver -> Gold (key parity) ---")
    gold_key_difference_check(spark, "patients", "dim_patients", "patient_id", "patient_id")
    gold_key_difference_check(spark, "doctors", "dim_doctors", "doctor_id", "doctor_id")
    gold_key_difference_check(spark, "treatments", "fact_treatments", "treatment_id", "treatment_id")
    gold_key_difference_check(spark, "appointments", "fact_appointments", "appointment_id", "appointment_id")
    gold_key_difference_check(spark, "billing", "fact_billing", "bill_id", "bill_id")

    print("\n--- Stage 2: Silver -> Gold (financial sums) ---")
    # `cost` is a monetary measure and lives in the treatment fact, not in
    # dim_treatments, so the treatment total is verified against the fact.
    silver_to_gold_financial_check(spark, "treatments", "cost", "fact_treatments", "treatment_cost")
    silver_to_gold_financial_check(spark, "billing", "amount", "fact_billing_treatments", "billed_amount")

    # The corrected-grain financial fact must agree with both Silver sources
    # (one row per treatment, no double counting).
    print("\n--- Stage 2: Corrected grain (treatment-level financials) ---")
    silver_to_gold_row_count_check(
        spark, "treatments", "fact_treatment_financials", silver_counts["treatments"]
    )
    silver_to_gold_financial_check(
        spark, "billing", "amount", "fact_treatment_financials", "total_billed_amount"
    )
    silver_to_gold_financial_check(
        spark, "treatments", "cost", "fact_treatment_financials", "treatment_cost"
    )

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
