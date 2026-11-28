#!/usr/bin/env python3
"""
Verify Billing Variance: does billed_amount always equal treatment_cost?

Reads the unified Iceberg lakehouse (lakehouse.silver.* with a Bronze
fallback) so the diagnostic inspects exactly the data the pipeline wrote.
"""

import sys

import lakehouse_io as lh
from pyspark.sql import functions as F


def main():
    spark = lh.build_spark("Verify_Billing_Variance")
    lh.ensure_namespaces(spark)

    print("\nVERIFYING BILLING VARIANCE IN ACTUAL DATA")
    print("=" * 80 + "\n")

    if lh.table_exists(spark, lh.SILVER, "billing"):
        df_billing = spark.table(lh.qualified(lh.SILVER, "billing"))
        df_treatments = spark.table(lh.qualified(lh.SILVER, "treatments"))
        source = "Silver layer (validated data)"
    elif lh.table_exists(spark, lh.BRONZE, "billing"):
        df_billing = lh.latest_bronze(spark, "billing", lh.PRIMARY_KEYS["billing"])
        df_treatments = lh.latest_bronze(spark, "treatments", lh.PRIMARY_KEYS["treatments"])
        source = "Bronze layer (source data)"
    else:
        raise RuntimeError(
            "Neither lakehouse.silver.billing nor lakehouse.bronze.billing exists - "
            "run the ingestion scripts first."
        )

    print(f"Source: {source}")
    print(f"   billing records:    {df_billing.count():,}")
    print(f"   treatments records: {df_treatments.count():,}\n")

    df_joined = df_billing.alias("bil").join(
        df_treatments.alias("trt"),
        F.col("bil.treatment_id") == F.col("trt.treatment_id"),
        "inner",
    )

    pairs = df_joined.count()
    if pairs == 0:
        print("No matching billing/treatment pairs found.")
        spark.stop()
        return 1

    print(f"   matching pairs:     {pairs:,}\n")

    analysis = df_joined.select(
        F.col("bil.amount").alias("billed"),
        F.col("trt.cost").alias("cost"),
        (F.col("bil.amount") - F.col("trt.cost")).alias("variance"),
    )

    zero_count = analysis.filter(F.col("variance") == 0).count()
    zero_pct = (zero_count / pairs) * 100

    print("=" * 80)
    print(f"VARIANCE DISTRIBUTION ({source})")
    print("=" * 80)
    print(f"Zero variance:     {zero_count:,} ({zero_pct:.2f}%)")
    print(f"Positive variance: {analysis.filter(F.col('variance') > 0).count():,}")
    print(f"Negative variance: {analysis.filter(F.col('variance') < 0).count():,}\n")

    print("=" * 80)
    print("SAMPLE: zero-variance records")
    print("=" * 80)
    df_joined.filter((F.col("bil.amount") - F.col("trt.cost")) == 0).limit(3).show(truncate=False)

    print("\n" + "=" * 80)
    print("VERDICT")
    print("=" * 80 + "\n")

    if zero_pct > 95:
        print("CRITICAL: >95% zero variance")
        print(f"   This is in {source} BEFORE any Gold transformation.")
        print("\nConclusion: this is not a transformation bug - the source data itself has")
        print("billing == cost (fixed demo prices, or an upstream ETL that already")
        print("consolidates/subsidises before loading Neon).")
    else:
        print(f"OK: only {zero_pct:.2f}% zero variance - real business variance exists.")

    print("\n" + "=" * 80 + "\n")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
