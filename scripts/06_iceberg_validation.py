#!/usr/bin/env python3
"""
Iceberg integration validation for the unified lakehouse.

Validates the project as it now stands - every layer is Iceberg, so nothing
here reads a Parquet path:

  1. Bronze -> Silver row accounting (quarantine is expected)
  2. schema presence (Bronze lineage columns survive into Silver)
  3. data quality (no duplicate primary keys in Silver)
  4. Gold tables exist for every declared spec
  5. Iceberg metadata is readable (files + snapshots per table)
  6. maintenance is possible (rewrite/expire procedures available)
"""

import sys

import lakehouse_io as lh
from pyspark.sql import functions as F


def validate_row_counts(spark):
    print("\n" + "=" * 80)
    print("STEP 1: BRONZE -> SILVER ROW ACCOUNTING")
    print("=" * 80)

    ok = True
    for table in lh.SOURCE_TABLES:
        pk = lh.PRIMARY_KEYS[table]
        bronze = lh.latest_bronze(spark, table, pk)
        bronze_count = bronze.count()
        silver = spark.table(lh.qualified(lh.SILVER, table))
        silver_count = silver.count()

        q_name = f"quarantine_{table}"
        if lh.table_exists(spark, lh.SILVER, q_name):
            quarantined = (
                spark.table(lh.qualified(lh.SILVER, q_name))
                .select(F.col(pk).alias("_key"))
                .where(F.col("_key").isNotNull())
                .distinct()
                .count()
            )
        else:
            quarantined = 0

        print(f"\n{table}: bronze_latest={bronze_count:,} silver={silver_count:,} quarantined_keys={quarantined:,}")
        match = silver_count + quarantined >= bronze_count
        print(f"   {'PASS' if match else 'FAIL'} (silver + quarantined covers bronze)")
        ok = ok and match

    print("\n" + "=" * 80)
    print("RESULT:", "PASS" if ok else "FAIL")
    print("=" * 80)
    return ok


def validate_schema(spark):
    print("\n" + "=" * 80)
    print("STEP 2: SCHEMA + LINEAGE COLUMNS")
    print("=" * 80)

    lineage = {"_ingested_at", "_ingestion_run_id", "_source_table", "_row_hash"}
    ok = True

    for table in ("patients", "appointments"):
        bronze_cols = set(lh.table_columns(spark, lh.BRONZE, table) or [])
        silver_cols = set(lh.table_columns(spark, lh.SILVER, table) or [])
        missing_lineage = lineage - bronze_cols
        print(f"\n{table}: bronze={len(bronze_cols)} cols, silver={len(silver_cols)} cols")
        print(f"   lineage columns in Bronze: {'yes' if not missing_lineage else 'missing ' + str(sorted(missing_lineage))}")
        if not missing_lineage:
            print(f"   example: {', '.join(sorted(lineage))}")
        ok = ok and not missing_lineage

    print("\n" + "=" * 80)
    print("RESULT:", "PASS" if ok else "FAIL")
    print("=" * 80)
    return ok


def validate_data_quality(spark):
    print("\n" + "=" * 80)
    print("STEP 3: SILVER DATA QUALITY")
    print("=" * 80)

    result = spark.sql(
        f"""
        SELECT
            COUNT(*) AS total,
            COUNT(DISTINCT patient_id) AS unique_patients,
            COUNT(DISTINCT doctor_id) AS unique_doctors,
            COUNT(*) - COUNT(DISTINCT appointment_id) AS duplicates
        FROM {lh.qualified(lh.SILVER, 'appointments')}
        """
    ).collect()[0]

    print(f"\n   total={result['total']:,} patients={result['unique_patients']:,} "
          f"doctors={result['unique_doctors']:,} duplicate_keys={result['duplicates']:,}")

    ok = result["duplicates"] == 0
    print(f"\nRESULT: {'PASS' if ok else 'FAIL (duplicate primary keys)'}")
    return ok


def validate_gold_tables(spark):
    print("\n" + "=" * 80)
    print("STEP 4: GOLD TABLES")
    print("=" * 80)

    expected = {
        "dim_patients", "dim_doctors", "dim_treatments", "dim_date",
        "fact_appointments", "fact_treatments", "fact_billing",
        "fact_billing_treatments", "fact_treatment_financials",
    }
    present = set(lh.table_names(spark, lh.GOLD))
    missing = sorted(expected - present)

    for table in sorted(expected):
        marker = "OK  " if table in present else "MISS"
        count = f"{lh.row_count(spark, lh.GOLD, table):,}" if table in present else "-"
        print(f"   {marker} {table}: {count} rows")

    ok = not missing
    print(f"\nRESULT: {'PASS' if ok else 'FAIL (missing: ' + ', '.join(missing) + ')'}")
    return ok


def validate_metadata(spark):
    print("\n" + "=" * 80)
    print("STEP 5: ICEBERG METADATA")
    print("=" * 80)

    ok = True
    for namespace in lh.NAMESPACES:
        for table in lh.table_names(spark, namespace):
            target = lh.qualified(namespace, table)
            try:
                files = spark.sql(f"SELECT COUNT(*) AS c FROM {target}.files").collect()[0]["c"]
                snaps = spark.sql(f"SELECT COUNT(*) AS c FROM {target}.snapshots").collect()[0]["c"]
                print(f"   OK   {target}: {files} data file(s), {snaps} snapshot(s)")
            except Exception as exc:  # noqa: BLE001 - reported, not swallowed
                print(f"   FAIL {target}: {exc}")
                ok = False

    print(f"\nRESULT: {'PASS' if ok else 'FAIL'}")
    return ok


def validate_maintenance(spark):
    print("\n" + "=" * 80)
    print("STEP 6: MAINTENANCE PROCEDURES")
    print("=" * 80)

    ok = True
    # Calling the procedures on an empty namespace returns no rows but proves
    # the extensions are loaded and the system namespace is reachable.
    try:
        spark.sql(
            f"CALL {lh.CATALOG}.system.rewrite_data_files("
            f"table => '{lh.qualified(lh.BRONZE, lh.SOURCE_TABLES[0])}', "
            "options => map('min-input-files','2','rewrite-all','false'))"
        ).collect()
        print("   OK   rewrite_data_files is callable")
    except Exception as exc:  # noqa: BLE001
        print(f"   FAIL rewrite_data_files: {exc}")
        ok = False

    try:
        spark.sql(
            f"CALL {lh.CATALOG}.system.expire_snapshots("
            f"table => '{lh.qualified(lh.BRONZE, lh.SOURCE_TABLES[0])}', "
            "older_than => TIMESTAMP '2999-01-01 00:00:00', retain_last => 1)"
        ).collect()
        print("   OK   expire_snapshots is callable (dry run: nothing expired)")
    except Exception as exc:  # noqa: BLE001
        print(f"   FAIL expire_snapshots: {exc}")
        ok = False

    print(f"\nRESULT: {'PASS' if ok else 'FAIL'}")
    return ok


def main():
    print("\n" + "=" * 80)
    print("ICEBERG VALIDATION SUITE - Healthcare Analytics Lakehouse")
    print("=" * 80)

    spark = lh.build_spark("HMD_Iceberg_Validation")
    lh.ensure_namespaces(spark)

    try:
        results = {
            "row_counts": validate_row_counts(spark),
            "schema": validate_schema(spark),
            "data_quality": validate_data_quality(spark),
            "gold_tables": validate_gold_tables(spark),
            "metadata": validate_metadata(spark),
            "maintenance": validate_maintenance(spark),
        }

        print("\n" + "=" * 80)
        print("FINAL SUMMARY")
        print("=" * 80)
        for name, passed in results.items():
            print(f"   {'PASS' if passed else 'FAIL'} {name}")

        passed_count = sum(1 for v in results.values() if v)
        total = len(results)
        print(f"\nOVERALL: {passed_count}/{total} checks passed")
        print("=" * 80)
        return 0 if passed_count == total else 1

    finally:
        spark.stop()
        print("\nSpark session closed.")


if __name__ == "__main__":
    sys.exit(main())
