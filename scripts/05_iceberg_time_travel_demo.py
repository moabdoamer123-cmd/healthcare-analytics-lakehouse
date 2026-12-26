"""
Apache Iceberg time-travel demo over the unified lakehouse catalog.

Every layer now lives in the same catalog (lakehouse.bronze / .silver / .gold),
so snapshots, history and time travel work the same way for all of them.

Demonstrates:
  1. current table schema and row count
  2. snapshot history + readable metadata tables (history / snapshots / files)
  3. querying a previous snapshot (VERSION AS OF)
  4. rollback guidance (Iceberg keeps the data; nothing is deleted)

Run after 02_silver_ingestion.py has populated the Silver layer.
"""

import os

import lakehouse_io as lh

TABLE = os.getenv("ICEBERG_DEMO_TABLE", "appointments")
NAMESPACE = os.getenv("ICEBERG_DEMO_NAMESPACE", lh.SILVER)


def show_schema(spark, target):
    print(f"\nSchema of {target}:")
    spark.sql(f"DESCRIBE TABLE {target}").show(truncate=False)


def show_history(spark, target):
    print(f"\nSnapshot history of {target} (newest first):")
    spark.sql(
        f"""
        SELECT made_current_at, snapshot_id, parent_id, is_current_ancestor
        FROM {target}.history
        ORDER BY made_current_at DESC
        """
    ).show(truncate=False)

    print(f"\nSnapshots of {target}:")
    spark.sql(
        f"""
        SELECT snapshot_id, committed_at, operation, summary['added-records'] AS added_records
        FROM {target}.snapshots
        ORDER BY committed_at DESC
        """
    ).show(truncate=False)


def show_files(spark, target):
    print(f"\nData files of {target}:")
    spark.sql(
        f"""
        SELECT COUNT(*) AS data_files, SUM(file_size_in_bytes) AS total_bytes
        FROM {target}.files
        """
    ).show(truncate=False)


def main():
    spark = lh.build_spark("HMD_Iceberg_Time_Travel_Demo")
    lh.ensure_namespaces(spark)

    target = lh.qualified(NAMESPACE, TABLE)
    print("=" * 70)
    print("Apache Iceberg time travel - Healthcare Analytics Lakehouse")
    print("=" * 70)
    print(f"Catalog:   {lh.CATALOG}")
    print(f"Warehouse: {lh.WAREHOUSE}")
    print(f"Table:     {target}")

    if not lh.table_exists(spark, NAMESPACE, TABLE):
        raise RuntimeError(
            f"{target} does not exist yet - run 01_bronze_ingestion.py and "
            "02_silver_ingestion.py first."
        )

    print("\n" + "=" * 70)
    print("STEP 1: current table state")
    print("=" * 70)
    show_schema(spark, target)
    current_count = lh.row_count(spark, NAMESPACE, TABLE)
    print(f"\nCurrent row count: {current_count}")

    print("\n" + "=" * 70)
    print("STEP 2: snapshot history")
    print("=" * 70)
    show_history(spark, target)

    print("\n" + "=" * 70)
    print("STEP 3: storage layout")
    print("=" * 70)
    show_files(spark, target)

    print("\n" + "=" * 70)
    print("STEP 4: time travel to an earlier snapshot")
    print("=" * 70)
    snapshots = [
        row["snapshot_id"]
        for row in spark.sql(
            f"SELECT snapshot_id FROM {target}.snapshots ORDER BY committed_at DESC"
        ).collect()
    ]
    if len(snapshots) < 2:
        print("Only one snapshot exists so far - run the pipeline again to compare two versions.")
    else:
        # Prefer the newest earlier snapshot whose row count differs from the
        # current table, so the time-travel read shows changed history.
        previous = snapshots[1]
        previous_count = spark.sql(
            f"SELECT COUNT(*) AS cnt FROM {target} VERSION AS OF {previous}"
        ).collect()[0]["cnt"]
        for candidate in snapshots[1:]:
            candidate_count = spark.sql(
                f"SELECT COUNT(*) AS cnt FROM {target} VERSION AS OF {candidate}"
            ).collect()[0]["cnt"]
            previous, previous_count = candidate, candidate_count
            if candidate_count != current_count:
                break
        print(f"Snapshot {previous} row count: {previous_count}")
        print(f"Current snapshot row count:   {current_count}")
        print(f"Rows added since then:        {current_count - previous_count}")
        print(f"\nRows read from snapshot {previous} with VERSION AS OF:")
        spark.sql(
            f"SELECT * FROM {target} VERSION AS OF {previous} LIMIT 5"
        ).show(truncate=False)
        print("Rows read from the current snapshot:")
        spark.table(target).limit(5).show(truncate=False)

    print("\n" + "=" * 70)
    print("DEMO SUMMARY")
    print("=" * 70)
    print(f"Snapshots available: {len(snapshots)}")
    print("Time travel:  SELECT ... FROM <table> VERSION AS OF <snapshot_id>")
    print("Point in time: SELECT ... FROM <table> TIMESTAMP AS OF '<ts>'")
    print("Cleanup:      python scripts/07_iceberg_maintenance.py")
    print("=" * 70)

    spark.stop()
    print("\nSpark session closed.")


if __name__ == "__main__":
    main()
