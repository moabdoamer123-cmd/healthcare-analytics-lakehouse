#!/usr/bin/env python3
"""
Apache Iceberg schema-evolution demo.

The pipeline never needs a rewrite when a source column is added: Iceberg stores
each snapshot with the schema it was written under, and `ALTER TABLE` is a
metadata-only operation.

This script proves that on a throwaway demo table inside the same catalog
(`lakehouse.silver._schema_evolution_demo`), so it cannot disturb pipeline data:

  1. create a two-column table and write two rows;
  2. `ADD COLUMN` — old snapshots stay readable and simply have no such column;
  3. safe type promotion (`INT` -> `BIGINT`) — allowed because it cannot lose data;
  4. read the pre-change snapshot: its own schema, its own rows;
  5. read the current table: the new column exists, old rows carry NULL;
  6. drop the demo table (nothing left behind for the maintenance task).

Run with the stack up:
    python /opt/airflow/scripts/08_iceberg_schema_evolution_demo.py
"""

import sys

import lakehouse_io as lh

DEMO_NAMESPACE = lh.SILVER
DEMO_TABLE = "_schema_evolution_demo"


def show_schema(spark, target):
    print(f"\nSchema of {target}:")
    spark.sql(f"DESCRIBE TABLE {target}").select("col_name", "data_type").show(
        truncate=False
    )


def latest_snapshot(spark, target):
    rows = spark.sql(
        f"SELECT snapshot_id FROM {target}.history ORDER BY made_current_at DESC LIMIT 1"
    ).collect()
    return rows[0]["snapshot_id"] if rows else None


def check(condition, message):
    if not condition:
        raise RuntimeError(message)
    print(f"   ✅ {message}")


def main():
    spark = lh.build_spark("HMD_Iceberg_Schema_Evolution_Demo")
    lh.ensure_namespaces(spark)

    target = lh.qualified(DEMO_NAMESPACE, DEMO_TABLE)

    print("=" * 74)
    print("Apache Iceberg schema evolution — Healthcare Analytics Lakehouse")
    print("=" * 74)
    print(f"Catalog:   {lh.CATALOG}")
    print(f"Warehouse: {lh.WAREHOUSE}")
    print(f"Demo table: {target}  (dropped at the end)")

    try:
        print("\n" + "=" * 74)
        print("STEP 1: create the table and write two rows")
        print("=" * 74)
        spark.sql(f"DROP TABLE IF EXISTS {target}")
        spark.sql(f"CREATE TABLE {target} (demo_id INT, label STRING) USING iceberg")
        spark.sql(f"INSERT INTO {target} VALUES (1, 'before'), (2, 'before')")
        show_schema(spark, target)
        before_snapshot = latest_snapshot(spark, target)
        check(before_snapshot is not None, f"snapshot {before_snapshot} created")

        print("\n" + "=" * 74)
        print("STEP 2: ALTER TABLE ... ADD COLUMN (metadata-only, no rewrite)")
        print("=" * 74)
        spark.sql(f"ALTER TABLE {target} ADD COLUMN note STRING")
        show_schema(spark, target)
        check(
            "note" in (lh.table_columns(spark, DEMO_NAMESPACE, DEMO_TABLE) or []),
            "the new column is visible in the current schema",
        )

        print("\n" + "=" * 74)
        print("STEP 3: safe type promotion (INT -> BIGINT)")
        print("=" * 74)
        spark.sql(f"ALTER TABLE {target} ALTER COLUMN demo_id TYPE BIGINT")
        show_schema(spark, target)
        spark.sql(
            f"INSERT INTO {target} (demo_id, label, note) VALUES (3, 'after', 'new column')"
        )
        after_snapshot = latest_snapshot(spark, target)
        check(after_snapshot != before_snapshot, f"new snapshot {after_snapshot} written")

        print("\n" + "=" * 74)
        print("STEP 4: the OLD snapshot keeps its own schema and rows")
        print("=" * 74)
        old = spark.sql(f"SELECT * FROM {target} VERSION AS OF {before_snapshot}")
        print(f"   columns at snapshot {before_snapshot}: {old.columns}")
        print(f"   rows at snapshot {before_snapshot}:    {old.count()}")
        check(
            "note" not in old.columns,
            "the pre-change snapshot shows no `note` column (schema is per snapshot)",
        )
        check(old.count() == 2, "the pre-change snapshot still returns its 2 rows")

        print("\n" + "=" * 74)
        print("STEP 5: the CURRENT table carries the evolved schema")
        print("=" * 74)
        current = spark.table(target)
        print(f"   current columns: {current.columns}")
        print(f"   current rows:    {current.count()}")
        current.select("demo_id", "label", "note").orderBy("demo_id").show(truncate=False)
        check("note" in current.columns, "the current table exposes the evolved schema")
        check(current.count() == 3, "the append added exactly one row")

        print("\n" + "=" * 74)
        print("DEMO SUMMARY")
        print("=" * 74)
        print("Additive change:   ALTER TABLE <t> ADD COLUMN <c> <type>      (no rewrite)")
        print("Type promotion:    ALTER TABLE <t> ALTER COLUMN <c> TYPE BIGINT")
        print("Old data:          SELECT * FROM <t> VERSION AS OF <snapshot_id>")
        print("Rollback:          Iceberg keeps the previous metadata and data files;")
        print("                   a new snapshot can be written from an old one, and")
        print("                   nothing is deleted before expire_snapshots.")
        print("=" * 74)
        return 0

    finally:
        # Always clean up, even if an assertion above failed.
        try:
            spark.sql(f"DROP TABLE IF EXISTS {target}")
            print(f"\n🧹 dropped demo table {target}")
        finally:
            spark.stop()
            print("Spark session closed.")


if __name__ == "__main__":
    sys.exit(main())
