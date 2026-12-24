"""Standalone Spark + Iceberg runner for tests/test_scoped_merge.py.

Runs in a fresh process so the Iceberg runtime jar does not touch the shared
unit-test Spark session. Iceberg's in-memory catalog is used, so the test needs
no MinIO, no REST catalog and no local filesystem writes.
"""

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

from pyspark.sql import SparkSession  # noqa: E402

import lakehouse_io as lh  # noqa: E402

# Iceberg 1.4.0 is compiled for Java 8 and runs on Spark 3.5.
ICEBERG_RUNTIME = "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.4.0"
SCHEMA = "patient_id string, gender string"


def build_spark():
    return (
        SparkSession.builder.master("local[1]")
        .appName("HMDScopedMergeTest")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.jars.packages", ICEBERG_RUNTIME)
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config(f"spark.sql.catalog.{lh.CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
        .config(
            f"spark.sql.catalog.{lh.CATALOG}.catalog-impl",
            "org.apache.iceberg.inmemory.InMemoryCatalog",
        )
        .getOrCreate()
    )


def table_rows(spark, table_name):
    rows = spark.table(f"{lh.CATALOG}.{lh.GOLD}.{table_name}").collect()
    return sorted([row["patient_id"], row["gender"]] for row in rows)


def main():
    spark = build_spark()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {lh.CATALOG}.{lh.GOLD}")

        # Scoped run: P1 is in scope and still valid (updated), P2 is in scope
        # but absent from the new source (deleted), P3 is new (inserted), P4 is
        # outside the scope (untouched).
        lh.upsert_table(
            spark,
            spark.createDataFrame(
                [("P1", "Old 1"), ("P2", "Old 2"), ("P4", "Old 4")], SCHEMA
            ),
            lh.GOLD,
            "dim_patients",
            "patient_id",
        )
        lh.upsert_table(
            spark,
            spark.createDataFrame([("P1", "New 1"), ("P3", "New 3")], SCHEMA),
            lh.GOLD,
            "dim_patients",
            "patient_id",
            delete_scope_df=spark.createDataFrame([("P1",), ("P2",)], "_key string"),
        )
        scoped_rows = table_rows(spark, "dim_patients")

        # Unscoped run: nothing is deleted.
        spark.sql(f"DROP TABLE {lh.CATALOG}.{lh.GOLD}.dim_patients")
        lh.upsert_table(
            spark,
            spark.createDataFrame([("P1", "Old 1"), ("P2", "Old 2")], SCHEMA),
            lh.GOLD,
            "dim_patients",
            "patient_id",
        )
        lh.upsert_table(
            spark,
            spark.createDataFrame([("P1", "New 1")], SCHEMA),
            lh.GOLD,
            "dim_patients",
            "patient_id",
        )
        unscoped_rows = table_rows(spark, "dim_patients")

        print(
            "RESULT_JSON:"
            + json.dumps({"scoped": scoped_rows, "unscoped": unscoped_rows})
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
