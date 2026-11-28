"""
Bronze ingestion: Neon PostgreSQL -> lakehouse.bronze.<table> (Apache Iceberg).

Bronze is an Iceberg table in the same `lakehouse` REST catalog as Silver and
Gold.

Every row carries lineage columns so later layers can deduplicate
deterministically:
    _ingested_at         batch timestamp (same for the whole run)
    _ingestion_run_id    Airflow run id (or a manual run id)
    _source_table        source table name
    _row_hash            xxhash64 of the full source row — a stable tie-breaker

Incremental extraction by watermark:
    * `raw.<table>.updated_at` (timestamp + BEFORE UPDATE trigger) is the
      source-side change marker; see scripts/migrations/.
    * The newest value seen per table is stored in
      `lakehouse.bronze._watermarks` and the next run asks Neon only for
      `updated_at > watermark - lookback`.
    * The stored value is the maximum `_source_updated_at` actually received,
      not the wall clock, so a row committed during the read cannot be skipped.
    * Safe fallbacks: no stored watermark (first run), a source table without
      `updated_at`, or a schema-inspection failure all fall back to a full
      extract instead of failing the run.
"""

import os
import uuid

import psycopg2
from pyspark.sql import functions as F

import lakehouse_io as lh

NEON_HOST = os.getenv("NEON_HOST")
NEON_PORT = os.getenv("NEON_PORT")
NEON_DB = os.getenv("NEON_DB")
NEON_USER = os.getenv("NEON_USER")
NEON_PASSWORD = os.getenv("NEON_PASSWORD")

# The source schema/table mapping lives in lakehouse_io.SOURCE_MAPPING, so
# Bronze projects the canonical raw columns out of the Neon tables that exist.
SCHEMA_NAME = lh.SOURCE_SCHEMA


def raw_tables_with_watermark(tables):
    """
    Which raw tables actually expose the watermark column.

    Inspected once per run with psycopg2 (the same database the JDBC read uses),
    so a source that has not been migrated yet degrades to a full extract
    instead of breaking the pipeline.
    """
    conn = psycopg2.connect(
        host=NEON_HOST,
        port=NEON_PORT or 5432,
        dbname=NEON_DB,
        user=NEON_USER,
        password=NEON_PASSWORD,
        sslmode="require",
        connect_timeout=30,
    )
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT table_name
                FROM information_schema.columns
                WHERE table_schema = %s AND column_name = %s
                """,
                (SCHEMA_NAME, lh.WATERMARK_COLUMN),
            )
            found = {row[0] for row in cur.fetchall()}
    finally:
        conn.close()
    return found & set(tables)


def extract_mode(table, watermark_tables, last_watermark):
    """Return (label, since) for one table."""
    if table not in watermark_tables:
        return "full (no updated_at on source)", None
    if last_watermark is None:
        return "full (first run, watermark initialised)", None
    return (
        f"incremental (since {last_watermark}, lookback {lh.BRONZE_LOOKBACK_SECONDS}s)",
        lh.watermark_boundary(last_watermark),
    )


def main():
    spark = lh.build_spark("HMD_Bronze_Ingestion")
    lh.ensure_namespaces(spark)
    lh.ensure_watermark_table(spark)

    run_id = os.getenv("AIRFLOW_CTX_DAG_RUN_ID") or f"manual-{uuid.uuid4().hex[:8]}"

    print("\n🚀 Starting Bronze Layer Ingestion (Iceberg)...")
    print(f"   Target: {lh.CATALOG}.{lh.BRONZE}.*   warehouse={lh.WAREHOUSE}")
    print(f"   Run id: {run_id}\n")

    jdbc_url = f"jdbc:postgresql://{NEON_HOST}:{NEON_PORT}/{NEON_DB}?sslmode=require"

    try:
        watermark_tables = raw_tables_with_watermark(lh.SOURCE_TABLES)
        print(f"   Watermark column '{lh.WATERMARK_COLUMN}' found on: "
              f"{', '.join(sorted(watermark_tables)) or 'none — full extract'}")
    except Exception as e:
        # Never make the pipeline depend on the migration having been applied.
        print(f"   ⚠️  Could not inspect source schema ({e}); falling back to full extract")
        watermark_tables = set()

    results = {}
    failed_tables = []

    for table in lh.SOURCE_TABLES:
        relation = lh.SOURCE_MAPPING[table][0]
        last_watermark = lh.read_watermark(spark, table) if table in watermark_tables else None
        mode, since = extract_mode(table, watermark_tables, last_watermark)
        include_watermark = table in watermark_tables

        print(f'📥 Extracting "{SCHEMA_NAME}".{relation} -> bronze.{table} [{mode}]...')
        try:
            df = (
                spark.read.format("jdbc")
                .option("url", jdbc_url)
                .option(
                    "dbtable",
                    f"({lh.source_query(table, since=since, include_watermark=include_watermark)}) AS t",
                )
                .option("user", NEON_USER)
                .option("password", NEON_PASSWORD)
                .option("driver", "org.postgresql.Driver")
                .load()
            )

            # The watermark projection is lineage, not source data, so it must
            # not participate in the row fingerprint.
            source_columns = [c for c in df.columns if c != lh.WATERMARK_ALIAS]

            bronze_df = (
                df.withColumn("_ingested_at", F.current_timestamp())
                .withColumn("_ingestion_run_id", F.lit(run_id))
                .withColumn("_source_table", F.lit(table))
                .withColumn(
                    "_row_hash",
                    F.xxhash64(*[F.col(c).cast("string") for c in source_columns]),
                )
            )

            if include_watermark:
                stats = bronze_df.agg(
                    F.count(F.lit(1)).alias("rows"),
                    F.max(F.col(lh.WATERMARK_ALIAS)).alias("watermark"),
                ).collect()[0]
                row_count = stats["rows"]
                new_watermark = stats["watermark"]
                # `_source_updated_at` is ingestion metadata used to advance the
                # watermark; it is not a Bronze column, so it must be dropped
                # before the append (otherwise Iceberg rejects the write with
                # INSERT_COLUMN_ARITY_MISMATCH.TOO_MANY_DATA_COLUMNS).
                bronze_df = bronze_df.drop(lh.WATERMARK_ALIAS)
            else:
                row_count = bronze_df.count()
                new_watermark = None

            if row_count == 0:
                # Nothing changed since the last watermark: no empty append, no
                # snapshot churn, and the old watermark stays valid.
                results[table] = "OK (0 new rows, nothing to append)"
                print(f"✅ {table}: no new rows since the last watermark")
                continue

            action = lh.append_table(
                spark,
                bronze_df,
                lh.BRONZE,
                table,
                # Iceberg hidden partitioning on months(_ingested_at): one
                # partition per month instead of tiny per-day (and per-run) files.
                partition_by=F.months("_ingested_at"),
            )

            if include_watermark:
                # Recorded only after the append succeeded: a failed write must
                # not advance the watermark and lose rows.
                lh.record_watermark(spark, table, new_watermark, run_id)

            results[table] = f"OK ({row_count} rows, {action})"
            print(
                f"✅ {table}: {row_count} rows -> {lh.qualified(lh.BRONZE, table)} ({action})"
                + (f" | watermark={new_watermark}" if include_watermark else "")
            )

        except Exception as e:
            print(f'❌ Failed to ingest "{SCHEMA_NAME}".{relation}: {e}')
            results[table] = "FAILED"
            failed_tables.append(table)

    print("\n" + "=" * 60)
    print("BRONZE INGESTION SUMMARY")
    print("=" * 60)
    for table, status in results.items():
        icon = "✅" if status.startswith("OK") else "❌"
        print(f"{icon} {table}: {status}")
    print("=" * 60)

    # Never let Airflow see exit code 0 when a table failed.
    if failed_tables:
        print("\n❌ BRONZE INGESTION FAILED ❌")
        raise RuntimeError(f"Bronze ingestion failed for: {failed_tables}")

    print("\n🎉 BRONZE LAYER INGESTION COMPLETED SUCCESSFULLY!")
    spark.stop()


if __name__ == "__main__":
    try:
        main()
    except Exception:
        raise
