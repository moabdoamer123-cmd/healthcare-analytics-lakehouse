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

Incremental extraction by source clock:
    * `raw.<table>.updated_at` (timestamp + BEFORE UPDATE trigger) is the
      source-side change marker; see scripts/migrations/.
    * Each run captures the source database clock before reading. The extract
      window is `updated_at >= watermark - lookback AND updated_at < run clock`:
      it advances even when every source row shares one `updated_at`, and the
      short overlap catches a transaction that started before the previous
      clock but committed after the previous read.
    * `_source_updated_at` stays in Bronze, and incoming rows are anti-joined on
      `(_source_updated_at, _row_hash)` so a row already ingested for the same
      version is not appended twice.
    * The run clock is recorded in `lakehouse.bronze._watermarks` only after the
      Iceberg append succeeded (also when the window holds zero new rows).
    * Safe fallbacks: no stored watermark (first run), a source table without
      `updated_at`, or a schema-inspection failure all fall back to a full
      extract instead of failing the run.

Soft delete (migration 002):
    * `raw.<table>.deleted_at` is set by a BEFORE DELETE trigger that cancels the
      delete and bumps `updated_at`, so a source DELETE arrives as a new source
      version inside the normal incremental window.
    * Bronze appends that row with `deleted_at` set; Silver keeps the flag and
      Gold excludes deleted keys. A source without the column is extracted as
      before (no `deleted_at` column in Bronze).
"""

import os
import uuid
from datetime import timedelta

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

# Re-read a few minutes before the watermark: the source trigger sets
# updated_at to transaction start time, so a transaction that began before the
# last run clock but commits after this table's read would otherwise be missed.
# The (_source_updated_at, _row_hash) anti-join drops the duplicates for free.
WATERMARK_LOOKBACK = timedelta(minutes=5)


def raw_tables_with_column(tables, column):
    """
    Which raw tables actually expose ``column``.

    Inspected once per run with psycopg2 (the same database the JDBC read uses),
    so a source that has not been migrated yet degrades gracefully instead of
    breaking the pipeline.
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
                (SCHEMA_NAME, column),
            )
            found = {row[0] for row in cur.fetchall()}
    finally:
        conn.close()
    return found & set(tables)


def raw_tables_with_watermark(tables):
    """Which raw tables expose the watermark column (migration 001)."""
    return raw_tables_with_column(tables, lh.WATERMARK_COLUMN)


def raw_tables_with_deleted_at(tables):
    """Which raw tables expose the soft-delete column (migration 002)."""
    return raw_tables_with_column(tables, lh.DELETED_COLUMN)


def existing_versions(spark, table):
    """The (_source_updated_at, _row_hash) pairs already stored in Bronze, or None."""
    if not lh.table_exists(spark, lh.BRONZE, table):
        return None
    columns = lh.table_columns(spark, lh.BRONZE, table) or []
    if lh.WATERMARK_ALIAS not in columns or "_row_hash" not in columns:
        return None
    return (
        spark.table(lh.qualified(lh.BRONZE, table))
        .select(lh.WATERMARK_ALIAS, "_row_hash")
        .distinct()
    )


def filter_already_ingested(bronze_df, existing):
    """Drop rows whose version marker and row hash are already in Bronze."""
    if existing is None:
        return bronze_df
    return bronze_df.join(
        existing, on=[lh.WATERMARK_ALIAS, "_row_hash"], how="left_anti"
    )


def source_clock():
    """Upper bound of this extract window, from the source database's own clock."""
    conn = psycopg2.connect(
        host=NEON_HOST, port=NEON_PORT or 5432, dbname=NEON_DB,
        user=NEON_USER, password=NEON_PASSWORD, sslmode="require", connect_timeout=30,
    )
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT clock_timestamp() AT TIME ZONE 'UTC'")
            return cur.fetchone()[0]
    finally:
        conn.close()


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

    try:
        deleted_tables = raw_tables_with_deleted_at(lh.SOURCE_TABLES)
        print(f"   Soft-delete column '{lh.DELETED_COLUMN}' found on: "
              f"{', '.join(sorted(deleted_tables)) or 'none — no delete flag extracted'}")
    except Exception as e:
        # Same rule as the watermark: an un-migrated source still ingests.
        print(f"   ⚠️  Could not inspect source schema for {lh.DELETED_COLUMN} ({e}); "
              "extracting without a delete flag")
        deleted_tables = set()

    run_clock = source_clock()
    print(f"   Source clock (window upper bound): {run_clock}")

    results = {}
    failed_tables = []

    for table in lh.SOURCE_TABLES:
        relation = lh.SOURCE_MAPPING[table][0]
        last_watermark = lh.read_watermark(spark, table) if table in watermark_tables else None
        if last_watermark is not None:
            since = last_watermark - WATERMARK_LOOKBACK
            until = run_clock
            mode = f"incremental [{since} .. {run_clock})"
        else:
            since, until = None, None
            mode = "full (first run or no updated_at on source)"
        include_watermark = table in watermark_tables
        include_deleted_at = table in deleted_tables

        print(f'📥 Extracting "{SCHEMA_NAME}".{relation} -> bronze.{table} [{mode}]...')
        try:
            df = (
                spark.read.format("jdbc")
                .option("url", jdbc_url)
                .option(
                    "dbtable",
                    f"({lh.source_query(table, since=since, until=until, include_watermark=include_watermark, include_deleted_at=include_deleted_at)}) AS t",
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
                # `_source_updated_at` is the version marker: it must STAY in Bronze — it is what
                # makes the next run idempotent and what lets Silver order two versions of a key.
                bronze_df = filter_already_ingested(
                    bronze_df, existing_versions(spark, table)
                )
            row_count = bronze_df.count()

            if row_count == 0:
                # Nothing new in the window: no append, but the watermark still advances,
                # otherwise the window never moves for a quiet table.
                if include_watermark:
                    lh.record_watermark(spark, table, run_clock, run_id)
                results[table] = "OK (0 new rows)"
                print(f"✅ {table}: no new rows in [{since} .. {until})")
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
                lh.record_watermark(spark, table, run_clock, run_id)

            results[table] = f"OK ({row_count} rows, {action})"
            print(
                f"✅ {table}: {row_count} rows -> {lh.qualified(lh.BRONZE, table)} ({action})"
                + (f" | run_clock={run_clock}" if include_watermark else "")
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
