"""
Shared Spark + Iceberg wiring for the whole lakehouse.

One catalog, one scope:
    lakehouse.bronze.<table>   raw extracts, append-only, Iceberg
    lakehouse.silver.<table>   cleaned + deduplicated, Iceberg
    lakehouse.gold.<table>     star schema, Iceberg

There is no separate "iceberg experiment" path anymore: every layer writes
Iceberg tables through the same REST catalog, so transactions, snapshots,
time travel and schema evolution are identical across Bronze, Silver and Gold.
"""

import logging
import os
from datetime import datetime, timedelta, timezone

from pyspark.sql import SparkSession

logger = logging.getLogger(__name__)
from pyspark.sql import functions as F

# ---------------------------------------------------------------------------
# Catalog configuration (explicit REST catalog, one namespace tree)
# ---------------------------------------------------------------------------
CATALOG = os.getenv("ICEBERG_CATALOG", "lakehouse")
REST_URI = os.getenv("ICEBERG_REST_URI", "http://iceberg-rest:8181")
WAREHOUSE = os.getenv("ICEBERG_WAREHOUSE", "s3://hmd-lakehouse/warehouse")

BRONZE = "bronze"
SILVER = "silver"
GOLD = "gold"
NAMESPACES = (BRONZE, SILVER, GOLD)

SOURCE_TABLES = ("patients", "doctors", "appointments", "treatments", "billing")

# Explicit source mapping — (physical table, {canonical column -> SQL
# expression}) — so the extract is a projection instead of a blind SELECT *.
#
# The raw source lives in its own Neon schema (`raw`), NOT in `public`:
# `public.dim_*/fact_*` is the Gold serving copy that this pipeline overwrites
# on every run, so reading it as the source would (a) drop the raw-only columns
# (patient/doctor names, contacts, insurance number) after the first run and
# (b) make a second run fail. `raw` holds the raw shape and is never written by
# Gold — see scripts/bootstrap_neon_raw_source.py.
SOURCE_SCHEMA = os.getenv("NEON_SOURCE_SCHEMA", "raw")

SOURCE_MAPPING = {
    "patients": (
        "patients",
        {
            "patient_id": "patient_id",
            "first_name": "first_name",
            "last_name": "last_name",
            "gender": "gender",
            "date_of_birth": "date_of_birth",
            "contact_number": "contact_number",
            "address": "address",
            "email": "email",
            "insurance_provider": "insurance_provider",
            "insurance_number": "insurance_number",
            "registration_date": "registration_date",
        },
    ),
    "doctors": (
        "doctors",
        {
            "doctor_id": "doctor_id",
            "first_name": "first_name",
            "last_name": "last_name",
            "specialization": "specialization",
            "hospital_branch": "hospital_branch",
            "years_experience": "years_experience",
            "phone_number": "phone_number",
            "email": "email",
        },
    ),
    "appointments": (
        "appointments",
        {
            "appointment_id": "appointment_id",
            "patient_id": "patient_id",
            "doctor_id": "doctor_id",
            "appointment_date": "appointment_date",
            "appointment_time": "appointment_time",
            "status": "status",
            "reason_for_visit": "reason_for_visit",
        },
    ),
    "treatments": (
        "treatments",
        {
            "treatment_id": "treatment_id",
            "appointment_id": "appointment_id",
            "treatment_type": "treatment_type",
            "cost": "cost",
            "treatment_date": "treatment_date",
            "description": "description",
        },
    ),
    "billing": (
        "billing",
        {
            "bill_id": "bill_id",
            "patient_id": "patient_id",
            "treatment_id": "treatment_id",
            "amount": "amount",
            "payment_method": "payment_method",
            "payment_status": "payment_status",
            "bill_date": "bill_date",
        },
    ),
}


# The source-side change marker.
#
# `scripts/migrations/001_raw_incremental_watermark.sql` adds this column to every
# raw table together with a BEFORE UPDATE trigger, so it moves forward on an
# insert *and* on any update. Bronze stores the maximum value it has seen per
# table in `lakehouse.bronze._watermarks` and asks for only newer rows next run.
WATERMARK_COLUMN = "updated_at"
WATERMARK_ALIAS = "_source_updated_at"
WATERMARKS_TABLE = "_watermarks"

# Soft delete: `scripts/migrations/002_raw_soft_delete.sql` adds this column to
# every raw table with a BEFORE DELETE trigger that fills it and cancels the
# delete. Bronze and Silver carry it; Gold and the Neon serving tables exclude
# deleted keys (`deleted_key_sets` below).
DELETED_COLUMN = "deleted_at"

# Unknown-member sentinel: a billing row whose patient was deleted (soft delete
# or erasure) keeps its money under this patient key. It is never a row in
# dim_patients.
UNKNOWN_PATIENT_ID = "-1"


def _sql_timestamp(value):
    """Render a datetime/ISO string as a timezone-free UTC SQL timestamp."""
    if isinstance(value, str):
        value = datetime.fromisoformat(value)
    if value.tzinfo is not None:
        value = value.astimezone(timezone.utc).replace(tzinfo=None)
    return value.strftime("%Y-%m-%d %H:%M:%S.%f")


def source_query(table_name, since=None, until=None, include_watermark=False, include_deleted_at=False):
    """SELECT the canonical raw columns for one logical source table.

    ``since``/``until`` bound the extract to ``updated_at >= since AND updated_at < until``.
    ``until`` is the source database's clock captured before the run, so the window advances on
    every run even when every row in the table shares one ``updated_at`` value.
    ``include_deleted_at`` projects the soft-delete flag from migration 002.
    """
    relation, columns = SOURCE_MAPPING[table_name]
    projection = ", ".join(f'{expr} AS "{col}"' for col, expr in columns.items())
    if include_watermark:
        projection = f'{projection}, "{WATERMARK_COLUMN}" AS "{WATERMARK_ALIAS}"'
    if include_deleted_at:
        projection = f'{projection}, "{DELETED_COLUMN}" AS "{DELETED_COLUMN}"'

    query = f'SELECT {projection} FROM "{SOURCE_SCHEMA}"."{relation}"'
    conditions = []
    if since is not None:
        conditions.append(f'"{WATERMARK_COLUMN}" >= TIMESTAMP \'{_sql_timestamp(since)}\'')
    if until is not None:
        conditions.append(f'"{WATERMARK_COLUMN}" <  TIMESTAMP \'{_sql_timestamp(until)}\'')
    if conditions:
        query += " WHERE " + " AND ".join(conditions)
    return query


def watermark_boundary(last_watermark, lookback_seconds=0):
    """Start of the next extract window, or None for a full extract.

    First run (no stored watermark) returns None, which is exactly the safe
    fallback: read the whole table once, then go incremental.

    Deprecated: the extract now uses the explicit ``since``/``until`` window in
    ``source_query``. Kept for callers that still compute a boundary by hand.
    """
    if last_watermark is None:
        return None
    if isinstance(last_watermark, str):
        last_watermark = datetime.fromisoformat(last_watermark)
    if last_watermark.tzinfo is not None:
        last_watermark = last_watermark.astimezone(timezone.utc).replace(tzinfo=None)
    return last_watermark - timedelta(seconds=int(lookback_seconds))


def ensure_watermark_table(spark, namespace=BRONZE, using="iceberg"):
    """Append-only watermark history: (table, watermark, run id, recorded at)."""
    target = qualified(namespace, WATERMARKS_TABLE)
    if not spark.catalog.tableExists(target):
        spark.sql(
            f"""
            CREATE TABLE {target} (
                table_name STRING,
                watermark TIMESTAMP,
                run_id STRING,
                recorded_at TIMESTAMP
            ) USING {using}
            """
        )
    return target


def read_watermark(spark, table_name, namespace=BRONZE):
    """Newest recorded watermark for one table, or None on the first run."""
    target = qualified(namespace, WATERMARKS_TABLE)
    if not spark.catalog.tableExists(target):
        return None
    escaped = table_name.replace("'", "''")
    rows = spark.sql(
        f"SELECT watermark FROM {target} WHERE table_name = '{escaped}' "
        "ORDER BY recorded_at DESC, watermark DESC LIMIT 1"
    ).collect()
    return rows[0]["watermark"] if rows else None


def record_watermark(spark, table_name, watermark, run_id, namespace=BRONZE):
    """Append the watermark of a batch that has already been written to Bronze."""
    if watermark is None:
        return
    ensure_watermark_table(spark, namespace)
    escaped_table = table_name.replace("'", "''")
    escaped_run = str(run_id).replace("'", "''")
    spark.sql(
        f"INSERT INTO {qualified(namespace, WATERMARKS_TABLE)} VALUES "
        f"('{escaped_table}', TIMESTAMP '{_sql_timestamp(watermark)}', "
        f"'{escaped_run}', current_timestamp())"
    )

# Business key per source table — used by dedup, MERGE and reconciliation.
PRIMARY_KEYS = {
    "patients": "patient_id",
    "doctors": "doctor_id",
    "appointments": "appointment_id",
    "treatments": "treatment_id",
    "billing": "bill_id",
}

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY")

ICEBERG_VERSION = "1.8.1"

# iceberg-spark-runtime bridges Spark <-> Iceberg; iceberg-aws-bundle provides
# S3FileIO, which the REST catalog uses to read/write data files on MinIO.
PACKAGES = "".join(
    (
        f"org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:{ICEBERG_VERSION},",
        f"org.apache.iceberg:iceberg-aws-bundle:{ICEBERG_VERSION},",
        "org.apache.hadoop:hadoop-aws:3.3.4,",
        "com.amazonaws:aws-java-sdk-bundle:1.12.262,",
        "org.postgresql:postgresql:42.7.3,",
    )
).rstrip(",")


# The Airflow image bakes the pinned Iceberg / S3 / JDBC jars into this
# directory, so a cold container never resolves Maven coordinates at run time.
# Local dev machines without the directory fall back to `spark.jars.packages`.
ICEBERG_JARS_DIR = os.getenv("ICEBERG_JARS_DIR", "/opt/airflow/iceberg-jars")


def local_iceberg_jars():
    """Comma-separated jar paths baked into the image, or None if absent."""
    if not os.path.isdir(ICEBERG_JARS_DIR):
        return None
    jars = sorted(
        os.path.join(ICEBERG_JARS_DIR, name)
        for name in os.listdir(ICEBERG_JARS_DIR)
        if name.endswith(".jar")
    )
    return ",".join(jars) if jars else None


def build_spark(app_name):
    """Create the single Spark session every script in the pipeline uses."""
    builder = (
        SparkSession.builder.appName(app_name)
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config(f"spark.sql.catalog.{CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{CATALOG}.type", "rest")
        .config(f"spark.sql.catalog.{CATALOG}.uri", REST_URI)
        .config(f"spark.sql.catalog.{CATALOG}.warehouse", WAREHOUSE)
        .config(
            f"spark.sql.catalog.{CATALOG}.io-impl",
            "org.apache.iceberg.aws.s3.S3FileIO",
        )
        .config(f"spark.sql.catalog.{CATALOG}.s3.endpoint", MINIO_ENDPOINT)
        .config(f"spark.sql.catalog.{CATALOG}.s3.path-style-access", "true")
        .config(f"spark.sql.catalog.{CATALOG}.s3.access-key-id", MINIO_ACCESS_KEY)
        .config(f"spark.sql.catalog.{CATALOG}.s3.secret-access-key", MINIO_SECRET_KEY)
        .config(f"spark.sql.catalog.{CATALOG}.client.region", "us-east-1")
        # Hadoop S3A config kept so ad-hoc Parquet reads (old exports, tests)
        # still work against the same MinIO bucket.
        .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.fast.upload", "true")
        .config("spark.hadoop.fs.s3a.fast.upload.buffer", "bytebuffer")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.driver.extraJavaOptions", "-XX:MaxDirectMemorySize=2g")
        .config("spark.executor.extraJavaOptions", "-XX:MaxDirectMemorySize=2g")
        .config("spark.local.dir", "./tmp")
    )

    jars = local_iceberg_jars()
    if jars:
        builder = builder.config("spark.jars", jars)
    else:
        builder = builder.config("spark.jars.packages", PACKAGES)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


# ---------------------------------------------------------------------------
# Catalog helpers
# ---------------------------------------------------------------------------
def qualified(namespace, name):
    return f"{CATALOG}.{namespace}.{name}"


def ensure_namespaces(spark):
    for namespace in NAMESPACES:
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.{namespace}")
    print(f"   ✅ Iceberg namespaces ready: {', '.join(f'{CATALOG}.{n}' for n in NAMESPACES)}")


def table_exists(spark, namespace, name):
    return spark.catalog.tableExists(qualified(namespace, name))


def table_columns(spark, namespace, name):
    """Physical column names of an existing Iceberg table, or None."""
    try:
        rows = spark.sql(f"DESCRIBE TABLE {qualified(namespace, name)}").collect()
    except Exception:
        return None
    columns = [
        row["col_name"]
        for row in rows
        if row["col_name"] and not row["col_name"].startswith("#")
    ]
    return columns or None


def table_names(spark, namespace):
    """Table names in a namespace; an uncreated namespace simply has none.

    On a fresh catalog ``SHOW TABLES IN`` raises NoSuchNamespaceException, which
    made callers that probe the lakehouse before the first DAG run fail instead
    of seeing an empty namespace. Anything other than a missing namespace still
    propagates.
    """
    try:
        rows = spark.sql(f"SHOW TABLES IN {CATALOG}.{namespace}").collect()
    except Exception as exc:
        if "Namespace does not exist" in str(exc) or "NoSuchNamespaceException" in type(exc).__name__:
            return []
        raise
    return [row["tableName"] for row in rows]


def row_count(spark, namespace, name):
    return spark.table(qualified(namespace, name)).count()


def latest_bronze(spark, table_name, pk_col, run_id=None):
    """
    Bronze is append-only history. Return exactly one row per primary key:
    the newest ingestion batch, with `_row_hash` as the deterministic
    tie-breaker when one batch contains the same key twice.

    Passing ``run_id`` restricts the window to the keys touched by that Bronze
    batch, so Silver does not re-read and re-process the whole history every run.
    A run id with no rows in Bronze returns an empty DataFrame with the Bronze
    schema: an empty batch means "no source changes", so Silver skips that table
    entirely (no merge, no _changed_keys rows, and Gold does not see those keys).
    Only ``run_id=None`` (a deliberate manual full load) reads the full snapshot.
    """
    from pyspark.sql.window import Window

    df = spark.table(qualified(BRONZE, table_name))

    if run_id:
        batch = df.filter(F.col("_ingestion_run_id") == run_id)
        if batch.isEmpty():
            # Empty batch during scheduled run -> skip this table
            logger.info(
                f"Skipping {table_name} because batch run_id={run_id} has no rows"
                " (no source changes on this scheduled run)"
            )
            return spark.createDataFrame([], schema=df.schema)
        affected = (
            batch.select(F.col(pk_col))
            .where(F.col(pk_col).isNotNull())
            .distinct()
        )
        df = df.join(affected, on=pk_col, how="inner")

    order = [F.col("_ingested_at").desc(), F.col("_row_hash").desc()]
    if "_source_updated_at" in df.columns:      # older Bronze tables do not have it yet
        order.insert(0, F.col("_source_updated_at").desc_nulls_last())
    window = Window.partitionBy(pk_col).orderBy(*order)
    return (
        df.withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def _add_missing_columns(spark, target, schema):
    existing_columns = {
        field.name.casefold() for field in spark.table(target).schema.fields
    }
    for field in schema.fields:
        column_key = field.name.casefold()
        if column_key in existing_columns:
            continue
        escaped_name = field.name.replace("`", "``")
        spark.sql(
            f"ALTER TABLE {target} ADD COLUMN `{escaped_name}` "
            f"{field.dataType.simpleString()}"
        )
        existing_columns.add(column_key)


def append_table(spark, df, namespace, name, partition_by=None, merge_schema=True):
    """Append a batch, adding incoming columns to an existing table when enabled."""
    target = qualified(namespace, name)
    exists = table_exists(spark, namespace, name)

    if exists and merge_schema:
        _add_missing_columns(spark, target, df.schema)

    writer = df.writeTo(target).using("iceberg")
    if merge_schema:
        writer = writer.option("merge-schema", "true")

    if not exists:
        if partition_by is not None:
            writer = writer.partitionedBy(partition_by)
        writer.create()
        return "created"

    writer.append()
    return "appended"


def upsert_table(spark, df, namespace, name, pk_cols, partition_by=None, delete_scope_df=None):
    """
    Incremental Iceberg write: MERGE INTO on the business key so
    repeated runs are idempotent and only changed rows are rewritten.

    ``delete_scope_df`` (with a ``_key`` column) limits deletes to keys this
    run actually owns; keys outside the scope are untouched.

    Spark 3.5 rejects subqueries inside MERGE conditions (SPARK-44138), so the
    stale keys are anti-joined here, added to the source with ``_deleted = true``,
    and removed with ``WHEN MATCHED AND s._deleted THEN DELETE``.
    """
    if isinstance(pk_cols, str):
        pk_cols = [pk_cols]

    target = qualified(namespace, name)
    source = df.dropDuplicates(pk_cols)
    exists = table_exists(spark, namespace, name)

    if not exists:
        writer = source.writeTo(target).using("iceberg")
        if partition_by is not None:
            writer = writer.partitionedBy(partition_by)
        writer.create()
        return "created (first load)"

    _add_missing_columns(spark, target, source.schema)

    if delete_scope_df is not None:
        pk = pk_cols[0]
        source_keys = (
            source.select(F.col(f"`{pk}`").cast("string").alias("_key")).distinct()
        )
        stale_keys = (
            delete_scope_df.select(F.col("_key").cast("string").alias("_key"))
            .distinct()
            .join(source_keys, "_key", "left_anti")
        )
        stale_rows = (
            spark.table(target).alias("t")
            .join(
                stale_keys.alias("k"),
                F.col(f"t.`{pk}`").cast("string") == F.col("k._key"),
                "left_semi",
            )
            .select(*[F.col(f"t.`{c}`").alias(c) for c in df.columns])
            .withColumn("_deleted", F.lit(True))
        )
        source = source.withColumn("_deleted", F.lit(False)).unionByName(stale_rows)

    view_name = f"_src_{namespace}_{name}"
    source.createOrReplaceTempView(view_name)

    on_clause = " AND ".join(f"t.`{c}` = s.`{c}`" for c in pk_cols)
    mutable_cols = [c for c in df.columns if c not in pk_cols]
    set_clause = ", ".join(f"t.`{c}` = s.`{c}`" for c in mutable_cols)
    insert_cols = ", ".join(f"`{c}`" for c in df.columns)
    insert_values = ", ".join(f"s.`{c}`" for c in df.columns)

    if delete_scope_df is not None:
        matched_clause = (
            "WHEN MATCHED AND s.`_deleted` THEN DELETE\n"
            f"        WHEN MATCHED AND NOT s.`_deleted` THEN UPDATE SET {set_clause}"
        )
    else:
        matched_clause = f"WHEN MATCHED THEN UPDATE SET {set_clause}"

    spark.sql(
        f"""
        MERGE INTO {target} t
        USING {view_name} s
        ON {on_clause}
        {matched_clause}
        WHEN NOT MATCHED THEN INSERT ({insert_cols}) VALUES ({insert_values})
        """
    )
    spark.catalog.dropTempView(view_name)
    return "merged (incremental upsert)"


def stale_keys(keys_df, valid_df, pk_col):
    """
    Keys that were reprocessed but are no longer valid.

    With incremental Silver only the affected keys may be pruned; anything else
    in the table was untouched by this run and must survive.
    """
    affected = (
        keys_df.select(F.col(pk_col).alias("_key"))
        .where(F.col(pk_col).isNotNull())
        .distinct()
    )
    valid = (
        valid_df.select(F.col(pk_col).alias("_key"))
        .where(F.col(pk_col).isNotNull())
        .distinct()
    )
    return affected.subtract(valid)


def prune_to_keys(spark, namespace, name, pk_col, keys_df, affected_keys_df=None):
    """
    Drop rows whose business key is no longer in the current valid key set
    (for example a record that moved from the valid set into quarantine).

    ``affected_keys_df`` scopes the deletion to the keys this run actually
    reprocessed; without it the whole table is pruned to the given
    key set, which is only correct for a full load.
    Returns the number of rows deleted.
    """
    target = qualified(namespace, name)
    view_name = f"_keep_{namespace}_{name}"
    before = spark.table(target).count()

    if affected_keys_df is None:
        (
            keys_df.select(F.col(pk_col).alias("_keep_key"))
            .where(F.col(pk_col).isNotNull())
            .dropDuplicates()
            .createOrReplaceTempView(view_name)
        )
        spark.sql(
            f"DELETE FROM {target} WHERE `{pk_col}` NOT IN (SELECT _keep_key FROM {view_name})"
        )
        spark.catalog.dropTempView(view_name)
    else:
        stale = stale_keys(affected_keys_df, keys_df, pk_col)
        if stale.limit(1).count() > 0:
            stale.createOrReplaceTempView(view_name)
            spark.sql(
                f"DELETE FROM {target} WHERE `{pk_col}` IN (SELECT _key FROM {view_name})"
            )
            spark.catalog.dropTempView(view_name)

    after = spark.table(target).count()
    return before - after


# ---------------------------------------------------------------------------
# Change tracking
# ---------------------------------------------------------------------------
CHANGED_KEYS = "_changed_keys"


def ensure_changed_keys_table(spark, namespace=SILVER):
    target = qualified(namespace, CHANGED_KEYS)
    if not spark.catalog.tableExists(target):
        spark.sql(f"""
            CREATE TABLE {target} (
                table_name  STRING,
                key_value   STRING,
                run_id      STRING,
                recorded_at TIMESTAMP
            ) USING iceberg
        """)
    return target


def record_changed_keys(spark, table_name, keys_df, pk_col, run_id, namespace=SILVER):
    """Remember which business keys this run touched, so Gold can scope its MERGE."""
    ensure_changed_keys_table(spark, namespace)
    rows = (
        keys_df.select(F.col(pk_col).cast("string").alias("key_value"))
        .where(F.col("key_value").isNotNull())
        .distinct()
        .withColumn("table_name", F.lit(table_name))
        .withColumn("run_id", F.lit(run_id))
        .withColumn("recorded_at", F.current_timestamp())
    )
    append_table(spark, rows, namespace, CHANGED_KEYS)


def changed_keys(spark, table_name, run_id, namespace=SILVER):
    """The keys this run touched, or None (meaning: full load)."""
    if not run_id:
        return None
    target = qualified(namespace, CHANGED_KEYS)
    if not spark.catalog.tableExists(target):
        return None
    keys = (
        spark.table(target)
        .filter((F.col("run_id") == run_id) & (F.col("table_name") == table_name))
        .select(F.col("key_value").alias("_key"))
        .distinct()
    )
    return None if keys.limit(1).count() == 0 else keys


# ---------------------------------------------------------------------------
# Soft delete: which keys are deleted, and which rows must leave Gold
# ---------------------------------------------------------------------------
def exclude_deleted_keys(df, pk_col, deleted_keys):
    """Drop rows whose business key is a soft-deleted key (``_key`` frame)."""
    if deleted_keys is None or pk_col not in df.columns:
        return df
    return df.join(
        deleted_keys.select(F.col("_key").cast("string").alias("__deleted_key")),
        F.col(pk_col).cast("string") == F.col("__deleted_key"),
        "left_anti",
    )


def attribute_to_unknown_patient(df, deleted_patient_keys):
    """Point billing rows of soft-deleted patients at the unknown member.

    Billing survives a patient delete, so its ``patient_id`` is replaced with
    ``UNKNOWN_PATIENT_ID`` (``-1``) where the patient is soft-deleted. Every
    other column (amount, dates, keys, statuses) is left exactly as it was.
    """
    if deleted_patient_keys is None or "patient_id" not in df.columns:
        return df
    flagged = (
        deleted_patient_keys.select(
            F.col("_key").cast("string").alias("__deleted_patient")
        )
        .distinct()
        .withColumn("__patient_deleted", F.lit(True))
    )
    return (
        df.join(
            flagged,
            F.col("patient_id").cast("string") == F.col("__deleted_patient"),
            "left",
        )
        .withColumn(
            "patient_id",
            F.when(
                F.col("__patient_deleted").isNotNull(),
                F.lit(UNKNOWN_PATIENT_ID),
            ).otherwise(F.col("patient_id")),
        )
        .drop("__deleted_patient", "__patient_deleted")
    )


def _referencing_keys(rows, pk_col, fk_col, parent_keys):
    """Keys of ``rows`` whose ``fk_col`` points at one of ``parent_keys``."""
    if rows is None or parent_keys is None or fk_col not in rows.columns:
        return None
    hit = rows.join(
        parent_keys.select(F.col("_key").cast("string").alias("__parent_key")),
        F.col(fk_col).cast("string") == F.col("__parent_key"),
        "left_semi",
    )
    return hit.select(F.col(pk_col).cast("string").alias("_key")).distinct()


def _combine_keys(*frames):
    result = None
    for frame in frames:
        if frame is None:
            continue
        normalized = frame.select(F.col("_key").cast("string").alias("_key"))
        result = normalized if result is None else result.union(normalized)
    return result.distinct() if result is not None else None


def deleted_key_sets(spark, namespace=SILVER):
    """Soft-deleted business keys per source table, with referential cascade.

    A Silver row with ``deleted_at`` set is deleted. Its key also propagates to
    the rows that point at it:

        patients / doctors -> appointments -> treatments

    The cascade stops at treatments. Billing is a financial record and keeps
    its rows when a patient, doctor, appointment or treatment is deleted; only
    a bill whose own row is marked deleted is removed (``billing`` holds own
    deleted bills only). A surviving bill of a deleted patient is attributed to
    the unknown member by ``attribute_to_unknown_patient``.

    Returns ``{table: DataFrame(_key string)}``; a frame is empty when the Silver
    table has no ``deleted_at`` column or no deleted rows. ``_key`` is that
    table's own business key (string).
    """
    rows = {}
    own = {}
    for table in SOURCE_TABLES:
        df = None
        if table_exists(spark, namespace, table):
            df = spark.table(qualified(namespace, table))
        rows[table] = df
        if df is not None and DELETED_COLUMN in df.columns:
            own[table] = (
                df.filter(F.col(DELETED_COLUMN).isNotNull())
                .select(F.col(PRIMARY_KEYS[table]).cast("string").alias("_key"))
                .distinct()
            )
        else:
            own[table] = None

    deleted = {"patients": own["patients"], "doctors": own["doctors"]}
    deleted["appointments"] = _combine_keys(
        own["appointments"],
        _referencing_keys(rows["appointments"], PRIMARY_KEYS["appointments"], "patient_id", deleted["patients"]),
        _referencing_keys(rows["appointments"], PRIMARY_KEYS["appointments"], "doctor_id", deleted["doctors"]),
    )
    deleted["treatments"] = _combine_keys(
        own["treatments"],
        _referencing_keys(rows["treatments"], PRIMARY_KEYS["treatments"], "appointment_id", deleted["appointments"]),
    )
    # Billing is NOT part of the cascade: a deleted patient, doctor,
    # appointment or treatment never removes a bill. Only a bill marked deleted
    # at the source itself leaves Gold and Neon.
    deleted["billing"] = own["billing"]

    empty = None
    result = {}
    for table in SOURCE_TABLES:
        frame = deleted.get(table)
        if frame is None:
            if empty is None:
                empty = spark.createDataFrame([], "_key string")
            frame = empty
        result[table] = frame
    return result
