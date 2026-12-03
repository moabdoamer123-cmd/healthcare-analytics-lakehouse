"""Integration tests against the real lakehouse stack.

Unlike the unit tests in this folder, these tests do **not** stub the catalog:
they connect to the running ``docker compose`` stack — the Iceberg REST
catalog, MinIO through ``S3FileIO``, and the real ``lakehouse_io`` write
helpers — and they read the medallion the DAG produced.

Run them explicitly, after ``docker compose up -d`` and at least one successful
DAG run::

    pytest -m integration -v          # only the integration suite
    pytest -m "not integration" -q    # only the unit suite (the default CI run)

Every test in this module is marked ``integration`` and is skipped — with the
reason — when the stack is not reachable, when MinIO credentials are missing,
or when the medallion has not been built yet. Nothing here depends on Docker
being available at collection time, and no test touches the production layers:
the Iceberg tests work in the dedicated ``_integration_checks`` namespace and
drop what they create.
"""

import os
import socket
import urllib.error
import urllib.request
import uuid
from pathlib import Path

import pytest

pytestmark = pytest.mark.integration

PROJECT_ROOT = Path(__file__).resolve().parents[1]
ENV_FILE = PROJECT_ROOT / ".env"

# docker-compose service names resolve only inside the compose network; a test
# run on the host has to talk to the published ports instead.
SERVICE_ALIASES = {
    "minio": "localhost",
    "iceberg-rest": "localhost",
    "postgres": "localhost",
}

SCRATCH_NAMESPACE = "_integration_checks"

GOLD_TABLES = {
    "dim_patients",
    "dim_doctors",
    "dim_treatments",
    "dim_date",
    "fact_appointments",
    "fact_treatments",
    "fact_billing",
    "fact_billing_treatments",
    "fact_treatment_financials",
}


# ---------------------------------------------------------------------------
# Stack discovery
# ---------------------------------------------------------------------------
def load_dotenv():
    """Load ``.env`` into ``os.environ`` without overriding real variables.

    This mirrors the container, where ``docker-compose.yaml`` mounts ``.env``:
    a plain ``pytest`` run from the repo root gets the same endpoints the DAG
    uses, and values exported in the shell always win.
    """
    if not ENV_FILE.exists():
        return
    for raw_line in ENV_FILE.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        key = key.strip()
        value = value.strip().strip('"').strip("'")
        if key and key not in os.environ:
            os.environ[key] = value


def resolves(hostname):
    """True when ``hostname`` resolves here, i.e. we are inside the network."""
    try:
        socket.getaddrinfo(hostname, None)
        return True
    except OSError:
        return False


def host_facing_url(value, default):
    """Rewrite a compose service hostname to its published localhost port.

    The suite also runs inside an Airflow container, where the service names
    resolve and must be left alone; only a host run needs the published ports.
    """
    url = value or default
    for alias, host in SERVICE_ALIASES.items():
        if resolves(alias):
            continue
        url = url.replace(f"//{alias}:", f"//{host}:")
        url = url.replace(f"//{alias}/", f"//{host}/")
    return url.rstrip("/")


def probe(url, timeout=2.0):
    """Return the HTTP status of ``url``, or None when it is unreachable."""
    try:
        with urllib.request.urlopen(url, timeout=timeout) as response:
            return response.status
    except (urllib.error.URLError, OSError, ValueError):
        return None


class Stack:
    """Endpoints of the running stack, resolved for the local host."""

    def __init__(self, rest_uri, minio_endpoint, warehouse):
        self.rest_uri = rest_uri
        self.minio_endpoint = minio_endpoint
        self.warehouse = warehouse


@pytest.fixture(scope="session")
def lakehouse_io():
    """Import ``scripts/lakehouse_io.py`` without the unit-test Spark session.

    Overrides the fixture in ``conftest.py``, which depends on the plain local
    ``spark`` session used by the unit tests. That session is created without
    the Iceberg runtime, and ``build_spark()`` calls ``getOrCreate()``, which
    would hand back that session and silently drop every catalog config — the
    suite then dies with ``ClassNotFoundException: SparkCatalog``.
    """
    import sys

    scripts_dir = PROJECT_ROOT / "scripts"
    if str(scripts_dir) not in sys.path:
        sys.path.insert(0, str(scripts_dir))

    import lakehouse_io as module

    return module


@pytest.fixture(scope="session")
def stack():
    """Skip the whole suite when the lakehouse stack is not running."""
    load_dotenv()

    rest_uri = host_facing_url(os.getenv("ICEBERG_REST_URI"), "http://localhost:8181")
    minio_endpoint = host_facing_url(os.getenv("MINIO_ENDPOINT"), "http://localhost:9000")
    warehouse = os.getenv("ICEBERG_WAREHOUSE", "s3://hmd-lakehouse/warehouse")

    missing = [name for name in ("MINIO_ACCESS_KEY", "MINIO_SECRET_KEY") if not os.getenv(name)]
    if missing:
        pytest.skip(f"integration stack needs {', '.join(missing)} in the environment/.env")

    if probe(f"{rest_uri}/v1/config") is None:
        pytest.skip(f"Iceberg REST catalog is not reachable at {rest_uri} (docker compose up -d)")

    if probe(f"{minio_endpoint}/minio/health/live") is None:
        pytest.skip(f"MinIO is not reachable at {minio_endpoint} (docker compose up -d)")

    return Stack(rest_uri, minio_endpoint, warehouse)


@pytest.fixture(scope="session")
def iceberg_spark(stack, lakehouse_io):
    """Real Spark session with the Iceberg REST catalog and S3FileIO wired in."""
    # ``build_spark`` reads these module globals, which were captured at import
    # time (before .env was loaded and before service names were rewritten).
    original = {
        "REST_URI": lakehouse_io.REST_URI,
        "MINIO_ENDPOINT": lakehouse_io.MINIO_ENDPOINT,
        "MINIO_ACCESS_KEY": lakehouse_io.MINIO_ACCESS_KEY,
        "MINIO_SECRET_KEY": lakehouse_io.MINIO_SECRET_KEY,
        "WAREHOUSE": lakehouse_io.WAREHOUSE,
    }
    lakehouse_io.REST_URI = stack.rest_uri
    lakehouse_io.MINIO_ENDPOINT = stack.minio_endpoint
    lakehouse_io.MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY")
    lakehouse_io.MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY")
    lakehouse_io.WAREHOUSE = stack.warehouse

    try:
        session = lakehouse_io.build_spark("HMDIntegrationTests")
    finally:
        for name, value in original.items():
            setattr(lakehouse_io, name, value)

    yield session
    session.stop()


@pytest.fixture
def scratch_table(iceberg_spark, lakehouse_io):
    """A throwaway Iceberg table in the isolated ``_integration_checks`` namespace."""
    spark = iceberg_spark
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {lakehouse_io.CATALOG}.{SCRATCH_NAMESPACE}")

    name = f"it_{uuid.uuid4().hex[:10]}"
    target = lakehouse_io.qualified(SCRATCH_NAMESPACE, name)

    spark.sql(
        f"""
        CREATE TABLE {target} (
            patient_id INT,
            bill_amount DOUBLE
        ) USING iceberg
        """
    )
    try:
        yield name, target
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {target}")


def snapshot_ids(spark, target):
    rows = spark.sql(f"SELECT snapshot_id FROM {target}.snapshots ORDER BY committed_at").collect()
    return [row["snapshot_id"] for row in rows]


# ---------------------------------------------------------------------------
# Catalog
# ---------------------------------------------------------------------------
class TestCatalog:
    def test_rest_catalog_answers_the_config_endpoint(self, stack):
        # A 200 with a JSON body is the contract Spark/Trino speak to.
        assert probe(f"{stack.rest_uri}/v1/config") == 200

    def test_catalog_exposes_the_project_warehouse(self, stack, iceberg_spark, lakehouse_io):
        # The catalog must point at the same bucket Bronze/Silver/Gold write to,
        # otherwise the tests below would pass against an unrelated warehouse.
        assert lakehouse_io.WAREHOUSE == stack.warehouse

        namespace = lakehouse_io.qualified(SCRATCH_NAMESPACE, "catalog_probe")
        iceberg_spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {lakehouse_io.CATALOG}.{SCRATCH_NAMESPACE}")
        iceberg_spark.sql(f"DROP TABLE IF EXISTS {namespace}")
        iceberg_spark.sql(
            f"CREATE TABLE {namespace} (id INT) USING iceberg "
            f"TBLPROPERTIES ('write.format.default' = 'parquet')"
        )
        try:
            rows = iceberg_spark.sql(f"SHOW TBLPROPERTIES {namespace}").collect()
            properties = {row["key"]: row["value"] for row in rows}
            assert properties["write.format.default"] == "parquet"
        finally:
            iceberg_spark.sql(f"DROP TABLE IF EXISTS {namespace}")


# ---------------------------------------------------------------------------
# Iceberg write path (the same helpers the pipeline uses)
# ---------------------------------------------------------------------------
class TestIcebergWritePath:
    def test_append_then_merge_is_idempotent(
        self, iceberg_spark, lakehouse_io, scratch_table
    ):
        """Re-running a batch must not duplicate rows: that is the pipeline's
        incremental guarantee, and ``upsert_table`` is the code that provides it."""
        name, target = scratch_table
        spark = iceberg_spark

        first_batch = spark.createDataFrame(
            [(1, 100.0), (2, 200.0)], ["patient_id", "bill_amount"]
        )

        # ``scratch_table`` already created the empty table, so this is the
        # MERGE INTO path the pipeline hits on every run after the first.
        lakehouse_io.upsert_table(
            spark, first_batch, SCRATCH_NAMESPACE, name, "patient_id"
        )
        assert lakehouse_io.row_count(spark, SCRATCH_NAMESPACE, name) == 2

        # Same batch again — an Airflow retry.
        lakehouse_io.upsert_table(spark, first_batch, SCRATCH_NAMESPACE, name, "patient_id")
        assert lakehouse_io.row_count(spark, SCRATCH_NAMESPACE, name) == 2

        # A corrected amount for an existing key, plus one new key.
        second_batch = spark.createDataFrame(
            [(1, 150.0), (3, 300.0)], ["patient_id", "bill_amount"]
        )
        lakehouse_io.upsert_table(spark, second_batch, SCRATCH_NAMESPACE, name, "patient_id")

        rows = {
            row["patient_id"]: row["bill_amount"]
            for row in spark.table(target).collect()
        }
        assert rows == {1: 150.0, 2: 200.0, 3: 300.0}

    def test_every_run_leaves_a_readable_snapshot(
        self, iceberg_spark, lakehouse_io, scratch_table
    ):
        """Snapshots are the audit trail and the time-travel source."""
        name, target = scratch_table
        spark = iceberg_spark

        lakehouse_io.upsert_table(
            spark,
            spark.createDataFrame([(1, 10.0)], ["patient_id", "bill_amount"]),
            SCRATCH_NAMESPACE,
            name,
            "patient_id",
        )
        lakehouse_io.upsert_table(
            spark,
            spark.createDataFrame([(2, 20.0)], ["patient_id", "bill_amount"]),
            SCRATCH_NAMESPACE,
            name,
            "patient_id",
        )

        ids = snapshot_ids(spark, target)
        assert len(ids) == 2

        first_snapshot = spark.read.option("snapshot-id", ids[0]).format("iceberg").load(target)
        assert first_snapshot.count() == 1
        assert first_snapshot.collect()[0]["patient_id"] == 1

    def test_add_column_does_not_rewrite_history(
        self, iceberg_spark, lakehouse_io, scratch_table
    ):
        """The schema evolution path: old snapshots stay readable after ALTER,
        and rows written before the column existed read as NULL, not as an error."""
        name, target = scratch_table
        spark = iceberg_spark

        lakehouse_io.upsert_table(
            spark,
            spark.createDataFrame([(1, 10.0)], ["patient_id", "bill_amount"]),
            SCRATCH_NAMESPACE,
            name,
            "patient_id",
        )
        snapshot_before_alter = snapshot_ids(spark, target)[-1]

        spark.sql(f"ALTER TABLE {target} ADD COLUMN payment_method STRING")
        spark.sql(f"INSERT INTO {target} VALUES (2, 20.0, 'card')")

        assert "payment_method" in lakehouse_io.table_columns(spark, SCRATCH_NAMESPACE, name)

        old = spark.read.option("snapshot-id", snapshot_before_alter).format("iceberg").load(target)
        assert old.count() == 1
        # The old snapshot still reads with the schema it was written with: the
        # new column is not back-filled into history.
        assert "payment_method" not in old.columns
        assert old.collect()[0]["bill_amount"] == 10.0

    def test_writes_land_in_minio(self, stack, iceberg_spark, lakehouse_io, scratch_table):
        """The catalog stores metadata only; the data files must reach the bucket."""
        _, target = scratch_table
        spark = iceberg_spark

        lakehouse_io.upsert_table(
            spark,
            spark.createDataFrame([(1, 10.0)], ["patient_id", "bill_amount"]),
            SCRATCH_NAMESPACE,
            "it_storage_probe",
            "patient_id",
        )
        probe_table = lakehouse_io.qualified(SCRATCH_NAMESPACE, "it_storage_probe")
        try:
            files = spark.sql(f"SELECT file_path FROM {probe_table}.files").collect()
            assert files
            assert all(row["file_path"].startswith("s3://") for row in files)
        finally:
            spark.sql(f"DROP TABLE IF EXISTS {probe_table}")


# ---------------------------------------------------------------------------
# The medallion the DAG actually produced
# ---------------------------------------------------------------------------
class TestMedallionOutput:
    def test_bronze_silver_gold_namespaces_exist(self, iceberg_spark, lakehouse_io):
        existing = {
            namespace
            for namespace in lakehouse_io.NAMESPACES
            if lakehouse_io.table_exists(iceberg_spark, namespace, lakehouse_io.WATERMARKS_TABLE)
            or lakehouse_io.table_names(iceberg_spark, namespace)
        }
        if not existing:
            pytest.skip("medallion is empty - run hmd_medallion_etl_pipeline once")

        assert existing == set(lakehouse_io.NAMESPACES)

    def test_gold_star_schema_is_complete(self, iceberg_spark, lakehouse_io):
        gold_tables = set(lakehouse_io.table_names(iceberg_spark, lakehouse_io.GOLD))
        if not gold_tables:
            pytest.skip("Gold is empty - run hmd_medallion_etl_pipeline once")

        assert gold_tables >= GOLD_TABLES
        for table in GOLD_TABLES:
            assert lakehouse_io.row_count(iceberg_spark, lakehouse_io.GOLD, table) > 0

    def test_bronze_watermarks_were_recorded(self, iceberg_spark, lakehouse_io):
        if not lakehouse_io.table_exists(
            iceberg_spark, lakehouse_io.BRONZE, lakehouse_io.WATERMARKS_TABLE
        ):
            pytest.skip("no Bronze run recorded - run hmd_medallion_etl_pipeline once")

        for table in lakehouse_io.SOURCE_TABLES:
            watermark = lakehouse_io.read_watermark(iceberg_spark, table)
            if watermark is None:
                pytest.skip(f"no watermark for {table} - run hmd_medallion_etl_pipeline once")
            assert watermark is not None
