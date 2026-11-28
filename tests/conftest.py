"""PyTest fixtures for the Healthcare Analytics Lakehouse.

The unit tests never need MinIO, the Iceberg REST catalog or Docker: they
import the *real* pipeline modules and run their logic on local PySpark
DataFrames. Catalog-bound helpers of ``lakehouse_io``
(``qualified``/``table_exists``/``row_count``/``latest_bronze`` ...) are
redirected to Spark temp views by the ``catalog`` fixture, so the production
SQL/window logic under test is exactly the code that runs in Airflow.
"""

import importlib.util
import sys
import tempfile
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SCRIPTS_DIR = PROJECT_ROOT / "scripts"


def load_script(module_name, filename):
    """Import ``scripts/NN_name.py``.

    The pipeline files start with digits, so they cannot be imported with a
    plain ``import`` statement; ``importlib`` is used instead.
    """
    if str(SCRIPTS_DIR) not in sys.path:
        sys.path.insert(0, str(SCRIPTS_DIR))

    existing = sys.modules.get(module_name)
    if existing is not None and getattr(existing, "__file__", None):
        if Path(existing.__file__).resolve() == (SCRIPTS_DIR / filename).resolve():
            return existing

    spec = importlib.util.spec_from_file_location(module_name, SCRIPTS_DIR / filename)
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="session")
def spark():
    """Local Spark session: no Iceberg extension, no REST catalog, no S3."""
    warehouse = Path(tempfile.mkdtemp(prefix="hmd_spark_warehouse_"))
    session = (
        SparkSession.builder.appName("HMDUnitTests")
        .master("local[1]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.warehouse.dir", str(warehouse))
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture(scope="session")
def lakehouse_io(spark):
    return load_script("lakehouse_io", "lakehouse_io.py")


@pytest.fixture(scope="session")
def bronze(lakehouse_io):
    return load_script("bronze_ingestion", "01_bronze_ingestion.py")


@pytest.fixture(scope="session")
def silver(lakehouse_io):
    return load_script("silver_ingestion", "02_silver_ingestion.py")


@pytest.fixture(scope="session")
def gold(lakehouse_io):
    return load_script("gold_transformation", "03_gold_transformation.py")


@pytest.fixture(scope="session")
def reconciliation(lakehouse_io):
    return load_script("reconciliation_checks", "04_reconciliation_checks.py")


class CatalogStub:
    """Maps ``lakehouse_io`` catalog calls onto local Spark temp views."""

    def __init__(self, spark_session):
        self.spark = spark_session
        self._views = {}
        self._latest_bronze = {}

    # -- population ---------------------------------------------------------
    def register(self, namespace, name, df):
        view = f"stub_{namespace}_{name}".replace(" ", "_")
        df.createOrReplaceTempView(view)
        self._views[(namespace, name)] = view
        return self

    def register_latest_bronze(self, table, df):
        self._latest_bronze[table] = df
        return self

    # -- lakehouse_io replacements -----------------------------------------
    def qualified(self, namespace, name):
        return self._views.get((namespace, name), f"missing_{namespace}_{name}")

    def table_exists(self, spark_session, namespace, name):
        return (namespace, name) in self._views

    def table_names(self, spark_session, namespace):
        return sorted(name for (ns, name) in self._views if ns == namespace)

    def row_count(self, spark_session, namespace, name):
        return self.spark.table(self.qualified(namespace, name)).count()

    def latest_bronze(self, spark_session, table_name, pk_col):
        return self._latest_bronze[table_name]

    # -- installation -------------------------------------------------------
    def install(self, monkeypatch, module):
        """Point a pipeline module's ``lakehouse_io`` at this stub."""
        monkeypatch.setattr(module.lh, "qualified", self.qualified)
        monkeypatch.setattr(module.lh, "table_exists", self.table_exists)
        monkeypatch.setattr(module.lh, "table_names", self.table_names)
        monkeypatch.setattr(module.lh, "row_count", self.row_count)
        monkeypatch.setattr(module.lh, "latest_bronze", self.latest_bronze)
        return self


@pytest.fixture
def catalog(spark):
    return CatalogStub(spark)
