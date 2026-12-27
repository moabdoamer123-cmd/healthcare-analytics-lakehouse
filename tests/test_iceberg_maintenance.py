"""Unit tests for the Iceberg maintenance failure behaviour.

A failed rewrite_data_files or expire_snapshots call must raise, so the
iceberg_maintenance Airflow task fails instead of printing a warning and
reporting success. No Spark or catalog is needed: a fake Spark object fails
the SQL call on purpose.
"""

import importlib.util
import sys
from datetime import datetime, timezone
from pathlib import Path

import pytest

SCRIPTS_DIR = Path(__file__).resolve().parents[1] / "scripts"


class FailingSpark:
    def __init__(self):
        self.calls = []

    def sql(self, statement):
        self.calls.append(statement)
        raise RuntimeError("Iceberg procedure failed: simulated")


def _maintenance(lakehouse_io):
    name = "iceberg_maintenance"
    if name in sys.modules:
        return sys.modules[name]
    if str(SCRIPTS_DIR) not in sys.path:
        sys.path.insert(0, str(SCRIPTS_DIR))
    spec = importlib.util.spec_from_file_location(name, SCRIPTS_DIR / "07_iceberg_maintenance.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


def test_rewrite_files_failure_propagates(lakehouse_io):
    module = _maintenance(lakehouse_io)
    spark = FailingSpark()

    with pytest.raises(RuntimeError, match="simulated"):
        module.rewrite_files(spark, "lakehouse.gold.fact_billing", 134217728)

    assert len(spark.calls) == 1
    assert "rewrite_data_files" in spark.calls[0]


def test_expire_snapshots_failure_propagates(lakehouse_io):
    module = _maintenance(lakehouse_io)
    spark = FailingSpark()

    with pytest.raises(RuntimeError, match="simulated"):
        module.expire_snapshots(
            spark, "lakehouse.gold.fact_billing", datetime.now(timezone.utc), 5
        )

    assert len(spark.calls) == 1
    assert "expire_snapshots" in spark.calls[0]
