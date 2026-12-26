"""Unit tests for the patient erasure SQL escaping (step 4d) and Neon publish."""

import importlib.util
import inspect
import sys
from pathlib import Path

import pytest

SCRIPTS_DIR = Path(__file__).resolve().parents[1] / "scripts"


@pytest.fixture(scope="module")
def erase_module():
    if str(SCRIPTS_DIR) not in sys.path:
        sys.path.insert(0, str(SCRIPTS_DIR))
    spec = importlib.util.spec_from_file_location(
        "erase_patient", SCRIPTS_DIR / "09_erase_patient.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class FakeRows:
    def __init__(self, rows):
        self._rows = rows

    def collect(self):
        return self._rows


class FakeSpark:
    def __init__(self, tables=None, affected=None):
        self.statements = []
        self.tables = tables or {}
        self.affected = affected or {}

    def sql(self, statement):
        self.statements.append(statement)
        for table, keys in self.affected.items():
            if table in statement and statement.startswith("SELECT"):
                return FakeRows([(key,) for key in keys])
        return FakeRows([])

    def table(self, name):
        if name in self.tables:
            return self.tables[name]
        raise AssertionError(f"unexpected table read: {name}")


class FakeGold:
    GOLD_TABLE_SPECS = {
        "fact_appointments": {"pk": "appointment_id"},
        "fact_treatments": {"pk": "treatment_id"},
        "fact_billing": {"pk": "bill_id"},
        "fact_billing_treatments": {"pk": "bill_id"},
        "fact_treatment_financials": {"pk": "treatment_id"},
    }

    def __init__(self):
        self.published = []

    def publish_to_neon_atomic(self, df, table_name, pk_col=None, stale_keys=None, full_df=None):
        self.published.append(
            {
                "table_name": table_name,
                "pk_col": pk_col,
                "stale_keys": list(stale_keys or []),
                "rows": df.collect(),
            }
        )
        return {
            "mode": "incremental_merge",
            "staged_rows": df.count(),
            "deleted_rows": len(stale_keys or []),
            "merged_rows": df.count(),
            "served_before": 0,
            "served_after": 0,
        }


def test_patient_id_is_escaped_in_every_statement(erase_module, spark, monkeypatch):
    monkeypatch.setattr(erase_module.lh, "table_exists", lambda spark, ns, table: True)
    monkeypatch.setattr(
        erase_module.lh, "qualified", lambda ns, table: f"lakehouse.{ns}.{table}"
    )
    fake_gold = FakeGold()
    monkeypatch.setattr(erase_module, "_load_gold_module", lambda: fake_gold)
    dim_view = spark.createDataFrame([], "patient_id string")
    fake_spark = FakeSpark(
        tables={"lakehouse.gold.dim_patients": dim_view},
    )
    patient_id = "P' OR '1'='1"

    erase_module.erase(fake_spark, patient_id)

    assert fake_spark.statements
    safe_id = "P'' OR ''1''=''1"
    for statement in fake_spark.statements:
        assert safe_id in statement, statement
        assert patient_id not in statement, statement


def test_erase_publishes_rewritten_facts_and_deletes_dimension_from_neon(
    erase_module, spark, monkeypatch
):
    def exists(spark_session, ns, table):
        return table in (
            "fact_appointments",
            "dim_patients",
        )

    monkeypatch.setattr(erase_module.lh, "table_exists", exists)
    monkeypatch.setattr(
        erase_module.lh, "qualified", lambda ns, table: f"lakehouse.{ns}.{table}"
    )
    fake_gold = FakeGold()
    monkeypatch.setattr(erase_module, "_load_gold_module", lambda: fake_gold)

    fact_view = spark.createDataFrame(
        [("A1", "-1"), ("A2", "P1")],
        "appointment_id string, patient_id string",
    )
    dim_view = spark.createDataFrame(
        [("P2",)],
        "patient_id string",
    )
    fake_spark = FakeSpark(
        tables={
            "lakehouse.gold.fact_appointments": fact_view,
            "lakehouse.gold.dim_patients": dim_view,
        },
        affected={"lakehouse.gold.fact_appointments": ["A1"]},
    )

    erase_module.erase(fake_spark, "P1")

    assert len(fake_gold.published) == 2
    fact_publish, dim_publish = fake_gold.published

    assert fact_publish["table_name"] == "fact_appointments"
    assert fact_publish["pk_col"] == "appointment_id"
    assert fact_publish["stale_keys"] == []
    assert [r["appointment_id"] for r in fact_publish["rows"]] == ["A1"]
    assert fact_publish["rows"][0]["patient_id"] == "-1"

    assert dim_publish["table_name"] == "dim_patients"
    assert dim_publish["pk_col"] == "patient_id"
    assert dim_publish["stale_keys"] == ["P1"]
    assert dim_publish["rows"] == []


def test_erase_has_no_unused_run_id_parameter(erase_module):
    assert list(inspect.signature(erase_module.erase).parameters) == [
        "spark",
        "patient_id",
    ]
