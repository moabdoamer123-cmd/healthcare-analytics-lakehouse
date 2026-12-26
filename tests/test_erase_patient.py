"""Unit tests for the patient erasure SQL escaping (step 4d)."""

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


class FakeSpark:
    def __init__(self):
        self.statements = []

    def sql(self, statement):
        self.statements.append(statement)


def test_patient_id_is_escaped_in_every_statement(erase_module, monkeypatch):
    monkeypatch.setattr(erase_module.lh, "table_exists", lambda spark, ns, table: True)
    monkeypatch.setattr(
        erase_module.lh, "qualified", lambda ns, table: f"lakehouse.{ns}.{table}"
    )
    spark = FakeSpark()
    patient_id = "P' OR '1'='1"

    erase_module.erase(spark, patient_id)

    assert spark.statements
    safe_id = "P'' OR ''1''=''1"
    for statement in spark.statements:
        assert safe_id in statement, statement
        assert patient_id not in statement, statement


def test_erase_has_no_unused_run_id_parameter(erase_module):
    assert list(inspect.signature(erase_module.erase).parameters) == [
        "spark",
        "patient_id",
    ]
