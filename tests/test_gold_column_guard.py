"""Pure unit tests for the Gold schema column guard in the DAG module.

The guard compares the columns declared in the Power BI semantic model with
the columns Gold produces. These tests use a small TMDL string and a stub
column mapping, so they need no database, no network and no model files.
"""

import importlib.util
import sys
import types
from pathlib import Path

import pytest

DAG_PATH = Path(__file__).resolve().parents[1] / "dags" / "hmd_medallion_etl_pipeline.py"


def _install_airflow_stubs():
    if "airflow" in sys.modules:
        return

    class DummyDAG:
        def __init__(self, **kwargs):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

    class DummyOperator:
        def __init__(self, **kwargs):
            pass

        def __rshift__(self, other):
            return other

        def __rrshift__(self, other):
            return self

    airflow = types.ModuleType("airflow")
    airflow.DAG = DummyDAG
    operators = types.ModuleType("airflow.operators")
    bash = types.ModuleType("airflow.operators.bash")
    bash.BashOperator = DummyOperator
    python = types.ModuleType("airflow.operators.python")
    python.PythonOperator = DummyOperator
    airflow.operators = operators
    operators.bash = bash
    operators.python = python
    sys.modules.update(
        {
            "airflow": airflow,
            "airflow.operators": operators,
            "airflow.operators.bash": bash,
            "airflow.operators.python": python,
        }
    )


@pytest.fixture(scope="module")
def dag():
    _install_airflow_stubs()
    if "hmd_pipeline_dag" in sys.modules:
        return sys.modules["hmd_pipeline_dag"]
    spec = importlib.util.spec_from_file_location("hmd_pipeline_dag", DAG_PATH)
    module = importlib.util.module_from_spec(spec)
    sys.modules["hmd_pipeline_dag"] = module
    spec.loader.exec_module(module)
    return module


def _tmdl(table, columns, extra_lines=()):
    """Build a small TMDL table definition with real data columns."""
    lines = [f"table {table}"]
    for col in columns:
        lines += [
            f"\tcolumn {col}",
            "\t\tdataType: string",
            f"\t\tsourceColumn: {col}",
            "",
        ]
    lines += list(extra_lines)
    lines += [
        f"\tpartition {table} = m",
        "\t\tsource =",
        "\t\t\t\tlet",
        '\t\t\t\t    Data = Value.NativeQuery(Source, "SELECT "'
        + ", ".join(columns)
        + f' FROM public.{table}", null)',
        "\t\t\t\tin",
        "\t\t\t\t    Data",
        "",
        "\tannotation PBI_ResultType = Table",
    ]
    return "\n".join(lines)


def test_missing_column_error_names_table_and_column(dag):
    tmdl = _tmdl(
        "fact_billing",
        ["bill_id", "billed_amount", "with_billed_amount"],
    )

    with pytest.raises(ValueError) as exc_info:
        dag._validate_gold_columns(
            tmdl_texts={"fact_billing": tmdl},
            column_mapping={"fact_billing": {"bill_id", "billed_amount"}},
        )

    message = str(exc_info.value)
    assert "fact_billing.with_billed_amount" in message
    assert "Gold schema validation failed" in message


def test_matching_columns_raise_nothing(dag):
    tmdl = _tmdl("fact_billing", ["bill_id", "billed_amount"])

    dag._validate_gold_columns(
        tmdl_texts={"fact_billing": tmdl},
        column_mapping={"fact_billing": {"bill_id", "billed_amount"}},
    )


def test_measures_and_calculated_columns_are_ignored(dag):
    extra = [
        "\tcolumn 'Total Gross' = SUM(fact_billing[billed_amount])",
        "",
        "\tmeasure 'Total Billed' = SUM(fact_billing[billed_amount])",
        "",
    ]
    tmdl = _tmdl("fact_billing", ["bill_id", "billed_amount"], extra)

    assert dag._parse_tmdl_columns(tmdl) == {"bill_id", "billed_amount"}

    # Gold only has the two real data columns. If the calculated column or the
    # measure were treated as data columns, the guard would report them missing.
    dag._validate_gold_columns(
        tmdl_texts={"fact_billing": tmdl},
        column_mapping={"fact_billing": {"bill_id", "billed_amount"}},
    )


def test_dropped_free_text_column_is_reported(dag):
    # Step 4a: fact_appointments.reason_for_visit is dropped from Gold and the
    # semantic model. If a model still asks for it, the guard names it.
    tmdl = _tmdl("fact_appointments", ["appointment_id", "reason_for_visit"])

    with pytest.raises(ValueError) as exc_info:
        dag._validate_gold_columns(
            tmdl_texts={"fact_appointments": tmdl},
            column_mapping={"fact_appointments": {"appointment_id"}},
        )

    assert "fact_appointments.reason_for_visit" in str(exc_info.value)


def test_unreadable_model_files_fail_loudly(dag, tmp_path):
    with pytest.raises(RuntimeError) as exc_info:
        dag._validate_gold_columns(reports_dir=str(tmp_path))

    message = str(exc_info.value)
    assert "Cannot read semantic model TMDL directory" in message
    assert str(tmp_path) in message
