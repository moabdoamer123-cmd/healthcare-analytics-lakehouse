"""Pure unit tests for the DAG failure webhook alert.

The callback reads ALERT_WEBHOOK_URL and posts one JSON message when it is set.
No network is used: requests.post is replaced by a fake.
"""

import importlib.util
import sys
import types
from pathlib import Path

import pytest
import requests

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


class FakeResponse:
    def __init__(self, status_code=200):
        self.status_code = status_code


class FakeTaskInstance:
    task_id = "reconciliation_checks"
    run_id = "manual__2026-12-27T00:00:00+00:00"
    log_url = "http://localhost:8082/log?dag_id=hmd_medallion_etl_pipeline"


def test_no_webhook_url_sends_nothing(dag, monkeypatch):
    monkeypatch.delenv("ALERT_WEBHOOK_URL", raising=False)
    calls = []
    monkeypatch.setattr(dag.requests, "post", lambda *a, **k: calls.append((a, k)))

    assert dag.notify_failure({}) is False
    assert calls == []


def test_webhook_posts_context_when_set(dag, monkeypatch):
    monkeypatch.setenv("ALERT_WEBHOOK_URL", "https://hooks.example.test/alert")
    calls = []

    def fake_post(url, **kwargs):
        calls.append((url, kwargs))
        return FakeResponse(200)

    monkeypatch.setattr(dag.requests, "post", fake_post)

    result = dag.notify_failure(
        {
            "task_instance": FakeTaskInstance(),
            "dag": types.SimpleNamespace(dag_id="hmd_medallion_etl_pipeline"),
            "exception": RuntimeError("Gold schema validation failed"),
        }
    )

    assert result is True
    assert len(calls) == 1
    url, kwargs = calls[0]
    assert url == "https://hooks.example.test/alert"
    payload = kwargs["json"]
    assert "hmd_medallion_etl_pipeline.reconciliation_checks" in payload["text"]
    assert "reconciliation_checks" == payload["task_id"]
    assert payload["dag_id"] == "hmd_medallion_etl_pipeline"
    assert "RuntimeError: Gold schema validation failed" == payload["error"]
    assert payload["log_url"] == FakeTaskInstance.log_url
    assert FakeTaskInstance.log_url in payload["text"]


def test_webhook_rejection_is_not_raised(dag, monkeypatch):
    monkeypatch.setenv("ALERT_WEBHOOK_URL", "https://hooks.example.test/alert")
    monkeypatch.setattr(dag.requests, "post", lambda *a, **k: FakeResponse(500))

    assert dag.notify_failure({}) is False


def test_webhook_connection_error_is_not_raised(dag, monkeypatch):
    monkeypatch.setenv("ALERT_WEBHOOK_URL", "https://hooks.example.test/alert")

    def fake_post(url, **kwargs):
        raise requests.ConnectionError("no route")

    monkeypatch.setattr(dag.requests, "post", fake_post)

    assert dag.notify_failure({}) is False


def test_callback_is_registered_in_default_args(dag):
    assert dag.default_args["on_failure_callback"] is dag.notify_failure
