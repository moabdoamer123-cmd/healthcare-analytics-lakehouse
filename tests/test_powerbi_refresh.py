"""Unit tests for the Power BI refresh poll logic in the DAG module.

The DAG file is imported with lightweight Airflow stubs when Airflow is not
installed in the local test environment. A fake HTTP client replaces requests,
so no network or credentials are needed.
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


class FakeResponse:
    def __init__(self, status_code=200, payload=None, headers=None, text=""):
        self.status_code = status_code
        self._payload = payload
        self.headers = headers or {}
        self.text = text

    def json(self):
        if self._payload is None:
            raise ValueError("no json body")
        return self._payload


class FakeClient:
    def __init__(self, post_response, get_responses):
        self.post_response = post_response
        self.get_responses = list(get_responses)
        self.post_calls = 0
        self.get_calls = 0

    def post(self, url, **kwargs):
        self.post_calls += 1
        return self.post_response

    def get(self, url, **kwargs):
        self.get_calls += 1
        if not self.get_responses:
            raise AssertionError("unexpected extra GET call")
        return self.get_responses.pop(0)


def _entry(request_id, status, extended=None, start="2026-12-24T02:39:00Z", end=None):
    entry = {
        "requestId": request_id,
        "status": status,
        "extendedStatus": extended,
        "startTime": start,
    }
    if end is not None:
        entry["endTime"] = end
    return entry


def _history(*entries):
    return FakeResponse(200, {"value": list(entries)})


def test_unknown_three_times_then_completed_succeeds(dag):
    request_id = "a75e8210-8f5f-4fd7-b310-dd1dc0a63d01"
    client = FakeClient(
        FakeResponse(
            202,
            headers={"Location": f"https://api.powerbi.com/v1.0/myorg/datasets/x/refreshes/{request_id}"},
        ),
        [
            _history(_entry(request_id, "Unknown", "InProgress")),
            _history(_entry(request_id, "Unknown", "InProgress")),
            _history(_entry(request_id, "Unknown", "InProgress")),
            _history(
                _entry(
                    request_id,
                    "Completed",
                    "Completed",
                    end="2026-12-24T02:47:27Z",
                )
            ),
        ],
    )
    logs = []

    result = dag._request_and_wait_power_bi_refresh(
        client,
        "https://api.powerbi.com/v1.0/myorg/datasets/x/refreshes",
        {"Authorization": "Bearer test"},
        sleep=lambda _: None,
        log=logs.append,
    )

    assert result is True
    assert client.post_calls == 1
    assert client.get_calls == 4
    assert all("status=Unknown" in line for line in logs[1:4])
    assert any("COMPLETED" in line for line in logs)


def test_already_executing_400_polls_running_refresh_without_raising(dag):
    request_id = "existing-refresh-123"
    client = FakeClient(
        FakeResponse(
            400,
            payload={
                "error": {
                    "code": "InvalidRequest",
                    "message": "Invalid dataset refresh request. Another refresh request is already executing",
                }
            },
        ),
        [
            # GET used to find the running refresh after the 400.
            _history(_entry(request_id, "Unknown", "InProgress")),
            # Polls of the adopted refresh.
            _history(_entry(request_id, "Unknown", "InProgress")),
            _history(
                _entry(
                    request_id,
                    "Completed",
                    "Completed",
                    end="2026-12-24T02:47:27Z",
                )
            ),
        ],
    )
    logs = []

    result = dag._request_and_wait_power_bi_refresh(
        client,
        "https://api.powerbi.com/v1.0/myorg/datasets/x/refreshes",
        {"Authorization": "Bearer test"},
        sleep=lambda _: None,
        log=logs.append,
    )

    assert result is True
    assert client.post_calls == 1
    assert any("already executing" in line for line in logs)
    assert any(request_id in line for line in logs)
