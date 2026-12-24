"""Step 6: Gold MERGE deletes only keys inside this run's scope.

The MERGE is executed for real against a local Spark 3.5 session with Iceberg's
in-memory catalog, in a separate process so the shared unit-test Spark session
is untouched and the Iceberg runtime jar only loads there.
"""

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

RUNNER = Path(__file__).with_name("_scoped_merge_spark.py")


@pytest.fixture(scope="module")
def merge_results():
    env = os.environ.copy()
    env["ICEBERG_CATALOG"] = "lakehouse"
    proc = subprocess.run(
        [sys.executable, str(RUNNER)],
        capture_output=True,
        text=True,
        env=env,
        timeout=900,
    )
    assert proc.returncode == 0, proc.stderr[-4000:]
    marker = [line for line in proc.stdout.splitlines() if line.startswith("RESULT_JSON:")]
    assert marker, f"runner produced no result:\n{proc.stdout[-2000:]}\n{proc.stderr[-2000:]}"
    return json.loads(marker[-1].split("RESULT_JSON:", 1)[1])


def test_delete_clause_is_scoped_to_the_changed_keys(merge_results):
    # P1 updated, P2 deleted (in scope, absent from source), P3 inserted,
    # P4 untouched (outside the scope).
    assert merge_results["scoped"] == [
        ["P1", "New 1"],
        ["P3", "New 3"],
        ["P4", "Old 4"],
    ]


def test_no_delete_clause_without_a_scope(merge_results):
    assert merge_results["unscoped"] == [
        ["P1", "New 1"],
        ["P2", "Old 2"],
    ]
