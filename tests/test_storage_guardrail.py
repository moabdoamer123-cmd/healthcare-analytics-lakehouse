"""Unit tests for the Neon storage guardrail (``scripts/check_storage_budget.py``)
and its use inside ``scripts/04_reconciliation_checks.py``.

Thresholds under test: WARN at 70 % and FAIL at 90 % of the Neon Free plan
1 GiB project cap. No database or Spark session is needed.
"""

import importlib.util
import sys
from pathlib import Path

import pytest

SCRIPTS_DIR = Path(__file__).resolve().parents[1] / "scripts"
MIB = 1024 ** 2
GIB = 1024 ** 3


def _guardrail():
    if str(SCRIPTS_DIR) not in sys.path:
        sys.path.insert(0, str(SCRIPTS_DIR))
    name = "check_storage_budget"
    if name in sys.modules:
        return sys.modules[name]
    spec = importlib.util.spec_from_file_location(name, SCRIPTS_DIR / "check_storage_budget.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


class TestEvaluate:
    def test_free_plan_limit_is_one_gib(self):
        assert _guardrail().FREE_PLAN_LIMIT_BYTES == GIB

    def test_measured_current_size_is_ok(self):
        # Measured on 2026-12-27: pg_database_size = 18,341,888 bytes (17.49 MiB).
        level, detail = _guardrail().evaluate(18_341_888)

        assert level == "OK"
        assert "1.71%" in detail
        assert "headroom=1006.5 MiB" in detail

    def test_warn_at_70_percent(self):
        module = _guardrail()

        # 70 % of 1024 MiB is 716.8 MiB.
        assert module.evaluate(700 * MIB)[0] == "OK"
        assert module.evaluate(720 * MIB)[0] == "WARN"
        assert module.evaluate(899 * MIB)[0] == "WARN"

    def test_fail_at_90_percent(self):
        module = _guardrail()

        # 90 % of 1024 MiB is 921.6 MiB.
        assert module.evaluate(922 * MIB)[0] == "FAIL"
        assert module.evaluate(GIB)[0] == "FAIL"

    def test_thresholds_can_be_overridden(self):
        module = _guardrail()

        level, _ = module.evaluate(50, limit_bytes=100, warn_fraction=0.4, fail_fraction=0.5)

        assert level == "FAIL"


class TestCli:
    def test_ok_size_returns_zero(self, monkeypatch, capsys):
        module = _guardrail()
        monkeypatch.setattr(module, "neon_database_size_bytes", lambda: 18_341_888)

        assert module.main([]) == 0
        output = capsys.readouterr().out
        assert "OK" in output and "1.71%" in output

    def test_fail_size_returns_one(self, monkeypatch, capsys):
        module = _guardrail()
        monkeypatch.setattr(module, "neon_database_size_bytes", lambda: 950 * MIB)

        assert module.main([]) == 1
        output = capsys.readouterr().out
        assert "FAIL" in output
        assert "Free plan cap is close or reached" in output

    def test_unmeasurable_size_returns_two(self, monkeypatch, capsys):
        module = _guardrail()

        def boom():
            raise RuntimeError("missing NEON_HOST")

        monkeypatch.setattr(module, "neon_database_size_bytes", boom)

        assert module.main([]) == 2
        assert "could not measure Neon storage" in capsys.readouterr().out


class TestReconciliationGuardrail:
    @pytest.fixture(autouse=True)
    def _clean_checks(self, reconciliation):
        reconciliation.CHECKS_FAILED.clear()
        yield
        reconciliation.CHECKS_FAILED.clear()

    def test_warn_level_passes_the_run(self, reconciliation):
        level = reconciliation.storage_budget_check(size_bytes=750 * MIB)

        assert level == "WARN"
        assert reconciliation.CHECKS_FAILED == []

    def test_fail_level_fails_the_run(self, reconciliation):
        level = reconciliation.storage_budget_check(size_bytes=950 * MIB)

        assert level == "FAIL"
        assert reconciliation.CHECKS_FAILED == ["Storage guardrail [Neon database size]"]
