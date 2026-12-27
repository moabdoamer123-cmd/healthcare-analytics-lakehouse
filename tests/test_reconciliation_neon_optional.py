"""TASK 4B: reconciliation runs without Neon and builds the cascade once."""

import pytest

from tests.test_billing_survives_delete import TestDeletedPatientBillingReconciliation


@pytest.fixture(autouse=True)
def _clean_checks(reconciliation):
    reconciliation.CHECKS_FAILED.clear()
    yield
    reconciliation.CHECKS_FAILED.clear()


def _clear_neon_env(monkeypatch):
    for name in ("NEON_HOST", "NEON_DB", "NEON_USER", "NEON_PASSWORD", "NEON_PORT"):
        monkeypatch.delenv(name, raising=False)


class TestNeonIsOptional:
    def test_serving_check_skips_with_one_message_when_neon_is_not_configured(
        self, reconciliation, monkeypatch, capsys
    ):
        _clear_neon_env(monkeypatch)

        result = reconciliation.deleted_keys_in_serving_check({})

        assert result == {}
        output = capsys.readouterr().out
        assert "SKIP Deleted keys absent from Neon serving tables" in output
        assert "NEON_HOST" in output
        assert reconciliation.CHECKS_FAILED == []

    def test_storage_guardrail_skips_instead_of_raising_without_neon(
        self, reconciliation, monkeypatch, capsys
    ):
        _clear_neon_env(monkeypatch)

        assert reconciliation.storage_budget_check() is None
        assert "SKIP Storage guardrail" in capsys.readouterr().out
        assert reconciliation.CHECKS_FAILED == []

    def test_deleted_patient_cascade_still_checks_gold_and_skips_neon(
        self, spark, reconciliation, lakehouse_io, catalog, monkeypatch, capsys
    ):
        helper = TestDeletedPatientBillingReconciliation()
        helper._register_medallion(spark, lakehouse_io, catalog)
        monkeypatch.setattr(lakehouse_io, "qualified", catalog.qualified)
        monkeypatch.setattr(lakehouse_io, "table_exists", catalog.table_exists)
        monkeypatch.setattr(lakehouse_io, "table_names", catalog.table_names)
        monkeypatch.setattr(lakehouse_io, "row_count", catalog.row_count)
        _clear_neon_env(monkeypatch)

        # No readers injected and NEON_* unset: the Neon part is skipped (no
        # connection is attempted), the Gold part still passes.
        violations = reconciliation.deleted_patient_cascade_check(spark)

        assert violations == {}
        output = capsys.readouterr().out
        assert "SKIP Neon checks in Deleted patient cascade" in output
        assert reconciliation.CHECKS_FAILED == []


class TestLiveFramesBuiltOnce:
    def test_prebuilt_frames_are_reused_without_recomputing_the_cascade(
        self, spark, reconciliation, lakehouse_io, catalog, monkeypatch
    ):
        catalog.register(
            lakehouse_io.SILVER, "patients",
            spark.createDataFrame([("P1",), ("P2",)], "patient_id string"),
        )
        catalog.register(
            lakehouse_io.GOLD, "dim_patients",
            spark.createDataFrame([("P1",), ("P2",)], "patient_id string"),
        )
        monkeypatch.setattr(lakehouse_io, "qualified", catalog.qualified)
        monkeypatch.setattr(lakehouse_io, "table_exists", catalog.table_exists)
        monkeypatch.setattr(lakehouse_io, "table_names", catalog.table_names)
        monkeypatch.setattr(lakehouse_io, "row_count", catalog.row_count)

        calls = {"deleted_key_sets": 0}
        real_deleted_key_sets = lakehouse_io.deleted_key_sets

        def counting_deleted_key_sets(spark_session, *args, **kwargs):
            calls["deleted_key_sets"] += 1
            return real_deleted_key_sets(spark_session, *args, **kwargs)

        monkeypatch.setattr(lakehouse_io, "deleted_key_sets", counting_deleted_key_sets)

        deleted = lakehouse_io.deleted_key_sets(spark)
        live = reconciliation.live_silver_frames(spark, deleted)
        assert calls["deleted_key_sets"] == 1
        assert set(live) == set(lakehouse_io.SOURCE_TABLES)
        assert live["patients"].count() == 2

        # Checks that receive the prebuilt frames and deleted set do not rebuild
        # the cascade or the live Silver frames.
        reconciliation.silver_to_gold_row_count_check(
            spark, "patients", "dim_patients", live=live
        )
        reconciliation.gold_key_difference_check(
            spark, "patients", "dim_patients", "patient_id", "patient_id", live=live
        )
        reconciliation.deleted_keys_in_gold_check(spark, deleted)

        assert calls["deleted_key_sets"] == 1
        assert reconciliation.CHECKS_FAILED == []
