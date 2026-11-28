"""Schema contracts asserted against the real pipeline definitions.

Unlike a hand-written schema copy, these tests import
``scripts/lakehouse_io.py`` and ``scripts/03_gold_transformation.py`` so they
fail if the pipeline's own source mapping, business keys or Gold specification
drift away from the documented contract.
"""

import hashlib

import pytest

SOURCE_TABLES = ("patients", "doctors", "appointments", "treatments", "billing")

EXPECTED_BUSINESS_KEYS = {
    "patients": "patient_id",
    "doctors": "doctor_id",
    "appointments": "appointment_id",
    "treatments": "treatment_id",
    "billing": "bill_id",
}

GOLD_DIMENSIONS = {"dim_patients", "dim_doctors", "dim_treatments", "dim_date"}

GOLD_FACTS = {
    "fact_appointments",
    "fact_treatments",
    "fact_billing",
    "fact_billing_treatments",
    "fact_treatment_financials",
}


class TestSourceContract:
    """The Neon source mapping that Bronze projects from."""

    def test_five_operational_source_tables(self, lakehouse_io):
        assert tuple(lakehouse_io.SOURCE_TABLES) == SOURCE_TABLES
        assert set(lakehouse_io.SOURCE_MAPPING) == set(SOURCE_TABLES)

    def test_every_source_table_declares_its_business_key(self, lakehouse_io):
        assert lakehouse_io.PRIMARY_KEYS == EXPECTED_BUSINESS_KEYS
        for table in lakehouse_io.SOURCE_MAPPING:
            _, columns = lakehouse_io.SOURCE_MAPPING[table]
            assert lakehouse_io.PRIMARY_KEYS[table] in columns

    def test_source_query_projects_canonical_columns(self, lakehouse_io):
        query = lakehouse_io.source_query("patients")

        assert query.startswith("SELECT ")
        assert "SELECT *" not in query
        assert f'"{lakehouse_io.SOURCE_SCHEMA}"."patients"' in query
        for column in lakehouse_io.SOURCE_MAPPING["patients"][1]:
            assert f'"{column}"' in query

    @pytest.mark.parametrize("table", SOURCE_TABLES)
    def test_source_query_covers_every_mapped_column(self, lakehouse_io, table):
        relation, columns = lakehouse_io.SOURCE_MAPPING[table]
        query = lakehouse_io.source_query(table)

        assert f'"{relation}"' in query
        for column in columns:
            assert query.count(f'"{column}"') >= 1


class TestBronzeContract:
    """Bronze reads the raw source schema, not the Gold serving copy."""

    def test_bronze_uses_the_raw_source_schema(self, bronze, lakehouse_io):
        assert bronze.SCHEMA_NAME == lakehouse_io.SOURCE_SCHEMA

    def test_iceberg_runtime_is_pinned_to_the_reviewed_version(self, lakehouse_io):
        assert lakehouse_io.ICEBERG_VERSION == "1.8.1"
        assert "iceberg-spark-runtime-3.5_2.12:1.8.1" in lakehouse_io.PACKAGES
        assert "iceberg-aws-bundle:1.8.1" in lakehouse_io.PACKAGES


class TestGoldContract:
    """The 9-table star schema declared in GOLD_TABLE_SPECS."""

    def test_nine_gold_tables(self, gold):
        assert len(gold.GOLD_TABLE_SPECS) == 9
        assert set(gold.GOLD_TABLE_SPECS) == GOLD_DIMENSIONS | GOLD_FACTS

    def test_every_table_declares_pk_kind_and_grain(self, gold):
        for name, spec in gold.GOLD_TABLE_SPECS.items():
            assert set(spec) == {"pk", "kind", "grain"}, name
            assert spec["kind"] in {"dimension", "fact"}, name
            assert spec["pk"] and spec["grain"], name

    def test_dimensions_and_facts_are_split_correctly(self, gold):
        dimensions = {n for n, s in gold.GOLD_TABLE_SPECS.items() if s["kind"] == "dimension"}
        facts = {n for n, s in gold.GOLD_TABLE_SPECS.items() if s["kind"] == "fact"}

        assert dimensions == GOLD_DIMENSIONS
        assert facts == GOLD_FACTS

    def test_dim_treatments_holds_no_monetary_measure(self, gold):
        # Issue 12: cost lives in the treatment facts, never in the dimension.
        assert "no cost" in gold.GOLD_TABLE_SPECS["dim_treatments"]["grain"]


class TestPiiMasking:
    """``mask_sensitive_data`` is the real Issue 3 implementation."""

    def test_patient_pii_is_redacted_and_hashed(self, gold, spark):
        df = spark.createDataFrame(
            [(1, "Ahmed", "Ali", "ahmed@example.com", "INS-123")],
            ["patient_id", "first_name", "last_name", "email", "insurance_number"],
        )

        masked = gold.mask_sensitive_data(df)
        row = masked.collect()[0]

        assert row["patient_id"] == 1
        assert row["first_name"] == "REDACTED"
        assert row["last_name"] == "REDACTED"
        assert row["email"] is None
        assert row["insurance_number"].lower() == hashlib.sha256(b"INS-123").hexdigest()

    def test_masking_works_without_insurance_number(self, gold, spark):
        # Regression: doctors have no insurance_number and previously crashed
        # masking (fillna(None) -> NullPointerException).
        df = spark.createDataFrame(
            [(101, "Youssef", "Ibrahim", "youssef@hospital.com")],
            ["doctor_id", "first_name", "last_name", "email"],
        )

        row = gold.mask_sensitive_data(df).collect()[0]

        assert row["doctor_id"] == 101
        assert row["first_name"] == "REDACTED"
        assert row["email"] is None

    def test_hashing_is_deterministic(self, gold, spark):
        df = spark.createDataFrame([(1, "INS-999")], ["patient_id", "insurance_number"])

        first = gold.mask_sensitive_data(df).collect()[0]["insurance_number"]
        second = gold.mask_sensitive_data(df).collect()[0]["insurance_number"]

        assert first == second

    def test_strict_redaction_removes_every_pii_column(self, gold, spark):
        df = spark.createDataFrame(
            [(1, "Ahmed", "Ali", "0100000000", "Cairo", "a@b.c", "INS-1")],
            ["patient_id", "first_name", "last_name", "contact_number", "address", "email", "insurance_number"],
        )

        redacted = gold.redact_original_pii(df)

        assert redacted.columns == ["patient_id"]

    def test_strict_redaction_refuses_frames_without_identifiers(self, gold, spark):
        df = spark.createDataFrame([("Ahmed", "Ali")], ["first_name", "last_name"])

        with pytest.raises(ValueError):
            gold.redact_original_pii(df)
