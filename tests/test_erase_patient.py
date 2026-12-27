"""Unit tests for the patient erasure source scrub, SQL escaping and Neon publish."""

import importlib.util
import inspect
import sys
from datetime import date, datetime
from pathlib import Path

import pytest
from pyspark.sql import functions as F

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


@pytest.fixture
def stub_source_erase(monkeypatch, erase_module):
    """Replace the raw.patients UPDATE with a recorder for erase() unit tests."""
    calls = []
    monkeypatch.setattr(
        erase_module, "erase_source_row", lambda patient_id: calls.append(patient_id) or 1
    )
    return calls


def test_patient_id_is_escaped_in_every_statement(
    erase_module, spark, monkeypatch, stub_source_erase
):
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

    assert stub_source_erase == [patient_id]
    assert fake_spark.statements
    safe_id = "P'' OR ''1''=''1"
    for statement in fake_spark.statements:
        assert safe_id in statement, statement
        assert patient_id not in statement, statement


def test_erase_publishes_rewritten_facts_and_deletes_dimension_from_neon(
    erase_module, spark, monkeypatch, stub_source_erase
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


ERASED_AT = datetime(2026, 12, 27, 2, 0, 0)
RAW_UPDATED_AT = datetime(2026, 1, 1, 0, 0, 0)
RAW_PII = {
    "patient_id": "P1",
    "first_name": "Ali",
    "last_name": "Omar",
    "gender": "F",
    "date_of_birth": date(1990, 1, 1),
    "contact_number": "+10000000000",
    "address": "Street 1",
    "email": "ali@example.com",
    "insurance_provider": "INS-A",
    "insurance_number": "INS-123",
    "registration_date": date(2020, 1, 1),
    "updated_at": RAW_UPDATED_AT,
    "deleted_at": None,
}


class MemorySourceConnection:
    """A raw.patients row plus just enough of a connection to apply the UPDATE."""

    def __init__(self, row):
        self.row = row
        self.statements = []
        self.committed = False
        self.rowcount = 0

    def cursor(self):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, statement, params):
        self.statements.append((statement, params))
        # Emulate the UPDATE on the in-memory raw row: NULL the PII columns,
        # set deleted_at and bump updated_at. Nothing else changes.
        for column in ("first_name", "last_name", "date_of_birth", "contact_number",
                       "address", "email", "insurance_number"):
            self.row[column] = None
        self.row["deleted_at"] = ERASED_AT
        self.row["updated_at"] = ERASED_AT
        self.rowcount = 1

    def commit(self):
        self.committed = True

    def close(self):
        pass


EXPECTED_PII = (
    "first_name", "last_name", "date_of_birth", "contact_number",
    "address", "email", "insurance_number",
)


def test_erase_source_row_scrubs_pii_marks_deleted_and_bumps_updated_at(erase_module):
    row = dict(RAW_PII)
    conn = MemorySourceConnection(row)

    affected = erase_module.erase_source_row("P1", connect=lambda: conn)

    assert affected == 1
    assert conn.committed
    statement, params = conn.statements[0]
    assert 'UPDATE "raw"."patients"' in statement
    assert "deleted_at = COALESCE(deleted_at, now())" in statement
    assert "updated_at = now()" in statement
    assert "patient_id = %s" in statement
    assert params == ("P1",)
    assert "P1" not in statement
    assert tuple(erase_module.PII_COLUMNS) == EXPECTED_PII
    for column in EXPECTED_PII:
        assert f'"{column}" = NULL' in statement

    # Raw row: PII is gone, the key and non-PII columns stay, the row stays deleted.
    for column in EXPECTED_PII:
        assert row[column] is None
    assert row["patient_id"] == "P1"
    assert row["gender"] == "F"
    assert row["insurance_provider"] == "INS-A"
    assert row["deleted_at"] == ERASED_AT
    assert row["updated_at"] == ERASED_AT > RAW_UPDATED_AT


def test_pii_does_not_come_back_when_extraction_runs_again(
    erase_module, bronze, silver, lakehouse_io, spark
):
    """Erase the source row, then extract + clean it again: no PII returns."""
    row = dict(RAW_PII)
    conn = MemorySourceConnection(row)
    assert erase_module.erase_source_row("P1", connect=lambda: conn) == 1

    # The bumped updated_at puts the scrubbed row in the next extract window.
    since = datetime(2026, 12, 26, 0, 0, 0)
    until = datetime(2026, 12, 28, 0, 0, 0)
    assert since <= row["updated_at"] < until
    query = lakehouse_io.source_query(
        "patients", since=since, until=until,
        include_watermark=True, include_deleted_at=True,
    )
    assert '"updated_at" >= TIMESTAMP' in query
    assert '"deleted_at" AS "deleted_at"' in query

    # What the JDBC extract returns for raw.patients after the scrub.
    schema = (
        "patient_id string, first_name string, last_name string, gender string, "
        "date_of_birth date, contact_number string, address string, email string, "
        "insurance_provider string, insurance_number string, registration_date date, "
        "deleted_at timestamp, _source_updated_at timestamp"
    )
    extracted = spark.createDataFrame(
        [(
            row["patient_id"], row["first_name"], row["last_name"], row["gender"],
            row["date_of_birth"], row["contact_number"], row["address"], row["email"],
            row["insurance_provider"], row["insurance_number"], row["registration_date"],
            row["deleted_at"], row["updated_at"],
        )],
        schema,
    )

    # Bronze transform exactly as 01_bronze_ingestion builds a new version.
    # The old Bronze P1 rows were deleted by erase(); no existing version matches.
    source_columns = [c for c in extracted.columns if c != lakehouse_io.WATERMARK_ALIAS]
    bronze_df = (
        extracted.withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_ingestion_run_id", F.lit("run-after-erase"))
        .withColumn("_source_table", F.lit("patients"))
        .withColumn(
            "_row_hash",
            F.xxhash64(*[F.col(c).cast("string") for c in source_columns]),
        )
    )
    bronze_new = bronze.filter_already_ingested(bronze_df, None).cache()
    bronze_rows = bronze_new.collect()
    assert len(bronze_rows) == 1
    assert bronze_rows[0]["deleted_at"] == ERASED_AT
    for column in EXPECTED_PII:
        assert bronze_rows[0][column] is None

    # Silver cleaning + DQ gateway (the same steps as process_patients).
    cleaned = (
        bronze_df.withColumn("patient_id", F.trim(F.col("patient_id")))
        .withColumn("first_name", F.initcap(F.trim(F.col("first_name"))))
        .withColumn("last_name", F.initcap(F.trim(F.col("last_name"))))
        .withColumn("gender", F.upper(F.trim(F.col("gender"))))
        .withColumn("date_of_birth", F.to_date(F.col("date_of_birth")))
        .withColumn("registration_date", F.to_date(F.col("registration_date")))
        .withColumn("email", F.trim(F.col("email")))
        .withColumn(
            "age",
            F.floor(
                F.datediff(F.col("registration_date"), F.col("date_of_birth")) / 365.25
            ).cast("int"),
        )
    )
    rules = [
        ("invalid_date_of_birth",
         F.col("date_of_birth").isNull() | (F.col("date_of_birth") > F.current_date())),
        ("age_out_of_range",
         F.col("age").isNull() | (F.col("age") < 0) | (F.col("age") > 120)),
        ("invalid_gender",
         F.col("gender").isNull() | (~F.col("gender").isin("M", "F"))),
    ]
    valid, quarantine = silver.apply_dq_gateway(cleaned, "patients", "patient_id", rules)

    # The scrubbed row cannot re-enter Silver as valid; it lands in quarantine,
    # and it carries no PII in either frame.
    assert valid.count() == 0
    quarantined = quarantine.collect()
    assert len(quarantined) == 1
    for column in EXPECTED_PII:
        assert quarantined[0][column] is None
    bronze_new.unpersist()
