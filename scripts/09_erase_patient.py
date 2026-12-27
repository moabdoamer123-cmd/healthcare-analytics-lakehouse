"""GDPR/HIPAA erasure for one patient: source raw row -> Bronze -> Silver -> Gold -> Neon.

This script is for the PII case only: removing a person entirely from every layer,
including the raw rows that Bronze and Silver keep. Normal record deletes do NOT need
this script: a DELETE on a raw table is a soft delete (migration
002_raw_soft_delete.sql), and the next DAG run removes that key (and its appointments and
treatments) from Gold and the Neon serving tables; billing rows survive under '-1'.

Source-side step: a plain DELETE on raw.patients is cancelled by the BEFORE DELETE
trigger (the row stays with deleted_at set and updated_at bumped), so the next
incremental extract would pull the row - with its PII - back into Bronze and Silver.
This script therefore UPDATEs raw.patients itself: it sets deleted_at, bumps
updated_at, and sets the PII columns to NULL. The PII columns of raw.patients are
exactly: first_name, last_name, date_of_birth, contact_number, address, email and
insurance_number. The other columns (patient_id, gender, insurance_provider,
registration_date) are not PII: the patient_id keeps the key so the scrubbed row can
be re-extracted as a deleted row, and the rest are non-identifying.

After that the script deletes the patient's rows from Bronze and Silver (patients,
quarantine_patients and _change_log) and from Gold dim_patients, points the Gold fact
rows at the placeholder patient_id = '-1', and publishes the Gold changes to the Neon
serving tables with the same ``publish_to_neon_atomic`` path the Gold script uses.
The next incremental extract picks up only the scrubbed raw row (deleted_at set, PII
NULL): it cannot restore the PII to Bronze or Silver.

Runbook: docs/ERASURE.md. Snapshots are expired afterwards (07_iceberg_maintenance.py)
so time travel cannot resurrect the erased row.
"""
import importlib.util
import os
import sys
from pathlib import Path

import lakehouse_io as lh
from pyspark.sql import functions as F

try:
    import psycopg2
except ImportError:  # pragma: no cover
    psycopg2 = None

UNKNOWN_PATIENT = lh.UNKNOWN_PATIENT_ID

# Columns of raw.patients that count as PII / direct identifiers and are set to
# NULL at the source. Everything else in the row is kept (patient_id is the key,
# gender / insurance_provider / registration_date are non-identifying).
PII_COLUMNS = (
    "first_name",
    "last_name",
    "date_of_birth",
    "contact_number",
    "address",
    "email",
    "insurance_number",
)


def _neon_connect():
    if psycopg2 is None:
        raise RuntimeError(
            "psycopg2 is required to erase the raw.patients source row. "
            "Install it with: pip install psycopg2-binary"
        )
    return psycopg2.connect(
        host=os.getenv("NEON_HOST"),
        port=os.getenv("NEON_PORT") or 5432,
        dbname=os.getenv("NEON_DB"),
        user=os.getenv("NEON_USER"),
        password=os.getenv("NEON_PASSWORD"),
        sslmode="require",
        connect_timeout=30,
    )


def erase_source_row(patient_id, connect=None):
    """Scrub and soft-delete the patient's row in the Neon raw source table.

    One parameterised UPDATE on raw.patients:
      * ``deleted_at = COALESCE(deleted_at, now())`` keeps the row deleted;
      * ``updated_at = now()`` (also bumped by the BEFORE UPDATE trigger) puts
        the row in the next incremental extract window;
      * every column in ``PII_COLUMNS`` is set to NULL.

    The row stays in raw.patients, but the next extract can only re-ingest this
    scrubbed version: no name, birth date, contact number, address, e-mail or
    insurance number. Returns the number of rows updated (1 for a normal
    erasure, 0 when the patient is not in raw.patients).
    """
    nulls = ", ".join(f'"{column}" = NULL' for column in PII_COLUMNS)
    statement = (
        f'UPDATE "{lh.SOURCE_SCHEMA}"."patients" '
        f"SET deleted_at = COALESCE(deleted_at, now()), {nulls}, "
        "updated_at = now() WHERE patient_id = %s"
    )
    conn = (connect or _neon_connect)()
    try:
        with conn.cursor() as cur:
            cur.execute(statement, (patient_id,))
            affected = cur.rowcount
        conn.commit()
        return affected
    finally:
        conn.close()


FACT_TABLES = (
    "fact_appointments",
    "fact_treatments",
    "fact_billing",
    "fact_billing_treatments",
    "fact_treatment_financials",
)


def _load_gold_module():
    """Load ``03_gold_transformation.py`` to reuse its Neon serving publish."""
    path = Path(__file__).resolve().with_name("03_gold_transformation.py")
    spec = importlib.util.spec_from_file_location("gold_transformation", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _publish_gold_changes(gold, delta, table, pk_col, stale_keys, full):
    stats = gold.publish_to_neon_atomic(
        delta, table, pk_col=pk_col, stale_keys=stale_keys, full_df=full
    )
    print(
        f"   Neon {table}: {stats['mode']} staged={stats['staged_rows']} "
        f"deleted={stats['deleted_rows']} merged={stats['merged_rows']} "
        f"served {stats['served_before']}->{stats['served_after']}"
    )


def erase(spark, patient_id):
    safe_id = patient_id.replace("'", "''")
    source_rows = erase_source_row(patient_id)
    print(
        f"   raw.patients: {source_rows} row(s) marked deleted, "
        "PII columns set to NULL, updated_at bumped"
    )
    for namespace, table in [
        (lh.BRONZE, "patients"),
        (lh.SILVER, "patients"),
        (lh.SILVER, "quarantine_patients"),
    ]:
        if lh.table_exists(spark, namespace, table):
            spark.sql(
                f"DELETE FROM {lh.qualified(namespace, table)} "
                f"WHERE patient_id = '{safe_id}'"
            )
            print(f"   Deleted patient rows from lakehouse.{namespace}.{table}")
    # `_change_log` stores old and new values of PII columns (first_name,
    # last_name, email, address, insurance_number) for the patients table.
    if lh.table_exists(spark, lh.SILVER, "_change_log"):
        spark.sql(
            f"DELETE FROM {lh.qualified(lh.SILVER, '_change_log')} "
            f"WHERE table_name = 'patients' AND key_value = '{safe_id}'"
        )
        print("   Deleted patient PII history from lakehouse.silver._change_log")

    gold = _load_gold_module()
    for table in FACT_TABLES:
        if not lh.table_exists(spark, lh.GOLD, table):
            continue
        target = lh.qualified(lh.GOLD, table)
        pk_col = gold.GOLD_TABLE_SPECS[table]["pk"]
        affected = [
            row[0]
            for row in spark.sql(
                f"SELECT DISTINCT `{pk_col}` FROM {target} "
                f"WHERE patient_id = '{safe_id}'"
            ).collect()
        ]
        spark.sql(
            f"UPDATE {target} "
            f"SET patient_id = '{UNKNOWN_PATIENT}' WHERE patient_id = '{safe_id}'"
        )
        if affected:
            full = spark.table(target)
            delta = full.where(F.col(pk_col).isin(affected))
            _publish_gold_changes(gold, delta, table, pk_col, [], full)

    dim_target = lh.qualified(lh.GOLD, "dim_patients")
    spark.sql(
        f"DELETE FROM {dim_target} WHERE patient_id = '{safe_id}'"
    )
    full_dim = spark.table(dim_target)
    _publish_gold_changes(
        gold, full_dim.limit(0), "dim_patients", "patient_id", [patient_id], full_dim
    )
    print("   Deleted the patient from lakehouse.gold.dim_patients and public.dim_patients")
    print("Next: python scripts/07_iceberg_maintenance.py --older-than-days 0")


def main():
    if len(sys.argv) != 2:
        raise SystemExit("usage: python scripts/09_erase_patient.py <patient_id>")
    spark = lh.build_spark("HMD_Erase_Patient")
    erase(spark, sys.argv[1])
    spark.stop()


if __name__ == "__main__":
    main()
