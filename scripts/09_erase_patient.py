"""GDPR/HIPAA erasure for one patient: Bronze -> Silver -> Gold -> Neon -> snapshots.

This script is for the PII case only: removing a person entirely from every layer,
including the raw rows that Bronze and Silver keep. Normal record deletes do NOT need
this script: a DELETE on a raw table is a soft delete (migration
002_raw_soft_delete.sql), and the next DAG run removes that key (and its appointments and
treatments) from Gold and the Neon serving tables; billing rows survive under '-1'.

Runbook: docs/ERASURE.md. Facts keep the money and lose the identity (patient_id -> '-1');
the dimension row is removed; the affected Gold keys are published to the Neon serving
tables with the same ``publish_to_neon_atomic`` path the Gold script uses; snapshots are
expired afterwards so time travel cannot resurrect the row.
"""
import importlib.util
import sys
from pathlib import Path

import lakehouse_io as lh
from pyspark.sql import functions as F

UNKNOWN_PATIENT = lh.UNKNOWN_PATIENT_ID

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
    # `_change_log` stores old and new values of PII columns (first_name,
    # last_name, email, address, insurance_number) for the patients table.
    if lh.table_exists(spark, lh.SILVER, "_change_log"):
        spark.sql(
            f"DELETE FROM {lh.qualified(lh.SILVER, '_change_log')} "
            f"WHERE table_name = 'patients' AND key_value = '{safe_id}'"
        )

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
    print("Next: python scripts/07_iceberg_maintenance.py --older-than-days 0")


def main():
    if len(sys.argv) != 2:
        raise SystemExit("usage: python scripts/09_erase_patient.py <patient_id>")
    spark = lh.build_spark("HMD_Erase_Patient")
    erase(spark, sys.argv[1])
    spark.stop()


if __name__ == "__main__":
    main()
