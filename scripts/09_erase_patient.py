"""GDPR/HIPAA erasure for one patient: Bronze -> Silver -> Gold -> snapshots.

Runbook: docs/ERASURE.md. Facts keep the money and lose the identity (patient_id -> '-1');
the dimension row is removed; snapshots are expired afterwards so time travel cannot
resurrect the row.
"""
import os
import sys

import lakehouse_io as lh
from pyspark.sql import functions as F

UNKNOWN_PATIENT = "-1"


def erase(spark, patient_id, run_id):
    for namespace, table in [
        (lh.BRONZE, "patients"),
        (lh.SILVER, "patients"),
        (lh.SILVER, "quarantine_patients"),
    ]:
        if lh.table_exists(spark, namespace, table):
            spark.sql(
                f"DELETE FROM {lh.qualified(namespace, table)} "
                f"WHERE patient_id = '{patient_id}'"
            )
    # `_change_log` stores old and new values of PII columns (first_name,
    # last_name, email, address, insurance_number) for the patients table.
    if lh.table_exists(spark, lh.SILVER, "_change_log"):
        safe_id = patient_id.replace("'", "''")
        spark.sql(
            f"DELETE FROM {lh.qualified(lh.SILVER, '_change_log')} "
            f"WHERE table_name = 'patients' AND key_value = '{safe_id}'"
        )
    for table in ("fact_appointments", "fact_treatments", "fact_billing",
                  "fact_billing_treatments", "fact_treatment_financials"):
        if lh.table_exists(spark, lh.GOLD, table):
            spark.sql(
                f"UPDATE {lh.qualified(lh.GOLD, table)} "
                f"SET patient_id = '{UNKNOWN_PATIENT}' WHERE patient_id = '{patient_id}'"
            )
    spark.sql(
        f"DELETE FROM {lh.qualified(lh.GOLD, 'dim_patients')} "
        f"WHERE patient_id = '{patient_id}'"
    )
    print("Next: python scripts/07_iceberg_maintenance.py --older-than-days 0")


def main():
    if len(sys.argv) != 2:
        raise SystemExit("usage: python scripts/09_erase_patient.py <patient_id>")
    spark = lh.build_spark("HMD_Erase_Patient")
    erase(spark, sys.argv[1], os.getenv("AIRFLOW_CTX_DAG_RUN_ID", "manual-erasure"))
    spark.stop()


if __name__ == "__main__":
    main()
