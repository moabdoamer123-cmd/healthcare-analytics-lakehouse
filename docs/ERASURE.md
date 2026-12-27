# Patient Erasure Runbook

Erasure is a **runbook**, not a DAG task: it is a human-approved procedure run on demand,
never wired into `dags/hmd_medallion_etl_pipeline.py`. The helper script is
`scripts/09_erase_patient.py`.

Use this runbook for the PII case only: **removing a person entirely** from every layer,
including the raw rows that Bronze and Silver keep. Normal record deletes go through the
scheduled soft-delete path instead: `scripts/migrations/002_raw_soft_delete.sql` turns a
`DELETE` on `raw.<table>` into a soft delete (`deleted_at` set, `updated_at` bumped), and
the next DAG run removes that key (and the rows that point at it: appointments and
treatments) from Gold and from the Neon serving tables. That path keeps the rest of the
row history in Bronze and Silver, so it is not an erasure. The cascade stops before
billing: a live bill of a deleted patient stays in `fact_billing` and
`fact_billing_treatments` with `patient_id = '-1'`, the same unknown-member sentinel
used here, so its amount, dates and other columns never change.

## Why a runbook is needed

- A soft delete removes the patient, appointment and treatment rows from Gold and Neon
  (billing rows stay under `'-1'`) but leaves its raw PII rows in Bronze
  and Silver, and Iceberg snapshots keep every earlier version. Only this runbook removes
  the identity from every layer and expires the snapshots.
- The same `patient_id` identifies a patient across Bronze, Silver, quarantine,
  `silver._change_log`, Gold facts and `dim_patients`. An erasure must remove the identity
  from all of them.

## The five steps

1. **Source soft delete** — mark or delete the patient in `raw.patients` (the source of truth)
   and record the request (who, when, ticket/audit reference). Do this first so the next
   scheduled extract cannot re-ingest the row.
2. **Bronze rewrite or crypto-shredding** — remove the patient's rows from
   `lakehouse.bronze.patients` (the script runs `DELETE`), or, where Bronze is encrypted,
   destroy the patient key so old snapshots become unreadable. Iceberg rewrites the affected
   data files.
3. **Silver delete** — delete the patient from `lakehouse.silver.patients`,
   `lakehouse.silver.quarantine_patients` and `lakehouse.silver._change_log`. The change log
   rows hold the old and new values of `first_name`, `last_name`, `email`, `address` and
   `insurance_number`, so they are deleted with `table_name = 'patients'` and
   `key_value = <patient_id>`.
4. **Gold rewrite and Neon publish** — delete the row from `lakehouse.gold.dim_patients` and
   point fact rows at the placeholder `patient_id = '-1'` (`fact_appointments`,
   `fact_treatments`, `fact_billing`, `fact_billing_treatments`,
   `fact_treatment_financials`). Facts keep their money and lose the patient identity.
   `'-1'` is not a member of `dim_patients`: no sentinel row is created, because that would
   add a fake patient to the patient counts in the report. The fact rows with
   `patient_id = '-1'` are intentional orphan dimension references.

   The script publishes these changes to the Neon `public.*` serving tables immediately,
   through the same `publish_to_neon_atomic` path the Gold script uses: the rewritten fact
   rows are MERGEd into their serving tables, and the erased patient row is deleted from
   `public.dim_patients`. A normal DAG run would not fix Neon, because Gold publishes only
   keys in `silver._changed_keys`, and the erased keys never appear there.
5. **Expire snapshots** — run
   `python scripts/07_iceberg_maintenance.py --older-than-days 0` so time travel cannot
   resurrect the erased row, then confirm the snapshots are gone.

## Running the script

```bash
python scripts/09_erase_patient.py <patient_id>
# then
python scripts/07_iceberg_maintenance.py --older-than-days 0
```

The script runs with the normal lakehouse environment (`ICEBERG_*`, `MINIO_*`, `NEON_*`).
It updates Gold Iceberg and the Neon serving tables in the same run, and prints the
maintenance command to run next. If the Neon publish fails, the script raises an error;
fix the connection before you expire snapshots.

## Access separation

Erasure does not remove read access to the other layers. Separation is enforced at the
credential level, not by this repository: the one Neon credential can read `raw.*` and
`public.*`, and the one MinIO / Iceberg REST credential can read `bronze`, `silver`,
`gold` and the quarantine tables.

Real separation would need a restricted Neon role for the serving layer with `USAGE` and
`SELECT` on `public.*` only (no `raw` schema access) and a separate Power BI login, plus
separate MinIO keys and Iceberg REST catalog authorization per layer. Do not claim
per-layer isolation until those credentials and policies exist.

## What is irreversible

- **Snapshot expiration is irreversible.** `--older-than-days 0` drops the old snapshots and
  their data files; time travel (`VERSION AS OF` / `TIMESTAMP AS OF`) can no longer read the
  erased row, and the earlier versions cannot be recovered from the catalog.
- **Deleting from Bronze and Silver is destructive.** There is no undo inside the lakehouse;
  recovery would require a restore of the source data plus a fresh full extract.
- Check the patient id and the erasure request twice before running step 5. Keep the audit
  record (not the erased data) for compliance.
