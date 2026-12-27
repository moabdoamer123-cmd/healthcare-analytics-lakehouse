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

## The steps

Record the request first (who, when, ticket/audit reference). Then run the helper script;
it does steps 1–4 itself, in this order, and prints one line for each step.

```bash
python scripts/09_erase_patient.py <patient_id>
# then
python scripts/07_iceberg_maintenance.py --older-than-days 0
```

The script runs with the normal lakehouse environment (`ICEBERG_*`, `MINIO_*`, `NEON_*`).
It updates the raw source row, Bronze, Silver, Gold and the Neon serving tables in the
same run, and prints the maintenance command to run next. If any step fails, the script
raises an error; fix it before you expire snapshots.

1. **Source row scrub and soft delete (done by the script)** — the script runs one
   parameterised `UPDATE` on `raw.patients` for the patient: it sets
   `deleted_at = COALESCE(deleted_at, now())`, sets the PII columns
   `first_name`, `last_name`, `date_of_birth`, `contact_number`, `address`, `email` and
   `insurance_number` to `NULL`, and sets `updated_at = now()` (the `BEFORE UPDATE`
   trigger also bumps it).

   Do **not** rely on a `DELETE` on `raw.patients`: the `BEFORE DELETE` trigger from
   migration 002 cancels it, keeps the row and bumps `updated_at`, so the next incremental
   extract would pull the row — with its PII — back into Bronze and Silver. The scrub
   keeps the row in `raw.patients` as a deleted, non-identifying record; the next extract
   picks it up as a scrubbed row and cannot restore the PII.

   *What you should see:* `raw.patients: 1 row(s) marked deleted, PII columns set to
   NULL, updated_at bumped`. Check the source row directly:
   `SELECT patient_id, first_name, last_name, date_of_birth, contact_number, address,
   email, insurance_number, deleted_at, updated_at FROM raw.patients WHERE patient_id =
   '<patient_id>';` — the seven PII columns are `NULL`, `deleted_at` is set and
   `updated_at` moved. `0 row(s)` means the patient is not in `raw.patients`; check the id
   before you continue.

2. **Bronze delete (done by the script)** — the script runs `DELETE` on
   `lakehouse.bronze.patients` for the patient, so the old PII versions in Bronze are
   rewritten away.

   *What you should see:* `Deleted patient rows from lakehouse.bronze.patients`.

3. **Silver delete (done by the script)** — the script deletes the patient from
   `lakehouse.silver.patients`, `lakehouse.silver.quarantine_patients` and
   `lakehouse.silver._change_log`. The change-log rows hold the old and new values of
   `first_name`, `last_name`, `email`, `address` and `insurance_number`, so they are
   deleted with `table_name = 'patients'` and `key_value = <patient_id>`.

   *What you should see:* `Deleted patient rows from lakehouse.silver.patients` and
   `lakehouse.silver.quarantine_patients`, plus `Deleted patient PII history from
   lakehouse.silver._change_log` when that table exists.

4. **Gold rewrite and Neon publish (done by the script)** — the script points the Gold
   fact rows at the placeholder `patient_id = '-1'` (`fact_appointments`,
   `fact_treatments`, `fact_billing`, `fact_billing_treatments`,
   `fact_treatment_financials`). Facts keep their money and lose the patient identity.
   `'-1'` is not a member of `dim_patients`: no sentinel row is created, because that
   would add a fake patient to the patient counts in the report. The fact rows with
   `patient_id = '-1'` are intentional orphan dimension references. The script then
   deletes the row from `lakehouse.gold.dim_patients` and from `public.dim_patients`.

   The script publishes these changes to the Neon `public.*` serving tables immediately,
   through the same `publish_to_neon_atomic` path the Gold script uses: the rewritten
   fact rows are MERGEd into their serving tables, and the erased patient row is deleted
   from `public.dim_patients`. A normal DAG run would not fix Neon, because Gold
   publishes only keys in `silver._changed_keys`, and the erased keys never appear
   there.

   *What you should see:* one `Neon <table>: ...` line for each affected fact table and
   `Neon dim_patients: ... deleted=1 ...`, then `Deleted the patient from
   lakehouse.gold.dim_patients and public.dim_patients` and the `Next:
   python scripts/07_iceberg_maintenance.py --older-than-days 0` line. Check the serving
   tables: `SELECT count(*) FROM public.dim_patients WHERE patient_id = '<patient_id>'`
   returns `0`, and no row in `public.fact_appointments`, `public.fact_treatments`,
   `public.fact_billing`, `public.fact_billing_treatments` or
   `public.fact_treatment_financials` has `patient_id = '<patient_id>'`.

5. **Expire snapshots (run this yourself)** — run
   `python scripts/07_iceberg_maintenance.py --older-than-days 0`, then confirm the
   snapshots are gone.

   *What you should see:* the maintenance task completes for all namespaces, and the
   snapshot listings (for example
   `SELECT * FROM lakehouse.bronze.patients.snapshots`) no longer hold a snapshot that
   contains the erased row.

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
