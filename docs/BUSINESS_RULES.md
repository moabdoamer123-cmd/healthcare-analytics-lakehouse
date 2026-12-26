# Business Rules — single source of truth

Rules are expressed by **ID**, enforced in code, and covered by a test. Code and
documentation must change together: if a rule below disagrees with
`scripts/02_silver_ingestion.py` / `scripts/03_gold_transformation.py`, the code
is the implementation and this document is the specification — a mismatch is a
bug in one of the two.

Layer reminders:

| Layer | Question it answers |
|---|---|
| Bronze | *What did the source say, exactly, and when did we read it?* (append-only, no filtering) |
| Silver | *What is the current, valid state of each business key?* (rules here) |
| Quarantine | *What was rejected, by which rule, in which run?* (append-only) |
| Gold | *How is the valid state modelled for analysis?* (star schema, no re-cleaning) |

## 1. Identity, keys and deduplication

| ID | Rule | Enforced in | Failure label | Test |
|---|---|---|---|---|
| **BR-01** | Every row must carry a non-null business key. | `apply_dq_gateway` (`null_primary_key`) | `null_primary_key` | `test_data_quality_rules.py::TestGatewayNullSafety` |
| **BR-02** | Exactly one surviving row per business key: newest ingestion batch wins, `_row_hash` breaks ties inside the same batch. The result is reproducible — the same Bronze history always yields the same Silver row. | `lakehouse_io.latest_bronze`, `apply_dq_gateway` window | `duplicate_primary_key` | `test_deterministic_dedup.py` |
| **BR-03** | Business keys: `patient_id`, `doctor_id`, `appointment_id`, `treatment_id`, `bill_id`. They are the MERGE keys in Silver and Gold. | `lakehouse_io.PRIMARY_KEYS`, `GOLD_TABLE_SPECS` | — | `test_schema_contracts.py::TestSourceContract` |

## 2. Patient (demographic) rules

| ID | Rule | Enforced in | Failure label |
|---|---|---|---|
| **BR-04** | `date_of_birth` is mandatory and may not be in the future. | `process_patients` | `invalid_date_of_birth` |
| **BR-05** | `age` is derived **at the event date** (`registration_date - date_of_birth`, floored), never from the processing clock, so a backfill cannot rewrite history. | `process_patients` | — |
| **BR-06** | `age` must be between 0 and 120. | `process_patients` | `age_out_of_range` |
| **BR-07** | `gender` must be `M` or `F`; a missing value is a rejection, not a pass (three-valued logic is handled explicitly). | `process_patients` | `invalid_gender` |

## 3. Doctor rules

| ID | Rule | Enforced in | Failure label |
|---|---|---|---|
| **BR-08** | `years_experience` must be present and non-negative. | `process_doctors` | `invalid_years_experience` |
| **BR-09** | `experience_level` is derived: `< 5` → `Junior`, `5–14` → `Mid-Level`, `>= 15` → `Senior`. | `03_gold_transformation.py` (`dim_doctors`) | — |

## 4. Appointment rules

| ID | Rule | Enforced in | Failure label |
|---|---|---|---|
| **BR-10** | `status` must be one of `Scheduled`, `Completed`, `Cancelled`, `No-Show` (case/spelling variants are normalised first; `NULL` is rejected). | `process_appointments` | `invalid_status_enum` |
| **BR-11** | `appointment_date` is mandatory. A **future** date is valid **only** while the appointment is still `Scheduled` — future bookings are real operational records; a future date on `Completed` / `Cancelled` / `No-Show` is corrupt data. | `process_appointments` | `invalid_appointment_date` |
| **BR-12** | `is_noshow` is derived from the normalised status (`No-Show` → true). | `process_appointments` | — |

## 5. Treatment and billing (financial) rules

| ID | Rule | Enforced in | Failure label |
|---|---|---|---|
| **BR-13** | `cost` must be present and non-negative; **zero is valid** and classified `FREE_OR_COVERED` (free or fully covered care). | `process_treatments` | `invalid_negative_or_null_cost` |
| **BR-14** | `amount` must be present and non-negative; **zero is valid** and classified `COVERED_BY_INSURANCE` when the row carries an insurance provider, otherwise `ZERO_AMOUNT_NO_INSURANCE`. Zero-value billing is a supported business case and is never dropped or converted to a rejection. | `process_billing` | `invalid_negative_or_null_amount` |
| **BR-15** | `payment_status` must be one of `Paid`, `Pending`, `Failed`, `Refunded` (`NULL` rejected). | `process_billing` | `invalid_payment_status_enum` |
| **BR-16** | `revenue_variance = billed_amount - treatment_cost`, computed in Gold and independently re-verified by reconciliation. | `03_gold_transformation.py`, `04_reconciliation_checks.py` | — |
| **BR-17** | Money lives only in the fact of its own grain: `fact_billing` carries `billed_amount`, `fact_treatment_financials` carries `treatment_cost` and `revenue_variance`. A bill-grain fact never carries treatment cost. | `fact_billing`, `fact_billing_treatments`, `fact_treatment_financials` | — |
| **BR-18** | Monetary measures never live in dimensions: `dim_treatments` holds no cost; money is only in facts. | `GOLD_TABLE_SPECS` | — |

## 6. Referential integrity

| ID | Rule | Enforced in | Failure label |
|---|---|---|---|
| **BR-19** | Every foreign key must resolve to a parent row that is itself valid in this run. | `check_referential_integrity` | `orphaned_patient_id`, `orphaned_doctor_id`, `orphaned_appointment_id`, `orphaned_treatment_id` |

## 7. Rejections and audit history

| ID | Rule | Enforced in |
|---|---|---|
| **BR-20** | No rule ever drops a row silently: every rejected row is written to `lakehouse.silver.quarantine_<table>` with `_dq_failure_reason`, `_quarantined_at`, `_source_table`, `_run_id` and `_detected_at`. | `write_quarantine` |
| **BR-21** | Quarantine is **append-only**: a later run never erases an earlier run's rejections, so quality trends stay auditable. | `lh.append_table` |
| **BR-22** | All failing rules on a row are reported together (`reason_a; reason_b`), not just the first one. | `apply_dq_gateway` |

## 8. Incremental processing

| ID | Rule | Enforced in |
|---|---|---|
| **BR-23** | The source change marker is `raw.<table>.updated_at` (column + `BEFORE UPDATE` trigger, see `scripts/migrations/`). Each run captures the source database clock once and extracts `updated_at >= watermark - 5 minutes AND updated_at < source clock` (the overlap re-read catches transactions that started before the last clock but committed after the read); `_source_updated_at` stays in Bronze and rows already present for the same `(_source_updated_at, _row_hash)` are anti-joined. | `01_bronze_ingestion.py`, `lakehouse_io.source_query` |
| **BR-24** | The run clock captured before the extract is recorded **only after** the Iceberg append succeeded — and also for a quiet table with zero new rows — so a failed write never advances the window and the window never stalls. | `01_bronze_ingestion.py` |
| **BR-25** | A missing watermark, a source without `updated_at`, or an inspection failure degrades to a full extract instead of failing the run. | `raw_tables_with_watermark` |
| **BR-26** | Silver reprocesses only the keys touched by the current Bronze run and prunes only those keys, so an unchanged run appends nothing. | `latest_bronze(..., run_id=...)`, `prune_to_keys` |
| **BR-27** | Every Silver/Gold write is an idempotent `MERGE INTO` on the business key: re-running a DAG run does not duplicate rows. | `lh.upsert_table` |

## 9. Quality gates before the dashboard

| ID | Rule | Enforced in |
|---|---|---|
| **BR-28** | Bronze fails the Airflow task (non-zero exit) if any table fails to ingest — downstream layers never see a partial extract. | `01_bronze_ingestion.py` (`RuntimeError`) |
| **BR-29** | Silver fails the run if a Bronze key is neither valid in Silver nor quarantined (key-level accounting, not row arithmetic). | `reconcile_counts` |
| **BR-30** | End-to-end reconciliation compares **key sets** and **money** (`SUM` per layer, zero tolerance), plus the `revenue_variance` formula, and fails the DAG on any mismatch. | `04_reconciliation_checks.py` |
| **BR-31** | The Power BI refresh runs only after reconciliation and maintenance succeed, and the task fails if the refresh ends `Failed` or times out. | `dags/hmd_medallion_etl_pipeline.py` |

## 10. Privacy (PII/PHI)

| ID | Rule | Enforced in |
|---|---|---|
| **BR-32** | Raw identifiers stay in Bronze and Silver (restricted layers). Analytical Gold carries no names, e-mail, phone, address, insurance number or free-text `reason_for_visit`: names are redacted and e-mail is nulled by `mask_sensitive_data`, and `reason_for_visit` is not selected into `fact_appointments`. `insurance_number` never reaches Gold (it is not selected), so the SHA-256 step is not what protects it. | `mask_sensitive_data`, `03_gold_transformation.py` |
| **BR-33** | Age, gender, birth year, branch, dates and money remain available for analysis — anonymisation removes identity, not the analytical grain. | `03_gold_transformation.py` |
| **BR-36** | An erasure request follows the manual runbook `docs/ERASURE.md` (script `scripts/09_erase_patient.py`), not a DAG task: identity is removed from Bronze, Silver (including the patient's rows in `silver._change_log`, which hold old and new PII values) and `dim_patients`, fact rows keep money with `patient_id = '-1'`, and snapshots are expired so time travel cannot restore the row. | `docs/ERASURE.md`, `scripts/09_erase_patient.py` |

## 11. Reporting semantics

| ID | Rule | Enforced in |
|---|---|---|
| **BR-34** | `Capacity Utilization` is doctor workload (appointments, completions, cancellations, no-shows), not a percentage of a fixed capacity: the source has no per-doctor daily target. | README *Known Assumptions & Limitations* |
| **BR-35** | `Gross Margin` of `$0.00` reflects the source data (`billing.amount = treatment.cost` in the sample), not a transformation bug; the formula is still verified end-to-end. | `scripts/verify_billing_variance.py`, README |
