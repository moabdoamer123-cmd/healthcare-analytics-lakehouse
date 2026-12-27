# Data Dictionary

Column-level reference for every layer. Rule IDs (`BR-nn`) point to
[`docs/BUSINESS_RULES.md`](BUSINESS_RULES.md); the implementation is the code in
`scripts/`.

## Conventions

| Convention | Meaning |
|---|---|
| Money | `decimal` in Silver (`decimal(10,2)`), `decimal(18,2)` for Gold aggregates. Never `double`, so sums are exact. |
| Dates | `date` for calendar days, `timestamp` for event instants; all times UTC. |
| Keys | Business keys are strings in Bronze/Silver (`patient_id`, `bill_id`, …) and keep that type in Gold. |
| `_`-prefixed columns | Pipeline metadata (lineage, audit). Never source data, never part of a row fingerprint or a business rule. |
| Partitioning | Bronze is partitioned by `months(_ingested_at)` (Iceberg hidden partitioning). Silver/Gold are unpartitioned so MERGE stays cheap on this data volume. |
| Table formats | Everything is Apache Iceberg in the `lakehouse` REST catalog: `bronze.*`, `silver.*`, `gold.*`. |

## 1. Source — Neon PostgreSQL, schema `raw`

The ingestion source. `public.dim_* / fact_*` is the Gold **serving** copy and is
never read as a source (see `lakehouse_io.SOURCE_MAPPING`).

### `raw.patients`

| Column | Type | Notes |
|---|---|---|
| `patient_id` | text | Business key (BR-01, BR-03) |
| `first_name` | text | PII — redacted in Gold (BR-32) |
| `last_name` | text | PII — redacted in Gold (BR-32) |
| `gender` | text | `M` / `F` (BR-07) |
| `date_of_birth` | date | ≤ today (BR-04) |
| `contact_number` | text | PII — dropped from Gold (BR-32) |
| `address` | text | PII — dropped from Gold (BR-32) |
| `email` | text | PII — nulled in Gold (BR-32) |
| `insurance_provider` | text | Retained (analytical attribute) |
| `insurance_number` | text | PII — dropped from Gold; stays in Bronze/Silver only (BR-32) |
| `registration_date` | date | Reference date for `age` (BR-05) |
| `updated_at` | timestamptz | **Added by migration 001**; incremental watermark (BR-23) |
| `deleted_at` | timestamptz | **Added by migration 002**; NULL = live, set by the BEFORE DELETE trigger (soft delete) |

### `raw.doctors`

| Column | Type | Notes |
|---|---|---|
| `doctor_id` | text | Business key |
| `first_name`, `last_name` | text | PII — redacted in Gold |
| `specialization` | text | Dimension attribute |
| `hospital_branch` | text | Dimension attribute (report filter) |
| `years_experience` | int | ≥ 0 (BR-08) |
| `phone_number`, `email` | text | PII — dropped/null in Gold |
| `updated_at` | timestamptz | Watermark |
| `deleted_at` | timestamptz | Soft-delete flag (migration 002) |

### `raw.appointments`

| Column | Type | Notes |
|---|---|---|
| `appointment_id` | text | Business key |
| `patient_id`, `doctor_id` | text | Foreign keys (BR-19) |
| `appointment_date` | date | Future allowed only when `Scheduled` (BR-11) |
| `appointment_time` | text | Padded to `HH:MM:SS` in Silver |
| `status` | text | Normalised to the 4 allowed values (BR-10) |
| `reason_for_visit` | text | Free text; kept in Bronze/Silver only, dropped from Gold (BR-32) |
| `updated_at` | timestamptz | Watermark |
| `deleted_at` | timestamptz | Soft-delete flag (migration 002) |

### `raw.treatments`

| Column | Type | Notes |
|---|---|---|
| `treatment_id` | text | Business key |
| `appointment_id` | text | Foreign key (BR-19) |
| `treatment_type` | text | Dimension attribute |
| `cost` | numeric | ≥ 0; `0` = `FREE_OR_COVERED` (BR-13) |
| `treatment_date` | timestamp | Event date; source of `date_key` |
| `description` | text | Descriptive attribute |
| `updated_at` | timestamptz | Watermark |
| `deleted_at` | timestamptz | Soft-delete flag (migration 002) |

### `raw.billing`

| Column | Type | Notes |
|---|---|---|
| `bill_id` | text | Business key |
| `patient_id`, `treatment_id` | text | Foreign keys (BR-19) |
| `amount` | numeric | ≥ 0; `0` classified, never dropped (BR-14) |
| `payment_method` | text | Report filter |
| `payment_status` | text | `Paid` / `Pending` / `Failed` / `Refunded` (BR-15) |
| `bill_date` | timestamp | Event date |
| `updated_at` | timestamptz | Watermark |
| `deleted_at` | timestamptz | Soft-delete flag (migration 002) |

## 2. Bronze — `lakehouse.bronze.<table>`

One table per source table (`patients`, `doctors`, `appointments`, `treatments`,
`billing`). **Append-only history**: nothing is updated or deleted, so every
extract batch is preserved.

| Column | Type | Meaning |
|---|---|---|
| *all source columns* | | Exactly the projection in `SOURCE_MAPPING` (no `SELECT *`, no extra columns) |
| `_ingested_at` | timestamp | Batch timestamp, identical for the whole run; the partition column (`months(_ingested_at)`) and the primary dedup ordering key (BR-02) |
| `_ingestion_run_id` | string | Airflow run id (or `manual-<hex>`); lets Silver scope itself to one batch (BR-26) |
| `_source_table` | string | Logical table name; lineage and reconciliation |
| `_row_hash` | long | `xxhash64` over every source column cast to string — a stable fingerprint that breaks ties inside one batch (BR-02) |
| `_source_updated_at` | timestamp | `raw.<table>.updated_at` version marker, kept in Bronze so replay is idempotent (BR-23); present when the source table has `updated_at` |
| `deleted_at` | timestamp | `raw.<table>.deleted_at` soft-delete flag; NULL = live. A source DELETE sets it (trigger from migration 002); present when the source table has the column |

### `lakehouse.bronze._watermarks`

Append-only watermark history (newest row wins).

| Column | Type | Meaning |
|---|---|---|
| `table_name` | string | Source table |
| `watermark` | timestamp | Source database clock captured before the extract (upper bound of this window) |
| `run_id` | string | Run that advanced the watermark |
| `recorded_at` | timestamp | When it was recorded (only after a successful append, and for a quiet table with zero new rows, BR-24) |

## 3. Silver — `lakehouse.silver.<table>`

Current valid state, one row per business key, written with `MERGE INTO`.
Every table keeps its Bronze lineage columns (`_ingested_at`,
`_ingestion_run_id`, `_source_table`, `_row_hash`; `_source_updated_at` when the
source table has `updated_at`; `deleted_at` when the source table has the
soft-delete column); the columns below are the source columns plus the derived
ones. A soft-deleted row stays in Silver with `deleted_at` set; Gold and the
Neon serving tables exclude deleted keys and the rows that point at them
(patients/doctors → appointments → treatments). The cascade stops there:
billing rows survive under the unknown member (see section 5).

### `lakehouse.silver.patients`

| Column | Type | Meaning |
|---|---|---|
| `patient_id` | string | Key (trimmed) |
| `first_name`, `last_name` | string | Title-cased, trimmed |
| `gender` | string | Upper-cased, `M`/`F` |
| `date_of_birth`, `registration_date` | date | Cast to `date` |
| `contact_number`, `address`, `email` | string | Trimmed (e-mail only) |
| `insurance_provider`, `insurance_number` | string | Unmodified |
| `age` | int | `floor((registration_date - date_of_birth)/365.25)` — event-date age, immutable (BR-05) |

### `lakehouse.silver.doctors`

`doctor_id`, `first_name`, `last_name`, `specialization` (title-cased),
`hospital_branch`, `years_experience` (int), `phone_number`, `email`, plus lineage.

### `lakehouse.silver.appointments`

| Column | Type | Meaning |
|---|---|---|
| `appointment_id`, `patient_id`, `doctor_id` | string | Keys / FKs (trimmed) |
| `appointment_date` | date | Business date |
| `appointment_time` | string | Padded `HH:MM:SS` |
| `status` | string | One of the 4 canonical values (BR-10) |
| `reason_for_visit` | string | Free text; stays in Bronze/Silver, not selected into Gold (BR-32) |
| `appointment_timestamp` | timestamp | `appointment_date` + `appointment_time` |
| `is_noshow` | boolean | `status = 'No-Show'` (BR-12) |

### `lakehouse.silver.treatments`

| Column | Type | Meaning |
|---|---|---|
| `treatment_id`, `appointment_id` | string | Key / FK |
| `treatment_type` | string | Title-cased |
| `cost` | decimal(10,2) | Quoted source values unwrapped and cast (BR-13) |
| `treatment_date` | timestamp | Event instant |
| `description` | string | Free text |
| `treatment_cost_status` | string | `FREE_OR_COVERED` / `STANDARD_COST` / `UNKNOWN` |

### `lakehouse.silver.billing`

| Column | Type | Meaning |
|---|---|---|
| `bill_id`, `patient_id`, `treatment_id` | string | Key / FKs |
| `amount` | decimal(10,2) | Quoted source values unwrapped and cast (BR-14) |
| `payment_method`, `payment_status` | string | Title-cased; status validated (BR-15) |
| `bill_date` | timestamp | Event instant |
| `billing_status` | string | `COVERED_BY_INSURANCE` / `ZERO_AMOUNT_NO_INSURANCE` / `STANDARD_BILL` / `UNKNOWN` |

### `lakehouse.silver._change_log`

Append-only log of rows whose non-key columns changed (one row per changed key per run).

| Column | Type | Meaning |
|---|---|---|
| `table_name` | string | Logical source table |
| `key_value` | string | Business key |
| `changed_columns` | array<string> | Names of columns whose value changed |
| `old_values` | string (JSON) | Previous values of the tracked non-key columns |
| `new_values` | string (JSON) | New values of the tracked non-key columns |
| `run_id` | string | Run that detected the change |
| `detected_at` | timestamp | When the change was detected |

### `lakehouse.silver._changed_keys`

Keys touched by a Silver run; Gold reads these to scope its MERGE and DELETE.

| Column | Type | Meaning |
|---|---|---|
| `table_name` | string | Logical source table |
| `key_value` | string | Business key |
| `run_id` | string | Run that touched the key |
| `recorded_at` | timestamp | When the key was recorded |

## 4. Quarantine — `lakehouse.silver.quarantine_<table>`

Append-only rejection history: one table per source table, same columns as the
Silver table plus the audit columns below. Nothing is ever overwritten (BR-20,
BR-21).

| Column | Type | Meaning |
|---|---|---|
| `_dq_failure_reason` | string | All failed rules, `"; "`-separated (BR-22) |
| `_quarantined_at` | timestamp | Detection time |
| `_source_table` | string | Logical table |
| `_run_id` | string | Airflow run that rejected the row |
| `_detected_at` | timestamp | Audit stamp written with the append |

## 5. Gold — `lakehouse.gold.<table>` (star schema)

Four dimensions and five facts. Grain per table is documented in
`GOLD_TABLE_SPECS` and tested by `tests/test_schema_contracts.py`.

### `dim_patients` — one row per patient

| Column | Meaning |
|---|---|
| `patient_id` | Key |
| `gender` | Analytical attribute |
| `birth_year` | Year of birth (full `date_of_birth` stays in Bronze/Silver — BR-32) |
| `age` | Event-date age |
| `age_group` | `Pediatric` (<18) / `Adult` (18–59) / `Senior` (60+) |
| `insurance_provider` | Report filter |
| `registration_date` | Cohort date |

### `dim_doctors` — one row per doctor

`doctor_id`, `specialization`, `hospital_branch`, `years_experience`,
`experience_level` (`Junior` / `Mid-Level` / `Senior`).

### `dim_treatments` — one row per treatment (descriptive only, **no cost**)

`treatment_id`, `appointment_id`, `treatment_type`, `description`,
`treatment_date` (used by the `dim_date` relationship).

### `dim_date` — one row per calendar day

`date_key`, `year`, `quarter`, `month`, `month_name`, `day`, `day_of_week`,
`day_name`, `is_weekend`. Range = min/max of appointment, treatment and bill
dates.

### `fact_appointments` — one row per appointment

`appointment_id`, `patient_id`, `doctor_id`, `date_key`,
`appointment_timestamp`, `appointment_status`, `is_noshow`.
Free-text `reason_for_visit` is not included (BR-32).

### `fact_treatments` — one row per treatment event

`treatment_id`, `appointment_id`, `patient_id`, `doctor_id`, `treatment_type`,
`description`, `treatment_cost`, `treatment_cost_status`, `date_key`.

### `fact_billing` — one row per bill

`bill_id`, `patient_id`, `treatment_id`, `doctor_id`, `date_key`,
`payment_method`, `payment_status`, `billed_amount`, `billing_status`,
`is_paid`.

**Deleted patients:** the delete cascade stops at treatments, so billing rows
survive a deleted patient, doctor, appointment or treatment. A live billing row
whose patient was soft-deleted stays in `fact_billing` and
`fact_billing_treatments` (Gold and Neon) with `patient_id = '-1'`; the row is
attributed to the unknown member, the same sentinel the erasure path uses.
`'-1'` is not a row in `dim_patients`. The amount, dates and every other
billing column stay exactly as they were, because billing is a financial
record and historical revenue must not change retroactively.

### `fact_billing_treatments` — one row per bill (billed money only)

| Column | Meaning |
|---|---|
| `bill_id` | Key |
| `patient_id`, `treatment_id`, `appointment_id`, `doctor_id` | Keys |
| `date_key` | Bill date |
| `payment_method`, `payment_status` | Report filters |
| `billed_amount` | The bill's own amount |
| `is_paid` | `payment_status = 'Paid'` |

This fact never carries treatment cost: cost and variance live in
`fact_treatment_financials` at treatment grain (BR-17).

### `fact_treatment_financials` — one row per treatment (corrected grain)

| Column | Meaning |
|---|---|
| `treatment_id` | Key |
| `appointment_id`, `patient_id`, `doctor_id` | Keys |
| `treatment_type` | Attribute |
| `date_key` | Treatment date |
| `bill_count` | Number of bills for this treatment |
| `total_billed_amount` | Billing **pre-aggregated to `treatment_id`** before the join (BR-17) |
| `treatment_cost` | The treatment's own cost |
| `revenue_variance` | `total_billed_amount - treatment_cost` (BR-16) |

## 6. Serving layer — Neon PostgreSQL, schema `public`

`public.dim_patients`, `public.dim_doctors`, `public.dim_treatments`,
`public.dim_date`, `public.fact_appointments`, `public.fact_treatments`,
`public.fact_billing`, `public.fact_billing_treatments`,
`public.fact_treatment_financials` — same columns and grain as the Gold tables
above. Later runs publish only the keys the run touched: rows are staged in
`<table>__staging` and `MERGE`d into the serving table, and touched keys that
left Gold (including soft-deleted keys) are deleted. The first run or a schema change uses stage-then-swap
(`<table>__staging` → `DROP` + `RENAME` in one transaction), so Power BI never
reads a half-written table. Power BI reads this layer through the native
PostgreSQL connector (`pNeonServer`, `pNeonDatabase`).

## 7. PII classification

| Class | Columns | Where it may live |
|---|---|---|
| Direct identifier | `first_name`, `last_name`, `email`, `contact_number`, `phone_number`, `address`, `insurance_number`, `date_of_birth` (Bronze and Silver only) | `raw.*`, Bronze, Silver (restricted layers) |
| Not in Gold | `insurance_number` (dropped from Gold; `dim_patients` does not select it) | — |
| Redacted | names → `REDACTED`, e-mail → `NULL` | Gold |
| Key only | `patient_id`, `doctor_id` | Gold, Power BI |
| Non-identifying | `gender`, `birth_year`, `age`, `age_group`, dates, branch, specialization, money | Gold, Power BI |
