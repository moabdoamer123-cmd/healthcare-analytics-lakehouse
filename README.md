# Healthcare Analytics & Lakehouse Platform

An end-to-end, production-grade **Healthcare Operations & Financial Analytics Platform**, built on a Medallion (Bronze → Silver → Gold) Lakehouse architecture. The pipeline extracts raw operational data from a PostgreSQL source (`raw.*`), enforces automated data quality gates, models a dimensional star schema, and delivers a 3-page executive Power BI report — all orchestrated end-to-end by Apache Airflow.

> **Source provenance (read this first).** This project did not ship with a source OLTP
> database: the `raw.*` schema in Neon was seeded **once** from the project's own Bronze layer
> (`scripts/bootstrap_neon_raw_source.py`) so the extract has a stable, raw-shaped upstream
> instead of reading the Gold serving copy it overwrites. Every guarantee below (watermarking,
> change tracking, quarantine, reconciliation) is implemented against that schema and works
> unchanged against a real OLTP source that carries `updated_at`; the schema is the stand-in,
> not the pipeline.

![Airflow DAG — all tasks succeeding](assets/airflow_dag_success.png)

---

## Table of Contents

- [Architecture](#architecture)
- [Tech Stack](#tech-stack)
- [Project Structure](#project-structure)
- [Data Quality & Governance](#data-quality--governance)
- [Gold Layer — Star Schema](#gold-layer--star-schema)
- [Orchestration](#orchestration)
- [Power BI Dashboard](#power-bi-dashboard)
- [Getting Started](#getting-started)
- [Reconciliation & Data Integrity](#reconciliation--data-integrity)
- [Tests](#tests)
- [Known Assumptions & Limitations](#known-assumptions--limitations)
- [Privacy and PII](#privacy-and-pii)
- [Data Dictionary](docs/DATA_DICTIONARY.md)
- [Business Rules](docs/BUSINESS_RULES.md)

---

## Architecture

```
Neon PostgreSQL (source)
        │  JDBC extract
        ▼
   BRONZE   lakehouse.bronze.<table>      (Iceberg, s3://hmd-lakehouse/warehouse)
        │  raw, append-only history, partitioned by months(_ingested_at)
        ▼
 DATA QUALITY GATEWAY  ──▶  lakehouse.silver.quarantine_<table>
        │  cleaned, deduplicated, referentially validated
        ▼
   SILVER   lakehouse.silver.<table>      (Iceberg, MERGE INTO on the business key)
        ▼
   GOLD     lakehouse.gold.<table>        (Iceberg star schema)
        │
        ├──▶ Neon Postgres serving layer (staged MERGE + DELETE stale; DROP+RENAME only on first run or schema change)
        ▼
   Power BI  (3-page report — PostgreSQL connector reads Gold from Neon)
```

Every stage is orchestrated by a single Airflow DAG (`hmd_medallion_etl_pipeline`) running on **CeleryExecutor** with a Redis broker, with real health checks, automated reconciliation, and a Power BI refresh trigger as the final step.

## Tech Stack

| Layer | Technology |
|---|---|
| Source Database | Neon PostgreSQL |
| Object Storage / Lakehouse | MinIO (S3-compatible) |
| Processing Engine | PySpark 3.5.0 (S3A connector) |
| Storage Format | Apache Iceberg 1.8.1 — every layer (Bronze, Silver, Gold) is Iceberg |
| Catalog | Iceberg **REST** catalog `lakehouse` (`apache/iceberg-rest-fixture`, namespaces `bronze` / `silver` / `gold`) |
| Orchestration | Apache Airflow — CeleryExecutor + Redis broker, dedicated Postgres metadata DB |
| Data Quality & Governance | Custom PySpark DQ Gateway |
| BI & Reporting | Power BI (native PostgreSQL connector → Neon Postgres, parameterised server/database) |
| Containerization | Docker Compose |

## Project Structure

```
healthcare-analytics-lakehouse/
├── dags/
│   └── hmd_medallion_etl_pipeline.py     # Airflow DAG definition
├── scripts/
│   ├── lakehouse_io.py                   # Shared Spark/Iceberg wiring + catalog helpers
│   ├── 01_bronze_ingestion.py            # source -> lakehouse.bronze.* (Iceberg, append-only, incremental)
│   ├── 02_silver_ingestion.py            # DQ Gateway: bronze -> lakehouse.silver.* (MERGE + prune)
│   ├── 03_gold_transformation.py         # silver -> lakehouse.gold.* star schema (MERGE)
│   ├── 04_reconciliation_checks.py       # End-to-end key/money reconciliation over Iceberg
│   ├── 05_iceberg_time_travel_demo.py    # Time travel & snapshot history demo
│   ├── 06_iceberg_validation.py          # Iceberg validation suite
│   ├── 07_iceberg_maintenance.py         # rewrite_data_files + expire_snapshots
│   ├── 08_iceberg_schema_evolution_demo.py # ALTER TABLE ADD COLUMN / type promotion demo
│   ├── 09_erase_patient.py               # Manual patient erasure (Bronze, Silver, Gold, Neon)
│   ├── apply_neon_migrations.py          # Applies scripts/migrations/*.sql to Neon
│   ├── bootstrap_neon_raw_source.py      # Creates the raw source schema and seeds it
│   ├── check_storage_budget.py           # Storage guardrail: warns/fails against the Neon Free tier cap
│   ├── diagnose_neon.py                  # Ad-hoc Neon check: lists schemas and target tables
│   ├── verify_billing_variance.py        # Forensic check of the zero-variance source data
│   ├── powerbi_device_login.py          # One-time delegated Power BI login (device code) → writes POWERBI_REFRESH_TOKEN
│   ├── powerbi_verify_refresh.py        # Inspect refresh history + keep the rotated token chain healthy
│   ├── powerbi_refresh_schedule.py      # Show / enable / disable the Power BI scheduled refresh
│   ├── migrations/                       # raw.* watermark and soft-delete columns + triggers
├── tests/                                # pytest suite (unit + integration markers)
├── docs/                                 # Data dictionary, business rules, recorded Iceberg demos
│   ├── COST_AND_RETENTION.md              # Measured storage numbers, snapshot retention, free-tier limits, guardrail
│   ├── ERASURE.md                        # Manual patient-erasure runbook (Bronze → Gold → Neon)
│   └── architecture/                     # Conceptual, logical and physical architecture diagrams
├── reports/                              # Power BI Project (.pbip) — semantic model + report
├── assets/                               # README screenshots
├── docker-compose.yaml
├── Dockerfile
├── requirements.txt
├── pytest.ini
├── .env.example                          # Committed template with empty values
├── .env                                  # Not committed — see Getting Started
```

## Data Quality & Governance

Every table passes through a central **DQ Gateway** (`apply_dq_gateway`) before it's allowed into Silver. The gateway enforces:

| Rule | Description |
|---|---|
| **Uniqueness** | Primary keys must be non-null and unique. Duplicates from re-ingestion are resolved by keeping the newest `_source_updated_at` / `_ingested_at` per key. |
| **Date Sanity** | `appointment_date` may not be in the future **unless** `status = 'Scheduled'` — future booked appointments are valid operational records. A `NULL` date, or a future date on a `Completed` / `Cancelled` / `No-Show` row, is quarantined. |
| **Non-negative Financials** | `billed_amount` and `treatment_cost` must be non-negative. `NULL` or negative values are quarantined. **Zero is valid and intentionally kept**: a `0` treatment cost is flagged `FREE_OR_COVERED`; a `0` bill is flagged `COVERED_BY_INSURANCE` when the row carries an insurance provider, otherwise `ZERO_AMOUNT_NO_INSURANCE`. Zero-value billing is a supported business case, not a data-quality violation. |
| **Domain Enums** | `payment_status` must be one of `Paid`, `Pending`, `Failed`, `Refunded`. |
| **Referential Integrity** | Every foreign key (`patient_id`, `doctor_id`, `treatment_id`, ...) must resolve to a real parent row. |

Every rejected row is appended to `lakehouse.silver.quarantine_<table>` with a full `_dq_failure_reason`, `_quarantined_at`, `_source_table`, `_run_id` and `_detected_at` audit trail — nothing is silently dropped, and earlier runs' rejects are never overwritten.

## Apache Iceberg — one catalog for the whole lakehouse

Bronze, Silver and Gold are all Iceberg tables in one catalog scope — there is no Parquet side path next to the lakehouse.

```
lakehouse (REST catalog, http://iceberg-rest:8181)
├── bronze.<table>              raw extracts, append-only, partitioned by months(_ingested_at)
├── silver.<table>              cleaned + deduplicated
├── silver.quarantine_<table>   append-only rejected history
└── gold.<table>                star schema
```

### Table layout

| Layer | Tables | Write pattern |
|---|---|---|
| Bronze | `patients`, `doctors`, `appointments`, `treatments`, `billing` | append with lineage columns `_ingested_at`, `_ingestion_run_id`, `_source_table`, `_row_hash`; partitioned by `months(_ingested_at)` |
| Silver | the same five tables | `MERGE INTO` on the business key, then prune keys that moved to quarantine |
| Silver quarantine | `quarantine_patients` … `quarantine_billing` | append-only history with `_run_id`, `_detected_at`, `_dq_failure_reason` |
| Gold | 4 dimensions + 5 facts | `MERGE INTO` on each table's business key |

All Spark wiring (catalog, `S3FileIO`, jars, namespaces, MERGE/prune helpers) lives in one module — `scripts/lakehouse_io.py` — and every Spark script builds its session with `lh.build_spark(...)` instead of duplicating configs.

### Catalog configuration

The catalog is a REST catalog served by `apache/iceberg-rest-fixture`, declared as the `iceberg-rest` service in `docker-compose.yaml` (port `8181`, health endpoint `/v1/config`, catalog metadata persisted in a Docker volume):

```python
# scripts/lakehouse_io.py (abridged)
spark.sql.catalog.lakehouse               = org.apache.iceberg.spark.SparkCatalog
spark.sql.catalog.lakehouse.type          = rest
spark.sql.catalog.lakehouse.uri           = http://iceberg-rest:8181
spark.sql.catalog.lakehouse.warehouse     = s3://hmd-lakehouse/warehouse
spark.sql.catalog.lakehouse.io-impl       = org.apache.iceberg.aws.s3.S3FileIO
```

Environment variables: `ICEBERG_CATALOG` (default `lakehouse`), `ICEBERG_REST_URI`, `ICEBERG_WAREHOUSE`.

### Dependencies (pinned)

| Package | Version | Used by |
|---|---|---|
| `pyspark` | `3.5.0` | Iceberg + Spark runtime |
| `psycopg2-binary` | latest | Direct Neon connections (DAG health checks, bootstrap) |
| `boto3` | latest | S3 operations (DAG bucket verification) |
| `botocore` | latest | AWS error handling in DAG |
| `minio` | latest | MinIO S3 client |
| `requests` | latest | Power BI REST API |
| `python-dotenv` | latest | Environment variable loading |

The Iceberg and S3 jars are baked into the image by `Dockerfile:22-23` and loaded through `spark.jars`; `requirements.txt` covers the Python packages only.

> Static configs (`spark.sql.extensions`, catalog, S3A) must be set on the **builder** — `spark.conf.set()` after `getOrCreate()` does not apply them.

### Iceberg table maintenance

`scripts/07_iceberg_maintenance.py` runs as the `iceberg_maintenance` task in the DAG, after reconciliation and before the BI refresh:

```bash
python /opt/airflow/scripts/07_iceberg_maintenance.py                    # every namespace
python /opt/airflow/scripts/07_iceberg_maintenance.py --namespace bronze
python /opt/airflow/scripts/07_iceberg_maintenance.py --table gold.fact_billing
```

- `rewrite_data_files` — compacts the small files that incremental appends and MERGEs leave behind (fewer, larger files → faster scans);
- `expire_snapshots` — drops snapshots older than `--older-than-days` (default 7) while keeping the last `--retain-last` (default 5), so table metadata and orphaned data files do not grow without bound.

A failed procedure fails the task: the script has no catch-all, so a `rewrite_data_files` or `expire_snapshots` error stops `iceberg_maintenance` and turns the DAG run red.

Other flags: `--target-file-size-bytes` (compaction target, default 128 MiB), `--skip-rewrite`, `--skip-expire`.

The measured data sizes, what the 5-snapshot / 7-day expiry actually bounds, the Neon and Power BI free-tier limits, the nightly maintenance cost and the storage guardrail (`scripts/check_storage_budget.py`) are in [docs/COST_AND_RETENTION.md](docs/COST_AND_RETENTION.md).

### Time travel

| Capability | How to use |
|---|---|
| Snapshot time travel | `SELECT * FROM lakehouse.silver.appointments VERSION AS OF <snapshot_id>` |
| Timestamp time travel | `SELECT * FROM lakehouse.gold.fact_billing TIMESTAMP AS OF '2026-01-01 00:00:00'` |
| Snapshot history | `SELECT * FROM lakehouse.silver.appointments.snapshots` / `.history` |
| Schema evolution | `ALTER TABLE lakehouse.silver.appointments ADD COLUMN ...` |

Recorded demo output: [`docs/demos/iceberg_time_travel_demo.txt`](docs/demos/iceberg_time_travel_demo.txt)
(6 snapshots, snapshot ids, and a `VERSION AS OF` read returning the older rows).

### Schema evolution

`scripts/08_iceberg_schema_evolution_demo.py` proves the evolution path on a throwaway table (`lakehouse.silver._schema_evolution_demo`, dropped at the end): it writes two rows, runs `ALTER TABLE ... ADD COLUMN`, promotes `INT` → `BIGINT`, then reads the **pre-change snapshot** (which still has its old schema and rows) next to the current table (which has the new column, `NULL` on the old rows). Both operations are metadata-only — no data rewrite, no snapshot invalidation:

```bash
python /opt/airflow/scripts/08_iceberg_schema_evolution_demo.py
```

Recorded demo output: [`docs/demos/iceberg_schema_evolution_demo.txt`](docs/demos/iceberg_schema_evolution_demo.txt)
(before/after `ALTER TABLE ... ADD COLUMN`, the old snapshot still readable with its
2 rows and old schema).

The pipeline itself relies on the same mechanism: `lh.upsert_table` compares the DataFrame schema with the live table and rebuilds once when a column was added or removed, then resumes `MERGE INTO` on the next run.

`scripts/05_iceberg_time_travel_demo.py` walks through schema, snapshot history, data files and a previous snapshot; `scripts/06_iceberg_validation.py` re-checks row accounting, schema/lineage, data quality, the nine Gold tables, Iceberg metadata and that the maintenance procedures are callable.

## Gold Layer — Star Schema

**Table grain & responsibilities** — descriptive attributes live in dimensions, numeric events live in facts:

| Table | Type | Grain |
|---|---|---|
| `dim_patients` | dimension | one row per patient (`age`, `age_group`, `insurance_provider`...) |
| `dim_doctors` | dimension | one row per doctor (`specialization`, `hospital_branch`, `experience_level`) |
| `dim_treatments` | dimension | one row per treatment — descriptive only (**no `cost`**; treatment money lives in the facts) |
| `dim_date` | dimension | one row per calendar day |
| `fact_appointments` | fact | one row per appointment (`appointment_status`, `is_noshow`) |
| `fact_treatments` | fact | one row per treatment event (`treatment_cost`, `treatment_cost_status`, event date) |
| `fact_billing` | fact | one row per bill (`billed_amount`, `payment_method`, `payment_status`, `is_paid`) |
| `fact_billing_treatments` | fact | one row per bill (billed money only; treatment cost lives in `fact_treatment_financials`) |
| `fact_treatment_financials` | fact | one row per treatment with billing pre-aggregated (`total_billed_amount`, `treatment_cost`, `revenue_variance`) |

`revenue_variance = total_billed_amount - treatment_cost` is calculated in `fact_treatment_financials` and independently re-verified in the reconciliation script. Money lives only in the fact of its own grain: `fact_billing` and `fact_billing_treatments` carry `billed_amount`, while `fact_treatment_financials` pre-aggregates billing to `treatment_id` **before** the join and carries `treatment_cost` and `revenue_variance`. A bill-grain fact never carries treatment cost.

Both `fact_billing` and `fact_billing_treatments` exist on purpose at bill grain. `fact_billing` is the complete bill register: it keeps every bill (left join to treatments), carries `billing_status`, and is the table the money measures read (`Total Billed Amount`, `Collection Rate %`, `Outstanding Invoices Amount`). `fact_billing_treatments` is the same bill grain inner-joined to treatments, so it adds `appointment_id` and is kept for visuals that slice bills by treatment or appointment (such as the payment-method and payment-status charts, and `Active Doctors Count`). Both carry the same `billed_amount` for a bill whose treatment exists; a visual must read one of them, never both, or it counts billed money twice.

`fact_treatments` is produced and published to Neon like the other Gold tables, but it is not in the Power BI semantic model. Treatment cost and variance are reported from `fact_treatment_financials`, which holds the same `treatment_cost` at treatment grain.

### Gold layer as Iceberg tables

Gold is written to Iceberg (`lakehouse.gold.<table>`) with `MERGE INTO` on each table's business key instead of a full overwrite:

- Gold reads `lakehouse.silver.*` directly — there is **no Parquet mirror** anymore, so only one version of the truth exists;
- the first run creates the table; later runs MERGE only the keys this run touched (`silver._changed_keys` for the run id) and DELETE scoped keys that left the valid set;
- a schema change (for example a column removed from a dimension) triggers a single full reload, then `MERGE INTO` resumes;
- the Neon serving tables are published incrementally: only the keys this run touched are staged in `<table>__staging` and `MERGE`d into the serving table; the first run (or a schema change) loads the full table and runs `DROP` + `RENAME` in a single transaction, so Power BI never reads a half-written table.

```sql
-- time travel / snapshot inspection on the Gold layer
SELECT * FROM lakehouse.gold.fact_treatment_financials VERSION AS OF <snapshot_id>;
SELECT * FROM lakehouse.gold.fact_treatment_financials.snapshots;
```

### Incremental extraction (Bronze and Silver)

The source tables carry `updated_at timestamptz` (added by `scripts/migrations/001_raw_incremental_watermark.sql`, applied with `python scripts/apply_neon_migrations.py`), so Bronze no longer re-reads the whole source on every run:

- each run reads the source database clock once (`SELECT clock_timestamp() AT TIME ZONE 'UTC'`); with a stored watermark the extract window is `updated_at >= watermark AND updated_at < source clock`, so the window advances even when every source row shares one `updated_at`;
- `_source_updated_at` stays in Bronze, and incoming rows are anti-joined on `(_source_updated_at, _row_hash)` so a row already ingested in the window is not appended twice;
- the run clock captured before the extract is recorded in `lakehouse.bronze._watermarks` (append-only history) only after the Iceberg append succeeded — and also for a quiet table with zero new rows — so a failed write never moves it forward and the window never stalls;
- `raw.<table>.deleted_at` (added by `scripts/migrations/002_raw_soft_delete.sql` with a BEFORE DELETE trigger that fills it, bumps `updated_at` and cancels the delete) is the delete flag: a source DELETE arrives as an update in the normal window, Bronze appends the flagged row, Silver keeps `deleted_at`, and Gold and the Neon serving tables remove the deleted row. The delete cascade runs patients/doctors → appointments → treatments and stops there: billing rows survive under the unknown-member key `'-1'` (see Known Limitations);
- a table without `updated_at`, an inspection failure, or an empty watermark history falls back to a full extract instead of failing the run;
- Silver processes only the keys touched by the current Bronze `_ingestion_run_id` (`latest_bronze(..., run_id=...)`), prunes stale keys only inside that batch and records the touched keys in `silver._changed_keys`;
- Gold MERGEs only the keys recorded for the run and deletes scoped keys that left the valid set.

An unchanged run adds no rows to the Bronze data tables and no longer reprocesses history: an empty run-scoped batch skips Silver entirely, so no keys are re-merged and nothing beyond the date spine is republished to Neon. It is not free, though: Bronze writes one watermark row per table per run, Gold rebuilds and republishes dim_date every run, and the maintenance task still rewrites files.

## Orchestration

The Airflow DAG runs eight sequential tasks (executed by Celery workers via Redis), each gating the next on success:

1. **`pre_run_check`** — live connectivity check against Neon, MinIO health endpoint, target bucket, and the Iceberg REST catalog (`/v1/config`)
2. **`pyspark_extraction`** — Bronze ingestion (`lakehouse.bronze.*`)
3. **`data_quality_rules`** — Silver DQ Gateway (`lakehouse.silver.*`)
4. **`gold_transformations`** — star schema build (`lakehouse.gold.*` + incremental Neon publish)
5. **`reconciliation_checks`** — end-to-end key-level, value-level & financial reconciliation (fails the run on any mismatch)
6. **`iceberg_maintenance`** — `rewrite_data_files` + `expire_snapshots` across bronze/silver/gold
7. **`validate_gold_columns`** — checks that every semantic-model table and column exists in the Neon `public` Gold serving tables before the refresh
8. **`power_bi_refresh`** — triggers a Power BI Service dataset refresh via the REST API

A failure at any stage blocks every task downstream — a broken pipeline never silently reports success.

### Failure alerts

Airflow's built-in `email_on_failure` only sends mail when `SMTP_HOST`, `SMTP_PORT`, `SMTP_USER`, `SMTP_PASSWORD` and `SMTP_MAIL_FROM` are set; `.env.example` ships them empty, so by default no mail leaves. The DAG also has a webhook alert that needs only one variable:

- Set `ALERT_WEBHOOK_URL` in `.env` to a webhook URL that accepts a JSON POST with a `text` field — for example a Slack incoming webhook, a Mattermost incoming webhook or a Google Chat webhook. No paid service is needed.
- When a task fails for good (after its retries), `notify_failure` posts one JSON message. It contains the DAG id, the task id, the run id, the error type and message, and the task log URL (a link into the Airflow UI).
- When `ALERT_WEBHOOK_URL` is empty, the callback does nothing. If the webhook rejects the message or cannot be reached, the callback prints a warning and does not raise: the task error stays the reason the run is red.

To test the route after you set the variable:

```bash
docker compose exec airflow-worker python - <<'PY'
import importlib.util
spec = importlib.util.spec_from_file_location("dag", "/opt/airflow/dags/hmd_medallion_etl_pipeline.py")
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)
print(mod.notify_failure({}))
PY
```

`True` means the webhook accepted the test message; you will receive it in the channel behind the URL. `False` means the variable is empty or the POST failed, and the printed line names the HTTP status or the connection error.

The column guard fails closed: if a model table or column is absent from Gold, or the model
TMDL files cannot be read, the run stops at `validate_gold_columns` and `power_bi_refresh`
does not start. A partial model is never published.

## Power BI Dashboard

Three interactive pages, built on the Gold star schema — a branded header, a dedicated **Filters** panel (Hospital Branch, Payment Method, Insurance Provider, Treatment Type), KPI cards with visible labels and `$K` data labels, plus Refresh / Clear Filters controls:

### Page 1 — Executive Command Center Overview
![Executive Command Center](assets/dashboard_page1_executive.png)

### Page 2 — Financial Integrity & Billing Operations
![Financial Integrity](assets/dashboard_page2_financial.png)

### Page 3 — Operational Efficiency & Capacity Planning
![Operational Efficiency](assets/dashboard_page3_operational.png)

## Getting Started

**1. Configure environment**

Create a `.env` file in the repo root (it is git-ignored) with your own credentials — never commit real secrets. `.env.example` is shipped with empty values; copy the template and fill in your actual values:

Required variables: `NEON_HOST/PORT/DB/USER/PASSWORD`, `MINIO_ENDPOINT/ACCESS_KEY/SECRET_KEY`, `ICEBERG_CATALOG` / `ICEBERG_REST_URI` / `ICEBERG_WAREHOUSE` (defaulted in `docker-compose.yaml` to `lakehouse` / `http://iceberg-rest:8181` / `s3://hmd-lakehouse/warehouse`), `POSTGRES_USER/PASSWORD/DB` (Airflow metadata), `AIRFLOW_ADMIN_USERNAME` / `AIRFLOW_ADMIN_PASSWORD` (the UI account created by `airflow-init` — no default password is shipped, and `docker compose` refuses to start without it), `AIRFLOW_FERNET_KEY` (generate with `python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"`), and optionally `SMTP_*` for Airflow email alerts or `ALERT_WEBHOOK_URL` for a webhook alert on task failure (see [Failure alerts](#failure-alerts)).

For the automated Power BI refresh (`power_bi_refresh` task), set `POWERBI_TENANT_ID`, `POWERBI_CLIENT_ID`, `POWERBI_DATASET_ID`, and a delegated credential — **not** a service principal, which Power BI refuses on *My workspace* (`403 API is not accessible for application`):

- `POWERBI_REFRESH_TOKEN` — a delegated refresh token minted once with `python scripts/powerbi_device_login.py` (device-code flow; MFA is fine because a human is present). Azure AD rotates this token on every grant, so the DAG persists the newest value back to `.env` (mounted into the container) automatically.
- `POWERBI_USERNAME` + `POWERBI_PASSWORD` — ROPC password grant, only works when the account has no MFA / Conditional Access challenge. If both are set, `POWERBI_REFRESH_TOKEN` takes precedence.
- Leave `POWERBI_WORKSPACE_ID` **empty** so the request targets `https://api.powerbi.com/v1.0/myorg/datasets/{id}/refreshes` (My workspace; the free tier supports only My workspace). A non-empty value must be a GUID and switches to the group endpoint. `POWERBI_CLIENT_SECRET` is no longer used by the refresh task.

**2. Launch the stack**

```bash
docker compose up airflow-init   # one-time: migrates the metadata DB, creates the admin user
docker compose up -d
```

**3. Trigger the pipeline**

Open the Airflow UI at `http://localhost:8082` and sign in with `AIRFLOW_ADMIN_USERNAME` / `AIRFLOW_ADMIN_PASSWORD` from `.env` (the username defaults to `admin`), then trigger `hmd_medallion_etl_pipeline`.

**4. Connect Power BI**

`reports/Healthcare_Operational_Efficiency.pbip` uses Power BI's **native PostgreSQL connector** to read the Gold star schema from Neon Postgres (`public` schema). Server and database are model parameters — `pNeonServer` and `pNeonDatabase`, defined in `model.tmdl` — so a Neon endpoint change is a parameter edit rather than a rewrite of nine partition queries. There is no `Python.Execute` step and no local file path: the Power BI *Service* does not support either on refresh.

Publishing the corrected model is manual, because a semantic model cannot be deployed from this repo (the workspace has no Fabric capacity for the Fabric APIs, and neither `pbi-tools` nor `dotnet` is installed):

1. open the `.pbip` in Power BI Desktop and **Publish** it to **My workspace** — or, only if you set `POWERBI_WORKSPACE_ID`, to that workspace — overwriting the existing dataset;
2. in *Workspace → dataset → Settings → Data source credentials*, sign in to the `pNeonServer` PostgreSQL source with the Neon user and password.

Until step 2 is done the refresh API answers *"Unable to refresh the model because it references an unsupported data source"* — which is exactly what the `power_bi_refresh` task reports.

The automated refresh runs as the **dataset owner** using delegated auth (see Getting Started). Keep the Power BI *scheduled* refresh **off**: `power_bi_refresh` is the only refresh path. The Power BI schedule runs on its own clock and does not know about `reconciliation_checks` or `validate_gold_columns`, so a scheduled refresh could publish bad Gold to the dashboard even when the DAG run stopped before its refresh. Turn the schedule off once and check it with:

```bash
python scripts/powerbi_refresh_schedule.py --disable
python scripts/powerbi_refresh_schedule.py --show      # "enabled": false
```

Inspect recent refresh runs with `python scripts/powerbi_verify_refresh.py`. Both scripts keep the rotated refresh-token chain healthy by writing the new token back to `.env`.

## Reconciliation & Data Integrity

`04_reconciliation_checks.py` runs after Gold and before `iceberg_maintenance` and the BI refresh, and independently re-verifies (not just trusts) the pipeline. When `NEON_*` is configured, it includes the Neon serving-table checks; when it is not, those checks are skipped with one clear message while the remaining checks continue:

- **Bronze → Silver**: key-level accounting — every business key in the latest Bronze snapshot must be in Silver, or quarantined; row counts and money must balance against that key set
- **Silver → Gold**: row counts, key parity, per-key value checksums of the copied business columns (so a corrupted non-monetary value fails with the mismatching keys named) and financial sums must match exactly (zero tolerance — this join is lossless by construction)
- **Formula sanity**: `SUM(revenue_variance)` is independently recomputed as `SUM(billed_amount) - SUM(treatment_cost)` and compared against the stored value
- **Soft-deleted keys and the billing cascade**: a key marked `deleted_at` in Silver, and every row that points at it (patients/doctors → appointments → treatments; the cascade stops before billing), must be absent from its Gold tables and from the Neon `public.*` serving tables; a deleted patient's live bills must still be present in `fact_billing` and `fact_billing_treatments` (Gold and Neon) with `patient_id = '-1'`; otherwise the run fails

Any mismatch fails the Airflow task immediately, rather than allowing a silently incomplete dataset to reach the dashboard. The final gate before the refresh is `validate_gold_columns`, which checks that every semantic-model table and column exists in the Neon `public` serving tables.

## Tests

Run the unit suite locally (no MinIO, Neon or Docker needed — local Spark only):

```bash
pytest -m "not integration"
```

GitHub Actions runs the same command on every push and pull request (`.github/workflows/ci.yml`). Integration tests are marked `integration` and need the storage layer: the CI `integration` job brings up the storage layer (postgres, redis, MinIO and the Iceberg REST catalog — not the Airflow services), creates the warehouse bucket and runs `pytest -m integration`. It is the required status check on `main`.

---

## Known Assumptions & Limitations

- **Gross Margin shows $0.00**: The `revenue_variance` column shows zero for most records because the Neon PostgreSQL source database stores billing amounts exactly equal to treatment costs for the sample dataset used in this project. This is a *data quality issue* in the source layer, NOT a transformation bug. The transformations are correctly implemented to calculate `revenue_variance = billed_amount - treatment_cost` — the system returns zero because the source data already has zero variance.
  - **Root Cause**: The source dataset (likely generated for demo purposes) configures charges where `billing.amount = treatment.cost` for every transaction.
  - **Verification**: Run `python scripts/verify_billing_variance.py` (requires Docker) to confirm that the zero variance is already present in the Bronze/source layer, not introduced by `scripts/03_gold_transformation.py`.
  - **Recommended Fix**:
    1. Integrate a separate GL Revenue table with real pricing variance (contracts, insurance rebates, discounts).
    2. Generate synthetic realistic data where `billed_amount` has variance: `billed_amount = treatment_cost * uniform(0.7, 0.95) + random(-50, +100)`.
    3. Add a disclaimer in Power BI: "This dataset is used for pipeline demonstration only; gross margin = $0.00 is not realistic for production."
- **"Capacity Utilization"** is reported as actual doctor workload (appointments, completions, cancellations, no-shows) rather than a percentage against a fixed capacity, since the source data has no explicit daily-capacity target per doctor.
- **Power BI connectivity**: Power BI Desktop has no native connector for MinIO or generic S3-compatible storage. The Gold layer is therefore written twice — to MinIO (satisfying the lakehouse architecture requirement) and back to Neon Postgres, which is the serving layer Power BI reads through its native PostgreSQL connector. No local file export is produced, so there is no duplicate copy to keep in sync.

- **Deletes are soft deletes**: a normal `DELETE` on a `raw.*` table is cancelled by the `BEFORE DELETE` trigger from `scripts/migrations/002_raw_soft_delete.sql`, which sets `deleted_at` and bumps `updated_at`. The next DAG run carries the flagged row through Bronze and Silver. Deleting a patient or a doctor removes its row and its appointments and treatments from Gold and the Neon serving tables; `04_reconciliation_checks.py` fails if any of those keys is still present. **Billing survives a delete**: the cascade stops at treatments, because a bill is a financial record and historical revenue must not change retroactively. A live billing row of a deleted patient stays in `fact_billing` and `fact_billing_treatments` (Gold and Neon) with `patient_id = '-1'`, the same unknown-member sentinel the erasure path uses; its amount, dates and every other column stay exactly as they were. Such a billing row is attributed to the unknown member, not to a real patient, and `'-1'` is not a row in `dim_patients`. An update to a deleted row keeps `deleted_at`, so the row stays deleted. A hard delete that bypasses the trigger (`TRUNCATE`, or a delete with triggers disabled) still does not propagate, and Bronze and Silver keep the deleted row. Removing a person's PII from every layer is the manual runbook in [docs/ERASURE.md](docs/ERASURE.md), and that runbook publishes the change to Neon itself.

## Privacy and PII

| Layer | Holds | Reachable by |
|---|---|---|
| `raw.*` (Neon) | names, contact number, address, e-mail, insurance number | the source connection string |
| Bronze, Silver (Iceberg) | the same raw PII — the restricted zone | the Iceberg catalog |
| Gold (Iceberg + Neon `public.*`) | no names, no e-mail, no phone, no address, no insurance number; `birth_year`, not `date_of_birth` | Power BI |

Bronze and Silver are never published: only Gold tables are written to Neon
(`publish_to_neon_atomic` is called from the Gold script only). Nothing in this repository
contains patient data; the dashboard screenshots show branch names, surrogate ids and money only.

### Access separation

Access separation is enforced at the credential level, not inside this repository: one Neon
credential (`NEON_USER`) can read both `raw.*` (with PII) and `public.*` (serving), and one
MinIO / Iceberg REST credential can read every layer (`bronze`, `silver`, `gold`) and the
quarantine tables. The repo does not implement per-layer database roles, per-layer storage
credentials or a separate Power BI serving login.

Real separation would need a restricted Neon role for the serving layer with `USAGE` and
`SELECT` on `public.*` only (no access to the `raw` schema) and a separate Power BI login;
separate MinIO access keys and Iceberg REST catalog authorization per layer, so the serving
path cannot read `raw.*`, Bronze, Silver or quarantine. Until those roles exist, do not treat
the layers as isolated.

### Erasure

A normal `DELETE` in the source is a soft delete (see Known Limitations). Erasure removes a
person's PII completely, including the raw rows that Bronze and Silver keep: it is a
manual runbook ([docs/ERASURE.md](docs/ERASURE.md)), not a DAG task. Run
`python scripts/09_erase_patient.py <patient_id>`: it scrubs the patient's `raw.patients`
row (PII columns set to `NULL`, `deleted_at` set, `updated_at` bumped — so the next extract
cannot bring the PII back), deletes the patient from Bronze, Silver and `dim_patients`,
points fact rows at the `-1` sentinel so money totals survive, and publishes the change to
Neon. Then expire snapshots with `python scripts/07_iceberg_maintenance.py --older-than-days 0`
so time travel cannot restore the erased row. Snapshot expiration is irreversible.
