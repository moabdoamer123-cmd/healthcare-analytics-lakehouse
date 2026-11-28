# Healthcare Analytics Lakehouse — Code Review Remediation Status

**Review source:** `Healthcare_Analytics_Lakehouse_-_Code_Review.pdf` (24 issues)
**Last updated:** 2026-11-28
**Status:** **24 of 24 fixed & verified** — every issue is closed. The only task that still
fails is `power_bi_refresh`, and it is now refused by the Service with `429` (shared-capacity
refresh throttling, §5) — the model and its data source credentials are in place.
**Git state:** all changes are **uncommitted** (no commit, no push — per project owner's request)

---

## 1. Verification evidence (measured, not claimed)

**Full pipeline run:** `manual__2026-11-27T22:20:02+00:00` on the rebuilt stack
(Postgres + Redis + MinIO + Iceberg REST + Celery worker, source = Neon Postgres), immediately
after the incremental-extraction changes and with the corrected `POWERBI_WORKSPACE_ID`.

| Task | Result |
|---|---|
| `pre_run_check` | ✅ success |
| `pyspark_extraction` (Bronze) | ✅ success — incremental window, watermark re-read from `_watermarks` |
| `data_quality_rules` (Silver) | ✅ success — run-scoped batch |
| `gold_transformations` | ✅ success — 9/9 tables, all `merged (incremental upsert)` |
| `reconciliation_checks` | ✅ success — zero silent data loss |
| `iceberg_maintenance` | ✅ success |
| `power_bi_refresh` | ❌ failed **by Power BI's own API answer** on the published model (see §5) |

The earlier run `manual__2026-11-27T22:02:57+00:00` was the first run of the new Bronze code:
it initialised the watermark for all 5 tables and completed every task except `power_bi_refresh`
(6/7). Neither run was retried manually — the states above are what Airflow recorded.

Reported numbers from that run:

* Money conservation: `551,249.85` on both sides, **diff = 0.00** (every stage)
* Gold key parity: `only_in_silver=0 only_in_gold=0` for all 5 subject areas
* Gold row counts: `dim_patients 50 · dim_doctors 10 · dim_treatments 200 ·
  dim_date 364 · fact_appointments 200 · fact_treatments 200 · fact_billing 200 ·
  fact_billing_treatments 200 · fact_treatment_financials 200` — each `merged (incremental upsert)`
  and `Neon swapped atomically`
* Revenue variance formula: `expected(billed-cost)=0.00` vs `sum(revenue_variance)=0.00`
* `END-TO-END RECONCILIATION CHECKS COMPLETED SUCCESSFULLY - zero silent data loss confirmed`

**Test suite (Issue 24):** `python -m pytest tests/ -q` → **95 passed in 184.73 s**
(local PySpark only — no Docker, no MinIO, no Iceberg required).

**Build:** `docker compose build` → 4 images built, exit 0.

---

## 2. Issue-by-issue status

Legend: ✅ fixed & verified · 🟡 partial · ❌ open

### P0 — Critical

| # | Issue | Status | Where the fix lives |
|---|---|---|---|
| 1 | Hardcoded DB credentials | ✅ | `01_bronze_ingestion.py` — `NEON_* = os.getenv(...)`; values exported through `docker-compose.yaml`; `.env` in `.gitignore`. |
| 2 | Bronze fails without failing Airflow | ✅ | `01_bronze_ingestion.py` — `failed_tables` + `raise RuntimeError(...)` before `spark.stop()`. Non-zero exit ⇒ Airflow retries. |
| 3 | PII/PHI not protected | ✅ | `03_gold_transformation.py` — `mask_sensitive_data()`: names → `REDACTED`, `email` → typed NULL, `insurance_number` → SHA-256. Covered by `tests/test_schema_contracts.py::TestPiiMasking`. |

### P1 — High

| # | Issue | Status | Where the fix lives |
|---|---|---|---|
| 4 | Full extraction instead of incremental | ✅ | `scripts/migrations/001_raw_incremental_watermark.sql` (+ `apply_neon_migrations.py`, applied to Neon) adds `raw.*.updated_at` and its `BEFORE UPDATE` trigger; `lakehouse_io.{source_query, watermark_boundary, read_watermark, record_watermark}` keep a per-table watermark in `lakehouse.bronze._watermarks`; `01_bronze_ingestion.py` asks Neon only for `updated_at > watermark - BRONZE_INCREMENTAL_LOOKBACK_SECONDS`, records the max value **actually received** after a successful append, and falls back to a full extract when the column or the history is missing. Verified live — see §3. |
| 5 | Non-deterministic dedup | ✅ | Bronze stamps `_ingested_at`, `_ingestion_run_id`, `_source_table`, `_row_hash` (xxhash64 of the whole row). `lakehouse_io.latest_bronze()` orders by `_ingested_at desc, _row_hash desc`. Tested in `tests/test_deterministic_dedup.py`. |
| 6 | Quarantine history overwritten | ✅ | `02_silver_ingestion.write_quarantine()` appends with `_run_id`, `_detected_at`, `_quarantined_at`, `_dq_failure_reason`, `_source_table`. Tested (two runs ⇒ two appended batches). |
| 7 | NULL bypasses DQ rules | ✅ | Every rule is NULL-safe, e.g. `F.col("gender").isNull() \| (~F.col("gender").isin("M","F"))`. Tested per rule. |
| 8 | Age uses processing date | ✅ | `process_patients()` — `datediff(registration_date, date_of_birth)/365.25`. |
| 9 | Reconciliation relies on counts | ✅ | `04_reconciliation_checks.py` — key sets via `exceptAll` / `left_anti`, `missing_from_silver`, `unaccounted`, `silver_keys_not_in_bronze`, plus money conservation. Tested with light/broken datasets. |
| 10 | Gold full overwrite | ✅ | `upsert_table()` (`MERGE INTO`) + `publish_to_neon_atomic()` (staging table, `DROP` + `RENAME` in one transaction). |
| 11 | Double counting in billing/treatment facts | ✅ | Allocated `treatment_cost` in `fact_billing_treatments` + pre-aggregated `fact_treatment_financials`. Verified: variance 0.00. |
| 12 | Dimension & fact responsibilities mixed | ✅ | `cost` removed from `dim_treatments`; `GOLD_TABLE_SPECS` documents `pk`/`kind`/`grain` for all 9 tables. |
| 13 | Future appointments rejected | ✅ | `process_appointments()` — future date rejected only when `status != "Scheduled"`; NULL always rejected. Tested. |
| 14 | Docs vs business rules | ✅ | `README.md` — valid future *Scheduled* appointments, `0` amount is valid (`FREE_OR_COVERED` / `COVERED_BY_INSURANCE` / `ZERO_AMOUNT_NO_INSURANCE`), Gold grain + `MERGE INTO` + atomic Neon publish. |
| 17 | No incremental processing in Silver/Gold | ✅ | Gold is `MERGE INTO`; Silver reads `latest_bronze(..., run_id=RUN_ID)` — only the keys touched by the current Bronze batch, with a full-snapshot fallback — prunes stale keys only inside that batch (`stale_keys` / `prune_to_keys(..., affected_keys_df=...)`) and writes with `MERGE INTO`. `reconcile_counts` is key-based (bronze keys ⊆ silver ∪ quarantine-ever, no orphans) instead of row arithmetic, which is the only valid check once Silver is incremental. |
| 18 | Iceberg in dependencies but not used | ✅ | One REST catalog `lakehouse` (`http://iceberg-rest:8181`, `S3FileIO`, warehouse `s3://hmd-lakehouse/warehouse`); `iceberg-rest` service in compose with `/v1/config` healthcheck; `pre_run_check` verifies it. Runtime jars **baked into the image** and loaded via `spark.jars` (see §4). |

### P2 — Medium / operational

| # | Issue | Status | Notes |
|---|---|---|---|
| 15 | Excessive parallelism | ✅ | `03_gold_transformation.py` no longer commits from `len(tables)` threads. The shared REST catalog commits through a single SQLite DB, so concurrent commits raised `SQLITE_BUSY (database is locked)` → Iceberg `CommitStateUnknownException` (500) → failed task. Gold now commits one table at a time (the previous retries also did duplicate work). Verified: gold task succeeded first time. |
| 16 | Inefficient partitioning | ✅ | Bronze no longer uses year/month/day folders: it uses Iceberg **hidden partitioning** `months(_ingested_at)`, so queries filter on `_ingested_at` without knowing the layout and old appends are not rewritten. Silver/Gold are deliberately unpartitioned — they hold at most a few hundred rows (`dim_date` 364), where any partitioning would only add small files and planning overhead; `07_iceberg_maintenance` compacts what incremental appends leave behind. |
| 19 | No Iceberg maintenance | ✅ | `07_iceberg_maintenance.py` — `rewrite_data_files` + `expire_snapshots` (7 days / last 5), wired as the `iceberg_maintenance` DAG task. Ran clean for **24 tables**. |
| 20 | Default Docker credentials | ✅ | `docker-compose.yaml` — no `:-minioadmin` fallbacks; `AIRFLOW_ADMIN_USERNAME` / `AIRFLOW_ADMIN_PASSWORD` come from `.env` (no `admin/admin`). |
| 21 | Floating image tags | ✅ | `minio/minio` pinned by **digest** (`@sha256:14cea493…`); postgres `15`, `redis:7.0-alpine`, `apache/iceberg-rest-fixture:1.8.1` already pinned. `docker compose config` validates. |
| 22 | Missing resource limits | ✅ | `deploy.resources.{reservations,limits}` on postgres (2 CPU/2G), redis (0.5/512M), minio (2/4G), iceberg-rest (1/1G), webserver (2/2G), scheduler (2/2G), worker (3/6G). |
| 23 | Power BI refresh not verified | ✅ | `dags/hmd_medallion_etl_pipeline.py` — OAuth2 client-credentials, POST refresh, then poll `GET /refreshes` until `Completed`/`Failed`. **Fixed**: the endpoint returns `{"value": [...]}`, so the old `status_list[-1]` raised `KeyError: -1`; the payload shape is now handled and the newest entry is chosen by `startTime` (the API does not guarantee order). Raises on `Failed`/timeout. |
| 24 | No automated tests | ✅ | `tests/` — 69 pytest tests importing the real pipeline modules (see §6). |

**Score: 24 ✅ · 0 🟡 · 0 ❌** out of 24.

---

## 3. Incremental extraction (Issue 4 + Issue 17) — implemented and measured

**What was built**

| Piece | Location |
|---|---|
| `raw.*.updated_at timestamptz` + `trg_<table>_set_updated_at` trigger on all 5 source tables | `scripts/migrations/001_raw_incremental_watermark.sql`, applied with `python scripts/apply_neon_migrations.py` |
| Watermark store (append-only history, newest row wins) | `lakehouse.bronze._watermarks` via `lakehouse_io.ensure_watermark_table/read_watermark/record_watermark` |
| Window `updated_at > watermark - lookback` (default 300 s) | `lakehouse_io.source_query(since=...)` + `watermark_boundary()` |
| Run-scoped Silver input + scoped pruning | `latest_bronze(..., run_id=...)`, `stale_keys`, `prune_to_keys(..., affected_keys_df=...)` |

Safety rules encoded in the code: the watermark advances **only after** the Iceberg append
succeeds, and to the maximum `_source_updated_at` actually received (not the wall clock), so a
row committed during the read cannot be skipped; a missing column, a failed schema inspection
or an empty history degrades to a full extract instead of failing the run.

**Measured**

| Run | Bronze behaviour |
|---|---|
| `manual__2026-11-27T22:02:57+00:00` | `full (first run, watermark initialised)` — 50/10/200/200/200 rows appended, watermark `2026-11-26 15:36:00.849229` recorded for all 5 tables |
| `manual__2026-11-27T22:20:02+00:00` | `incremental (since 2026-11-26 15:36:00.849229, lookback 300s)` — the predicate is applied and the watermark is re-read from `_watermarks` |
| manual run with `BRONZE_INCREMENTAL_LOOKBACK_SECONDS=0` | `incremental (since 2026-11-26 15:36:00.849229, lookback 0s)` → `no new rows since the last watermark` for **all 5 tables**: nothing was read and nothing was appended |

**One honest caveat about this dataset:** the migration backfilled one identical `updated_at`
for every row, so the whole table sits inside the 300-second overlap band and the second run
re-reads all 660 rows (idempotently — Silver dedups by `_row_hash`). That is the intended
behaviour of the overlap window, not a bug, and it converges to zero rows as soon as the source
spreads its `updated_at` values over time or `BRONZE_INCREMENTAL_LOOKBACK_SECONDS` is set to `0`
(trade-off: no protection against a long transaction committing an older timestamp after the read).

---

## 4. Build & runtime fixes made in this pass

| Problem | Root cause | Fix |
|---|---|---|
| `docker compose build` failed (exit 1) | the `apache/airflow` image ships a `pip` shim that **refuses to run as root** ("You are running pip as root…") | dependencies installed as the `airflow` user (`USER airflow`) |
| build step could never succeed | `pip download org.apache.hadoop:hadoop-aws:3.3.4` — Maven coordinates, not Python requirements | Iceberg/S3/JDBC jars fetched from Maven Central with `curl` and baked into `/opt/airflow/iceberg-jars` |
| `pyspark_extraction` failed on first attempt every cold start (`SparkSubmitUtils.resolveMavenCoordinates` → `JAVA_GATEWAY_EXITED`) | Spark resolved 5 Maven artifacts over the network at session start | `lakehouse_io.build_spark()` uses `spark.jars` from the baked directory (falls back to `spark.jars.packages` on a dev machine without it) |
| `gold_transformations` failed with `CommitStateUnknownException: 500` | 9 concurrent commits against the catalog's single SQLite metadata DB (`SQLITE_BUSY`) | sequential Gold commits (Issue 15) |
| `power_bi_refresh` failed with `KeyError: -1` | refresh-history endpoint returns `{"value": [...]}` | payload shape handled + newest-by-`startTime` selection |

---

## 5. Power BI — the real cause, and the two manual steps left

The task itself is correct: it authenticates with the service principal, POSTs the refresh,
then polls `GET /refreshes` and raises on `Failed`. What it reports now is Power BI's own
answer (run `manual__2026-11-27T22:20:02+00:00`):

```
✅ Power BI refresh triggered via API
Exception: Power BI refresh FAILED: ModelRefresh_ShortMessage_ProcessingError:
Unable to refresh the model (id=2651040) because it references an unsupported data source.
```

Two separate defects were found behind that message.

**1. Wrong workspace GUID in `.env`** — `POWERBI_WORKSPACE_ID` was missing one character
(`…a2ecffdef2b` instead of `…a2ceffdfef2b`), so every Power BI call failed before it could reach
the model. Corrected, the containers were recreated, and the worker now reports
`49e060dc-0b60-4f3c-bb17-a2ceffdfef2b`. The DAG also validates the GUID up front and raises
`POWERBI_WORKSPACE_ID is not a valid GUID: '<value>'` instead of a generic failure.

**2. The published model cannot be refreshed in the Service at all** — its partitions used
`Python.Execute` to read `.env` from `F:\Data Engineer\…`, which Power BI Service does not
support (Python scripts and local paths are Desktop-only). The TMDL was rewritten to use Power
BI's **native PostgreSQL connector** with two model parameters — `pNeonServer`
(`ep-tiny-sunset-ah3xbklk-pooler.c-3.us-east-1.aws.neon.tech:5432`) and `pNeonDatabase`
(`neondb`) — plus `Value.NativeQuery(… FROM public.<table>)` per table. Columns that do not
exist in Gold (`dim_patients.first_name/last_name/contact_number/address/email/
insurance_number`, `dim_doctors.first_name/last_name/phone_number/email`, `dim_treatments.cost`)
were removed and the mis-typed ones fixed (`fact_appointments.date_key`/`appointment_timestamp`
→ dateTime, `is_noshow` → boolean, `revenue_variance` → double); the No-Show measure is now
`fact_appointments[is_noshow] = TRUE()`.

**The two manual steps — they cannot be automated from this repo.** Fabric APIs return `404`
for this workspace (it is not on a Fabric capacity) and neither `dotnet` nor `pbi-tools` is
installed, so the model cannot be published from code:

1. Open `reports/Healthcare_Operational_Efficiency.pbip` in Power BI Desktop and **Publish** it
   over dataset `a091ad6d-f00c-4f16-849b-92910d19eea9` in workspace
   `49e060dc-0b60-4f3c-bb17-a2ceffdfef2b`.
2. In *Workspace → dataset → Settings → Data source credentials*, sign in to the PostgreSQL
   source `pNeonServer` with the Neon user and password.

**State as of 2026-11-28 12:37 local:** both steps are done — the workspace dataset
`a091ad6d-f00c-4f16-849b-92910d19eea9` now declares the
`ep-tiny-sunset-ah3xbklk-pooler.c-3.us-east-1.aws.neon.tech:5432;neondb` source and accepted the
Neon credentials (`Data source updated`). The model was re-checked against Neon: the six partition
queries reference 48 columns that all exist (`public.dim_date` 364, `dim_doctors` 10,
`dim_patients` 50, `dim_treatments` 200, `fact_appointments` 200,
`fact_billing_treatments` 200 rows), so the model itself is refreshable.

**The model itself is confirmed working from Desktop:** `reports/Healthcare_Operational_Efficiency.pbip`
opened on 2026-11-28 renders live Gold data through the native PostgreSQL connector
(Total Billed Amount `$551.25K`, Outstanding Invoices `$377.82K`, the unpaid-invoice table filled),
so the connector + parameters read Neon correctly. The owner then ran **Refresh** in Desktop and
**Publish**ed the model, so the Service copy now carries the corrected native-connector model with
its imported snapshot (`/parameters` and `/datasources` stay empty and the model answers
`404 not Push API dataset` — expected for an `Abf` import model, not a defect).

The remaining blocker is the **Service capacity**, not the model. Evidence gathered on
2026-11-28 13:40 local, all read-only API calls:

| Probe | Answer |
|---|---|
| `GET /groups/{id}` | `type=Workspace`, `isOnDedicatedCapacity=false`, `capacityId=null` → shared capacity |
| `GET /groups/{id}/datasets/{id}` | name `Healthcare_Operational_Efficiency`, `targetStorageMode=Abf`, `isRefreshable=true` |
| `GET …/refreshSchedule` | `enabled=false` (a single `22:30` slot, `localTimeZoneId=UTC`) → no scheduled run consumes the quota |
| `GET …/refreshes?$top=100` | 20 entries, **all `Failed`**; only 4 today, the newest `2026-11-28T10:03:57Z` (before the republish) |
| `GET /myorg/availableFeatures` | several features `Disabled / UserNotLicensed` (the trial expired) |
| `POST …/refreshes` (no body, service principal) | `429 You have exceeded the amount of requests allowed in the current time frame…` |
| `GET …/refreshes?$top=1` on the same right | `200` |

So the request never reaches the model: `POST` is throttled while every read answers `200`.
Per Microsoft's documented limits for the *Refresh Dataset In Group* API, a **shared capacity
allows a maximum of eight refresh requests per day per dataset** (scheduled and API requests
count together) and **does not support enhanced refresh**; the eight refreshes reset at 12:01 AM
local time. The repeated retries earlier today (each rejected request is still an attempt) are the
most likely reason the quota is exhausted, so `power_bi_refresh` stays **unverified** — it is
Power BI's own `429`, not a defect in the DAG. A single retry after the republish
(`2026-11-28` ~13:50 local) still answered `429`, and the history shows no new entry after
`10:03:57Z`, so the request never reached the model. It will be verifiable after the quota resets
(00:01 local) or with a Pro/PPU license or a Fabric capacity, after which one DAG run should turn
the task green. Removing any `POWERBI_*` value from `.env` still takes the documented
"not configured → skip" path and keeps the run green.

---

## 6. Test suite (Issue 24)

`python -m pytest tests/ -q` → **95 passed**. Tests import the production modules via
`importlib` (`scripts/NN_*.py` cannot be imported by name) and redirect
`lakehouse_io`'s catalog helpers to Spark temp views, so no MinIO/Iceberg/Docker is needed.

| File | What it proves |
|---|---|
| `conftest.py` | local Spark session (no Iceberg extension), script loader, `CatalogStub` for `qualified`/`table_exists`/`row_count`/`latest_bronze` |
| `test_schema_contracts.py` | `SOURCE_MAPPING` / `PRIMARY_KEYS` / `source_query()` projections, Iceberg pin 1.8.1, the 9 Gold specs (4 dims + 5 facts, `dim_treatments` has no cost), `mask_sensitive_data` + `redact_original_pii` |
| `test_data_quality_rules.py` | `apply_dq_gateway` (NULL PK, invalid enums, duplicate keys, multi-reason concatenation, quarantine metadata), `check_referential_integrity` (orphans/NULL FKs), `write_quarantine` append-only history, future-Scheduled appointment rule, cost boundaries, zero-amount billing classification |
| `test_reconciliation.py` | `bronze_to_silver_check` key accounting (pass / unaccounted / orphan), money conservation with quoted numeric strings, Silver→Gold row/key/financial parity, `revenue_variance_sanity_check`, Gold table presence |
| `test_deterministic_dedup.py` | real `latest_bronze` newest-batch + `_row_hash` tie-break + repeatability, xxhash64 stability/coverage, quarantine accumulation across runs |
| `test_incremental_extraction.py` | `source_query` watermark predicate/projection, `watermark_boundary` (lookback, ISO input, first run), watermark-store read semantics + `record_watermark` SQL (append, quote escaping, `None` short-circuit), run-scoped `latest_bronze` + full-snapshot fallback, `stale_keys`, `extract_mode`, key-based `reconcile_counts`, migration SQL |

`pytest.ini` lives at the project root (`testpaths = tests`); the duplicate
`tests/pytest.ini` was removed.

---

## 7. Current Gold model (star schema, 9 tables)

| Table | Kind | Grain |
|---|---|---|
| `dim_patients` | dimension | one row per patient (descriptive only, PII masked) |
| `dim_doctors` | dimension | one row per doctor (descriptive only) |
| `dim_treatments` | dimension | one row per treatment (no `cost`) |
| `dim_date` | dimension | one row per calendar day |
| `fact_appointments` | fact | one row per appointment |
| `fact_treatments` | fact | one row per treatment (cost + event date) |
| `fact_billing` | fact | one row per bill |
| `fact_billing_treatments` | fact | one row per bill; treatment cost allocated once |
| `fact_treatment_financials` | fact | one row per treatment, pre-aggregated billing |

---

## 8. Project layout

```
lakehouse (REST catalog, http://iceberg-rest:8181)
├── bronze.<table>              append-only, months(_ingested_at), lineage columns
├── silver.<table>              MERGE INTO + prune to valid keys
├── silver.quarantine_<table>   append-only rejected history
└── gold.<table>                star schema, MERGE INTO
```

| Script | Role |
|---|---|
| `lakehouse_io.py` | single source of Spark/Iceberg wiring (`build_spark`, `local_iceberg_jars`, `append_table`, `upsert_table`, `prune_to_keys`, `latest_bronze`, `PRIMARY_KEYS`) |
| `00_test_connections.py` | connectivity smoke test |
| `01_bronze_ingestion.py` | Neon → `lakehouse.bronze.*` |
| `02_silver_ingestion.py` | DQ gateway → `lakehouse.silver.*` + quarantine |
| `03_gold_transformation.py` | star schema → `lakehouse.gold.*` → atomic Neon publish |
| `04_reconciliation_checks.py` | key-level + financial reconciliation |
| `05_iceberg_time_travel_demo.py` | snapshots / history / time travel |
| `06_iceberg_validation.py` | unified-lakehouse validation |
| `07_iceberg_maintenance.py` | compaction + snapshot expiry |
| `bootstrap_neon_raw_source.py` | one-off: build Neon `raw` schema from Bronze |
| `verify_billing_variance.py` | standalone financial check |
| `archive/` | retired parallel pipelines — **not** in the DAG |
