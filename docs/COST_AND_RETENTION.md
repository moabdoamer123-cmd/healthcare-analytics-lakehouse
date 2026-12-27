# Cost and Retention

What this lakehouse stores, what it costs to run, how long history is kept, and
where the free-tier walls are. Every number is either **measured** from this
repository's running stack on **2026-12-27** or **derived** with the formula and
assumption written next to it. Nothing here is a guess presented as a measurement.

| Term | Meaning in this document |
|---|---|
| MiB / GiB | 1 MiB = 1,048,576 bytes; 1 GiB = 1,024 MiB |
| measured | Read from Neon, the Iceberg catalog (MinIO) or the Airflow metadata DB on 2026-12-27 |
| derived | Calculated from a measured number plus a stated assumption |

Reproduce the measurements:

```sql
-- Neon: database size and table sizes (read-only)
SELECT pg_database_size(current_database());
SELECT count(*) FROM raw.patients;
SELECT pg_total_relation_size('public.dim_patients');
```

```sql
-- Iceberg: rows, data files and bytes of the current snapshot (Spark SQL)
SELECT count(*) FROM lakehouse.bronze.patients;
SELECT count(*), sum(file_size_in_bytes) FROM lakehouse.bronze.patients.files;
SELECT count(*) FROM lakehouse.bronze.patients.snapshots;
```

```bash
# Neon storage guardrail (read-only; prints used / limit / headroom)
python scripts/check_storage_budget.py
```

## 1. Measured baseline (2026-12-27)

### Bronze — `lakehouse.bronze.*` (append-only)

| Table | Rows | Data files | Data bytes | Bytes / row |
|---|---:|---:|---:|---:|
| `patients` | 49 | 1 | 7,418 | 151 |
| `doctors` | 10 | 1 | 5,057 | 506 |
| `appointments` | 200 | 1 | 7,400 | 37 |
| `treatments` | 200 | 1 | 7,106 | 36 |
| `billing` | 200 | 1 | 7,521 | 38 |
| **data sub-total** | **659** | **5** | **34,502** | **52** |
| `_watermarks` | 40 | 1 | 2,131 | 53 |
| **Bronze total** | **699** | **6** | **36,633** | |

`doctors` shows 506 bytes per row only because the table is 10 rows and each
Parquet file carries fixed metadata; its rows are not that large.

### Silver, Gold and the whole lakehouse

| Layer | Tables | Rows | Data bytes | Notes |
|---|---:|---:|---:|---|
| Bronze | 6 | 699 | 36,633 | 5 data tables + `_watermarks` |
| Silver | 12 | 5,322 | 65,373 | 5 tables, 3 non-empty quarantine tables, `_changed_keys` (4,615 rows, 5,625 bytes), empty `_change_log` |
| Gold | 9 | 1,599 | 38,892 | 364 `dim_date` rows + 1,235 dimension/fact rows |
| **Total** | **27** | **7,620** | **140,898** (137.6 KiB) | current-snapshot data files; Iceberg metadata/manifests are extra |

Largest Gold tables: `fact_treatment_financials` 196 rows / 5,850 bytes,
`fact_billing_treatments` 196 / 5,242, `fact_billing` 196 / 5,213,
`fact_treatments` 196 / 5,115. Silver: `appointments` 196 / 9,327,
`billing` 196 / 8,768, `treatments` 196 / 8,377, `patients` 49 / 7,809,
`doctors` 10 / 5,097.

### Neon — measured `pg_database_size`

| Item | Measured | Notes |
|---|---:|---|
| Whole Neon database | 18,341,888 bytes = **17.49 MiB** | includes other tables in the same project and system catalogs |
| `raw.*` (5 source tables) | 180,224 bytes = **176 KiB** | 660 rows: 50 patients, 10 doctors, 200 each appointments / treatments / billing |
| `public.*` — our 9 Gold serving tables | 655,360 bytes = **640 KiB** | 1,599 rows; includes table pages, indexes and TOAST |
| Other `public.*` tables (not this pipeline) | remainder ≈ **17.5 MB** | 17 other public tables plus catalogs, by subtraction |

`pg_total_relation_size` is the on-disk size of a table (heap + indexes + TOAST),
so our serving tables average about **410 bytes per row** (655,360 / 1,599).

### Airflow task durations — measured (scheduled runs, 2026-12-24 to 2026-12-26)

| Task | Seconds | Notes |
|---|---:|---|
| `pre_run_check` | 3.0 – 3.9 | |
| `pyspark_extraction` | 38.7 – 45.4 | Bronze |
| `data_quality_rules` | 26.3 – 37.1 | Silver |
| `gold_transformations` | 162.4 – 175.6 | Gold + Neon publish |
| `reconciliation_checks` | 19.6 – 26.3 | |
| `iceberg_maintenance` | 21.4 – 24.7 | `rewrite_data_files` + `expire_snapshots` over 27 tables |
| `validate_gold_columns` | 2.6 – 3.5 | |
| `power_bi_refresh` | 34.8 – 35.2 | includes waiting for the Power BI refresh |

Sum of the eight tasks on the 2026-12-26 scheduled run: **322.9 s ≈ 5.4 minutes**.

## 2. How Bronze grows

Bronze is append-only: every new version of a source row is appended as a new
row and never updated or deleted. The history measured today is one full load:

| Source table | Rows in the only recorded Bronze run (`proof_run_full_20261224`) |
|---|---:|
| `patients` | 49 |
| `doctors` | 10 |
| `appointments` | 200 |
| `treatments` | 200 |
| `billing` | 200 |
| **Total** | **659** |

Every run also appends **5 watermark rows** (one per source table):
`lakehouse.bronze._watermarks` holds 40 rows today = 5 tables × 8 runs, at
2,131 bytes / 40 = 53 bytes per row.

**Rows per run, normal (incremental) operation:** only rows whose `updated_at`
or `deleted_at` moved into the window since the last watermark. The repository
contains no production change feed and only one full extract, so the daily
change volume **cannot be measured from the repo**. It is an assumption:

> **Assumption:** each day, **1 %** of the source rows change
> (≈ 6.6 rows/day at the current 660 source rows).

**Formula (derived):**

```
data rows per day   = p × N_source                     (p = daily change fraction, N_source = 660)
data rows per year  = N_source + 365 × p × N_source
bytes per year      = initial_bytes + 365 × p × Σ(count_t × bytes_per_row_t)
                        + 365 × 5 × 53 bytes           (5 watermark rows per run)
```

With **p = 1 %** and the measured bytes/row:

| Table | Rows/day | Rows after 1 year | Bytes/year at measured bytes/row |
|---|---:|---:|---:|
| `patients` | 0.50 | ≈ 232 | ≈ 27.6 KB |
| `doctors` | 0.10 | ≈ 47 | ≈ 18.5 KB |
| `appointments` | 2.00 | ≈ 930 | ≈ 27.0 KB |
| `treatments` | 2.00 | ≈ 930 | ≈ 26.3 KB |
| `billing` | 2.00 | ≈ 930 | ≈ 27.7 KB |
| Data sub-total | 6.6 | ≈ 3,069 | ≈ 127 KB |
| `_watermarks` | 5.0 | ≈ 1,825 | ≈ 97 KB |
| **Bronze after 1 year** | | **≈ 4,894 new rows** | **≈ 224 KB added** (0.25 MB with today's 34.5 KB) |

The projection scales linearly with the assumption: at 10 % daily change it is
about 1.3 MB/year of data. File overhead is on top: each daily append creates at
least one new Parquet file per changed table (a few KB each), and compaction
merges those small files back down to one. At this data volume Bronze growth is
not a storage risk for either MinIO or Neon.

## 3. Snapshot expiry as configured now

`scripts/07_iceberg_maintenance.py` runs as the daily `iceberg_maintenance`
task with the defaults:

- `expire_snapshots` — `retain_last = 5`, `older_than = now − 7 days`
- `rewrite_data_files` — `min-input-files = 2`, target file size 128 MiB
  (`134,217,728` bytes)

**What it actually bounds:** snapshots **older than 7 days** are dropped, except
the newest 5 snapshots per table. Snapshots **younger than 7 days are all kept**,
so it bounds the **age** of history, not the number of snapshots inside the
7-day window.

Measured snapshot counts today: `bronze._watermarks` 48,
`silver._changed_keys` 47, `silver.appointments` / `billing` / `treatments` 13,
`silver.quarantine_*` 12, `gold.dim_patients` 11, other Gold tables 9–10,
Bronze data tables 1–2. They are all above 5 because every snapshot in the
catalog is younger than 7 days (tables were built on 2026-12-24 and measured on
2026-12-27); expiry has not dropped any yet.

What follows from the setting:

- Time travel (`VERSION AS OF` / `TIMESTAMP AS OF`) works for everything from
  the last 7 days, plus the newest 5 snapshots of each table.
- With one successful run per day, roughly **7–10 snapshots per table** survive.
  Retries and manual runs add more inside the 7-day window — there is no count
  cap there.
- When a snapshot expires, data files referenced only by that snapshot are
  deleted, so old compacted copies are released.
- **Derived worst case at current size:** if every table kept 8 copies of
  rewritten files, storage is about 8 × 140,898 bytes ≈ **1.1 MB** across the
  whole lakehouse. Nothing about the current retention setting is expensive at
  this volume.

## 4. Neon free tier

Neon Free plan limits (checked December 2026,
[neon.com/docs/introduction/plans](https://neon.com/docs/introduction/plans),
[neon.com/faqs/free-plan-limits-and-quotas](https://neon.com/faqs/free-plan-limits-and-quotas)):

| Limit | Free plan |
|---|---|
| Postgres storage | **1 GB per project** (1 GB per branch; raised from 0.5 GB in October 2026), 20 GB across all projects |
| Compute | 100 CU-hours per project per month, scales to zero after 5 idle minutes |
| Public egress | 5 GB per project per month |
| Branches | 10 per project |
| Instant restore | 6 hours (1 GB of change history) |

**What happens when storage is reached:** the 1 GB cap is enforced on the branch.
Once the branch reaches it, operations that need more space — `INSERT`, `UPDATE`,
`CREATE INDEX`, some `CREATE TABLE` — fail with
`could not extend file because project size limit (1024 MB) has been exceeded`.
Reads (`SELECT`) and `DELETE` / `TRUNCATE` / `DROP` / `VACUUM` still work, so
space can be freed. There is no overage billing on the Free plan. Using up the
monthly CU-hours or egress suspends the project's compute until the next billing
cycle.

**Headroom today (measured):**

| Item | Size | Share of 1 GiB cap |
|---|---:|---:|
| Whole Neon database | 17.49 MiB | **1.71 %** |
| `raw.*` + our `public.*` serving tables | 176 KiB + 640 KiB = 816 KiB | 0.08 % |
| Headroom to the cap | 1,055,399,936 bytes ≈ **1.006 GB** | 98.29 % |

**Growth formula:** at the measured 410 bytes per serving row, the 1 GiB cap
would hold roughly `1 GiB / 410 B ≈ 2.6 million` serving rows of today's shape
(ignores fixed per-table page overhead and ignores `raw.*`). The pipeline itself
uses well under 0.1 % of the cap; the database size is dominated by the other
tables in the same Neon project.

**Compute (derived, not measured):** Neon bills CU-hours while compute is awake.
At the smallest 0.25 CU size and roughly 6 active minutes per daily run:
`0.25 CU × (6 / 60) h × 30 days ≈ 0.75 CU-hours/month`, against 100 CU-hours
included. Neon does not expose the exact active time in this repo, so treat this
as an estimate built from the measured Airflow task durations (≈ 5.4 minutes per
run).

## 5. Power BI free-tier limits that apply here

Fabric (Free) license limits (checked December 2026,
[feature availability by license type](https://learn.microsoft.com/en-us/power-bi/fundamentals/service-features-license-type),
[configure scheduled refresh](https://learn.microsoft.com/en-us/power-bi/connect-data/refresh-scheduled-refresh),
[REST API refresh dataset](https://learn.microsoft.com/en-us/rest/api/power-bi/datasets/refresh-dataset)):

| Limit | Free / shared capacity |
|---|---|
| Scheduled refreshes | **up to 8 per day per semantic model** |
| API refreshes | On shared capacity, a maximum of **8 refresh requests per day**, *including* scheduled refresh — API and schedule share one quota |
| Workspace | Free license works in **My workspace** only; no publishing to shared workspaces, no sharing with other users |
| Semantic model size | **1 GB** |
| Refresh duration | Each refresh must finish within **2 hours** on shared capacity |

**Where the DAG's refresh competes with them:** the DAG runs `@daily`, so the
`power_bi_refresh` task starts **one API refresh per day = 1 of the 8/day quota**
(measured duration 34.8–35.2 s). Because API and scheduled refreshes share the
same 8 requests/day, the dataset's own schedule must stay off: it is **disabled**
now (`python scripts/powerbi_refresh_schedule.py --show` returns `"enabled":
false`), so it spends no request and `power_bi_refresh` is the only refresh path.
Retries also spend from the quota: `default_args` sets `retries: 3`, so one failed
refresh task can issue up to 4 refresh requests in a day (1 + 3 retries). Failed
requests count too: the recorded `proof_run_incremental_20261224` run shows a
failed `power_bi_refresh` after 508.5 s. Worst case inside this repo with the
dataset schedule off: **4 API attempts (1 run + 3 retries) = 4 of 8 in a day**.
`powerbi_verify_refresh.py` only reads refresh history and does not start a
refresh.

**Model size:** the semantic model imports the Neon `public` Gold serving
tables. Those measured 640 KiB / 1,599 rows in total (and `fact_treatments` is
not in the model), against the 1 GB model limit. The measured serving copy is an
upper bound; the real model size is set at refresh from the rows it imports.

## 6. Nightly `rewrite_data_files` cost in relative terms

`iceberg_maintenance` runs over every table in every namespace. Measured
2026-12-27: **27 tables** (6 Bronze + 12 Silver + 9 Gold), so each night makes
**27 `rewrite_data_files` calls and 27 `expire_snapshots` calls**.

- **Measured wall time:** 21.4 – 24.7 s for the whole task on the three
  scheduled runs (the task starts its own Spark session, so part of that is
  fixed startup time; the repo has no breakdown between startup and procedure
  calls, so that split cannot be measured here).
- **Data volume it can rewrite:** all current data files across all 27 tables
  total 140,898 bytes = **137.6 KiB**, which is **0.10 %** of one 128 MiB target
  file.
- **No-op nights:** `min-input-files` is 2, and every table today holds 0 or 1
  data file, so `rewrite_data_files` reports "nothing to compact" — the cost is
  metadata checks only. A table gains a file per append, so after a few days the
  procedure rewrites a handful of tiny files into one.
- **Relative cost:** rewriting 137.6 KiB against a 128 MiB target size is
  negligible in I/O and CPU terms; the nightly task cost is dominated by fixed
  Spark/procedure overhead, not by data volume.

**Is daily justified at this data volume?** Yes, mainly because of
`expire_snapshots`: it is what enforces the 7-day retention bound and reclaims
old data files. `rewrite_data_files` on the same nightly schedule is effectively
free here and stops small-file pile-up in Bronze. If metadata-only nights ever
become a concern, `--skip-rewrite` is safe to use on most days at this volume;
`expire_snapshots` should keep running daily (or at least weekly) so the
retention bound stays true.

## 7. Guardrail

**`scripts/check_storage_budget.py`** is the concrete storage check. Thresholds:

| Level | Threshold | Meaning |
|---|---|---|
| OK | below 70 % of 1 GiB (below 716.8 MiB) | measured 17.49 MiB = 1.71 % → OK |
| WARN | 70 % – 90 % (716.8 – 921.6 MiB) | prints a warning, exit code stays 0 |
| FAIL | 90 % and above (921.6 MiB and above) | exit code 1; the Free plan wall is close |

Why these numbers: the Neon Free plan fails writes at 100 % (1 GiB), so WARN at
70 % leaves room to act and FAIL at 90 % leaves a 10 % margin before the next
write hits the wall. The limit and the fractions can be overridden with
`NEON_STORAGE_LIMIT_BYTES`, `NEON_STORAGE_WARN_FRACTION` and
`NEON_STORAGE_FAIL_FRACTION`.

- The script is **read-only**: one `SELECT pg_database_size(current_database())`,
  then it prints `used / percent / headroom`.
- Measured output on 2026-12-27:

  ```
  ✅ Neon storage guardrail: OK — used=17.49 MiB (1.71% of 1024 MiB), headroom=1006.5 MiB
  ```

- It is also called from `04_reconciliation_checks.py` inside the daily
  `reconciliation_checks` task (task order unchanged): the same thresholds
  produce a PASS at OK/WARN and **fail the run at FAIL**. That task runs after
  `gold_transformations`, so the guardrail **does not prevent Gold from writing
to Neon in the same run**. What it does at FAIL is stop the remaining tasks
  (`iceberg_maintenance`, `validate_gold_columns` and `power_bi_refresh`), fail
  the run and raise the failure alert, so the dashboard is not refreshed from a
  nearly full database and the operator can free space before the next run.
- When the `NEON_*` connection variables are not set, the check is skipped with
  one clear `SKIP` message instead of raising.
- Run it by hand with `python scripts/check_storage_budget.py` (Neon env vars
  set), or offline with `python scripts/check_storage_budget.py --size-bytes N`
  to test a projected size.
