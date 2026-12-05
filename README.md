# Smart Sales Data Lake + AI Insights Engine

An end-to-end AWS Data Engineering project built on the Kaggle Superstore dataset, orchestrated with **Apache Airflow**.

## 🎯 Project Overview

This project demonstrates a complete modern data engineering pipeline on AWS, combining:

- **Delta Lake** for ACID transactions, MERGE (upserts) and Time Travel
- **Apache Airflow** for orchestration of the incremental pipeline
- **AI-powered querying** using Amazon Bedrock (Nova Lite)
- **Data Warehouse** with Amazon Redshift *(paused to save cost — see below)*
- **BI Dashboards** with Amazon QuickSight

## 🏛️ Architecture

```
                 ┌──────────── Apache Airflow (Docker, local) ────────────┐
                 │                                                        │
Raw CSV (S3 raw/) ──▶ S3KeySensor ──▶ Glue MERGE ──▶ Glue Export ──▶ Archive
                                          │               │
                                          ▼               ▼
                              Delta Lake (S3 delta/)   Plain Parquet (S3 redshift-staging/)
                                          │               │
                                          │               └──▶ Redshift (COPY) → QuickSight   [paused]
                                          ▼
                     Athena → Lambda → Bedrock AI (natural-language queries)
```

**Initial load (one time):** `Raw CSV → Glue → Parquet (processed/) → Glue → Delta Lake (delta/)`
**Incremental load (daily, Airflow):** `new_orders.csv → MERGE into Delta → export snapshot → archive file`

## 🛠️ AWS Services & Tools Used

| Service | Purpose |
|---|---|
| Amazon S3 | Data Lake storage (`raw/`, `processed/`, `delta/`, `redshift-staging/`, `archive/`) |
| AWS Glue | ETL jobs (PySpark + Delta Lake) |
| AWS Glue Catalog | Metadata management |
| Amazon Athena | SQL queries on Delta Lake |
| AWS Lambda | Serverless AI pipeline |
| Amazon Bedrock | AI SQL generation (Nova Lite) |
| Amazon Redshift Serverless | Data Warehouse *(used, then paused for cost)* |
| Amazon QuickSight | BI Dashboards |
| **Apache Airflow (Docker)** | **Orchestration of the incremental pipeline** |

## 📁 Project Structure

```
aws-smart-sales-datalake/
    ├── dags/
    │     ├── sales_datalake_initial_load.py     # one-time full load (manual trigger)
    │     └── sales_datalake_pipeline.py         # daily incremental pipeline
    ├── glue-jobs/
    │     ├── csv_to_parquet.py
    │     ├── parquet_to_delta_converter.py      # initial load (overwrite)
    │     ├── delta_append_new_orders.py         # original MERGE job (AWS-only, sales table)
    │     ├── delta_append_new_order_appache.py  # Airflow MERGE job (3 tables, parameterized)
    │     ├── delta_to_parquet_export.py         # Delta → plain Parquet snapshot
    │     └── delta_time_travel_demo.py
    ├── lambda/
    │     └── superstore_ai_query.py
    ├── screenshots/
    └── sample-data/
          └── new_orders.csv
```

## 🔄 Orchestration with Apache Airflow

### Why Airflow in Docker instead of Amazon MWAA?
MWAA has a fixed hourly cost even when idle. Running Airflow locally in Docker costs nothing, gives full admin access, and I only pay for the Glue jobs it triggers.

### The two DAGs

| DAG | Purpose | Schedule |
|---|---|---|
| `sales_datalake_initial_load` | CSV → Parquet → Delta, rebuilds the lake from scratch (**overwrites**) | Manual only |
| `sales_datalake_pipeline` | Loads new orders incrementally | `@daily` |

### `sales_datalake_pipeline` flow

```
wait_for_new_orders          S3KeySensor waits for raw/new_orders.csv
        ↓
merge_new_orders_into_delta  Glue: MERGE into customers → products → sales
        ↓
export_delta_to_parquet      Glue: full snapshot of Delta as plain Parquet
        ↓
copy_file_to_archive         raw/new_orders.csv → archive/new_orders_<timestamp>.csv
        ↓
delete_file_from_raw         remove the processed file from raw/
```

### Design decisions

- **Idempotent MERGE instead of append** — running the job twice on the same file adds nothing the second time, so Airflow retries and manual re-runs are safe.
- **All three tables are merged**, dimensions first (`customers`, `products`) then facts (`sales`), so no order ever points to a missing customer or product.
- **Schema comes from the target table** — the job reads each Delta table's schema and selects/casts the CSV columns to match, failing loudly if a column is missing.
- **Parameterized Glue jobs** — paths are passed by Airflow (`script_args`) instead of being hard-coded.
- **Archive is the last step** — if any step fails, the file stays in `raw/` and is reprocessed on the next run.
- **Sensor with `mode="reschedule"` and `soft_fail=True`** — no worker slot is held while waiting, and a day without new data is *skipped*, not *failed*.
- **Initial load is separated** from the daily DAG, because it overwrites Delta and would wipe new orders.

### How to run locally

1. Start Airflow with the official `docker-compose.yaml`.
2. Create the `aws_default` connection in the Airflow UI (Admin → Connections). Credentials are never stored in code or committed to Git.
3. Put the DAG files in `dags/`.
4. Upload a `new_orders.csv` to `s3://<bucket>/raw/` and trigger `sales_datalake_pipeline`.

## 💰 Cost Decisions

- **Airflow** runs locally instead of MWAA.
- **Redshift was used and then paused.** The export step is kept in the DAG so the data is ready if Redshift comes back; only a final `TRUNCATE + COPY` (or staging + swap) task would need to be added.
- Athena reads Delta directly, so the AI pipeline sees new orders right after each MERGE with no extra step.

## 🚀 Key Features

### 1. Delta Lake + Time Travel
- Converted Parquet tables to Delta format
- ACID transactions support
- Query historical data by version or timestamp

### 2. Incremental Loading with MERGE
- New orders are merged (not appended) → no duplicates, safe re-runs
- Customers and products dimensions stay in sync with sales

### 3. Orchestration
- Event-style pipeline: waits for new files, processes them, archives them
- Retries, clear success/failure states, logs in one place

### 4. AI-Powered Querying
- Ask questions in natural language
- Amazon Bedrock generates SQL automatically
- Athena executes queries on Delta tables

### 5. Data Warehouse & BI
- Loaded data into Redshift Serverless
- Connected to QuickSight for visualization
- Total Sales KPI: $2,272,449 · Total Profit KPI: $285,707
- Sales trends over time · Top 10 products by sales

## 📊 Dashboard Screenshots
https://github.com/almoherg-coder/aws-sales-datalake/tree/main/screenshots

## 🗂️ Data Source
Original dataset: [Kaggle Superstore Dataset](https://www.kaggle.com/datasets/vivek468/superstore-dataset-final)

## 💡 Key Learnings

- **Spark is the most mature engine for Delta Lake** (and keeps the pipeline scalable), but alternatives exist: Athena can read Delta, and the `deltalake` (delta-rs) Python library works without Spark for small data.
- **Athena** supports `SELECT` on Delta but not Time Travel.
- **Register Delta tables as real Delta** in Athena (`TBLPROPERTIES ('table_type'='DELTA')`), not as plain Parquet; otherwise old file versions are read and duplicates appear.
- **Redshift `COPY` cannot load Delta directly** — a plain Parquet export is used as an intermediary. Redshift Spectrum can query Delta via symlink manifest files.
- **Delta Lake has no primary key** — uniqueness is enforced by the pipeline (MERGE condition + `dropDuplicates`).
- **Delta `history()` shows the last commit**, not necessarily the current run — a MERGE that changes nothing may not create a new version.
- **Bedrock Nova Lite** requires a cross-region inference profile in eu-west-1.
- **Airflow + Glue**: `verbose=True` streams Glue logs into Airflow but requires CloudWatch Logs read permissions for the Airflow IAM user.

## 🔮 Future Improvements

- Data-quality checks before the MERGE (e.g. Glue Data Quality)
- Gold layer with business-ready aggregates for the AI and BI
- Incremental Redshift load (Delta Change Data Feed + `MERGE` in Redshift) instead of full refresh
- Staging + swap pattern in Redshift to avoid an empty table during reloads
- Email/Slack alerts on task failure
- Nightly DAG that tests the AI pipeline against "golden questions"

## 📝 Notes to understand why we use each service

### AWS Glue Crawler
The Glue Crawler discovers and catalogs data stored in S3:

1. **Scans Parquet files** in `s3://sales-datalake-georgios/processed/` and extracts metadata.
2. **Detects the schema** — column names and types (`Order_ID → String`, `Sales → Double`, `Order_Date → Date`).
3. **Creates tables in the Glue Data Catalog** inside `superstore_db`.

The Crawler only stores metadata; it does not copy or move data.

- **Before:** `S3 (Parquet) → Athena` — Athena cannot query because it doesn't know the structure.
- **After:** `S3 (Parquet) → Glue Data Catalog → Athena` — Athena uses the catalog metadata.

### Delta Lake
Why Delta Lake when the data is already in S3?
- ✅ Full history via `_delta_log`
- ✅ Time Travel to any version
- ✅ ACID transactions
- ✅ MERGE for safe incremental loads

Example: the Glue job `delta_time_travel_demo` shows Time Travel on the data.

---

## ❓ Questions & Answers (Learning Notes)

Questions I asked myself while adding Apache Airflow orchestration, with the answers I found.

### Airflow & Orchestration

**Why run Airflow locally in Docker instead of Amazon MWAA?**
Cost. MWAA has a fixed hourly price even when idle. Running Airflow in Docker on my PC costs nothing, gives me full admin access, and I only pay for the Glue jobs it triggers.

**Should the AI pipeline (Athena → Lambda → Bedrock) run inside Airflow?**
No. Airflow runs *batch* pipelines on a schedule (keep the data fresh). The AI pipeline is a *serving* pipeline: it runs when a user asks a question and must answer in seconds. Airflow fills the Delta tables; the AI pipeline reads from them.

**What does the DAG do?**
`S3KeySensor` (wait for `raw/new_orders.csv`) → Glue MERGE job → Glue export job → copy file to `archive/` → delete it from `raw/`. The file is archived last, so if any step fails the file stays in `raw/` and is processed again on the next run.

**Why `mode="reschedule"` and `soft_fail=True` on the sensor?**
`reschedule` frees the worker slot between checks (important on a small local machine). `soft_fail` marks the run as *skipped* when no file arrives, so red in the UI always means a real failure.

**What are "job arguments" and why did the Airflow version of the job need them?**
The paths are no longer hard-coded; the job reads them with `getResolvedOptions`. Airflow sends them via `script_args`. When running the job manually from the Glue console, the same values must be set under *Job details → Job parameters*, otherwise the job fails with `the following arguments are required`.

**Can the Airflow version of a Glue job be tested from the AWS console?**
Yes, once the job parameters are set. Testing each job alone first separates code problems from Airflow/connection/permission problems.

### Delta Lake & MERGE

**Why is `parquet_to_delta_converter` not part of the daily DAG?**
It is the *initial load*: it overwrites the Delta tables from `processed/`. Running it daily would wipe every new order added since. It runs once, outside the DAG.

**Why MERGE instead of append?**
MERGE makes the job *idempotent*: running it twice on the same file adds nothing the second time. This matters with Airflow, which retries tasks and allows manual re-runs.

**Where is the primary key? How are duplicates prevented?**
Delta Lake has no primary key or unique constraint (only `NOT NULL` and `CHECK`). Uniqueness is the pipeline's job: `dropDuplicates(key)` removes duplicates inside the new file, and the MERGE condition (`t.row_id = s.row_id`) prevents duplicates between the file and the table. Every write must go through the MERGE, never a plain append.

**Why must `customers` and `products` be merged too, not only `sales`?**
Otherwise a new customer or product exists in `sales` but not in its dimension table, and JOIN queries (including AI-generated ones) lose those rows or return NULLs. Dimensions are merged first, then facts.

**Why did the log show "1 row inserted" on a re-run when nothing was added?**
The count came from `history(1)`, which shows the *last commit*. A MERGE that changes nothing may not create a new version, so the log showed the previous run's metrics. The data itself was correct.

**What happens if the same customer arrives with a different ID?**
The MERGE only compares the key, so it becomes a second customer. This is *entity resolution*; it cannot be fixed blindly (two real people can share a name). Companies detect suspicious cases with data-quality checks or use Master Data Management (MDM). In this project I assume the incoming data is clean.

**Do the Athena tables update automatically after a MERGE?**
Yes, if they are registered as real Delta tables (`TBLPROPERTIES ('table_type'='DELTA')`). Athena then reads `_delta_log` and sees only the latest version. Tables registered as plain Parquet would read old file versions too and return duplicates.

### Redshift & Export

**Can Redshift read Delta Lake?**
`COPY` cannot. Redshift Spectrum can query Delta through *symlink manifest files* (read-only, slower, and the manifest must be kept up to date).

**The Delta folder already contains Parquet files. Why export to a separate Parquet staging folder?**
The `delta/` folder holds the Parquet files of *every* version (that is how Time Travel works). Only `_delta_log` knows which files are live. Redshift `COPY` ignores the log, so it would load old, replaced and deleted rows. The export reads the table as Delta (live rows only) and writes a clean snapshot.

**What is the difference between the export and TRUNCATE + COPY?**
The export (Glue, on S3) converts Delta into plain Parquet Redshift understands. TRUNCATE + COPY (SQL inside Redshift) empties the Redshift table and loads the snapshot. Both are needed: without the export Redshift has nothing to read; without COPY the files never reach Redshift.

**Why does the export write the whole table and not only the new rows?**
It is a *full refresh*: `overwrite` replaces the previous snapshot with the complete table, so the staging folder always matches Delta exactly.

**Why is TRUNCATE + COPY not in the DAG?**
They run inside Redshift, and I stopped Redshift to save cost. The export stays in the DAG so the data is ready if Redshift comes back.

**Is full refresh how real companies do it?**
It is a valid pattern for small tables. Two production improvements: (1) *staging + swap* — load into `sales_new`, then rename, because TRUNCATE commits immediately and leaves the table empty until COPY finishes; (2) *incremental load* for large data — export only changes (Delta Change Data Feed) and `MERGE` them inside Redshift. Another option is to skip copying and query S3 directly with Redshift Spectrum (lakehouse).

**Why use Spark for the export when the data is small?**
Spark is the most mature engine for Delta Lake and keeps the pipeline scalable: if the data grows, only the number of Glue workers changes, not the code. Alternatives exist for small data (Athena `UNLOAD`, the `deltalake`/delta-rs Python library).

### Architecture

**How is this done professionally?**
The *Medallion Architecture*: Bronze (`raw/`, files as received) → Silver (`delta/`, cleaned and merged) → Gold (business-ready aggregates). Plus data-quality checks before the MERGE, orchestration, and monitoring/alerts.
