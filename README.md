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
                                          │               └──▶ Redshift (COPY) → QuickSight  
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
| Apache Airflow (Docker) | Orchestration of the incremental pipeline|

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
2. Create the `aws_default` connection in the Airflow UI (Admin → Connections).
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

- Delta Lake requires Spark — Athena supports SELECT but not Time Travel
- Glue Crawlers don't support Delta format — tables must be registered via boto3
- Redshift cannot read Delta format directly — plain Parquet needed as intermediary
- Bedrock Nova Lite requires cross-region inference profile in eu-west-1
- Airflow + Glue: `verbose=True` streams Glue logs into Airflow but requires CloudWatch Logs read permissions for the Airflow IAM user.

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


👤 Author
Georgios — Data Engineer

### Architecture

**How is this done professionally?**
The *Medallion Architecture*: Bronze (`raw/`, files as received) → Silver (`delta/`, cleaned and merged) → Gold (business-ready aggregates). Plus data-quality checks before the MERGE, orchestration, and monitoring/alerts.
