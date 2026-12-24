from datetime import datetime

from airflow import DAG
from airflow.models import Variable
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator

# Environment comes from the Airflow Variable "env" (dev or prod).
# Glue job names follow the Terraform naming: sales-datalake-<env>-<job>.
# All paths and settings are stored on the Glue jobs (default_arguments in Terraform),
# so this DAG only says which job to run and in which order.
ENV = Variable.get("env", default_var="dev")
PREFIX = f"sales-datalake-{ENV}"

default_args = {
    "aws_conn_id": "aws_default",
    "region_name": "eu-west-1",
}

with DAG(
    dag_id="sales_datalake_initial_load",
    start_date=datetime(2026, 1, 1),
    schedule=None,          # manual only: rebuilds Delta from scratch (overwrite)
    catchup=False,
    default_args=default_args,
    tags=["sales-datalake", ENV],
) as dag:

    # 1) raw/initial/*.csv -> processed/ (Parquet)
    csv_to_parquet = GlueJobOperator(
        task_id="csv_to_parquet",
        job_name=f"{PREFIX}-csv-to-parquet",
        wait_for_completion=True,
    )

    # 2) processed/ -> delta/ (overwrite) + register tables in the Glue Catalog
    parquet_to_delta = GlueJobOperator(
        task_id="parquet_to_delta",
        job_name=f"{PREFIX}-parquet-to-delta",
        wait_for_completion=True,
    )

    csv_to_parquet >> parquet_to_delta
