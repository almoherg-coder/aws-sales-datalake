from datetime import datetime

from airflow import DAG
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator

with DAG(
    dag_id="sales_datalake_initial_load",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["sales-datalake"],
) as dag:
    run_etl = GlueJobOperator(
        task_id="csv_to_parquet",
        job_name="AWS Glue ETL ",
        aws_conn_id="aws_default",
        region_name="eu-west-1",
        wait_for_completion=True,
    )
    
    run_delta_converter = GlueJobOperator(
        task_id="run_parquet_to_delta_converter",
        job_name="parquet_to_delta_converter",
        aws_conn_id="aws_default",
        region_name="eu-west-1",
        wait_for_completion=True,
    )
    
    run_etl >> run_delta_converter
