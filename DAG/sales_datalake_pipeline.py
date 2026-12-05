from datetime import datetime

from airflow import DAG
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.providers.amazon.aws.operators.s3 import (
    S3CopyObjectOperator,
    S3DeleteObjectsOperator,
)
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor

BUCKET = "sales-datalake-georgios"
NEW_ORDERS_KEY = "raw/new_orders.csv"
DELTA_PATH = f"s3://{BUCKET}/delta/sales/"
STAGING_PATH = f"s3://{BUCKET}/redshift-staging/sales/"

default_args = {
    "aws_conn_id": "aws_default",
    "region_name": "eu-west-1",
    "retries": 1,
}

with DAG(
    dag_id="sales_datalake_pipeline",
    start_date=datetime(2026, 11, 1),
    schedule="@daily",
    catchup=False,
    default_args=default_args,
    tags=["sales-datalake"],
) as dag:

    # 1) Wait for a new orders file in raw/
    wait_for_new_orders = S3KeySensor(
        task_id="wait_for_new_orders",
        bucket_name=BUCKET,
        bucket_key=NEW_ORDERS_KEY,
        mode="reschedule",        # don't hold a worker slot while waiting
        poke_interval=300,        # check every 5 minutes
        timeout=60 * 60 * 23,     # give up before the next daily run
        soft_fail=True,           # no file today -> "skipped", not "failed"
    )

    # 2) MERGE new orders into the Delta table (idempotent)
    merge_into_delta = GlueJobOperator(
        task_id="merge_new_orders_into_delta",
        job_name="delta_append_new_orders_apache",  # the job with the MERGE code 
        script_args={
            "--new_orders_path": f"s3://{BUCKET}/{NEW_ORDERS_KEY}",
            "--delta_base_path": f"s3://{BUCKET}/delta/",
        },
        wait_for_completion=True,
        verbose=True,
    )

    # 3) Export a plain-Parquet snapshot of Delta (ready for Redshift in the future)
    export_delta_snapshot = GlueJobOperator(
        task_id="export_delta_to_parquet",
        job_name="delta_to_parquet_export",
        script_args={
            "--delta_sales_path": DELTA_PATH,
            "--staging_path": STAGING_PATH,
        },
        wait_for_completion=True,
        verbose=True,
    )

    # 4) Archive the processed file so the sensor doesn't pick it up again
    copy_to_archive = S3CopyObjectOperator(
        task_id="copy_file_to_archive",
        source_bucket_name=BUCKET,
        source_bucket_key=NEW_ORDERS_KEY,
        dest_bucket_name=BUCKET,
        dest_bucket_key="archive/new_orders_{{ ts_nodash }}.csv",
    )

    delete_from_raw = S3DeleteObjectsOperator(
        task_id="delete_file_from_raw",
        bucket=BUCKET,
        keys=NEW_ORDERS_KEY,
    )

    (
        wait_for_new_orders
        >> merge_into_delta
        >> export_delta_snapshot
        >> copy_to_archive
        >> delete_from_raw
    )
