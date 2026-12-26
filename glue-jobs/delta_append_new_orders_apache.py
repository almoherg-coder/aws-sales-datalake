import sys
from datetime import datetime

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql.functions import col, udf
from pyspark.sql.types import DateType
from delta.tables import DeltaTable

# ============================================
# SETUP — arguments come from Airflow (script_args)
# ============================================
args = getResolvedOptions(sys.argv, ["JOB_NAME", "new_orders_path", "delta_base_path"])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

NEW_ORDERS_PATH = args["new_orders_path"]
DELTA_BASE = args["delta_base_path"].rstrip("/") + "/"   # e.g. s3://bucket/delta/

# ============================================
# HELPERS
# ============================================
def parse_date(s):
    if s is None:
        return None
    for fmt in ("%m/%d/%Y", "%m/%d/%y"):   # %m and %d already accept 1 or 2 digits
        try:
            return datetime.strptime(str(s).strip(), fmt).date()
        except ValueError:
            continue
    return None

parse_date_udf = udf(parse_date, DateType())


def clean_col(name):
    return name.strip().lower().replace(" ", "_").replace("-", "_")


def align_to_target(df, target_df):
    """Select exactly the target table's columns, cast to the target's types.
    If the CSV is missing a column the table needs, the job fails loudly here."""
    return df.select([
        col(f.name).cast(f.dataType).alias(f.name)
        for f in target_df.schema.fields
    ])


def merge_into(table_name, key):
    path = f"{DELTA_BASE}{table_name}/"
    target = DeltaTable.forPath(spark, path)

    source = align_to_target(df_raw, target.toDF()).dropDuplicates([key])

    (
        target.alias("t")
        .merge(source.alias("s"), f"t.{key} = s.{key}")
        .whenNotMatchedInsertAll()        # add .whenMatchedUpdateAll() before this for SCD Type 1
        .execute()
    )

    # Row counts straight from the Delta log — no extra full-table reads
    metrics = target.history(1).select("operationMetrics").collect()[0][0]
    print(f"{table_name}: {metrics.get('numTargetRowsInserted', '0')} new rows inserted")

# ============================================
# READ NEW CSV (all columns as strings; types come from the target tables)
# ============================================
print(f"Reading {NEW_ORDERS_PATH} ...")
df_raw = (
    spark.read
    .option("header", "true")
    .option("quote", '"')
    .option("escape", '"')   # handle "" inside quoted fields, same as csv_to_parquet
    .csv(NEW_ORDERS_PATH)
)
df_raw = df_raw.toDF(*[clean_col(c) for c in df_raw.columns])

df_raw = (
    df_raw
    .withColumn("order_date", parse_date_udf(col("order_date")))
    .withColumn("ship_date", parse_date_udf(col("ship_date")))
)

# ============================================
# MERGE — dimensions first, then facts
# ============================================
for table_name, key in [
    ("customers", "customer_id"),
    ("products", "product_id"),
    ("sales", "row_id"),
]:
    print(f"Merging into {table_name} ...")
    merge_into(table_name, key)

print("All merges finished successfully!")
job.commit()
