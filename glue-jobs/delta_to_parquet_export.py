import sys

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext

# ============================================
# SETUP — arguments come from Airflow (script_args)
# ============================================
args = getResolvedOptions(sys.argv, ["JOB_NAME", "delta_base_path", "staging_base_path"])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

DELTA_BASE = args["delta_base_path"].rstrip("/") + "/"       # e.g. s3://bucket/delta/
STAGING_BASE = args["staging_base_path"].rstrip("/") + "/"   # e.g. s3://bucket/redshift-staging/

TABLES = ["customers", "products", "sales"]

# ============================================
# EXPORT — full snapshot of each Delta table as plain Parquet
# ============================================
for table in TABLES:
    print(f"Exporting {table} ...")

    # Reading with format("delta") returns ONLY the live rows of the latest version
    df = spark.read.format("delta").load(f"{DELTA_BASE}{table}/")

    # overwrite = replace the old snapshot completely (no duplicates, no stale rows)
    df.write.mode("overwrite").parquet(f"{STAGING_BASE}{table}/")

    print(f"{table} exported ")

print("All tables exported successfully!")
job.commit()
