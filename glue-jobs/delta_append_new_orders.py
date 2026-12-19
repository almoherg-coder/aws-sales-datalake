import sys
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql.functions import col, udf
from pyspark.sql.types import DateType, DoubleType, IntegerType
from datetime import datetime
from delta.tables import DeltaTable  #needed for MERGE

# ============================================
# SETUP
# ============================================
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)

# ============================================
# PATHS
# ============================================
new_orders_path = "s3://sales-datalake-georgios/raw/new_orders.csv"
delta_sales_path = "s3://sales-datalake-georgios/delta/sales/"

# ============================================
# UDF TO PARSE DATE — same as original
# ============================================
def parse_date(s):
    if s is None:
        return None
    for fmt in ("%m/%d/%Y", "%m/%d/%y", "%-m/%-d/%Y"):
        try:
            return datetime.strptime(s.strip(), fmt).date()
        except:
            continue
    return None

parse_date_udf = udf(parse_date, DateType())

# ============================================
# READ NEW CSV
# ============================================
print("Reading new orders CSV...")
df_new = spark.read \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .csv(new_orders_path)

# Clean column names — same as original
def clean_col(name):
    return name.lower().replace(" ", "_").replace("-", "_")

df_new = df_new.toDF(*[clean_col(c) for c in df_new.columns])

# Fix dates — same as original
df_new = df_new \
    .withColumn("order_date", parse_date_udf(col("order_date"))) \
    .withColumn("ship_date", parse_date_udf(col("ship_date")))

# Fix numeric types — same as original
df_new = df_new \
    .withColumn("sales", col("sales").cast(DoubleType())) \
    .withColumn("profit", col("profit").cast(DoubleType())) \
    .withColumn("discount", col("discount").cast(DoubleType())) \
    .withColumn("quantity", col("quantity").cast(IntegerType()))

# Keep only sales columns
df_new = df_new.select(
    "row_id", "order_id", "order_date", "ship_date",
    "ship_mode", "customer_id", "product_id",
    "sales", "quantity", "discount", "profit"
)

# NEW: remove duplicates inside the new file itself
df_new = df_new.dropDuplicates(["row_id"])

print(f"New rows in file (after removing duplicates inside the file): {df_new.count()}")
df_new.show()

# ============================================
# CHECK ROWS BEFORE MERGE
# ============================================
df_before = spark.read.format("delta").load(delta_sales_path)
rows_before = df_before.count()
print(f"Rows BEFORE merge: {rows_before}")

# ============================================
# MERGE INTO DELTA TABLE (replaces the old append)
# ============================================
print("Merging into Delta table...")
delta_table = DeltaTable.forPath(spark, delta_sales_path)
delta_table.alias("t").merge(
    df_new.alias("s"),
    "t.row_id = s.row_id"
).whenNotMatchedInsertAll().execute()

# ============================================
# CHECK ROWS AFTER MERGE
# ============================================
df_after = spark.read.format("delta").load(delta_sales_path)
rows_after = df_after.count()
print(f"Rows AFTER merge: {rows_after}")
print(f"Rows actually added: {rows_after - rows_before}")

print("Merge finished successfully!")
job.commit()