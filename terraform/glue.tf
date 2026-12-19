locals {
  # Settings shared by both jobs (Delta support)
  glue_base_arguments = {
    "--datalake-formats"    = "delta"
    "--conf"                = "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog"
    "--job-bookmark-option" = "job-bookmark-disable"
  }
}

# ---------- Job 1: MERGE new orders ----------
resource "aws_s3_object" "merge_script" {
  bucket = aws_s3_bucket.datalake.id
  key    = "scripts/delta_append_new_orders_apache.py"
  source = "${path.module}/../glue-jobs/delta_append_new_orders_apache.py"
  etag   = filemd5("${path.module}/../glue-jobs/delta_append_new_orders_apache.py")
}

resource "aws_glue_job" "merge_new_orders" {
  name              = "${local.name_prefix}-merge-new-orders"
  role_arn          = aws_iam_role.glue.arn
  glue_version      = "5.1"
  worker_type       = "G.1X"
  number_of_workers = 2
  timeout           = 15
  max_retries       = 0

  command {
    name            = "glueetl"
    script_location = "s3://${aws_s3_bucket.datalake.bucket}/${aws_s3_object.merge_script.key}"
    python_version  = "3"
  }

  default_arguments = merge(local.glue_base_arguments, {
    "--new_orders_path" = "s3://${aws_s3_bucket.datalake.bucket}/raw/new_orders.csv"
    "--delta_base_path" = "s3://${aws_s3_bucket.datalake.bucket}/delta/"
  })

  tags = local.common_tags
}

# ---------- Job 2: export Delta to plain Parquet ----------
resource "aws_s3_object" "export_script" {
  bucket = aws_s3_bucket.datalake.id
  key    = "scripts/delta_to_parquet_export.py"
  source = "${path.module}/../glue-jobs/delta_to_parquet_export.py"
  etag   = filemd5("${path.module}/../glue-jobs/delta_to_parquet_export.py")
}

resource "aws_glue_job" "export_to_parquet" {
  name              = "${local.name_prefix}-export-to-parquet"
  role_arn          = aws_iam_role.glue.arn
  glue_version      = "5.1"
  worker_type       = "G.1X"
  number_of_workers = 2
  timeout           = 15
  max_retries       = 0

  command {
    name            = "glueetl"
    script_location = "s3://${aws_s3_bucket.datalake.bucket}/${aws_s3_object.export_script.key}"
    python_version  = "3"
  }

  default_arguments = merge(local.glue_base_arguments, {
    "--delta_base_path"   = "s3://${aws_s3_bucket.datalake.bucket}/delta/"
    "--staging_base_path" = "s3://${aws_s3_bucket.datalake.bucket}/redshift-staging/"
  })

  tags = local.common_tags
}