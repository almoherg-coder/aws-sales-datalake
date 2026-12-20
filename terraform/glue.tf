locals {
  # Settings shared by all jobs (Delta support)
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
# ---------- Job 3: initial load, CSV to Parquet ----------
resource "aws_s3_object" "csv_to_parquet_script" {
  bucket = aws_s3_bucket.datalake.id
  key    = "scripts/csv_to_parquet.py"
  source = "${path.module}/../glue-jobs/csv_to_parquet.py"
  etag   = filemd5("${path.module}/../glue-jobs/csv_to_parquet.py")
}

resource "aws_glue_job" "csv_to_parquet" {
  name              = "${local.name_prefix}-csv-to-parquet"
  role_arn          = aws_iam_role.glue.arn
  glue_version      = "5.1"
  worker_type       = "G.1X"
  number_of_workers = 2
  timeout           = 15
  max_retries       = 0

  command {
    name            = "glueetl"
    script_location = "s3://${aws_s3_bucket.datalake.bucket}/${aws_s3_object.csv_to_parquet_script.key}"
    python_version  = "3"
  }

  default_arguments = merge(local.glue_base_arguments, {
    "--raw_path"            = "s3://${aws_s3_bucket.datalake.bucket}/raw/initial/"
    "--processed_base_path" = "s3://${aws_s3_bucket.datalake.bucket}/processed/"
  })

  tags = local.common_tags
}

# ---------- Job 4: initial load, Parquet to Delta + Glue Catalog ----------
resource "aws_s3_object" "parquet_to_delta_script" {
  bucket = aws_s3_bucket.datalake.id
  key    = "scripts/parquet_to_delta_converter.py"
  source = "${path.module}/../glue-jobs/parquet_to_delta_converter.py"
  etag   = filemd5("${path.module}/../glue-jobs/parquet_to_delta_converter.py")
}

resource "aws_glue_job" "parquet_to_delta" {
  name              = "${local.name_prefix}-parquet-to-delta"
  role_arn          = aws_iam_role.glue.arn
  glue_version      = "5.1"
  worker_type       = "G.1X"
  number_of_workers = 2
  timeout           = 15
  max_retries       = 0

  command {
    name            = "glueetl"
    script_location = "s3://${aws_s3_bucket.datalake.bucket}/${aws_s3_object.parquet_to_delta_script.key}"
    python_version  = "3"
  }

  default_arguments = merge(local.glue_base_arguments, {
    "--processed_base_path" = "s3://${aws_s3_bucket.datalake.bucket}/processed/"
    "--delta_base_path"     = "s3://${aws_s3_bucket.datalake.bucket}/delta/"
    "--database_name"       = aws_glue_catalog_database.superstore.name
  })

  tags = local.common_tags
}
