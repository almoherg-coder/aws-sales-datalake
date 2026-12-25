output "who_am_i" {
  value = data.aws_caller_identity.current.arn
}

output "datalake_bucket" {
  value = aws_s3_bucket.datalake.bucket
}

output "glue_database" {
  value = aws_glue_catalog_database.superstore.name
}

output "environment" {
  value = local.env
}
