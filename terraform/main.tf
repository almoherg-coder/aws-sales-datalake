data "aws_caller_identity" "current" {}

locals {
  name_prefix = "sales-datalake-${var.env}"

  common_tags = {
    Project     = "aws-smart-sales-datalake"
    Environment = var.env
    ManagedBy   = "terraform"
  }
}

resource "aws_s3_bucket" "datalake" {
  bucket        = "${local.name_prefix}-${data.aws_caller_identity.current.account_id}"
  force_destroy = var.env == "dev"
  tags          = local.common_tags
}

resource "aws_glue_catalog_database" "superstore" {
  name        = "superstore_db_${var.env}"
  description = "Superstore data lake (${var.env})"
  tags        = local.common_tags
}