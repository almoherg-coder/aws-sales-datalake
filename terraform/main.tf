data "aws_caller_identity" "current" {}

locals {
  # The environment comes from the Terraform workspace:
  #   "default" workspace -> dev  (the state we already have)
  #   "prod"    workspace -> prod
  env         = terraform.workspace == "default" ? "dev" : terraform.workspace
  name_prefix = "sales-datalake-${local.env}"

  common_tags = {
    Project     = "aws-smart-sales-datalake"
    Environment = local.env
    ManagedBy   = "terraform"
  }
}

resource "aws_s3_bucket" "datalake" {
  bucket        = "${local.name_prefix}-${data.aws_caller_identity.current.account_id}"
  force_destroy = local.env == "dev"
  tags          = local.common_tags

  # Safety net: stop if we are in a workspace that is not dev or prod
  lifecycle {
    precondition {
      condition     = contains(["dev", "prod"], local.env)
      error_message = "Unknown workspace. Use 'default' (dev) or 'prod'."
    }
  }
}

resource "aws_glue_catalog_database" "superstore" {
  name        = "superstore_db_${local.env}"
  description = "Superstore data lake (${local.env})"
  tags        = local.common_tags
}