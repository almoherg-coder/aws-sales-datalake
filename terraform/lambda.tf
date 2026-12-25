locals {
  account_id    = data.aws_caller_identity.current.account_id
  region        = "eu-west-1"
  model_id      = "eu.amazon.nova-lite-v1:0"
  athena_output = "s3://${aws_s3_bucket.datalake.bucket}/athena-results/"
}

# ---------- 1) Package the code as a zip ----------
# The repo file keeps its name; inside the zip it is lambda_function.py,
# which matches the handler "lambda_function.lambda_handler".
data "archive_file" "ai_query" {
  type        = "zip"
  output_path = "${path.module}/build/ai_query.zip"

  source {
    content  = file("${path.module}/../lambda/superstore-ai-query.py")
    filename = "lambda_function.py"
  }
}

# ---------- 2) The Lambda role (its identity) ----------
data "aws_iam_policy_document" "lambda_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["lambda.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "lambda" {
  name               = "${local.name_prefix}-lambda-role"
  assume_role_policy = data.aws_iam_policy_document.lambda_assume.json
  tags               = local.common_tags
}

# Write logs to CloudWatch (AWS-managed policy)
resource "aws_iam_role_policy_attachment" "lambda_logs" {
  role       = aws_iam_role.lambda.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole"
}

# What the code needs: Bedrock, Athena, Glue Catalog (read), S3 (read data, write results)
data "aws_iam_policy_document" "lambda_access" {
  statement {
    sid     = "Bedrock"
    actions = ["bedrock:InvokeModel"]
    resources = [
      "arn:aws:bedrock:${local.region}:${local.account_id}:inference-profile/${local.model_id}",
      "arn:aws:bedrock:*::foundation-model/amazon.nova-lite-v1:0",
    ]
  }

  statement {
    sid = "Athena"
    actions = [
      "athena:StartQueryExecution",
      "athena:GetQueryExecution",
      "athena:GetQueryResults",
      "athena:StopQueryExecution",
    ]
    resources = ["arn:aws:athena:${local.region}:${local.account_id}:workgroup/primary"]
  }

  statement {
    sid     = "GlueCatalogRead"
    actions = ["glue:GetDatabase", "glue:GetTable", "glue:GetTables", "glue:GetPartitions"]
    resources = [
      "arn:aws:glue:${local.region}:${local.account_id}:catalog",
      "arn:aws:glue:${local.region}:${local.account_id}:database/${aws_glue_catalog_database.superstore.name}",
      "arn:aws:glue:${local.region}:${local.account_id}:table/${aws_glue_catalog_database.superstore.name}/*",
    ]
  }

  statement {
    sid       = "S3Bucket"
    actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
    resources = [aws_s3_bucket.datalake.arn]
  }

  statement {
    sid       = "S3ReadData"
    actions   = ["s3:GetObject"]
    resources = ["${aws_s3_bucket.datalake.arn}/*"]
  }

  statement {
    sid       = "S3WriteAthenaResults"
    actions   = ["s3:PutObject", "s3:AbortMultipartUpload"]
    resources = ["${aws_s3_bucket.datalake.arn}/athena-results/*"]
  }
}

resource "aws_iam_role_policy" "lambda_access" {
  name   = "ai-query-access"
  role   = aws_iam_role.lambda.id
  policy = data.aws_iam_policy_document.lambda_access.json
}

# ---------- 3) The Lambda function ----------
resource "aws_lambda_function" "ai_query" {
  function_name = "${local.name_prefix}-ai-query"
  role          = aws_iam_role.lambda.arn
  runtime       = "python3.12"
  handler       = "lambda_function.lambda_handler"
  timeout       = 60
  memory_size   = 256

  filename         = data.archive_file.ai_query.output_path
  source_code_hash = data.archive_file.ai_query.output_base64sha256

  environment {
    variables = {
      DATABASE      = aws_glue_catalog_database.superstore.name
      ATHENA_OUTPUT = local.athena_output
      MODEL_ID      = local.model_id
    }
  }

  tags = local.common_tags
}

output "lambda_function_name" {
  value = aws_lambda_function.ai_query.function_name
}
