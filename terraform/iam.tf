# 1) Trust policy: who may assume this role
data "aws_iam_policy_document" "glue_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["glue.amazonaws.com"]
    }
  }
}

# 2) The role itself
resource "aws_iam_role" "glue" {
  name               = "${local.name_prefix}-glue-role"
  assume_role_policy = data.aws_iam_policy_document.glue_assume.json
  tags               = local.common_tags
}

# 3) AWS-managed policy: Glue service basics (catalog, logs, aws-glue-* buckets)
resource "aws_iam_role_policy_attachment" "glue_service" {
  role       = aws_iam_role.glue.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole"
}

# 4) Our own policy: access to the dev data lake bucket only
data "aws_iam_policy_document" "glue_s3" {
  statement {
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.datalake.arn]
  }
  statement {
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
    resources = ["${aws_s3_bucket.datalake.arn}/*"]
  }
}

resource "aws_iam_role_policy" "glue_s3" {
  name   = "s3-datalake-access"
  role   = aws_iam_role.glue.id
  policy = data.aws_iam_policy_document.glue_s3.json
}

output "glue_role_arn" {
  value = aws_iam_role.glue.arn
}