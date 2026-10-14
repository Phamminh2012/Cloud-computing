# Always-on, near-free AWS resources: Bronze collection, lakehouse bucket + Glue catalog, online store, API.
# Apply once and leave it running (collector history accumulates). Cost: ~$1-3/month.
terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "~> 5.0" }
  }
}

provider "aws" {
  region = var.region
}

variable "region" {
  default = "eu-west-3" # Paris: close to the Lyon source; also where Vélib' may need a French IP
}
variable "project" {
  default = "gbfs-lakehouse"
}
variable "alert_email" {
  description = "Receives collector-failure alarms and the budget alert"
}
variable "monthly_budget_usd" {
  default = 10
}
variable "system" {
  default = {
    gbfs_url  = "https://api.cyclocity.fr/contracts/lyon/gbfs/v3/gbfs.json"
    system_id = "velov-lyon"
    city_id   = "lyon"
    country   = "FR"
    timezone  = "Europe/Paris"
  }
}

data "aws_caller_identity" "current" {}

locals {
  bucket = "${var.project}-${data.aws_caller_identity.current.account_id}"
  lambda_env = {
    BRONZE_BUCKET = local.bucket
    GBFS_URL      = var.system.gbfs_url
    SYSTEM_ID     = var.system.system_id
    CITY_ID       = var.system.city_id
    COUNTRY       = var.system.country
    TIMEZONE      = var.system.timezone
    ONLINE_TABLE  = aws_dynamodb_table.station_latest.name
  }
}

# ---------- storage + catalog ----------
resource "aws_s3_bucket" "lakehouse" {
  bucket = local.bucket
}

resource "aws_s3_bucket_public_access_block" "lakehouse" {
  bucket                  = aws_s3_bucket.lakehouse.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_lifecycle_configuration" "lakehouse" {
  bucket = aws_s3_bucket.lakehouse.id
  rule {
    id     = "bronze-to-infrequent-access"
    status = "Enabled"
    filter { prefix = "bronze/" }
    transition {
      days          = 30
      storage_class = "STANDARD_IA"
    }
  }
}

resource "aws_glue_catalog_database" "layers" {
  for_each = toset(["bronze", "silver", "gold"])
  name     = each.key
}

resource "aws_dynamodb_table" "station_latest" {
  name         = "station_latest"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "station_key"
  attribute {
    name = "station_key"
    type = "S"
  }
}

# ---------- Lambdas (same zip: scripts/package.sh -> dist/lambda.zip) ----------
data "aws_iam_policy_document" "lambda_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["lambda.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "collector" {
  name               = "${var.project}-collector"
  assume_role_policy = data.aws_iam_policy_document.lambda_assume.json
}

resource "aws_iam_role_policy" "collector" {
  role = aws_iam_role.collector.id
  policy = jsonencode({ Version = "2012-10-17", Statement = [
    { Effect = "Allow", Action = ["s3:PutObject"], Resource = "${aws_s3_bucket.lakehouse.arn}/bronze/gbfs/*" },
    { Effect = "Allow", Action = ["logs:CreateLogStream", "logs:PutLogEvents"], Resource = "${aws_cloudwatch_log_group.collector.arn}:*" },
  ] })
}

resource "aws_cloudwatch_log_group" "collector" {
  name              = "/aws/lambda/${var.project}-collector"
  retention_in_days = 7
}

resource "aws_lambda_function" "collector" {
  function_name    = "${var.project}-collector"
  role             = aws_iam_role.collector.arn
  filename         = "${path.module}/../../dist/lambda.zip"
  source_code_hash = filebase64sha256("${path.module}/../../dist/lambda.zip")
  handler          = "collector.collector.handler"
  runtime          = "python3.12"
  architectures    = ["arm64"]
  memory_size      = 256
  timeout          = 50
  environment { variables = local.lambda_env }
  depends_on = [aws_cloudwatch_log_group.collector]
}

data "aws_iam_policy_document" "scheduler_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["scheduler.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "scheduler" {
  name               = "${var.project}-scheduler"
  assume_role_policy = data.aws_iam_policy_document.scheduler_assume.json
}

resource "aws_iam_role_policy" "scheduler" {
  role = aws_iam_role.scheduler.id
  policy = jsonencode({ Version = "2012-10-17", Statement = [
    { Effect = "Allow", Action = "lambda:InvokeFunction", Resource = aws_lambda_function.collector.arn },
  ] })
}

resource "aws_scheduler_schedule" "collect" {
  for_each = {
    station_status      = "rate(1 minute)"
    station_information = "rate(1 hour)"
  }
  name                = "${var.project}-${replace(each.key, "_", "-")}"
  schedule_expression = each.value
  flexible_time_window { mode = "OFF" }
  target {
    arn      = aws_lambda_function.collector.arn
    role_arn = aws_iam_role.scheduler.arn
    input    = jsonencode({ feeds = [each.key] })
    retry_policy { maximum_retry_attempts = 0 } # next poll is a minute away
  }
}

resource "aws_iam_role" "api" {
  name               = "${var.project}-api"
  assume_role_policy = data.aws_iam_policy_document.lambda_assume.json
}

resource "aws_iam_role_policy" "api" {
  role = aws_iam_role.api.id
  policy = jsonencode({ Version = "2012-10-17", Statement = [
    { Effect = "Allow", Action = ["s3:GetObject"], Resource = "${aws_s3_bucket.lakehouse.arn}/bronze/gbfs/station_information/*" },
    { Effect = "Allow", Action = ["s3:ListBucket"], Resource = aws_s3_bucket.lakehouse.arn,
      Condition = { StringLike = { "s3:prefix" = "bronze/gbfs/station_information/*" } } },
    { Effect = "Allow", Action = ["dynamodb:Scan", "dynamodb:GetItem"], Resource = aws_dynamodb_table.station_latest.arn },
    { Effect = "Allow", Action = ["logs:CreateLogStream", "logs:PutLogEvents"], Resource = "${aws_cloudwatch_log_group.api.arn}:*" },
  ] })
}

resource "aws_cloudwatch_log_group" "api" {
  name              = "/aws/lambda/${var.project}-api"
  retention_in_days = 7
}

resource "aws_lambda_function" "api" {
  function_name    = "${var.project}-api"
  role             = aws_iam_role.api.arn
  filename         = "${path.module}/../../dist/lambda.zip"
  source_code_hash = filebase64sha256("${path.module}/../../dist/lambda.zip")
  handler          = "serving.api.handler"
  runtime          = "python3.12"
  architectures    = ["arm64"]
  memory_size      = 256
  timeout          = 15
  environment { variables = local.lambda_env }
  depends_on = [aws_cloudwatch_log_group.api]
}

resource "aws_lambda_function_url" "api" {
  function_name      = aws_lambda_function.api.function_name
  authorization_type = "NONE" # public demo map; read-only, no secrets behind it
}

# ---------- monitoring + cost guard ----------
resource "aws_sns_topic" "alerts" {
  name = "${var.project}-alerts"
}

resource "aws_sns_topic_subscription" "email" {
  topic_arn = aws_sns_topic.alerts.arn
  protocol  = "email"
  endpoint  = var.alert_email
}

resource "aws_cloudwatch_metric_alarm" "collector_errors" {
  alarm_name          = "${var.project}-collector-errors"
  namespace           = "AWS/Lambda"
  metric_name         = "Errors"
  dimensions          = { FunctionName = aws_lambda_function.collector.function_name }
  statistic           = "Sum"
  period              = 300
  evaluation_periods  = 3
  threshold           = 3
  comparison_operator = "GreaterThanOrEqualToThreshold"
  treat_missing_data  = "notBreaching"
  alarm_actions       = [aws_sns_topic.alerts.arn]
}

resource "aws_budgets_budget" "monthly" {
  name         = "${var.project}-monthly"
  budget_type  = "COST"
  limit_amount = var.monthly_budget_usd
  limit_unit   = "USD"
  time_unit    = "MONTHLY"
  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = 80
    threshold_type             = "PERCENTAGE"
    notification_type          = "FORECASTED"
    subscriber_email_addresses = [var.alert_email]
  }
}

output "bucket" {
  value = aws_s3_bucket.lakehouse.bucket
}
output "map_url" {
  value = aws_lambda_function_url.api.function_url
}
