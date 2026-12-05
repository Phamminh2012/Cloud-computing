# Always-on, near-free AWS resources: Bronze collection, S3-triggered processor (validate + features + XGBoost),
# Glue catalog (offline training), online store, API. Estimated cost: ~$1-2/month. No Kafka, Flink or EC2.
terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "~> 6.28" }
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
variable "collect_enabled" {
  description = "false pauses the 1-minute collection schedule (no Lambda runs, ~$0) between demos"
  default     = true
}
variable "processor_reserved_concurrency" {
  description = "1 keeps snapshots in order. New accounts with a concurrency quota of 10 reject any reservation: use -1 there."
  default     = 1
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
  rule {
    id     = "expire-quarantine"
    status = "Enabled"
    filter { prefix = "quarantine/" }
    expiration { days = 30 }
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
  state               = var.collect_enabled ? "ENABLED" : "DISABLED"
  schedule_expression = each.value
  flexible_time_window { mode = "OFF" }
  target {
    arn      = aws_lambda_function.collector.arn
    role_arn = aws_iam_role.scheduler.arn
    input    = jsonencode({ feeds = [each.key] })
    retry_policy { maximum_retry_attempts = 0 } # next poll is a minute away
  }
}

# ---------- processor: Bronze snapshot -> validate -> features -> XGBoost -> DynamoDB (replaces Kafka + Flink) ----------
resource "aws_iam_role" "processor" {
  name               = "${var.project}-processor"
  assume_role_policy = data.aws_iam_policy_document.lambda_assume.json
}

resource "aws_sqs_queue" "processor_dlq" {
  name                      = "${var.project}-processor-dlq"
  message_retention_seconds = 345600
}

resource "aws_iam_role_policy" "processor" {
  role = aws_iam_role.processor.id
  policy = jsonencode({ Version = "2012-10-17", Statement = [
    { Effect = "Allow", Action = ["s3:GetObject"], Resource = [
      "${aws_s3_bucket.lakehouse.arn}/bronze/gbfs/*", "${aws_s3_bucket.lakehouse.arn}/models/*", "${aws_s3_bucket.lakehouse.arn}/state/*"] },
    { Effect = "Allow", Action = ["s3:PutObject"], Resource = [
      "${aws_s3_bucket.lakehouse.arn}/state/*", "${aws_s3_bucket.lakehouse.arn}/quarantine/*"] },
    { Effect = "Allow", Action = ["s3:ListBucket"], Resource = aws_s3_bucket.lakehouse.arn,
      Condition = { StringLike = { "s3:prefix" = ["bronze/gbfs/*", "state/*"] } } },
    { Effect = "Allow", Action = ["dynamodb:PutItem", "dynamodb:BatchWriteItem"], Resource = aws_dynamodb_table.station_latest.arn },
    { Effect = "Allow", Action = ["sqs:SendMessage"], Resource = aws_sqs_queue.processor_dlq.arn },
    { Effect = "Allow", Action = ["logs:CreateLogStream", "logs:PutLogEvents"], Resource = "${aws_cloudwatch_log_group.processor.arn}:*" },
  ] })
}

resource "aws_cloudwatch_log_group" "processor" {
  name              = "/aws/lambda/${var.project}-processor"
  retention_in_days = 7
}

resource "aws_lambda_function" "processor" {
  function_name                  = "${var.project}-processor"
  role                           = aws_iam_role.processor.arn
  filename                       = "${path.module}/../../dist/processor.zip" # scripts/package.sh (includes xgboost-cpu, numpy)
  source_code_hash               = filebase64sha256("${path.module}/../../dist/processor.zip")
  handler                        = "processor.processor.handler"
  runtime                        = "python3.12"
  architectures                  = ["arm64"]
  memory_size                    = 512
  timeout                        = 120
  reserved_concurrent_executions = var.processor_reserved_concurrency # in order: the station history is one state object
  environment { variables = local.lambda_env }
  depends_on = [aws_cloudwatch_log_group.processor]
}

resource "aws_lambda_function_event_invoke_config" "processor" {
  function_name          = aws_lambda_function.processor.function_name
  maximum_retry_attempts = 2
  destination_config {
    on_failure { destination = aws_sqs_queue.processor_dlq.arn }
  }
}

resource "aws_lambda_permission" "s3_invokes_processor" {
  statement_id   = "AllowS3Invoke"
  action         = "lambda:InvokeFunction"
  function_name  = aws_lambda_function.processor.function_name
  principal      = "s3.amazonaws.com"
  source_arn     = aws_s3_bucket.lakehouse.arn
  source_account = data.aws_caller_identity.current.account_id
}

resource "aws_s3_bucket_notification" "bronze_status" {
  bucket = aws_s3_bucket.lakehouse.id
  lambda_function {
    lambda_function_arn = aws_lambda_function.processor.arn
    events              = ["s3:ObjectCreated:*"]
    filter_prefix       = "bronze/gbfs/station_status/"
    filter_suffix       = ".json.gz"
  }
  depends_on = [aws_lambda_permission.s3_invokes_processor]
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

# A public Function URL needs both statements (lambda:InvokeFunction is required since October 2025), else it answers 403.
resource "aws_lambda_permission" "public_url" {
  statement_id           = "AllowPublicFunctionUrl"
  action                 = "lambda:InvokeFunctionUrl"
  function_name          = aws_lambda_function.api.function_name
  principal              = "*"
  function_url_auth_type = "NONE"
}

resource "aws_lambda_permission" "public_url_invoke" {
  statement_id             = "AllowPublicFunctionUrlInvoke"
  action                   = "lambda:InvokeFunction"
  function_name            = aws_lambda_function.api.function_name
  principal                = "*"
  invoked_via_function_url = true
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

resource "aws_cloudwatch_metric_alarm" "processor_errors" {
  alarm_name          = "${var.project}-processor-errors"
  namespace           = "AWS/Lambda"
  metric_name         = "Errors"
  dimensions          = { FunctionName = aws_lambda_function.processor.function_name }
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
