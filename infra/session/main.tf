# Ephemeral streaming box: Kafka + Schema Registry + Flink + bronze-bridge + prediction worker on one EC2.
#   terraform apply    -> start a demo session (~10 min to build images and catch up from Bronze)
#   terraform destroy  -> $0. The box also terminates itself after var.max_hours as a safety net.
# All durable state is in S3 (Bronze, Iceberg) + Glue + DynamoDB, so nothing is lost on destroy.
terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "~> 5.0" }
  }
}

provider "aws" {
  region = var.region
}

variable "region" {
  default = "eu-west-3"
}
variable "project" {
  default = "gbfs-lakehouse"
}
variable "instance_type" {
  default = "t4g.large" # 2 vCPU / 8 GiB arm64, ~$0.08/h. t4g.xlarge catches up faster.
}
variable "max_hours" {
  default = 2
}

data "aws_caller_identity" "current" {}
data "aws_vpc" "default" {
  default = true
}
data "aws_ssm_parameter" "al2023_arm" {
  name = "/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-arm64"
}

locals {
  bucket = "${var.project}-${data.aws_caller_identity.current.account_id}"
  repo   = "${path.module}/../../dist/repo.tar.gz"
}

resource "aws_s3_object" "repo" {
  bucket = local.bucket
  key    = "deploy/repo.tar.gz"
  source = local.repo
  etag   = filemd5(local.repo)
}

data "aws_iam_policy_document" "ec2_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["ec2.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "box" {
  name               = "${var.project}-session-box"
  assume_role_policy = data.aws_iam_policy_document.ec2_assume.json
}

resource "aws_iam_role_policy_attachment" "ssm" {
  role       = aws_iam_role.box.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore" # shell via Session Manager, no SSH port
}

resource "aws_iam_role_policy" "box" {
  role = aws_iam_role.box.id
  policy = jsonencode({ Version = "2012-10-17", Statement = [
    { Effect = "Allow", Action = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"], Resource = "arn:aws:s3:::${local.bucket}/*" },
    { Effect = "Allow", Action = ["s3:ListBucket", "s3:GetBucketLocation"], Resource = "arn:aws:s3:::${local.bucket}" },
    { Effect = "Allow", Action = ["glue:GetDatabase", "glue:GetDatabases", "glue:CreateDatabase", "glue:GetTable", "glue:GetTables",
      "glue:CreateTable", "glue:UpdateTable"], Resource = "*" },
    { Effect = "Allow", Action = ["dynamodb:BatchWriteItem", "dynamodb:PutItem"],
      Resource = "arn:aws:dynamodb:${var.region}:${data.aws_caller_identity.current.account_id}:table/station_latest" },
  ] })
}

resource "aws_iam_instance_profile" "box" {
  name = "${var.project}-session-box"
  role = aws_iam_role.box.name
}

resource "aws_security_group" "box" {
  name   = "${var.project}-session-box"
  vpc_id = data.aws_vpc.default.id
  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
  # no ingress: the map is served by the API Lambda, the shell by SSM
}

resource "aws_instance" "box" {
  ami                                  = data.aws_ssm_parameter.al2023_arm.value
  instance_type                        = var.instance_type
  iam_instance_profile                 = aws_iam_instance_profile.box.name
  vpc_security_group_ids               = [aws_security_group.box.id]
  associate_public_ip_address          = true # default VPC public subnet: no NAT gateway needed
  instance_initiated_shutdown_behavior = "terminate"
  metadata_options {
    http_tokens                 = "required"
    http_put_response_hop_limit = 2 # containers reach instance-profile credentials through IMDS
  }
  root_block_device {
    volume_size = 30
    volume_type = "gp3"
  }
  user_data_replace_on_change = true
  user_data = <<-EOF
    #!/bin/bash
    set -euxo pipefail
    shutdown -h +${var.max_hours * 60}
    dnf install -y docker
    mkdir -p /usr/libexec/docker/cli-plugins
    curl -sSL https://github.com/docker/compose/releases/download/v2.35.1/docker-compose-linux-aarch64 \
      -o /usr/libexec/docker/cli-plugins/docker-compose && chmod +x /usr/libexec/docker/cli-plugins/docker-compose
    systemctl enable --now docker
    mkdir -p /opt/app && cd /opt/app
    aws s3 cp s3://${local.bucket}/deploy/repo.tar.gz - | tar -xz
    cat > config/aws.env <<ENV
    BRONZE_BUCKET=${local.bucket}
    S3_ENDPOINT_URL=
    AWS_ACCESS_KEY_ID=
    AWS_SECRET_ACCESS_KEY=
    AWS_REGION=${var.region}
    AWS_DEFAULT_REGION=${var.region}
    DYNAMODB_ENDPOINT_URL=
    ICEBERG_WAREHOUSE=s3://${local.bucket}/warehouse
    ICEBERG_CATALOG_PROPS='catalog-impl' = 'org.apache.iceberg.aws.glue.GlueCatalog'
    ICEBERG_COMMIT_INTERVAL=5 min
    ENV
    sed -i "s|^ICEBERG_CATALOG_PROPS=\(.*\)$|ICEBERG_CATALOG_PROPS=\"\1\"|" config/aws.env
    docker compose -f docker-compose.yml -f docker-compose.aws.yml up -d --build \
      kafka kafka-init schema-registry jobmanager taskmanager flink-submit bronze-bridge prediction-worker
  EOF
  tags = { Name = "${var.project}-session" }
  depends_on = [aws_s3_object.repo]
}

output "instance_id" {
  value = aws_instance.box.id
}
output "shell" {
  value = "aws ssm start-session --region ${var.region} --target ${aws_instance.box.id}"
}
