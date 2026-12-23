# Module: Customer-Managed KMS Key (Client VPC Hardening)
# Provisioned only when `enable_kms_cmk = true` (Personal AWS Lab keeps this false for £0 idle cost).

resource "aws_kms_key" "pipeline" {
  description             = "${var.name_prefix} CMK for S3, DynamoDB, CloudWatch Logs, and ECR (${var.aws_region})"
  deletion_window_in_days = var.deletion_window_in_days
  enable_key_rotation     = true

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "EnableRootAccountAdministration"
        Effect = "Allow"
        Principal = {
          AWS = "arn:aws:iam::${var.account_id}:root"
        }
        Action   = "kms:*"
        Resource = "*"
      },
      {
        Sid    = "AllowRegionalCloudWatchLogs"
        Effect = "Allow"
        Principal = {
          Service = "logs.${var.aws_region}.amazonaws.com"
        }
        Action = [
          "kms:Encrypt*",
          "kms:Decrypt*",
          "kms:ReEncrypt*",
          "kms:GenerateDataKey*",
          "kms:Describe*"
        ]
        Resource = "*"
        Condition = {
          ArnLike = {
            "kms:EncryptionContext:aws:logs:arn" = "arn:aws:logs:${var.aws_region}:${var.account_id}:log-group:*"
          }
        }
      },
      {
        Sid    = "AllowRegionalS3AndDynamoDB"
        Effect = "Allow"
        Principal = {
          Service = [
            "s3.amazonaws.com",
            "dynamodb.amazonaws.com",
            "ecr.amazonaws.com"
          ]
        }
        Action = [
          "kms:Encrypt",
          "kms:Decrypt",
          "kms:ReEncrypt*",
          "kms:GenerateDataKey*",
          "kms:DescribeKey"
        ]
        Resource = "*"
        Condition = {
          StringEquals = {
            "kms:CallerAccount" = var.account_id
          }
        }
      }
    ]
  })

  tags = {
    Name = "${var.name_prefix}-cmk"
  }
}

resource "aws_kms_alias" "pipeline" {
  name          = "alias/${var.name_prefix}-cmk"
  target_key_id = aws_kms_key.pipeline.key_id
}
