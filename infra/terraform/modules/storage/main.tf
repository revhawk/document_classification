# Module: Option 2 Storage & Ledger (Read-Only Source S3, Work/Sidecar/Progress S3, DynamoDB Ledger, ECR)
# £0.00 idle cost when `kms_key_arn = null` (SSE-S3 + PAY_PER_REQUEST DynamoDB).

locals {
  create_source_bucket = var.existing_source_bucket_name == ""
  source_bucket_name   = local.create_source_bucket ? aws_s3_bucket.source[0].id : var.existing_source_bucket_name
  source_bucket_arn    = local.create_source_bucket ? aws_s3_bucket.source[0].arn : "arn:aws:s3:::${var.existing_source_bucket_name}"
  sse_algorithm        = var.kms_key_arn != null ? "aws:kms" : "AES256"
}

# --- 1. Read-Only Source Document Bucket (Created unless an existing Client VPC bucket is supplied) ---

resource "aws_s3_bucket" "source" {
  count         = local.create_source_bucket ? 1 : 0
  bucket        = "${var.name_prefix}-source-${var.account_id}"
  force_destroy = var.allow_force_destroy

  tags = {
    Name = "${var.name_prefix}-source"
    Role = "ReadOnlySourceDocuments"
  }
}

resource "aws_s3_bucket_public_access_block" "source" {
  count                   = local.create_source_bucket ? 1 : 0
  bucket                  = aws_s3_bucket.source[0].id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_versioning" "source" {
  count  = local.create_source_bucket ? 1 : 0
  bucket = aws_s3_bucket.source[0].id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "source" {
  count  = local.create_source_bucket ? 1 : 0
  bucket = aws_s3_bucket.source[0].id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm     = local.sse_algorithm
      kms_master_key_id = var.kms_key_arn
    }
    bucket_key_enabled = var.kms_key_arn != null
  }
}

resource "aws_s3_bucket_policy" "source_tls_only" {
  count  = local.create_source_bucket ? 1 : 0
  bucket = aws_s3_bucket.source[0].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid       = "DenyInsecureTransport"
      Effect    = "Deny"
      Principal = "*"
      Action    = "s3:*"
      Resource = [
        aws_s3_bucket.source[0].arn,
        "${aws_s3_bucket.source[0].arn}/*"
      ]
      Condition = {
        Bool = { "aws:SecureTransport" = "false" }
      }
    }]
  })
}

# --- 2. Work Bucket (Sharded Sidecars, Lock-Free Individual Progress Files, Exports) ---

resource "aws_s3_bucket" "work" {
  bucket        = "${var.name_prefix}-work-${var.account_id}"
  force_destroy = var.allow_force_destroy

  tags = {
    Name = "${var.name_prefix}-work"
    Role = "SidecarsProgressAndExports"
  }
}

resource "aws_s3_bucket_public_access_block" "work" {
  bucket                  = aws_s3_bucket.work.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_versioning" "work" {
  bucket = aws_s3_bucket.work.id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "work" {
  bucket = aws_s3_bucket.work.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm     = local.sse_algorithm
      kms_master_key_id = var.kms_key_arn
    }
    bucket_key_enabled = var.kms_key_arn != null
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "work" {
  bucket = aws_s3_bucket.work.id

  rule {
    id     = "expire-progress-events"
    status = "Enabled"
    filter {
      prefix = "progress_events/"
    }
    expiration {
      days = 14
    }
    noncurrent_version_expiration {
      noncurrent_days = 7
    }
  }

  rule {
    id     = "expire-work-artifacts"
    status = "Enabled"
    filter {}
    expiration {
      days = var.work_retention_days
    }
    noncurrent_version_expiration {
      noncurrent_days = 14
    }
    abort_incomplete_multipart_upload {
      days_after_initiation = 3
    }
  }
}

resource "aws_s3_bucket_policy" "work_tls_only" {
  bucket = aws_s3_bucket.work.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid       = "DenyInsecureTransport"
      Effect    = "Deny"
      Principal = "*"
      Action    = "s3:*"
      Resource = [
        aws_s3_bucket.work.arn,
        "${aws_s3_bucket.work.arn}/*"
      ]
      Condition = {
        Bool = { "aws:SecureTransport" = "false" }
      }
    }]
  })
}

# --- 3. DynamoDB Document Ledger (PAY_PER_REQUEST = £0 idle) ---

resource "aws_dynamodb_table" "ledger" {
  name         = "${var.name_prefix}-ledger"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "file_id"

  attribute {
    name = "file_id"
    type = "S"
  }

  attribute {
    name = "action_code"
    type = "S"
  }

  attribute {
    name = "weighted_confidence"
    type = "N"
  }

  attribute {
    name = "content_sha256"
    type = "S"
  }

  global_secondary_index {
    name            = "action_code-index"
    projection_type = "ALL"

    key_schema {
      attribute_name = "action_code"
      key_type       = "HASH"
    }

    key_schema {
      attribute_name = "weighted_confidence"
      key_type       = "RANGE"
    }
  }

  global_secondary_index {
    name            = "sha256-index"
    projection_type = "ALL"

    key_schema {
      attribute_name = "content_sha256"
      key_type       = "HASH"
    }
  }

  server_side_encryption {
    enabled     = true
    kms_key_arn = var.kms_key_arn
  }

  point_in_time_recovery {
    enabled = var.enable_pitr
  }

  tags = {
    Name = "${var.name_prefix}-ledger"
  }
}

# --- 4. Single-Region Private ECR Repository for Lambda Container Image ---

resource "aws_ecr_repository" "pipeline" {
  name                 = var.ecr_repository_name
  image_tag_mutability = "IMMUTABLE"
  force_delete         = var.allow_force_destroy

  image_scanning_configuration {
    scan_on_push = true
  }

  encryption_configuration {
    encryption_type = var.kms_key_arn != null ? "KMS" : "AES256"
    kms_key         = var.kms_key_arn
  }

  tags = {
    Name = var.ecr_repository_name
  }
}

resource "aws_ecr_lifecycle_policy" "pipeline" {
  repository = aws_ecr_repository.pipeline.name
  policy = jsonencode({
    rules = [{
      rulePriority = 1
      description  = "Keep last 5 container images to minimize storage cost"
      selection = {
        tagStatus   = "any"
        countType   = "imageCountMoreThan"
        countNumber = 5
      }
      action = {
        type = "expire"
      }
    }]
  })
}
