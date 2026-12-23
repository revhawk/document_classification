output "source_bucket_name" {
  description = "Read-only source documents S3 bucket name"
  value       = local.source_bucket_name
}

output "source_bucket_arn" {
  description = "Read-only source documents S3 bucket ARN"
  value       = local.source_bucket_arn
}

output "work_bucket_name" {
  description = "Work bucket name (sidecars, individual progress files, exports)"
  value       = aws_s3_bucket.work.id
}

output "work_bucket_arn" {
  description = "Work bucket ARN"
  value       = aws_s3_bucket.work.arn
}

output "dynamodb_table_name" {
  description = "DynamoDB ledger table name"
  value       = aws_dynamodb_table.ledger.name
}

output "dynamodb_table_arn" {
  description = "DynamoDB ledger table ARN"
  value       = aws_dynamodb_table.ledger.arn
}

output "ecr_repository_url" {
  description = "Single-region ECR repository URL"
  value       = aws_ecr_repository.pipeline.repository_url
}

output "ecr_repository_arn" {
  description = "Single-region ECR repository ARN"
  value       = aws_ecr_repository.pipeline.arn
}
