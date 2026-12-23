output "kms_key_arn" {
  description = "ARN of the Customer-Managed KMS Key"
  value       = aws_kms_key.pipeline.arn
}

output "kms_key_id" {
  description = "ID of the Customer-Managed KMS Key"
  value       = aws_kms_key.pipeline.key_id
}
