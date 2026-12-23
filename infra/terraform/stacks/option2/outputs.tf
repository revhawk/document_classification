output "aws_region" {
  description = "Single pinned UK/Ireland AWS region"
  value       = var.aws_region
}

output "source_bucket_name" {
  description = "Read-only source documents S3 bucket"
  value       = module.storage.source_bucket_name
}

output "work_bucket_name" {
  description = "Work bucket (sharded JSON sidecars, individual progress files, Excel exports)"
  value       = module.storage.work_bucket_name
}

output "dynamodb_table_name" {
  description = "DynamoDB ledger table name"
  value       = module.storage.dynamodb_table_name
}

output "ecr_repository_url" {
  description = "Single-region private ECR repository URL for pushing Containerfile.lambda"
  value       = module.storage.ecr_repository_url
}

output "lambda_function_arns" {
  description = "Deployed Option 2 ARM64 Lambda function ARNs (empty until lambda_image_uri is set)"
  value       = module.pipeline_compute.lambda_function_arns
}

output "state_machine_arn" {
  description = "Step Functions Distributed Map state machine ARN (null until lambda_image_uri is set)"
  value       = module.pipeline_compute.state_machine_arn
}

output "resource_group_name" {
  description = "AWS Resource Group showing all project services together in the AWS Console"
  value       = module.pipeline_compute.resource_group_name
}

output "vpc_id" {
  description = "Isolated VPC ID (null when enable_vpc_isolation = false)"
  value       = var.enable_vpc_isolation ? module.vpc_endpoints[0].vpc_id : null
}

output "hitl_api_url" {
  description = "IAM-authenticated Web HITL Dashboard HTTPS URL (null until enable_hitl_api_gateway = true and lambda_image_uri is set)"
  value       = module.pipeline_compute.hitl_api_url
}
