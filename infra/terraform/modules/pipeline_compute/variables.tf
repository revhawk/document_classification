variable "name_prefix" {
  type = string
}

variable "app_name" {
  type = string
}

variable "stage" {
  type = string
}

variable "aws_region" {
  type = string
}

variable "account_id" {
  type = string
}

variable "source_bucket_arn" {
  type = string
}

variable "work_bucket_name" {
  type = string
}

variable "work_bucket_arn" {
  type = string
}

variable "dynamodb_table_name" {
  type = string
}

variable "dynamodb_table_arn" {
  type = string
}

variable "lambda_image_uri" {
  description = "ECR image URI (e.g. <account>.dkr.ecr.eu-west-2.amazonaws.com/lab-document-classification:v0.2.0). Leave empty on Stage 1 bootstrap to create ECR/S3/DynamoDB first."
  type        = string
  default     = ""
}

variable "bedrock_model_id" {
  description = "Native single-region ON_DEMAND Bedrock model ID"
  type        = string
}

variable "asl_template_path" {
  description = "Path to step_functions/remediation_workflow.asl.json"
  type        = string
}

variable "kms_key_arn" {
  type    = string
  default = null
}

variable "subnet_ids" {
  type    = list(string)
  default = []
}

variable "security_group_ids" {
  type    = list(string)
  default = []
}

variable "log_retention_days" {
  type    = number
  default = 14
}

variable "enable_hitl_api_gateway" {
  description = "Deploy an IAM-authenticated API Gateway HTTP API in front of the HITL dashboard Lambda"
  type        = bool
  default     = false
}
