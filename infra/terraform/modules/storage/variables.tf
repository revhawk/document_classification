variable "name_prefix" {
  description = "Resource naming prefix"
  type        = string
}

variable "account_id" {
  description = "AWS Account ID"
  type        = string
}

variable "ecr_repository_name" {
  description = "Private ECR repository name for the Option 2 Lambda container image"
  type        = string
}

variable "existing_source_bucket_name" {
  description = "Optional existing read-only source S3 bucket name (leave empty to create a lab bucket)"
  type        = string
  default     = ""
}

variable "kms_key_arn" {
  description = "Optional Customer-Managed KMS Key ARN (null uses SSE-S3 / AWS-managed encryption at £0)"
  type        = string
  default     = null
}

variable "work_retention_days" {
  description = "Lifecycle expiration in days for work/sidecars/exports bucket objects"
  type        = number
  default     = 30
}

variable "enable_pitr" {
  description = "Enable DynamoDB Point-in-Time Recovery"
  type        = bool
  default     = true
}

variable "allow_force_destroy" {
  description = "Allow Terraform destroy to remove non-empty lab buckets/ECR (set false in prod)"
  type        = bool
  default     = false
}
