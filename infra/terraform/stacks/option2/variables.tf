variable "aws_region" {
  description = "Single pinned AWS region — strictly UK (eu-west-2) OR Ireland (eu-west-1)"
  type        = string
  default     = "eu-west-2"

  validation {
    condition     = contains(["eu-west-2", "eu-west-1"], var.aws_region)
    error_message = "Data locality violation: aws_region must be strictly 'eu-west-2' (London) or 'eu-west-1' (Ireland)."
  }
}

variable "stage" {
  description = "Deployment stage (dev, staging, prod)"
  type        = string
  default     = "dev"

  validation {
    condition     = can(regex("^[a-zA-Z0-9_-]+$", var.stage))
    error_message = "stage must contain only letters, numbers, hyphens, or underscores."
  }
}

variable "prefix" {
  description = "Short environment prefix (e.g. lab, client)"
  type        = string
  default     = "lab"

  validation {
    condition     = can(regex("^[a-z0-9-]+$", var.prefix))
    error_message = "prefix must be lowercase alphanumeric and hyphens only."
  }
}

variable "app_name" {
  description = "Project slug used for naming, tagging, and AWS Resource Group"
  type        = string
  default     = "document-classification"

  validation {
    condition     = can(regex("^[a-z0-9-]+$", var.app_name))
    error_message = "app_name must be lowercase alphanumeric and hyphens only."
  }
}

variable "cost_centre" {
  description = "AWS CostCentre tag"
  type        = string
  default     = "IT"
}

variable "resource_id" {
  description = "AWS ResourceID tag"
  type        = string
  default     = "001"
}

variable "bedrock_model_id" {
  description = "Native single-region ON_DEMAND Bedrock foundation model ID (NO eu.*, global.*, us.*, or inference-profile ARNs)"
  type        = string
  default     = "mistral.ministral-3-8b-instruct"

  validation {
    condition = (
      !startswith(lower(var.bedrock_model_id), "eu.") &&
      !startswith(lower(var.bedrock_model_id), "global.") &&
      !startswith(lower(var.bedrock_model_id), "us.") &&
      !startswith(lower(var.bedrock_model_id), "apac.") &&
      !startswith(lower(var.bedrock_model_id), "jp.") &&
      !startswith(lower(var.bedrock_model_id), "au.") &&
      !can(regex(":(application-)?inference-profile/|:(default-)?prompt-router/", lower(var.bedrock_model_id)))
    )
    error_message = "Data locality violation: cross-region Bedrock inference profiles and prompt routers are strictly prohibited."
  }
}

variable "lambda_image_uri" {
  description = "Single-region ECR image URI for the 5 Option 2 Lambdas. Leave empty on initial bootstrap to create ECR/S3/DynamoDB first."
  type        = string
  default     = ""

  validation {
    condition     = var.lambda_image_uri == "" || can(regex("\\.dkr\\.ecr\\.(eu-west-2|eu-west-1)\\.amazonaws\\.com/", var.lambda_image_uri))
    error_message = "lambda_image_uri must reside in a UK (eu-west-2) or Ireland (eu-west-1) ECR registry."
  }
}

variable "existing_source_bucket_name" {
  description = "Optional existing read-only source documents bucket (for Client VPCs where source files already exist)"
  type        = string
  default     = ""
}

variable "enable_vpc_isolation" {
  description = "Provision 2-AZ isolated PrivateLink VPC (zero IGW/NAT). Keep false in personal AWS (£0 idle); set true for Client VPC."
  type        = bool
  default     = false
}

variable "enable_kms_cmk" {
  description = "Provision Customer-Managed KMS Key (~$1/month). Keep false in personal AWS (£0 idle); set true for Client VPC."
  type        = bool
  default     = false
}

variable "vpc_cidr" {
  description = "VPC CIDR block used when enable_vpc_isolation = true"
  type        = string
  default     = "10.42.0.0/16"
}

variable "private_subnet_cidrs" {
  description = "Two private subnet CIDRs across 2 AZs when enable_vpc_isolation = true"
  type        = list(string)
  default     = ["10.42.1.0/24", "10.42.2.0/24"]
}

variable "work_retention_days" {
  description = "Days before work bucket objects (sidecars, exports) expire"
  type        = number
  default     = 30
}

variable "log_retention_days" {
  description = "CloudWatch Log Group retention in days"
  type        = number
  default     = 14
}

variable "enable_pitr" {
  description = "Enable DynamoDB Point-in-Time Recovery"
  type        = bool
  default     = true
}

variable "allow_force_destroy" {
  description = "Allow terraform destroy on non-empty lab buckets/ECR (set false in prod)"
  type        = bool
  default     = false
}

variable "enable_hitl_api_gateway" {
  description = "Expose an IAM-authenticated API Gateway HTTP API for the Web HITL & Live Progress Dashboard (£0 idle)"
  type        = bool
  default     = false
}
