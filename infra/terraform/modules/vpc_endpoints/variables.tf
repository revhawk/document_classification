variable "name_prefix" {
  description = "Resource naming prefix"
  type        = string
}

variable "aws_region" {
  description = "Single pinned AWS region (eu-west-2 or eu-west-1)"
  type        = string
}

variable "vpc_cidr" {
  description = "CIDR block for isolated VPC"
  type        = string
  default     = "10.42.0.0/16"
}

variable "private_subnet_cidrs" {
  description = "Private isolated subnet CIDRs across 2 AZs"
  type        = list(string)
  default     = ["10.42.1.0/24", "10.42.2.0/24"]
}

variable "availability_zones" {
  description = "Optional explicit AZ list (defaults to first 2 AZs in var.aws_region)"
  type        = list(string)
  default     = []
}

variable "kms_key_arn" {
  description = "Optional KMS key ARN for VPC Flow Logs encryption"
  type        = string
  default     = null
}
