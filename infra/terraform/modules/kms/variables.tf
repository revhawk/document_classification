variable "name_prefix" {
  description = "Resource naming prefix (e.g. lab-document-classification-dev)"
  type        = string
}

variable "aws_region" {
  description = "Single pinned AWS region (eu-west-2 or eu-west-1)"
  type        = string
}

variable "account_id" {
  description = "AWS Account ID"
  type        = string
}

variable "deletion_window_in_days" {
  description = "KMS key deletion waiting window in days"
  type        = number
  default     = 14
}
