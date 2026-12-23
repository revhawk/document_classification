# Root Stack: Option 2 Serverless Split-Lambda Document Classification Pipeline
# Supports BOTH:
#   - Personal AWS Lab Mode (enable_vpc_isolation = false, enable_kms_cmk = false) -> £0.00 idle cost
#   - Hardened Client VPC Mode (enable_vpc_isolation = true, enable_kms_cmk = true) -> Air-gapped PrivateLink + CMK

data "aws_caller_identity" "current" {}

locals {
  account_id        = data.aws_caller_identity.current.account_id
  name_prefix       = "${var.prefix}-${var.app_name}-${var.stage}"
  kms_key_arn       = var.enable_kms_cmk ? module.kms[0].kms_key_arn : null
  asl_template_path = "${path.module}/../../../../step_functions/remediation_workflow.asl.json"
}

module "kms" {
  count  = var.enable_kms_cmk ? 1 : 0
  source = "../../modules/kms"

  name_prefix = local.name_prefix
  aws_region  = var.aws_region
  account_id  = local.account_id
}

module "vpc_endpoints" {
  count  = var.enable_vpc_isolation ? 1 : 0
  source = "../../modules/vpc_endpoints"

  name_prefix          = local.name_prefix
  aws_region           = var.aws_region
  vpc_cidr             = var.vpc_cidr
  private_subnet_cidrs = var.private_subnet_cidrs
  kms_key_arn          = local.kms_key_arn
}

module "storage" {
  source = "../../modules/storage"

  name_prefix                 = local.name_prefix
  account_id                  = local.account_id
  ecr_repository_name         = "${var.prefix}-${var.app_name}"
  existing_source_bucket_name = var.existing_source_bucket_name
  kms_key_arn                 = local.kms_key_arn
  work_retention_days         = var.work_retention_days
  enable_pitr                 = var.enable_pitr
  allow_force_destroy         = var.allow_force_destroy
}

module "pipeline_compute" {
  source = "../../modules/pipeline_compute"

  name_prefix             = local.name_prefix
  app_name                = var.app_name
  stage                   = var.stage
  aws_region              = var.aws_region
  account_id              = local.account_id
  source_bucket_arn       = module.storage.source_bucket_arn
  work_bucket_name        = module.storage.work_bucket_name
  work_bucket_arn         = module.storage.work_bucket_arn
  dynamodb_table_name     = module.storage.dynamodb_table_name
  dynamodb_table_arn      = module.storage.dynamodb_table_arn
  lambda_image_uri        = var.lambda_image_uri
  bedrock_model_id        = var.bedrock_model_id
  asl_template_path       = local.asl_template_path
  kms_key_arn             = local.kms_key_arn
  subnet_ids              = var.enable_vpc_isolation ? module.vpc_endpoints[0].private_subnet_ids : []
  security_group_ids      = var.enable_vpc_isolation ? [module.vpc_endpoints[0].lambda_security_group_id] : []
  log_retention_days      = var.log_retention_days
  enable_hitl_api_gateway = var.enable_hitl_api_gateway
}
