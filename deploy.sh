#!/usr/bin/env bash
# ==============================================================================
# Provision Lightweight £0-Idle AWS Services + Consistent Tags + Resource Group
# Mirrors AWS_chatbot_experiment/deploy.sh with strict UK/Ireland single-region
# enforcement (eu-west-2 London OR eu-west-1 Ireland ONLY).
#
# Usage:
#   ./deploy.sh [--config <file>] [--yes|-y] [--skip-verify] [stage] [region]
# ==============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/scripts/lib/common.sh"
source "${SCRIPT_DIR}/scripts/aws_services.sh"
source "${SCRIPT_DIR}/scripts/resource_group.sh"

CONFIG_FILE="${SCRIPT_DIR}/config.env"
AUTO_APPROVE="false"
SKIP_VERIFY="false"
POSITIONAL_ARGS=()

while [ "$#" -gt 0 ]; do
  case "$1" in
    --config)
      CONFIG_FILE="${2:-}"
      shift 2
      ;;
    --yes|-y)
      AUTO_APPROVE="true"
      shift
      ;;
    --skip-verify)
      SKIP_VERIFY="true"
      shift
      ;;
    *)
      POSITIONAL_ARGS+=("$1")
      shift
      ;;
  esac
done
set -- "${POSITIONAL_ARGS[@]+"${POSITIONAL_ARGS[@]}"}"

if [ -f "${CONFIG_FILE}" ]; then
  echo "Loading configuration from ${CONFIG_FILE}"
  # shellcheck disable=SC1090
  source "${CONFIG_FILE}"
fi

[ -n "${1:-}" ] && STAGE="$1"
[ -n "${2:-}" ] && AWS_REGION="$2"

prompt_var AWS_REGION "Enter single pinned AWS region (eu-west-2 London OR eu-west-1 Ireland)" "eu-west-2"
validate_uk_ireland_region "${AWS_REGION}"
export AWS_REGION
export AWS_DEFAULT_REGION="${AWS_REGION}"

prompt_var STAGE "Enter deployment stage (dev, staging, prod)" "dev"
if [[ ! "${STAGE}" =~ ^[a-zA-Z0-9_-]+$ ]]; then
  echo "Error: Stage '${STAGE}' must contain only letters, numbers, hyphens, or underscores."
  exit 1
fi

prompt_var APP_NAME "Enter project name for tagging & Resource Group" "document-classification"
validate_slug "${APP_NAME}" "APP_NAME"

prompt_var PREFIX "Enter resource prefix" "lab"
validate_slug "${PREFIX}" "PREFIX"

prompt_var TAG_COST_CENTRE "Enter tag value for 'CostCentre'" "IT"
prompt_var TAG_RESOURCE_ID "Enter tag value for 'ResourceID'" "001"

BEDROCK_MODEL_ID="${BEDROCK_MODEL_ID:-mistral.ministral-3-8b-instruct}"
validate_no_cross_region_model_id "${BEDROCK_MODEL_ID}"

ENABLE_S3_MANIFEST_BUCKET="${ENABLE_S3_MANIFEST_BUCKET:-true}"
ENABLE_ECR_REPO="${ENABLE_ECR_REPO:-false}"
ENABLE_GITHUB_OIDC_ROLE="${ENABLE_GITHUB_OIDC_ROLE:-false}"
GITHUB_REPO="${GITHUB_REPO:-revhawk/document_classification}"
RUN_LOCALITY_VERIFY="${RUN_LOCALITY_VERIFY:-true}"
[ "${SKIP_VERIFY}" = "true" ] && RUN_LOCALITY_VERIFY="false"

require_cmd aws

if ! ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text 2>/dev/null); then
  echo "Error: AWS CLI is not authenticated. Run 'aws sso login' or 'aws login --remote' first."
  exit 1
fi

FULL_PREFIX="${PREFIX}-${APP_NAME}"
SUFFIX=$(date +%s)
RESOURCE_GROUP_NAME="${FULL_PREFIX}-${STAGE}-${SUFFIX}"
LOG_GROUP_NAME="/aws/${FULL_PREFIX}/${STAGE}/pipeline"
EXEC_ROLE_NAME="${FULL_PREFIX}-exec-role-${SUFFIX}"
MANIFEST_BUCKET="${FULL_PREFIX}-manifests-${ACCOUNT_ID}-${SUFFIX}"
ECR_REPO_NAME="${FULL_PREFIX}"
ECR_REPO_ARN=""
ECR_REPO_URI=""
ECR_MANAGED="false"
EXEC_ROLE_ARN=""

echo ""
echo "=============================================================================="
echo " Pre-Deploy Build Plan (Strict Single-Region ${AWS_REGION}, £0 Idle Cost)"
echo "=============================================================================="
echo "  AWS Account:         ${ACCOUNT_ID}"
echo "  Pinned Region:       ${AWS_REGION} (strict single-region — no cross-region profiles)"
echo "  Project / Stage:     ${APP_NAME} / ${STAGE} (Stack=${SUFFIX})"
echo "  Tags applied to all: $(tags_kv)"
echo ""
echo "  [CREATE] CloudWatch Log Group:  ${LOG_GROUP_NAME} (14-day retention)"
if [ "${ENABLE_S3_MANIFEST_BUCKET}" = "true" ]; then
  echo "  [CREATE] S3 Manifest Bucket:    ${MANIFEST_BUCKET} (SSE-S3, TLS-only, 30d expiry)"
else
  echo "  [SKIP]   S3 Manifest Bucket:    disabled"
fi
if [ "${ENABLE_ECR_REPO}" = "true" ]; then
  echo "  [CREATE] Private ECR Repo:      ${ECR_REPO_NAME} (immutable tags, scanOnPush)"
  ECR_MANAGED="true"
else
  echo "  [SKIP]   Private ECR Repo:      disabled"
fi
echo "  [CREATE] Execution IAM Role:    ${EXEC_ROLE_NAME} (OIDC=${ENABLE_GITHUB_OIDC_ROLE})"
echo "  [CREATE] AWS Resource Group:    ${RESOURCE_GROUP_NAME} (groups all tagged services)"
echo "=============================================================================="

if [ "${AUTO_APPROVE}" != "true" ]; then
  read -r -p "Proceed with deployment in ${AWS_REGION}? [y/N]: " CONFIRM
  if [[ ! "${CONFIRM}" =~ ^[Yy]$ ]]; then
    echo "Deployment cancelled."
    exit 0
  fi
fi

init_run_log "deploy" "${FULL_PREFIX}"

deploy_log_group
deploy_manifest_bucket
deploy_ecr_repo
deploy_execution_role
deploy_resource_group

# Persist deployment state for teardown.sh and build.sh discover-aws
cat > "${SCRIPT_DIR}/.env.lab" <<EOT
AWS_REGION="${AWS_REGION}"
ACCOUNT_ID="${ACCOUNT_ID}"
STAGE="${STAGE}"
APP_NAME="${APP_NAME}"
PREFIX="${PREFIX}"
FULL_PREFIX="${FULL_PREFIX}"
SUFFIX="${SUFFIX}"
TAG_COST_CENTRE="${TAG_COST_CENTRE}"
TAG_RESOURCE_ID="${TAG_RESOURCE_ID}"
BEDROCK_MODEL_ID="${BEDROCK_MODEL_ID}"
RESOURCE_GROUP_NAME="${RESOURCE_GROUP_NAME}"
LOG_GROUP_NAME="${LOG_GROUP_NAME}"
MANIFEST_BUCKET="${MANIFEST_BUCKET}"
EXEC_ROLE_NAME="${EXEC_ROLE_NAME}"
EXEC_ROLE_ARN="${EXEC_ROLE_ARN}"
ECR_REPO_NAME="${ECR_REPO_NAME}"
ECR_REPO_URI="${ECR_REPO_URI}"
ECR_REPO_ARN="${ECR_REPO_ARN}"
ECR_MANAGED="${ECR_MANAGED}"
CONFIG_FILE="${CONFIG_FILE}"
EOT

list_resource_group_members "${RESOURCE_GROUP_NAME}" "${AWS_REGION}"

if [ "${RUN_LOCALITY_VERIFY}" = "true" ]; then
  echo ""
  echo "=== 6. Running £0.00 Live Single-Region Model Locality Verification ==="
  "${SCRIPT_DIR}/run.sh" verify-aws || echo "Warning: Container verify-aws skipped/failed; build the image first with './build.sh image'."
fi

echo ""
echo "=== Deployment Complete! ==="
echo "  Resource Group:  ${RESOURCE_GROUP_NAME}"
echo "  Execution Role:  ${EXEC_ROLE_ARN}"
[ -n "${MANIFEST_BUCKET}" ] && echo "  Manifest Bucket: s3://${MANIFEST_BUCKET}"
[ -n "${ECR_REPO_URI}" ] && echo "  ECR Repository:  ${ECR_REPO_URI}"
if [ "${ENABLE_GITHUB_OIDC_ROLE}" = "true" ]; then
  echo ""
  echo "To enable GitHub Actions deploy verification, set repository variable:"
  echo "  AWS_DEPLOY_ROLE_ARN = ${EXEC_ROLE_ARN}"
  echo "  AWS_PINNED_REGION   = ${AWS_REGION}"
fi
echo ""
echo "Run './run.sh discover-aws' anytime to view all tagged services together."
echo "Run './teardown.sh' when finished to delete every provisioned AWS resource."
