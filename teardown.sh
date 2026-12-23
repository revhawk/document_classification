#!/usr/bin/env bash
# ==============================================================================
# Clean Teardown of All AWS Resources Provisioned by ./deploy.sh
# Mirrors AWS_chatbot_experiment/teardown.sh
# ==============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/scripts/lib/common.sh"
source "${SCRIPT_DIR}/scripts/aws_services.sh"
source "${SCRIPT_DIR}/scripts/resource_group.sh"

AUTO_APPROVE="false"
while [ "$#" -gt 0 ]; do
  case "$1" in
    --yes|-y)
      AUTO_APPROVE="true"
      shift
      ;;
    *)
      echo "Unknown option: $1"
      echo "Usage: ./teardown.sh [--yes|-y]"
      exit 1
      ;;
  esac
done

if [ ! -f "${SCRIPT_DIR}/.env.lab" ]; then
  echo "Error: .env.lab not found. Nothing deployed to tear down."
  exit 1
fi

# shellcheck disable=SC1091
source "${SCRIPT_DIR}/.env.lab"
validate_uk_ireland_region "${AWS_REGION}"

echo "=== Planned Teardown in ${AWS_REGION} ==="
echo "  Resource Group:  ${RESOURCE_GROUP_NAME:-<none>}"
echo "  Execution Role:  ${EXEC_ROLE_NAME:-<none>}"
echo "  Manifest Bucket: ${MANIFEST_BUCKET:-<none>}"
echo "  Log Group:       ${LOG_GROUP_NAME:-<none>}"
[ "${ECR_MANAGED:-false}" = "true" ] && echo "  ECR Repository:  ${ECR_REPO_NAME:-<none>}"

if [ "${AUTO_APPROVE}" != "true" ]; then
  read -r -p "Delete all resources listed above in ${AWS_REGION}? [y/N]: " CONFIRM
  if [[ ! "${CONFIRM}" =~ ^[Yy]$ ]]; then
    echo "Teardown cancelled."
    exit 0
  fi
fi

init_run_log "teardown" "${FULL_PREFIX:-lab-document-classification}"

teardown_aws_services
teardown_resource_group

rm -f "${SCRIPT_DIR}/.env.lab"
echo "=== Teardown Complete! All provisioned AWS resources removed. ==="
