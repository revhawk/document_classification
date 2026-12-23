#!/usr/bin/env bash
# ==============================================================================
# Build, Security Scan & 5-Tier Test Script (Podman / Docker + uv)
# Strictly handles image builds, security linting/CVE scanning, and testing.
# For runtime execution (mock-run, preflight, dry-run, HITL UI), use ./run.sh.
#
# Usage:
#   ./build.sh image [--no-cache]   Build multi-stage uv Containerfile with OCI labels
#   ./build.sh unit                 Run fast unit tests in air-gapped container (£0.00)
#   ./build.sh contract             Run schema, ASL, catalog & Lambda contract tests (£0.00)
#   ./build.sh integration          Run multi-module integration tests (£0.00)
#   ./build.sh e2e                  Run full end-to-end mock + HITL + Excel tests (£0.00)
#   ./build.sh mutation             Run security & guardrail mutation tests (£0.00)
#   ./build.sh test                 Run unit + contract + integration + e2e in container (£0.00)
#   ./build.sh scan                 Run Hadolint + Trivy + base digest inspection (£0.00)
#   ./build.sh all                  Run full local CI gate: image -> scan -> test -> mutation
# ==============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/scripts/lib/common.sh"

if [ -f "${SCRIPT_DIR}/config.env" ]; then
  # shellcheck disable=SC1091
  source "${SCRIPT_DIR}/config.env"
fi

AWS_REGION="${AWS_REGION:-eu-west-2}"
STAGE="${STAGE:-dev}"
APP_NAME="${APP_NAME:-document-classification}"
TAG_COST_CENTRE="${TAG_COST_CENTRE:-IT}"
TAG_RESOURCE_ID="${TAG_RESOURCE_ID:-001}"
BEDROCK_MODEL_ID="${BEDROCK_MODEL_ID:-mistral.ministral-3-8b-instruct}"
IMAGE_NAME="${IMAGE_NAME:-document-classification}"

validate_uk_ireland_region "${AWS_REGION}"
validate_no_cross_region_model_id "${BEDROCK_MODEL_ID}"

ENGINE="$(detect_container_engine)"

AIRGAPPED_FLAGS=(
  --rm
  --network=none
  --read-only
  --tmpfs /tmp:rw,noexec,nosuid,size=128m
  --cap-drop=ALL
  --security-opt=no-new-privileges:true
)

cmd_image() {
  local extra_flags=()
  if [ "${1:-}" = "--no-cache" ]; then
    extra_flags+=(--no-cache)
  fi
  echo "=== Building '${IMAGE_NAME}' with ${ENGINE} + uv (DataLocality=${AWS_REGION}) ==="
  "${ENGINE}" build \
    -f "${SCRIPT_DIR}/Containerfile" \
    -t "${IMAGE_NAME}" \
    --label "project=${APP_NAME}" \
    --label "stage=${STAGE}" \
    --label "cost_centre=${TAG_COST_CENTRE}" \
    --label "resource_id=${TAG_RESOURCE_ID}" \
    --label "data_locality=${AWS_REGION}" \
    "${extra_flags[@]}" \
    "${SCRIPT_DIR}"
  echo ""
  echo "Built '${IMAGE_NAME}'. Inspect tagged images with:"
  echo "  ${ENGINE} images --filter label=project=${APP_NAME}"
}

cmd_lint() {
  echo "=== Running Static Quality & Security Gates (ruff + mypy + bandit) inside air-gapped '${IMAGE_NAME}' (£0.00) ==="
  "${ENGINE}" run "${AIRGAPPED_FLAGS[@]}" "${IMAGE_NAME}" \
    bash -c "ruff check --cache-dir /tmp/.ruff document_classification lambdas tests && \
             mypy --cache-dir /tmp/.mypy document_classification lambdas && \
             bandit -c pyproject.toml -r document_classification lambdas -ll -q"
}

cmd_pytest_tier() {
  local label="$1"
  shift
  echo "=== Running ${label} inside air-gapped '${IMAGE_NAME}' (£0.00) ==="
  "${ENGINE}" run "${AIRGAPPED_FLAGS[@]}" -e COVERAGE_FILE=/tmp/.coverage "${IMAGE_NAME}" \
    pytest -v --cov=document_classification --cov-report=term "$@"
}

cmd_mutation() {
  echo "=== Running Guardrail & Security Mutation Tests inside air-gapped '${IMAGE_NAME}' (£0.00) ==="
  "${ENGINE}" run "${AIRGAPPED_FLAGS[@]}" "${IMAGE_NAME}" python tests/mutation_test.py
}

cmd_scan() {
  echo "=== Running Container Security Checks (£0.00) ==="
  echo "--- 1. Hadolint (Containerfile lint) ---"
  "${ENGINE}" run --rm -i docker.io/hadolint/hadolint hadolint --ignore DL3008 - < "${SCRIPT_DIR}/Containerfile"

  echo ""
  echo "--- 2. Base Image Digest Check ---"
  "${ENGINE}" inspect --format 'Base digest info: {{index .RepoDigests 0}}' docker.io/library/python:3.12-slim 2>/dev/null || \
    echo "  Run '${ENGINE} pull docker.io/library/python:3.12-slim' to inspect pinned SHA-256 digest."

  echo ""
  echo "--- 3. Trivy CVE Scan ---"
  if command -v trivy >/dev/null 2>&1; then
    trivy image --severity HIGH,CRITICAL --exit-code 1 --ignore-unfixed "${IMAGE_NAME}"
  else
    echo "  'trivy' not installed on host (GitHub Actions runs Trivy automatically on push)."
  fi
}

cmd_tf_validate() {
  echo "=== Validating Option 2 Terraform IaC (fmt + init -backend=false + validate) via ${ENGINE} (£0.00) ==="
  local z=""
  if [ "${ENGINE}" = "podman" ] && [ -d /sys/fs/selinux ]; then
    z=":Z"
  fi
  "${ENGINE}" run --rm \
    -v "${SCRIPT_DIR}:/workspace:ro${z}" \
    --entrypoint sh \
    docker.io/hashicorp/terraform:1.10 \
    -c "terraform fmt -check -recursive /workspace/infra/terraform && \
        cp -r /workspace/infra /tmp/infra && \
        cp -r /workspace/step_functions /tmp/step_functions && \
        cd /tmp/infra/terraform/stacks/option2 && \
        terraform init -backend=false -input=false && \
        terraform validate"
}

cmd_all() {
  cmd_image "$@"
  cmd_scan
  cmd_lint
  cmd_pytest_tier "Full Pytest Suite (Unit + Contract + Integration + E2E)" --cov-fail-under=70
  cmd_mutation
  cmd_tf_validate
  echo ""
  echo "=== All Build, Static Security, Terraform IaC & 5-Tier Test Gates PASSED! ==="
}

usage() {
  sed -n '2,18p' "$0"
  exit 1
}

SUBCMD="${1:-}"
[ -z "${SUBCMD}" ] && usage
shift || true

case "${SUBCMD}" in
  image|build) cmd_image "$@" ;;
  lint)        cmd_lint ;;
  unit)        cmd_pytest_tier "Unit Tests" tests/unit ;;
  contract)    cmd_pytest_tier "Contract Tests" tests/contract ;;
  integration) cmd_pytest_tier "Integration Tests" tests/integration ;;
  e2e)         cmd_pytest_tier "End-to-End Tests" tests/e2e ;;
  test)        cmd_pytest_tier "Full Pytest Suite (Unit + Contract + Integration + E2E)" "$@" ;;
  mutation)    cmd_mutation ;;
  scan)        cmd_scan ;;
  tf-validate) cmd_tf_validate ;;
  all)         cmd_all "$@" ;;
  *)           usage ;;
esac
