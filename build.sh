#!/usr/bin/env bash
# ==============================================================================
# Local Container CLI Wrapper (Podman / Docker) for Document Classification
# Mirrors the ephemeral local container workflow from AWS_chatbot_experiment
# with hardened runtime defaults, OCI labels, and £0.00 -> <£0.01 cost stages.
#
# Usage:
#   ./build.sh build [--no-cache]          Build hardened multi-stage container image
#   ./build.sh test                        Run 36 offline unit & locality tests (£0.00)
#   ./build.sh preflight [input_dir]       Run read-only multi-format scan (£0.00)
#   ./build.sh verify-aws                  Check native ON_DEMAND Bedrock model (£0.00)
#   ./build.sh dry-run [input_dir]         Run tiny dry-run + HTML dashboard (<£0.01)
#   ./build.sh discover-aws                List all tagged project AWS services & models (£0.00)
#   ./build.sh scan                        Run Hadolint + Trivy + base digest inspection (£0.00)
#   ./build.sh shell                       Open ephemeral bash shell inside container
# ==============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/scripts/lib/common.sh"
source "${SCRIPT_DIR}/scripts/aws_services.sh"
source "${SCRIPT_DIR}/scripts/resource_group.sh"

# Load optional local config.env & .env.lab
if [ -f "${SCRIPT_DIR}/config.env" ]; then
  # shellcheck disable=SC1091
  source "${SCRIPT_DIR}/config.env"
fi
if [ -f "${SCRIPT_DIR}/.env.lab" ]; then
  # shellcheck disable=SC1091
  source "${SCRIPT_DIR}/.env.lab"
fi

AWS_REGION="${AWS_REGION:-eu-west-2}"
STAGE="${STAGE:-dev}"
APP_NAME="${APP_NAME:-doc-classifier}"
PREFIX="${PREFIX:-lab}"
TAG_COST_CENTRE="${TAG_COST_CENTRE:-IT}"
TAG_RESOURCE_ID="${TAG_RESOURCE_ID:-001}"
CLASSIFIER_BACKEND="${CLASSIFIER_BACKEND:-bedrock}"
BEDROCK_MODEL_ID="${BEDROCK_MODEL_ID:-mistral.ministral-3-8b-instruct}"
IMAGE_NAME="${IMAGE_NAME:-doc-classifier}"
INPUT_DIR="${INPUT_DIR:-./sample_docs}"
OUTPUT_DIR="${OUTPUT_DIR:-./output}"
MAX_WORKERS="${MAX_WORKERS:-2}"

validate_uk_ireland_region "${AWS_REGION}"
validate_no_cross_region_model_id "${BEDROCK_MODEL_ID}"

ENGINE="$(detect_container_engine)"

# Build engine-specific volume suffix (:Z for SELinux on Podman/Linux; omit on Docker Desktop)
vol_suffix() {
  if [ "${ENGINE}" = "podman" ]; then
    echo ",Z"
  else
    echo ""
  fi
}

HARDENED_FLAGS=(
  --rm
  --read-only
  --tmpfs /tmp:rw,noexec,nosuid,size=64m
  --cap-drop=ALL
  --security-opt=no-new-privileges:true
)

load_short_lived_aws_env() {
  if [ -n "${AWS_ACCESS_KEY_ID:-}" ] && [ -n "${AWS_SECRET_ACCESS_KEY:-}" ]; then
    return 0
  fi
  require_cmd aws
  echo "Exporting short-lived AWS credentials from local AWS CLI profile..."
  local creds
  if ! creds=$(aws configure export-credentials --format env 2>/dev/null); then
    echo "Error: Could not export AWS credentials. Run 'aws sso login' or 'aws login --remote' first."
    exit 1
  fi
  eval "${creds}"
}

cmd_build() {
  local extra_flags=()
  if [ "${1:-}" = "--no-cache" ]; then
    extra_flags+=(--no-cache)
  fi
  echo "=== Building '${IMAGE_NAME}' with ${ENGINE} (DataLocality=${AWS_REGION}) ==="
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
  echo "Built image '${IMAGE_NAME}'. Inspect tagged images with:"
  echo "  ${ENGINE} images --filter label=project=${APP_NAME}"
}

cmd_test() {
  echo "=== Stage 1 (£0.00): Running hardened air-gapped pytest suite inside '${IMAGE_NAME}' ==="
  "${ENGINE}" run "${HARDENED_FLAGS[@]}" --network=none "${IMAGE_NAME}"
}

cmd_preflight() {
  local in_dir="${1:-${INPUT_DIR}}"
  local out_dir="${OUTPUT_DIR}"
  mkdir -p "${in_dir}" "${out_dir}"
  local abs_in abs_out z
  abs_in="$(cd "${in_dir}" && pwd)"
  abs_out="$(cd "${out_dir}" && pwd)"
  z="$(vol_suffix)"

  echo "=== Stage 2 (£0.00): Offline read-only pre-flight scan on ${abs_in} ==="
  "${ENGINE}" run "${HARDENED_FLAGS[@]}" --network=none \
    -v "${abs_in}:/data/input:ro${z}" \
    -v "${abs_out}:/data/output:rw${z}" \
    "${IMAGE_NAME}" \
    python run_remediation_batch.py \
      --input-dir /data/input \
      --preflight-only \
      --output-csv /data/output/preflight_scan_report.csv
  echo "Pre-flight scan complete. Inspect files in ${abs_out}."
}

cmd_verify_aws() {
  load_short_lived_aws_env
  echo "=== Stage 3 (£0.00): Verifying single-region ON_DEMAND model '${BEDROCK_MODEL_ID}' in ${AWS_REGION} ==="
  "${ENGINE}" run "${HARDENED_FLAGS[@]}" \
    -e AWS_ACCESS_KEY_ID \
    -e AWS_SECRET_ACCESS_KEY \
    -e AWS_SESSION_TOKEN \
    -e AWS_REGION="${AWS_REGION}" \
    -e AWS_DEFAULT_REGION="${AWS_REGION}" \
    "${IMAGE_NAME}" \
    python run_remediation_batch.py \
      --region "${AWS_REGION}" \
      --model-id "${BEDROCK_MODEL_ID}" \
      --verify-model-locality
}

cmd_dry_run() {
  local in_dir="${1:-${INPUT_DIR}}"
  local out_dir="${OUTPUT_DIR}"
  mkdir -p "${in_dir}" "${out_dir}"
  local abs_in abs_out z file_count
  abs_in="$(cd "${in_dir}" && pwd)"
  abs_out="$(cd "${out_dir}" && pwd)"
  z="$(vol_suffix)"

  file_count=$(find "${abs_in}" -type f | wc -l | xargs)
  echo "=== Stage 4 (<£0.01 for 5-10 docs): Dry-Run Classification & Validation ==="
  echo "  Region:     ${AWS_REGION} (strict single-region)"
  echo "  Backend:    ${CLASSIFIER_BACKEND}"
  echo "  Model ID:   ${BEDROCK_MODEL_ID}"
  echo "  Input dir:  ${abs_in} (${file_count} files, mounted READ-ONLY :ro)"
  echo "  Output dir: ${abs_out}"
  if [ "${file_count}" -eq 0 ]; then
    echo "Error: No files found in ${abs_in}. Add 2-5 sample PDF/DOCX/HTML/TXT files first."
    exit 1
  fi
  if [ "${AUTO_APPROVE:-false}" != "true" ]; then
    read -r -p "Proceed with live ${AWS_REGION} Bedrock dry-run on ${file_count} files? [y/N]: " ans
    [[ ! "${ans}" =~ ^[Yy]$ ]] && echo "Cancelled." && exit 0
  fi

  load_short_lived_aws_env
  "${ENGINE}" run "${HARDENED_FLAGS[@]}" \
    -e AWS_ACCESS_KEY_ID \
    -e AWS_SECRET_ACCESS_KEY \
    -e AWS_SESSION_TOKEN \
    -e AWS_REGION="${AWS_REGION}" \
    -e AWS_DEFAULT_REGION="${AWS_REGION}" \
    -v "${abs_in}:/data/input:ro${z}" \
    -v "${abs_out}:/data/output:rw${z}" \
    "${IMAGE_NAME}" \
    python run_remediation_batch.py \
      --input-dir /data/input \
      --region "${AWS_REGION}" \
      --backend "${CLASSIFIER_BACKEND}" \
      --model-id "${BEDROCK_MODEL_ID}" \
      --verify-model-locality \
      --dry-run \
      --max-workers "${MAX_WORKERS}" \
      --db-path /data/output/dry_run_processed.db \
      --output-excel /data/output/remediation_manifest.xlsx \
      --output-csv /data/output/remediation_manifest.csv

  echo "=== Generating Offline Verification Audit & HTML Dashboard (£0.00) ==="
  "${ENGINE}" run "${HARDENED_FLAGS[@]}" --network=none \
    -v "${abs_in}:/data/input:ro${z}" \
    -v "${abs_out}:/data/output:rw${z}" \
    "${IMAGE_NAME}" \
    python validate_pipeline.py \
      --db-path /data/output/dry_run_processed.db \
      --integrity-csv /data/output/integrity_audit_report.csv \
      --sample-csv /data/output/verification_sample.csv \
      --html-output /data/output/verification_dashboard.html

  echo "Done! Review outputs in ${abs_out}/ (including verification_dashboard.html)."
}

cmd_discover_aws() {
  require_cmd aws
  discover_project_services "${AWS_REGION}" "${APP_NAME}"
  if [ -n "${RESOURCE_GROUP_NAME:-}" ]; then
    list_resource_group_members "${RESOURCE_GROUP_NAME}" "${AWS_REGION}"
  fi
}

cmd_scan() {
  echo "=== Running Container Security Checks (£0.00) ==="
  echo "--- 1. Hadolint (Containerfile lint) ---"
  "${ENGINE}" run --rm -i docker.io/hadolint/hadolint hadolint --ignore DL3008 --ignore DL3013 - < "${SCRIPT_DIR}/Containerfile"

  echo ""
  echo "--- 2. Base Image Digest Check ---"
  "${ENGINE}" inspect --format 'Base digest info: {{index .RepoDigests 0}}' docker.io/library/python:3.12-slim 2>/dev/null || \
    echo "  Run '${ENGINE} pull docker.io/library/python:3.12-slim' to inspect pinned SHA-256 digest."

  echo ""
  echo "--- 3. Trivy CVE Scan ---"
  if command -v trivy >/dev/null 2>&1; then
    trivy image --severity HIGH,CRITICAL --ignore-unfixed "${IMAGE_NAME}"
  else
    echo "  'trivy' not installed on host (GitHub Actions runs Trivy automatically on push)."
    echo "  Install locally: https://trivy.dev/docs/latest/getting-started/installation/"
  fi
}

cmd_shell() {
  local z
  z="$(vol_suffix)"
  echo "=== Starting ephemeral shell in '${IMAGE_NAME}' (non-root UID 10001) ==="
  "${ENGINE}" run --rm -it \
    --cap-drop=ALL \
    --security-opt=no-new-privileges:true \
    -e AWS_REGION="${AWS_REGION}" \
    -e AWS_DEFAULT_REGION="${AWS_REGION}" \
    -v "${SCRIPT_DIR}:/work:ro${z}" \
    -w /work \
    "${IMAGE_NAME}" bash
}

usage() {
  sed -n '2,16p' "$0"
  exit 1
}

SUBCMD="${1:-}"
[ -z "${SUBCMD}" ] && usage
shift || true

case "${SUBCMD}" in
  build)        cmd_build "$@" ;;
  test)         cmd_test "$@" ;;
  preflight)    cmd_preflight "$@" ;;
  verify-aws)   cmd_verify_aws "$@" ;;
  dry-run)      cmd_dry_run "$@" ;;
  discover-aws) cmd_discover_aws "$@" ;;
  scan)         cmd_scan "$@" ;;
  shell)        cmd_shell "$@" ;;
  *)            usage ;;
esac
