#!/usr/bin/env bash
# ==============================================================================
# Runtime Execution Script (Podman / Docker) for document_classification
# Strictly handles running pipelines, HITL dashboard, and AWS discovery.
# For building, scanning, and testing images, use ./build.sh.
# For AWS infrastructure provisioning/teardown, use ./deploy.sh and ./teardown.sh.
#
# Usage:
#   ./run.sh mock-run [copies]       Generate synthetic corpus + run Option 2 + holdout eval (£0.00)
#   ./run.sh preflight [input_dir]   Run read-only multi-format scan on real/sample docs (£0.00)
#   ./run.sh verify-aws              Verify single-region ON_DEMAND Bedrock model (£0.00)
#   ./run.sh dry-run [input_dir]     Run live single-region dry-run + validation (<£0.01)
#   ./run.sh reclassify              Re-run classification from existing JSON sidecars (no PDF/OCR)
#   ./run.sh hitl [port]             Start Web HITL & Live Overall/Per-Lambda Progress UI (:8080)
#   ./run.sh discover-aws            List all tagged AWS services, Resource Group & Bedrock models
#   ./run.sh shell                   Open ephemeral non-root bash shell inside container
# ==============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/scripts/lib/common.sh"
source "${SCRIPT_DIR}/scripts/aws_services.sh"
source "${SCRIPT_DIR}/scripts/resource_group.sh"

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
APP_NAME="${APP_NAME:-document-classification}"
CLASSIFIER_BACKEND="${CLASSIFIER_BACKEND:-bedrock}"
BEDROCK_MODEL_ID="${BEDROCK_MODEL_ID:-mistral.ministral-3-8b-instruct}"
IMAGE_NAME="${IMAGE_NAME:-document-classification}"
INPUT_DIR="${INPUT_DIR:-./sample_docs}"
OUTPUT_DIR="${OUTPUT_DIR:-./output}"
MAX_WORKERS="${MAX_WORKERS:-2}"

validate_uk_ireland_region "${AWS_REGION}"
validate_no_cross_region_model_id "${BEDROCK_MODEL_ID}"

ENGINE="$(detect_container_engine)"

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
  --tmpfs /tmp:rw,noexec,nosuid,size=128m
  --cap-drop=ALL
  --security-opt=no-new-privileges:true
)

# Map host user into non-root UID 10001 on rootless Podman (or host UID:GID on Docker)
# so bind-mounted output/mock directories are cleanly writable without root or chmod 777.
if [ "${ENGINE}" = "podman" ]; then
  HARDENED_FLAGS+=(--userns=keep-id:uid=10001,gid=10001)
else
  HARDENED_FLAGS+=(--user "$(id -u):$(id -g)")
fi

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

cmd_mock_run() {
  local copies="${1:-2}"
  local out_dir="${OUTPUT_DIR}"
  local mock_dir="${SCRIPT_DIR}/mock_corpus"
  rm -rf "${mock_dir}" "${out_dir}/work"
  mkdir -p "${mock_dir}" "${out_dir}"
  local abs_mock abs_out z
  abs_mock="$(cd "${mock_dir}" && pwd)"
  abs_out="$(cd "${out_dir}" && pwd)"
  z="$(vol_suffix)"

  echo "=== Option 2 Mock Run (£0.00): Generating Synthetic Corpus (copies=${copies}) + Split Pipeline + Holdout Eval ==="
  "${ENGINE}" run "${HARDENED_FLAGS[@]}" --network=none \
    -v "${abs_mock}:/data/mock:rw${z}" \
    -v "${abs_out}:/data/output:rw${z}" \
    "${IMAGE_NAME}" \
    bash -c "python -m document_classification.validation.mock_dataset --output-dir /data/mock --copies ${copies} && \
             python -m document_classification.validation.holdout \
               --input-dir /data/mock/holdout \
               --labels-csv /data/mock/holdout_labels.csv \
               --work-dir /data/output/work \
               --output-excel /data/output/remediation_manifest.xlsx \
               --output-csv /data/output/remediation_manifest.csv \
               --report-json /data/output/holdout_evaluation_report.json \
               --backend mock \
               --region ${AWS_REGION}"
  echo ""
  echo "Outputs written to ${abs_out}/:"
  echo "  - overall_progress.json             (aggregated overall & per-Lambda progress totals)"
  echo "  - work/progress_events/<run>/*.json (lock-free individual batch progress files, ADR-006)"
  echo "  - work/sidecars/<xx>/<id>.json      (sharded per-doc JSON sidecars)"
  echo "  - remediation_manifest.xlsx         (OpenText-ready Excel manifest)"
  echo "  - holdout_evaluation_report.json"
  echo ""
  echo "Start the Web HITL & Live Progress Dashboard with: ./run.sh hitl"
}

cmd_preflight() {
  local in_dir="${1:-${INPUT_DIR}}"
  local out_dir="${OUTPUT_DIR}"
  mkdir -p "${in_dir}" "${out_dir}"
  local abs_in abs_out z
  abs_in="$(cd "${in_dir}" && pwd)"
  abs_out="$(cd "${out_dir}" && pwd)"
  z="$(vol_suffix)"

  echo "=== Read-Only Pre-Flight Scan (£0.00) on ${abs_in} ==="
  "${ENGINE}" run "${HARDENED_FLAGS[@]}" --network=none \
    -v "${abs_in}:/data/input:ro${z}" \
    -v "${abs_out}:/data/output:rw${z}" \
    "${IMAGE_NAME}" \
    python -m document_classification.pipeline.batch_runner \
      --input-dir /data/input \
      --preflight-only \
      --output-csv /data/output/preflight_scan_report.csv
}

cmd_verify_aws() {
  load_short_lived_aws_env
  echo "=== Live AWS Single-Region Check (£0.00): '${BEDROCK_MODEL_ID}' in ${AWS_REGION} ==="
  "${ENGINE}" run "${HARDENED_FLAGS[@]}" \
    -e AWS_ACCESS_KEY_ID \
    -e AWS_SECRET_ACCESS_KEY \
    -e AWS_SESSION_TOKEN \
    -e AWS_REGION="${AWS_REGION}" \
    -e AWS_DEFAULT_REGION="${AWS_REGION}" \
    "${IMAGE_NAME}" \
    python -m document_classification.pipeline.batch_runner \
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
  echo "=== Live Dry-Run Classification (<£0.01 for 5-10 docs) ==="
  echo "  Region:     ${AWS_REGION} (strict single-region)"
  echo "  Backend:    ${CLASSIFIER_BACKEND}"
  echo "  Model ID:   ${BEDROCK_MODEL_ID}"
  echo "  Input dir:  ${abs_in} (${file_count} files, mounted READ-ONLY :ro)"
  echo "  Output dir: ${abs_out}"
  if [ "${file_count}" -eq 0 ]; then
    echo "Error: No files found in ${abs_in}."
    exit 1
  fi
  if [ "${AUTO_APPROVE:-false}" != "true" ]; then
    read -r -p "Proceed with live ${AWS_REGION} dry-run on ${file_count} files? [y/N]: " ans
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
    python -m document_classification.validation.holdout \
      --input-dir /data/input \
      --work-dir /data/output/work \
      --output-excel /data/output/remediation_manifest.xlsx \
      --output-csv /data/output/remediation_manifest.csv \
      --backend "${CLASSIFIER_BACKEND}" \
      --region "${AWS_REGION}"
}

cmd_reclassify() {
  local out_dir="${OUTPUT_DIR}"
  mkdir -p "${out_dir}"
  local abs_out z
  abs_out="$(cd "${out_dir}" && pwd)"
  z="$(vol_suffix)"
  local backend="${1:-mock}"

  echo "=== Re-Classifying Directly From Existing JSON Sidecars (zero PDF/OCR re-read, backend=${backend}) ==="
  local env_flags=()
  if [ "${backend}" != "mock" ]; then
    load_short_lived_aws_env
    env_flags+=(-e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY -e AWS_SESSION_TOKEN)
  fi
  "${ENGINE}" run "${HARDENED_FLAGS[@]}" \
    "${env_flags[@]}" \
    -e AWS_REGION="${AWS_REGION}" \
    -e AWS_DEFAULT_REGION="${AWS_REGION}" \
    -v "${abs_out}:/data/output:rw${z}" \
    "${IMAGE_NAME}" \
    python -m document_classification.validation.holdout \
      --input-dir /data/output/work \
      --work-dir /data/output/work \
      --output-excel /data/output/remediation_manifest.xlsx \
      --output-csv /data/output/remediation_manifest.csv \
      --backend "${backend}" \
      --region "${AWS_REGION}" \
      --reclassify-only
}

cmd_hitl() {
  local port="${1:-8080}"
  local out_dir="${OUTPUT_DIR}"
  mkdir -p "${out_dir}"
  local abs_out z
  abs_out="$(cd "${out_dir}" && pwd)"
  z="$(vol_suffix)"

  echo "=== Launching Web HITL & Live Overall/Per-Lambda Progress Dashboard at http://127.0.0.1:${port} ==="
  "${ENGINE}" run "${HARDENED_FLAGS[@]}" \
    -p "127.0.0.1:${port}:8080" \
    -v "${abs_out}:/data/output:rw${z}" \
    "${IMAGE_NAME}" \
    python -m document_classification.hitl.app \
      --work-dir /data/output/work \
      --output-excel /data/output/remediation_manifest.xlsx \
      --output-csv /data/output/remediation_manifest.csv \
      --host 0.0.0.0 \
      --port 8080
}

cmd_discover_aws() {
  require_cmd aws
  discover_project_services "${AWS_REGION}" "${APP_NAME}"
  if [ -n "${RESOURCE_GROUP_NAME:-}" ]; then
    list_resource_group_members "${RESOURCE_GROUP_NAME}" "${AWS_REGION}"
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
  sed -n '2,18p' "$0"
  exit 1
}

SUBCMD="${1:-}"
[ -z "${SUBCMD}" ] && usage
shift || true

case "${SUBCMD}" in
  mock-run)     cmd_mock_run "$@" ;;
  preflight)    cmd_preflight "$@" ;;
  verify-aws)   cmd_verify_aws "$@" ;;
  dry-run)      cmd_dry_run "$@" ;;
  reclassify)   cmd_reclassify "$@" ;;
  hitl)         cmd_hitl "$@" ;;
  discover-aws) cmd_discover_aws "$@" ;;
  shell)        cmd_shell "$@" ;;
  *)            usage ;;
esac
