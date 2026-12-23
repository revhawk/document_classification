#!/usr/bin/env bash
# Shared helpers for build.sh, deploy.sh, teardown.sh, and scripts/*.sh
# Enforces strict single-region UK (eu-west-2) or Ireland (eu-west-1) AWS locality.

init_run_log() {
  local action="$1"
  local prefix="$2"
  local stamp
  stamp=$(date -u +%Y%m%dT%H%M%SZ)
  mkdir -p "${SCRIPT_DIR}/logs"
  LOG_FILE="${SCRIPT_DIR}/logs/${prefix}-${action}-${stamp}.log"
  exec > >(tee -a "${LOG_FILE}") 2>&1
  echo "Logging ${action} run to ${LOG_FILE}"
}

require_cmd() {
  local cmd="$1"
  if ! command -v "${cmd}" >/dev/null 2>&1; then
    echo "Error: '${cmd}' is required but not installed."
    exit 1
  fi
}

detect_container_engine() {
  if [ -n "${CONTAINER_ENGINE:-}" ]; then
    require_cmd "${CONTAINER_ENGINE}"
    echo "${CONTAINER_ENGINE}"
    return 0
  fi
  if command -v podman >/dev/null 2>&1; then
    echo "podman"
  elif command -v docker >/dev/null 2>&1; then
    echo "docker"
  else
    echo "Error: Neither 'podman' nor 'docker' is installed." >&2
    exit 1
  fi
}

validate_slug() {
  local value="$1"
  local label="$2"
  if [[ ! "${value}" =~ ^[a-z0-9]+(-[a-z0-9]+)*$ ]]; then
    echo "Error: ${label} '${value}' must contain only lowercase letters, numbers, and single hyphens."
    exit 1
  fi
}

validate_uk_ireland_region() {
  local region="${1:-}"
  region=$(echo "${region}" | tr '[:upper:]' '[:lower:]' | xargs)
  if [[ "${region}" != "eu-west-2" && "${region}" != "eu-west-1" ]]; then
    echo "Error: AWS_REGION='${region}' violates strict UK/Ireland data locality."
    echo "       Only 'eu-west-2' (London) or 'eu-west-1' (Ireland) are permitted."
    exit 1
  fi
}

validate_no_cross_region_model_id() {
  local model_id="${1:-}"
  local lower
  lower=$(echo "${model_id}" | tr '[:upper:]' '[:lower:]' | xargs)
  if [ -z "${lower}" ]; then
    echo "Error: BEDROCK_MODEL_ID must not be empty."
    exit 1
  fi
  case "${lower}" in
    eu.*|global.*|us.*|apac.*|jp.*|au.*|us-gov.*|*:inference-profile/*|*:application-inference-profile/*|*:prompt-router/*|*:default-prompt-router/*)
      echo "Error: BEDROCK_MODEL_ID='${model_id}' uses a cross-region inference profile or router."
      echo "       Strict single-region locality forbids cross-region profiles. Use a native ON_DEMAND model ID (e.g. mistral.ministral-3-8b-instruct)."
      exit 1
      ;;
  esac
}

prompt_var() {
  local var_name="$1"
  local prompt_text="$2"
  local default_val="$3"
  local current_val="${!var_name:-}"

  if [ -z "${current_val}" ]; then
    read -r -p "${prompt_text} [${default_val}]: " current_val
    current_val="${current_val:-$default_val}"
    printf -v "${var_name}" '%s' "${current_val}"
  fi
}

save_config_var() {
  local file="$1"
  local key="$2"
  local value="$3"

  if [ ! -f "${file}" ]; then
    if [ -f "${SCRIPT_DIR}/config.env.example" ]; then
      cp "${SCRIPT_DIR}/config.env.example" "${file}"
    else
      touch "${file}"
    fi
  fi

  local tmp_file="${file}.tmp.$$"
  if grep -qE "^(#[[:space:]]*)?${key}=" "${file}"; then
    awk -v k="${key}" -v v="${value}" '
      !done && $0 ~ "^(#[[:space:]]*)?" k "=" { print k "=\"" v "\""; done=1; next }
      { print }
    ' "${file}" > "${tmp_file}" && mv "${tmp_file}" "${file}"
  else
    printf '%s="%s"\n' "${key}" "${value}" >> "${file}"
  fi
}

clear_config_var() {
  local file="$1"
  local key="$2"
  [ ! -f "${file}" ] && return 0

  if grep -qE "^${key}=" "${file}"; then
    local tmp_file="${file}.tmp.$$"
    awk -v k="${key}" '
      $0 ~ "^" k "=" { print "# " k "=\"\""; next }
      { print }
    ' "${file}" > "${tmp_file}" && mv "${tmp_file}" "${file}"
  fi
}

# --- Single Source of Truth Tag Formatters ---
# Every provisioned AWS resource receives these exact tags so AWS Resource Groups
# and Tag Editor display all project services together in one console view.
tags_kv() {
  echo "Name=${FULL_PREFIX},Project=${APP_NAME},Stage=${STAGE},Stack=${SUFFIX},CostCentre=${TAG_COST_CENTRE},ResourceID=${TAG_RESOURCE_ID},DataLocality=${AWS_REGION}"
}

tags_iam() {
  echo "Key=Name,Value=${FULL_PREFIX} Key=Project,Value=${APP_NAME} Key=Stage,Value=${STAGE} Key=Stack,Value=${SUFFIX} Key=CostCentre,Value=${TAG_COST_CENTRE} Key=ResourceID,Value=${TAG_RESOURCE_ID} Key=DataLocality,Value=${AWS_REGION}"
}

tags_s3() {
  echo "TagSet=[{Key=Name,Value=${FULL_PREFIX}},{Key=Project,Value=${APP_NAME}},{Key=Stage,Value=${STAGE}},{Key=Stack,Value=${SUFFIX}},{Key=CostCentre,Value=${TAG_COST_CENTRE}},{Key=ResourceID,Value=${TAG_RESOURCE_ID}},{Key=DataLocality,Value=${AWS_REGION}}]"
}

tags_logs_kv() {
  echo "Name=${FULL_PREFIX},Project=${APP_NAME},Stage=${STAGE},Stack=${SUFFIX},CostCentre=${TAG_COST_CENTRE},ResourceID=${TAG_RESOURCE_ID},DataLocality=${AWS_REGION}"
}

delete_iam_role() {
  local role_name="$1"
  [ -z "${role_name}" ] && return 0

  local p
  for p in $(aws iam list-attached-role-policies --role-name "${role_name}" --query 'AttachedPolicies[].PolicyArn' --output text 2>/dev/null || true); do
    aws iam detach-role-policy --role-name "${role_name}" --policy-arn "${p}" || true
  done
  for p in $(aws iam list-role-policies --role-name "${role_name}" --query 'PolicyNames[]' --output text 2>/dev/null || true); do
    aws iam delete-role-policy --role-name "${role_name}" --policy-name "${p}" || true
  done
  aws iam delete-role --role-name "${role_name}" || true
}
