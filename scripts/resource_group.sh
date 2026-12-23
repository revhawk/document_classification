#!/usr/bin/env bash
# AWS Resource Group module (mirrors AWS_chatbot_experiment/scripts/resource_group.sh)
# Tags all project services and groups them in one single-region AWS Resource Group
# so you can view, audit, and manage every service together in the AWS Console.

retag_project_resources() {
  echo "=== 5a. Ensuring all project resources carry Stack=${SUFFIX} & DataLocality=${AWS_REGION} ==="

  if [ -n "${LOG_GROUP_NAME:-}" ]; then
    aws logs tag-resource \
      --resource-arn "arn:aws:logs:${AWS_REGION}:${ACCOUNT_ID}:log-group:${LOG_GROUP_NAME}" \
      --tags "$(tags_logs_kv)" \
      --region "${AWS_REGION}" >/dev/null 2>&1 || true
  fi

  if [ -n "${MANIFEST_BUCKET:-}" ]; then
    aws s3api put-bucket-tagging \
      --bucket "${MANIFEST_BUCKET}" \
      --tagging "$(tags_s3)" \
      --region "${AWS_REGION}" >/dev/null 2>&1 || true
  fi

  if [ -n "${EXEC_ROLE_NAME:-}" ]; then
    # shellcheck disable=SC2046
    aws iam tag-role \
      --role-name "${EXEC_ROLE_NAME}" \
      --tags $(tags_iam) >/dev/null 2>&1 || true
  fi

  if [ -n "${ECR_REPO_ARN:-}" ]; then
    # shellcheck disable=SC2046
    aws ecr tag-resource \
      --resource-arn "${ECR_REPO_ARN}" \
      --tags $(tags_iam) \
      --region "${AWS_REGION}" >/dev/null 2>&1 || true
  fi
}

deploy_resource_group() {
  retag_project_resources
  echo "=== 5. Creating AWS Resource Group (${RESOURCE_GROUP_NAME}) in ${AWS_REGION} ==="
  local query_file="/tmp/${FULL_PREFIX}-rg-query-${SUFFIX}.json"
  cat > "${query_file}" <<EOT
{
  "Type": "TAG_FILTERS_1_0",
  "Query": "{\"ResourceTypeFilters\":[\"AWS::AllSupported\"],\"TagFilters\":[{\"Key\":\"Project\",\"Values\":[\"${APP_NAME}\"]},{\"Key\":\"Stack\",\"Values\":[\"${SUFFIX}\"]},{\"Key\":\"DataLocality\",\"Values\":[\"${AWS_REGION}\"]}]}"
}
EOT

  aws resource-groups create-group \
    --name "${RESOURCE_GROUP_NAME}" \
    --description "Document Classification Pipeline (${FULL_PREFIX} ${STAGE} ${SUFFIX}) - strict ${AWS_REGION} locality" \
    --resource-query "file://${query_file}" \
    --tags "$(tags_kv)" \
    --region "${AWS_REGION}" >/dev/null

  rm -f "${query_file}"
}

list_resource_group_members() {
  local rg_name="${1:-${RESOURCE_GROUP_NAME:-}}"
  local region="${2:-${AWS_REGION}}"
  [ -z "${rg_name}" ] && return 0

  echo ""
  echo "=== Services Grouped in AWS Resource Group '${rg_name}' (${region}) ==="
  aws resource-groups list-group-resources \
    --group "${rg_name}" \
    --region "${region}" \
    --query 'Resources[*].[Identifier.ResourceType, Identifier.ResourceArn]' \
    --output table 2>/dev/null || echo "  (Tag propagation can take a few seconds; re-run './build.sh discover-aws' shortly.)"

  echo "AWS Console URL:"
  echo "  https://${region}.console.aws.amazon.com/resource-groups/group/${rg_name}?region=${region}"
}

teardown_resource_group() {
  if [ -n "${RESOURCE_GROUP_NAME:-}" ]; then
    echo "Deleting AWS Resource Group (${RESOURCE_GROUP_NAME})..."
    aws resource-groups delete-group \
      --group-name "${RESOURCE_GROUP_NAME}" \
      --region "${AWS_REGION}" >/dev/null 2>&1 || true
  fi
}
