#!/usr/bin/env bash
# Lightweight, £0-idle AWS supporting services in a single UK/Ireland region
# (eu-west-2 London OR eu-west-1 Ireland).
#
# Provisioned services (all consistently tagged for AWS Resource Group visibility):
#   1. CloudWatch Log Group (/aws/<prefix>/<stage>/pipeline, 14-day retention)
#   2. Least-Privilege Execution IAM Role (strict aws:RequestedRegion + no inference profiles)
#   3. Optional S3 Manifest Bucket (SSE-S3, Public Access Blocked, TLS-only, 30-day expiry)
#   4. Optional Private ECR Repository (scanOnPush=true, immutable tags)

discover_project_services() {
  local region="${1:-${AWS_REGION}}"
  local project="${2:-${APP_NAME}}"

  echo ""
  echo "=== Discovering Tagged AWS Services (Project=${project}, Region=${region}) ==="
  aws resourcegroupstaggingapi get-resources \
    --region "${region}" \
    --tag-filters "Key=Project,Values=${project}" \
    --query 'ResourceTagMappingList[*].[ResourceARN, Tags[?Key==`Stage`].Value | [0], Tags[?Key==`DataLocality`].Value | [0], Tags[?Key==`Stack`].Value | [0]]' \
    --output table 2>/dev/null || echo "  (No tagged resources found or missing tag:GetResources permission.)"

  echo ""
  echo "=== AWS Resource Groups in ${region} ==="
  aws resource-groups list-groups \
    --region "${region}" \
    --query 'GroupIdentifiers[*].[GroupName, GroupArn]' \
    --output table 2>/dev/null || echo "  (Unable to list Resource Groups.)"

  echo ""
  echo "=== Active Single-Region ON_DEMAND Bedrock Models in ${region} ==="
  aws bedrock list-foundation-models \
    --region "${region}" \
    --by-inference-type ON_DEMAND \
    --query "modelSummaries[?modelLifecycle.status=='ACTIVE'].[modelId, providerName, modelName]" \
    --output table 2>/dev/null || echo "  (Unable to list Bedrock foundation models in ${region}.)"
}

deploy_log_group() {
  echo "=== 1. Creating CloudWatch Log Group (${LOG_GROUP_NAME}) in ${AWS_REGION} ==="
  if aws logs describe-log-groups --log-group-name-prefix "${LOG_GROUP_NAME}" --region "${AWS_REGION}" \
    --query "logGroups[?logGroupName=='${LOG_GROUP_NAME}'].logGroupName" --output text 2>/dev/null | grep -qx "${LOG_GROUP_NAME}"; then
    echo "  Reusing existing Log Group: ${LOG_GROUP_NAME}"
  else
    aws logs create-log-group \
      --log-group-name "${LOG_GROUP_NAME}" \
      --tags "$(tags_logs_kv)" \
      --region "${AWS_REGION}"
  fi
  aws logs put-retention-policy \
    --log-group-name "${LOG_GROUP_NAME}" \
    --retention-in-days 14 \
    --region "${AWS_REGION}" >/dev/null
  aws logs tag-resource \
    --resource-arn "arn:aws:logs:${AWS_REGION}:${ACCOUNT_ID}:log-group:${LOG_GROUP_NAME}" \
    --tags "$(tags_logs_kv)" \
    --region "${AWS_REGION}" >/dev/null 2>&1 || true
}

deploy_manifest_bucket() {
  if [ "${ENABLE_S3_MANIFEST_BUCKET:-true}" != "true" ]; then
    echo "=== 2. Skipping S3 Manifest Bucket (ENABLE_S3_MANIFEST_BUCKET=false) ==="
    MANIFEST_BUCKET=""
    return 0
  fi

  echo "=== 2. Creating SSE-S3 Manifest Bucket (${MANIFEST_BUCKET}) in ${AWS_REGION} ==="
  aws s3api create-bucket \
    --bucket "${MANIFEST_BUCKET}" \
    --region "${AWS_REGION}" \
    --create-bucket-configuration "LocationConstraint=${AWS_REGION}" >/dev/null

  aws s3api put-public-access-block \
    --bucket "${MANIFEST_BUCKET}" \
    --public-access-block-configuration "BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true" \
    --region "${AWS_REGION}"

  aws s3api put-bucket-encryption \
    --bucket "${MANIFEST_BUCKET}" \
    --server-side-encryption-configuration '{"Rules":[{"ApplyServerSideEncryptionByDefault":{"SSEAlgorithm":"AES256"},"BucketKeyEnabled":true}]}' \
    --region "${AWS_REGION}"

  # Enforce HTTPS-only access
  local bucket_policy_file="/tmp/${FULL_PREFIX}-bucket-policy-${SUFFIX}.json"
  cat > "${bucket_policy_file}" <<EOT
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "DenyInsecureTransport",
      "Effect": "Deny",
      "Principal": "*",
      "Action": "s3:*",
      "Resource": [
        "arn:aws:s3:::${MANIFEST_BUCKET}",
        "arn:aws:s3:::${MANIFEST_BUCKET}/*"
      ],
      "Condition": {
        "Bool": { "aws:SecureTransport": "false" }
      }
    }
  ]
}
EOT
  aws s3api put-bucket-policy --bucket "${MANIFEST_BUCKET}" --policy "file://${bucket_policy_file}" --region "${AWS_REGION}"
  rm -f "${bucket_policy_file}"

  # Auto-expire temporary manifests after 30 days to keep storage near £0
  aws s3api put-bucket-lifecycle-configuration \
    --bucket "${MANIFEST_BUCKET}" \
    --lifecycle-configuration '{"Rules":[{"ID":"expire-manifests-30d","Status":"Enabled","Filter":{"Prefix":""},"Expiration":{"Days":30}}]}' \
    --region "${AWS_REGION}"

  aws s3api put-bucket-tagging \
    --bucket "${MANIFEST_BUCKET}" \
    --tagging "$(tags_s3)" \
    --region "${AWS_REGION}"
}

deploy_ecr_repo() {
  if [ "${ENABLE_ECR_REPO:-false}" != "true" ]; then
    echo "=== 3. Skipping ECR Repository (ENABLE_ECR_REPO=false) ==="
    ECR_REPO_URI=""
    return 0
  fi

  echo "=== 3. Creating Private ECR Repository (${ECR_REPO_NAME}) in ${AWS_REGION} ==="
  if aws ecr describe-repositories --repository-names "${ECR_REPO_NAME}" --region "${AWS_REGION}" >/dev/null 2>&1; then
    echo "  Reusing existing ECR Repository: ${ECR_REPO_NAME}"
  else
    # shellcheck disable=SC2046
    aws ecr create-repository \
      --repository-name "${ECR_REPO_NAME}" \
      --image-tag-mutability IMMUTABLE \
      --image-scanning-configuration scanOnPush=true \
      --encryption-configuration encryptionType=AES256 \
      --tags $(tags_iam) \
      --region "${AWS_REGION}" >/dev/null
  fi
  ECR_REPO_URI=$(aws ecr describe-repositories --repository-names "${ECR_REPO_NAME}" --region "${AWS_REGION}" \
    --query 'repositories[0].repositoryUri' --output text)
  ECR_REPO_ARN=$(aws ecr describe-repositories --repository-names "${ECR_REPO_NAME}" --region "${AWS_REGION}" \
    --query 'repositories[0].repositoryArn' --output text)
  # shellcheck disable=SC2046
  aws ecr tag-resource --resource-arn "${ECR_REPO_ARN}" --tags $(tags_iam) --region "${AWS_REGION}" >/dev/null 2>&1 || true
}

deploy_execution_role() {
  echo "=== 4. Creating Strict Single-Region Execution IAM Role (${EXEC_ROLE_NAME}) ==="
  local trust_file="/tmp/${FULL_PREFIX}-trust-${SUFFIX}.json"
  local policy_file="/tmp/${FULL_PREFIX}-policy-${SUFFIX}.json"

  if [ "${ENABLE_GITHUB_OIDC_ROLE:-false}" = "true" ] && [ -n "${GITHUB_REPO:-}" ]; then
    cat > "${trust_file}" <<EOT
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "AllowAccountAndECSTasks",
      "Effect": "Allow",
      "Principal": {
        "AWS": "arn:aws:iam::${ACCOUNT_ID}:root",
        "Service": "ecs-tasks.amazonaws.com"
      },
      "Action": "sts:AssumeRole"
    },
    {
      "Sid": "AllowGitHubActionsOIDCMainBranch",
      "Effect": "Allow",
      "Principal": {
        "Federated": "arn:aws:iam::${ACCOUNT_ID}:oidc-provider/token.actions.githubusercontent.com"
      },
      "Action": "sts:AssumeRoleWithWebIdentity",
      "Condition": {
        "StringEquals": {
          "token.actions.githubusercontent.com:aud": "sts.amazonaws.com"
        },
        "StringLike": {
          "token.actions.githubusercontent.com:sub": "repo:${GITHUB_REPO}:ref:refs/heads/main"
        }
      }
    }
  ]
}
EOT
  else
    cat > "${trust_file}" <<EOT
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "AllowAccountAndECSTasks",
      "Effect": "Allow",
      "Principal": {
        "AWS": "arn:aws:iam::${ACCOUNT_ID}:root",
        "Service": "ecs-tasks.amazonaws.com"
      },
      "Action": "sts:AssumeRole"
    }
  ]
}
EOT
  fi

  local s3_statement=""
  if [ -n "${MANIFEST_BUCKET:-}" ]; then
    s3_statement=$(cat <<EOT
    ,{
      "Sid": "AllowManifestBucketWrite",
      "Effect": "Allow",
      "Action": ["s3:PutObject", "s3:GetObject", "s3:ListBucket"],
      "Resource": [
        "arn:aws:s3:::${MANIFEST_BUCKET}",
        "arn:aws:s3:::${MANIFEST_BUCKET}/*"
      ],
      "Condition": {
        "StringEquals": { "aws:RequestedRegion": "${AWS_REGION}" }
      }
    }
EOT
)
  fi

  cat > "${policy_file}" <<EOT
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "AllowSingleRegionBedrockOnDemandOnly",
      "Effect": "Allow",
      "Action": [
        "bedrock:InvokeModel",
        "bedrock:InvokeModelWithResponseStream"
      ],
      "Resource": "arn:aws:bedrock:${AWS_REGION}::foundation-model/*",
      "Condition": {
        "StringEquals": { "aws:RequestedRegion": "${AWS_REGION}" },
        "Null": { "bedrock:InferenceProfileArn": "true" }
      }
    },
    {
      "Sid": "AllowSingleRegionBedrockDiscovery",
      "Effect": "Allow",
      "Action": [
        "bedrock:GetFoundationModel",
        "bedrock:ListFoundationModels"
      ],
      "Resource": "*",
      "Condition": {
        "StringEquals": { "aws:RequestedRegion": "${AWS_REGION}" }
      }
    },
    {
      "Sid": "DenyAnyInferenceProfilesOrCrossRegionRouting",
      "Effect": "Deny",
      "Action": [
        "bedrock:InvokeModel",
        "bedrock:InvokeModelWithResponseStream",
        "bedrock:GetInferenceProfile"
      ],
      "Resource": [
        "arn:aws:bedrock:*:*:inference-profile/*",
        "arn:aws:bedrock:*:*:application-inference-profile/*",
        "arn:aws:bedrock:*:*:default-prompt-router/*",
        "arn:aws:bedrock:*:*:prompt-router/*"
      ]
    },
    {
      "Sid": "AllowSingleRegionTextractAndLogs",
      "Effect": "Allow",
      "Action": [
        "textract:DetectDocumentText",
        "logs:CreateLogStream",
        "logs:PutLogEvents"
      ],
      "Resource": "*",
      "Condition": {
        "StringEquals": { "aws:RequestedRegion": "${AWS_REGION}" }
      }
    }${s3_statement}
  ]
}
EOT

  # shellcheck disable=SC2046
  EXEC_ROLE_ARN=$(aws iam create-role \
    --role-name "${EXEC_ROLE_NAME}" \
    --assume-role-policy-document "file://${trust_file}" \
    --tags $(tags_iam) \
    --query 'Role.Arn' --output text)

  aws iam put-role-policy \
    --role-name "${EXEC_ROLE_NAME}" \
    --policy-name "${FULL_PREFIX}-single-region-locality" \
    --policy-document "file://${policy_file}"

  rm -f "${trust_file}" "${policy_file}"
  echo "  Created IAM Role: ${EXEC_ROLE_ARN}"
}

teardown_aws_services() {
  if [ -n "${EXEC_ROLE_NAME:-}" ]; then
    echo "Deleting IAM Role (${EXEC_ROLE_NAME})..."
    delete_iam_role "${EXEC_ROLE_NAME}"
  fi

  if [ -n "${MANIFEST_BUCKET:-}" ]; then
    echo "Emptying & deleting S3 Manifest Bucket (${MANIFEST_BUCKET})..."
    aws s3 rm "s3://${MANIFEST_BUCKET}" --recursive --region "${AWS_REGION}" >/dev/null 2>&1 || true
    aws s3api delete-bucket --bucket "${MANIFEST_BUCKET}" --region "${AWS_REGION}" >/dev/null 2>&1 || true
  fi

  if [ -n "${ECR_REPO_NAME:-}" ] && [ "${ECR_MANAGED:-false}" = "true" ]; then
    echo "Deleting ECR Repository (${ECR_REPO_NAME})..."
    aws ecr delete-repository --repository-name "${ECR_REPO_NAME}" --force --region "${AWS_REGION}" >/dev/null 2>&1 || true
  fi

  if [ -n "${LOG_GROUP_NAME:-}" ]; then
    echo "Deleting CloudWatch Log Group (${LOG_GROUP_NAME})..."
    aws logs delete-log-group --log-group-name "${LOG_GROUP_NAME}" --region "${AWS_REGION}" >/dev/null 2>&1 || true
  fi
}
