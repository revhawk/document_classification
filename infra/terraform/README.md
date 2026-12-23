# Option 2 Terraform Infrastructure (`document_classification`)

Modular Terraform stack deploying the complete **Option 2 Serverless Split-Lambda** architecture in **one strict single AWS region** (`eu-west-2` London **OR** `eu-west-1` Ireland).

## Two Deployment Modes (Same Codebase, Two Booleans)

| Mode | Flags in `terraform.tfvars` | Idle Cost | Security Posture |
| :--- | :--- | :---: | :--- |
| **Personal AWS Lab** (default) | `enable_vpc_isolation = false`, `enable_kms_cmk = false` | **£0.00 / month** | TLS-only S3, SSE-S3, DynamoDB `PAY_PER_REQUEST`, strict single-region IAM + explicit `Deny` on cross-region Bedrock profiles, AWS Resource Group |
| **Hardened Client VPC** | `enable_vpc_isolation = true`, `enable_kms_cmk = true` | VPC PrivateLink + CMK rates | Everything above **plus** 2-AZ air-gapped VPC (zero IGW, zero NAT), S3/DynamoDB Gateway Endpoints, PrivateLink Interface Endpoints (Bedrock, Textract, Logs, STS, Step Functions, ECR), Customer-Managed KMS Key rotation, VPC Flow Logs |

---

## Module Structure

```text
infra/terraform/
├── modules/
│   ├── kms/                # Optional Customer-Managed KMS Key (Client VPC)
│   ├── vpc_endpoints/      # Optional 2-AZ air-gapped VPC + Gateway & PrivateLink Interface VPCEs
│   ├── storage/            # Read-only Source S3, Work/Sidecars/Progress/Exports S3, DynamoDB (+2 GSIs), Private ECR
│   └── pipeline_compute/   # Single-region IAM (explicit cross-region Deny), 5 ARM64 Lambdas, Step Functions ASL, Resource Group
└── stacks/
    └── option2/            # Root stack composing all modules with strict UK/Ireland variable validations
```

---

## 1. Validate Locally (Zero Host Terraform Install Needed)

```bash
./build.sh tf-validate
```
*(Runs `terraform fmt -check`, `terraform init -backend=false`, and `terraform validate` inside an ephemeral Podman/Docker container — identical to GitHub Actions CI.)*

---

## 2. Two-Step Deploy (Personal AWS or Client VPC)

### Step A — Bootstrap Storage, DynamoDB, ECR & Resource Group
```bash
cd infra/terraform/stacks/option2
cp terraform.tfvars.example terraform.tfvars   # edit region/flags if needed
terraform init
terraform plan
terraform apply
```

### Step B — Build & Push Single ARM64 Lambda Container Image to ECR
```bash
REGION=$(terraform output -raw aws_region)
ECR_URL=$(terraform output -raw ecr_repository_url)
TAG="v0.2.0"

aws ecr get-login-password --region "${REGION}" | podman login --username AWS --password-stdin "${ECR_URL%/*}"
podman build --platform linux/arm64 -f ../../../../Containerfile.lambda -t "${ECR_URL}:${TAG}" ../../../..
podman push "${ECR_URL}:${TAG}"
```

### Step C — Deploy All 5 Lambdas + Step Functions Distributed Map Workflow
```bash
terraform apply -var="lambda_image_uri=${ECR_URL}:${TAG}"
```

### Step D — Trigger a Run on Synthetic Mock Files
```bash
SOURCE_BUCKET=$(terraform output -raw source_bucket_name)
WORK_BUCKET=$(terraform output -raw work_bucket_name)
SFN_ARN=$(terraform output -raw state_machine_arn)

# Upload synthetic mock files (never client data outside client VPC!)
aws s3 sync ../../../../mock_corpus/holdout/ "s3://${SOURCE_BUCKET}/runs/test-01/"

# Start Option 2 Distributed Map execution
aws stepfunctions start-execution \
  --region "${REGION}" \
  --state-machine-arn "${SFN_ARN}" \
  --input "{\"run_id\":\"run-001\",\"source_bucket\":\"${SOURCE_BUCKET}\",\"source_prefix\":\"runs/test-01/\",\"work_bucket\":\"${WORK_BUCKET}\",\"reclassify_only\":false}"
```

### Tear Down Cleanly
```bash
terraform destroy
```
