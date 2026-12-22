# AWS UK (`eu-west-2`) & Ireland (`eu-west-1`) Strict Single-Region Model & Architecture Guide

This guide documents verified **strict single-region** AWS inference and OCR options for running the 70k-document classification pipeline entirely inside **one** pinned AWS region — either **UK / Europe (London) `eu-west-2`** **OR** **Europe (Ireland) `eu-west-1`** — with zero cross-region routing and zero external SaaS egress.

> **Hard Locality Rule:** Pick **one** pinned region (`eu-west-2` OR `eu-west-1`) in `routing.catalog.yaml` (`aws_locality.region` with `strict_single_region: true`). Do **not** use Bedrock cross-region inference profiles (`eu.*`, `global.*`, `us.*`, `apac.*`, `jp.*`, `au.*`). Even `eu.*` profiles transparently route payloads across continental EU regions (e.g., Frankfurt `eu-central-1`, Paris `eu-west-3`, Stockholm `eu-north-1`, Milan `eu-south-1`, Zurich `eu-central-2`), which violates strict single-region UK or Ireland residency.

---

## 1. Single-Region `ON_DEMAND` Amazon Bedrock Models (`eu-west-2` vs `eu-west-1`)

To stay strictly inside a single region on Amazon Bedrock, a model **must**:
1. Be invoked with its **bare foundation model ID** (never an `eu.*` or `global.*` inference profile ID or `:inference-profile/` ARN).
2. Report `"ON_DEMAND"` in `inferenceTypesSupported` and `"ACTIVE"` in `modelLifecycle.status` for your pinned region.
3. Support the **Bedrock Converse API** with structured tool use (`submit_classification`).

### Active Native Single-Region `ON_DEMAND` Candidates

| Model Family | Bare Model ID (Single-Region) | `eu-west-2` (London) | `eu-west-1` (Ireland) | Recommended Role for 70k-Doc Classification |
| :--- | :--- | :---: | :---: | :--- |
| **Mistral Ministral 3 8B** | `mistral.ministral-3-8b-instruct` | Native `ON_DEMAND` | Native `ON_DEMAND` | **Recommended default** — fast, low-cost, Converse API tool calling, strong JSON adherence |
| **Mistral Ministral 3 14B** | `mistral.ministral-3-14b-instruct` | Native `ON_DEMAND` | Native `ON_DEMAND` | Higher accuracy step-up for subtle Legal/Finance boundary documents |
| **Qwen3 32B (Dense)** | `qwen.qwen3-32b-v1:0` | Native `ON_DEMAND` | Native `ON_DEMAND` | Strong dense 32B open-weight classifier with tool-calling & multilingual support |
| **OpenAI GPT-OSS 20B** | `openai.gpt-oss-20b-1:0` | Native `ON_DEMAND` | Native `ON_DEMAND` | Apache 2.0 open-weight MoE hosted natively inside AWS Bedrock (128k context; **zero** calls to external `api.openai.com`) |
| **OpenAI GPT-OSS 120B** | `openai.gpt-oss-120b-1:0` | Native `ON_DEMAND` | Native `ON_DEMAND` | High-reasoning open-weight MoE hosted natively inside AWS Bedrock (128k context) |
| **Google Gemma 3 12B / 27B** | `google.gemma-3-12b-it` / `google.gemma-3-27b-it` | Native `ON_DEMAND` | Native `ON_DEMAND` | Open-weight lightweight/midsize alternatives hosted natively in Bedrock |
| **Mistral Magistral / Large 3** | `mistral.magistral-small-2509` / `mistral.mistral-large-3-675b-instruct` | Available (verify live `ON_DEMAND`) | Available (verify live `ON_DEMAND`) | Escalation / high-complexity reasoning tier |
| **Cohere Command R** | `cohere.command-r-v1:0` | Verify live lifecycle | Native `ON_DEMAND` | Alternative in `eu-west-1` |

> **Mandatory Live Preflight:** AWS Bedrock's regional model catalog and lifecycle statuses evolve frequently. Always verify your chosen model ID against your live AWS account before a batch run using the CLI commands in Section 4 or by running the pipeline with `--verify-model-locality`.

### Models to AVOID Under Strict Single-Region Locality

| Model / Pattern | Why It Must NOT Be Used |
| :--- | :--- |
| `anthropic.claude-3-haiku-20240307-v1:0` | Reached **Legacy (2026-03-10)** and **End-of-Life (2026-09-10)** in `eu-west-2`. Do not use in new deployments. |
| `eu.*`, `global.*`, `us.*`, `apac.*`, `jp.*`, `au.*` | Cross-region inference profiles route payloads outside your pinned single region (e.g., `eu.*` routes to Frankfurt/Paris/Stockholm). Blocked unconditionally by `locality.py`. |
| Newer Anthropic Claude (`claude-3-5-sonnet-*`, `claude-3-7-sonnet-*`, `claude-sonnet-4*`, `claude-haiku-4-5*`) | In `eu-west-2` / `eu-west-1`, on-demand invocation typically requires an `eu.*` or `global.*` inference profile (`INFERENCE_PROFILE`-only); bare model IDs throw `ValidationException`. |
| Amazon Nova (`amazon.nova-micro-v1:0`, `amazon.nova-lite-v1:0`, `amazon.nova-pro-v1:0`) | Direct single-region `ON_DEMAND` invocation via bare model ID is not supported in `eu-west-2` (and typically requires `eu.amazon.nova-*` cross-region routing in EU regions). |
| Meta Llama 3 v1 (`meta.llama3-8b-instruct-v1:0`, `meta.llama3-70b-instruct-v1:0`) | Native `ON_DEMAND` endpoints are hosted in US regions (`us-east-1` / `us-west-2`), not `eu-west-1` / `eu-west-2`. |

---

## 2. Self-Hosted In-VPC Alternatives for Zero-Egress 70k-Doc Scale

If your compliance posture requires **zero shared multi-tenant model serving** (or predictable flat GPU cost across 70,000+ documents), deploy open-weight models inside private VPC subnets in `eu-west-2` or `eu-west-1`.

### Option A: Amazon SageMaker AI Real-Time Endpoint (`backend: "sagemaker_runtime"`) — Recommended In-VPC Pattern

Invoked directly over **AWS IAM SigV4 + PrivateLink** via `boto3.client("sagemaker-runtime", region_name=<region>)` with no internal load balancer or unauthenticated HTTP port required.

- **Container:** AWS Deep Learning Container (DLC) **DJL / Large Model Inference (LMI) with vLLM** (`djl-inference:*-lmi*`), deployed in private VPC subnets (`VpcConfig` with no NAT/IGW route; `EnableNetworkIsolation=True` when weights are staged in regional S3).
- **Recommended Open-Weight Models (staged in regional S3 bucket):**
  - `Qwen/Qwen2.5-7B-Instruct` (fast, accurate JSON classification; fits comfortably on 1× 24 GB GPU in BF16/FP8)
  - `Qwen/Qwen2.5-14B-Instruct` or `Qwen/Qwen2.5-32B-Instruct` (higher accuracy for ambiguous multi-department docs)
  - `mistralai/Mistral-7B-Instruct-v0.3` or `meta-llama/Llama-3.1-8B-Instruct`
- **GPU Instance Sizing in `eu-west-2` & `eu-west-1`** *(both `ml.g5` and `ml.g6` families are available in London and Ireland; new AWS accounts default to quota `0` and require a Service Quotas increase)*:

| Instance Type | GPU / VRAM | Suitable Models | Est. 70k-Doc Throughput (Single Replica) |
| :--- | :--- | :--- | :--- |
| `ml.g6.xlarge` / `ml.g5.xlarge` | 1× NVIDIA L4 or A10G (24 GB) | 7B–8B (BF16/FP8) | ~60–120 docs/min (~10–19 hrs; ~2.5–4 hrs with 4 replicas) |
| `ml.g6.2xlarge` / `ml.g5.2xlarge` | 1× L4 or A10G (24 GB, 32 GB RAM) | 7B–8B high concurrency | Better CPU/RAM headroom for `max_concurrency: 25` |
| `ml.g6.12xlarge` / `ml.g5.12xlarge` | 4× L4 or A10G (96 GB total) | 14B–32B (BF16) | High-accuracy batching with tensor parallelism (`TP=4`) |

### Option B: Self-Managed EC2 / EKS vLLM Server (`backend: "sagemaker_vllm"`)

Run `vllm/vllm-openai` inside a private `eu-west-2` or `eu-west-1` VPC subnet on `g6.xlarge` / `g5.xlarge` / `g6.2xlarge` instances:
- Stage model weights in a regional S3 bucket accessed via an S3 Gateway VPC Endpoint and run with `HF_HUB_OFFLINE=1` (zero internet access).
- Enable `--enable-prefix-caching` — because the taxonomy instructions and criteria prompt prefix are identical across all 70k documents, KV-cache prefix reuse cuts prefill latency and GPU cost substantially.
- Bind to an internal RFC1918 IP or private VPC DNS name (`*.internal`, `*.svc.cluster.local`, or `*.<region>.compute.internal`) validated by `locality.validate_vpc_endpoint_url(url, region)`.

### In-Region / In-VPC OCR Options for Scanned PDFs

| `ocr_backend` Setting | Execution Location | Notes for 70k-Doc Scale |
| :--- | :--- | :--- |
| `"stub"` *(default)* | Local (no OCR calls) | Zero-cost read-only triage; flags image-only PDFs as `scanned_needs_ocr` for separate review/batching. |
| `"textract"` | AWS Textract in pinned `eu-west-2` or `eu-west-1` | Both regions natively support `DetectDocumentText` & `AnalyzeDocument`. Pipeline renders pages in memory via PyMuPDF (no S3 staging writes), routed over PrivateLink. |
| `"local_vpc"` | Worker container inside VPC | Wire `PaddleOCR`, `Tesseract`, or `Docling` inside your `eu-west-2` / `eu-west-1` ECS/EKS/EC2 workers for 100% zero-egress OCR at flat compute cost. |

---

## 3. AWS PrivateLink Interface VPC Endpoints (Zero Public Internet Egress)

Deploy the following **Interface VPC Endpoints** (with `PrivateDnsEnabled=true`) inside your private subnets for your single chosen `<region>` (`eu-west-2` **or** `eu-west-1`), and remove any NAT Gateway / Internet Gateway route from the classification subnet route table:

| AWS Service | Interface VPC Endpoint Service Name | Used By |
| :--- | :--- | :--- |
| **Bedrock Runtime** | `com.amazonaws.<region>.bedrock-runtime` | `AWSBedrockClassifier` (`Converse` / `InvokeModel`) |
| **Bedrock Control Plane** | `com.amazonaws.<region>.bedrock` | `--verify-model-locality` (`GetFoundationModel` / `ListFoundationModels`) |
| **SageMaker Runtime** | `com.amazonaws.<region>.sagemaker.runtime` | `AWSSageMakerRuntimeClassifier` (`InvokeEndpoint`) |
| **SageMaker API** | `com.amazonaws.<region>.sagemaker.api` | Endpoint deployment & health checks |
| **Amazon Textract** | `com.amazonaws.<region>.textract` | `AWSTextractOCRHook` (`DetectDocumentText`) |
| **AWS STS** | `com.amazonaws.<region>.sts` | IAM role credential refresh inside private subnets |
| **CloudWatch Logs** | `com.amazonaws.<region>.logs` | Operational telemetry (never log raw document bodies) |
| **Amazon S3 (Gateway)** | `com.amazonaws.<region>.s3` | Staging open-weight checkpoints / audit manifests |

> Attach a **VPC Endpoint Policy** to `bedrock-runtime` and `sagemaker.runtime` denying cross-region inference profiles and restricting principal access to your classification IAM role.

---

## 4. Exact AWS CLI Commands to Verify Live Single-Region Availability

Run these commands against your target AWS account before starting a production batch. Replace `REGION=eu-west-2` with `REGION=eu-west-1` if deploying in Ireland.

### 4.1 List All ACTIVE Single-Region `ON_DEMAND` Text Models

```bash
REGION="eu-west-2"   # or "eu-west-1"

aws bedrock list-foundation-models \
  --region "$REGION" \
  --by-inference-type ON_DEMAND \
  --by-output-modality TEXT \
  --query "modelSummaries[?modelLifecycle.status=='ACTIVE'].[providerName,modelId,modelLifecycle.status,inferenceTypesSupported]" \
  --output table
```

### 4.2 Verify One Specific Model ID Is Strictly Single-Region `ON_DEMAND`

```bash
REGION="eu-west-2"
MODEL_ID="mistral.ministral-3-8b-instruct"

aws bedrock get-foundation-model \
  --region "$REGION" \
  --model-identifier "$MODEL_ID" \
  --query "modelDetails.{ModelId:modelId,Lifecycle:modelLifecycle.status,InferenceTypes:inferenceTypesSupported,OutputModalities:outputModalities}" \
  --output json
```

**Pass criteria:**
- `Lifecycle` is `"ACTIVE"` (reject `"LEGACY"` or retired models).
- `InferenceTypes` contains `"ON_DEMAND"` (if it only contains `"INFERENCE_PROFILE"`, the model **cannot** run single-region on-demand and will fail locality checks).

### 4.3 Audit Models That Require Cross-Region Inference Profiles (To Avoid)

```bash
aws bedrock list-foundation-models \
  --region "$REGION" \
  --by-inference-type INFERENCE_PROFILE \
  --query "modelSummaries[?!contains(inferenceTypesSupported, 'ON_DEMAND') && modelLifecycle.status=='ACTIVE'].[providerName,modelId]" \
  --output table
```

### 4.4 Check Live SageMaker GPU Quotas & Textract Reachability

```bash
# Check ml.g6.xlarge / ml.g5.xlarge endpoint quotas in your pinned region
aws service-quotas list-service-quotas \
  --region "$REGION" \
  --service-code sagemaker \
  --query "Quotas[?contains(QuotaName, 'ml.g6.xlarge for endpoint') || contains(QuotaName, 'ml.g5.xlarge for endpoint')].[QuotaName,Value]" \
  --output table

# Pipeline built-in preflight verification (fails fast before scanning files)
python run_remediation_batch.py \
  --input-dir /path/to/docs \
  --region "$REGION" \
  --backend bedrock \
  --verify-model-locality \
  --dry-run
```

---

## 5. IAM & AWS Organizations SCP Policy Guardrails

Defense in depth: enforce strict single-region locality not only in `locality.py`, but also at the AWS control plane via **SCPs** and **least-privilege IAM policies**.

### 5.1 AWS Organizations SCP (Hard Region Lock + Unconditional Inference Profile Deny)

Pin `"eu-west-2"` (UK London) **or** `"eu-west-1"` (Ireland Dublin) — never both in the same single-region account.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "DenyAIAndOCROutsidePinnedRegion",
      "Effect": "Deny",
      "Action": [
        "bedrock:*",
        "sagemaker:*",
        "textract:*"
      ],
      "Resource": "*",
      "Condition": {
        "StringNotEquals": {
          "aws:RequestedRegion": "eu-west-2"
        }
      }
    },
    {
      "Sid": "DenyBedrockInferenceProfileResources",
      "Effect": "Deny",
      "Action": [
        "bedrock:InvokeModel",
        "bedrock:InvokeModelWithResponseStream",
        "bedrock:CreateInferenceProfile",
        "bedrock:GetInferenceProfile"
      ],
      "Resource": [
        "arn:aws:bedrock:*:*:inference-profile/*",
        "arn:aws:bedrock:*:*:application-inference-profile/*"
      ]
    },
    {
      "Sid": "DenyAnyInvocationViaInferenceProfileContext",
      "Effect": "Deny",
      "Action": [
        "bedrock:InvokeModel",
        "bedrock:InvokeModelWithResponseStream"
      ],
      "Resource": "*",
      "Condition": {
        "Null": {
          "bedrock:InferenceProfileArn": "false"
        }
      }
    }
  ]
}
```

> **IAM Action Note:** Amazon Bedrock's Converse API (`Converse` / `ConverseStream`) authorizes against `bedrock:InvokeModel` and `bedrock:InvokeModelWithResponseStream` — there are no separate `bedrock:Converse*` IAM action names.
>
> **Why all three statements matter:**
> 1. `DenyAIAndOCROutsidePinnedRegion` blocks any API call outside `eu-west-2` (including `aws:RequestedRegion == "unspecified"`, which Bedrock evaluates for `global.*` cross-region routing).
> 2. `DenyBedrockInferenceProfileResources` blocks invoking or managing any system-defined (`eu.*`, `global.*`) or application inference profile ARN (`bedrock:ListInferenceProfiles` is omitted here because it only supports `Resource: "*"` and is read-only).
> 3. `DenyAnyInvocationViaInferenceProfileContext` uses `Null: { "bedrock:InferenceProfileArn": "false" }` so even an indirect call routed through an inference profile cannot touch an underlying foundation-model ARN.

### 5.2 Least-Privilege Workload IAM Role Policy (Single-Region Execution)

Replace `<PINNED_REGION>` (`eu-west-2` or `eu-west-1`), `<ACCOUNT_ID>`, `<MODEL_ID>`, and `<SAGEMAKER_ENDPOINT_NAME>`:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "AllowSingleRegionBedrockInvoke",
      "Effect": "Allow",
      "Action": [
        "bedrock:InvokeModel"
      ],
      "Resource": "arn:aws:bedrock:<PINNED_REGION>::foundation-model/<MODEL_ID>",
      "Condition": {
        "StringEquals": {
          "aws:RequestedRegion": "<PINNED_REGION>"
        },
        "Null": {
          "bedrock:InferenceProfileArn": "true"
        }
      }
    },
    {
      "Sid": "AllowSingleRegionBedrockPreflightCheck",
      "Effect": "Allow",
      "Action": [
        "bedrock:GetFoundationModel",
        "bedrock:ListFoundationModels"
      ],
      "Resource": "*",
      "Condition": {
        "StringEquals": {
          "aws:RequestedRegion": "<PINNED_REGION>"
        }
      }
    },
    {
      "Sid": "AllowSingleRegionSageMakerRuntime",
      "Effect": "Allow",
      "Action": [
        "sagemaker:InvokeEndpoint"
      ],
      "Resource": "arn:aws:sagemaker:<PINNED_REGION>:<ACCOUNT_ID>:endpoint/<SAGEMAKER_ENDPOINT_NAME>",
      "Condition": {
        "StringEquals": {
          "aws:RequestedRegion": "<PINNED_REGION>"
        }
      }
    },
    {
      "Sid": "AllowSingleRegionTextractOCR",
      "Effect": "Allow",
      "Action": [
        "textract:DetectDocumentText"
      ],
      "Resource": "*",
      "Condition": {
        "StringEquals": {
          "aws:RequestedRegion": "<PINNED_REGION>"
        }
      }
    }
  ]
}
```
