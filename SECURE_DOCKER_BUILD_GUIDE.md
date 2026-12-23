# Local Low-Cost Container Testing & Secure Docker Build Learning Guide

This guide combines two goals:
1. **Run local container builds & tests using your `AWS_chatbot_experiment` Podman/Docker pattern** while keeping personal AWS costs at **£0.00 to <£0.01**.
2. **Learn how to harden container builds for production** by comparing a quick lab `Containerfile` side-by-side against security-hardened supply-chain, runtime, credential, and AWS network practices.

---

## Part 1 — 4-Stage Low-Cost Local Test Ladder (Personal AWS Account)

Use Podman (or substitute `docker` for `podman`—add `-f Containerfile` when using `docker build`).

### Build Once
```bash
podman build -t doc-classifier .
# or with Docker:
docker build -f Containerfile -t doc-classifier .
```

### Stage 1 — £0.00: Offline Unit, Triage & Strict Locality Tests
Runs the full 36-test `pytest` suite completely offline (100% mocked AWS clients, no credentials, `--network=none` proves zero outbound traffic):
```bash
podman run --rm --network=none --read-only \
  --tmpfs /tmp:rw,noexec,nosuid,size=64m \
  --cap-drop=ALL --security-opt=no-new-privileges:true \
  doc-classifier
```

### Stage 2 — £0.00: Offline Multi-Format Pre-Flight Scan on Real Docs
Put a few sample `.pdf`, `.docx`, `.html`, `.txt` files into `./sample_docs` (mounted **read-only** `:ro` so source files can never be touched) and write reports into `./output`:
```bash
mkdir -p sample_docs output
podman run --rm --network=none --read-only \
  --tmpfs /tmp:rw,noexec,nosuid,size=64m \
  --cap-drop=ALL --security-opt=no-new-privileges:true \
  -v "$PWD/sample_docs:/data/input:ro,Z" \
  -v "$PWD/output:/data/output:rw,Z" \
  doc-classifier \
  python run_remediation_batch.py \
    --input-dir /data/input \
    --preflight-only
```

### Stage 3 — £0.00: Live AWS Single-Region Control-Plane Check (`eu-west-2`)
Verify your configured Bedrock model (`mistral.ministral-3-8b-instruct`) is natively `ACTIVE` + `ON_DEMAND` in `eu-west-2` (London) or `eu-west-1` (Ireland) with **zero inference charges** (`GetFoundationModel` / `ListFoundationModels` have no per-call cost).

Pass **short-lived STS/SSO credentials** via environment variables (avoid mounting `~/.aws` read-write as root):
```bash
# On host: export short-lived credentials from `aws sso login` / `aws configure export-credentials`
eval "$(aws configure export-credentials --format env)"

podman run --rm --read-only \
  --tmpfs /tmp:rw,noexec,nosuid,size=64m \
  --cap-drop=ALL --security-opt=no-new-privileges:true \
  -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY -e AWS_SESSION_TOKEN \
  -e AWS_REGION=eu-west-2 -e AWS_DEFAULT_REGION=eu-west-2 \
  doc-classifier \
  python run_remediation_batch.py \
    --region eu-west-2 \
    --verify-model-locality
```

### Stage 4 — < £0.01: Tiny 5–10 Document Dry-Run Smoke Test in `eu-west-2`
* Default model `mistral.ministral-3-8b-instruct` in `eu-west-2` costs **$0.15 / 1M input & output tokens**.
* 5–10 small documents × up to 3 stages ≈ **< £0.01 total** (Stage-0 rules & SHA-256 deduplication reduce this further).
* Keep `ocr_backend: "stub"` in `routing.catalog.yaml` and **do not** launch SageMaker GPU endpoints (`ml.g6.xlarge`) during personal tests so you have **£0 idle compute cost**.

```bash
podman run --rm --read-only \
  --tmpfs /tmp:rw,noexec,nosuid,size=64m \
  --cap-drop=ALL --security-opt=no-new-privileges:true \
  -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY -e AWS_SESSION_TOKEN \
  -e AWS_REGION=eu-west-2 -e AWS_DEFAULT_REGION=eu-west-2 \
  -v "$PWD/sample_docs:/data/input:ro,Z" \
  -v "$PWD/output:/data/output:rw,Z" \
  doc-classifier \
  python run_remediation_batch.py \
    --input-dir /data/input \
    --region eu-west-2 \
    --backend bedrock \
    --model-id mistral.ministral-3-8b-instruct \
    --verify-model-locality \
    --dry-run \
    --max-workers 2 \
    --db-path /data/output/dry_run_processed.db \
    --output-excel /data/output/remediation_manifest.xlsx \
    --output-csv /data/output/remediation_manifest.csv
```

Then generate the offline verification report & HTML dashboard at **£0.00**:
```bash
podman run --rm --network=none --read-only \
  --tmpfs /tmp:rw,noexec,nosuid,size=64m \
  --cap-drop=ALL --security-opt=no-new-privileges:true \
  -v "$PWD/sample_docs:/data/input:ro,Z" \
  -v "$PWD/output:/data/output:rw,Z" \
  doc-classifier \
  python validate_pipeline.py \
    --db-path /data/output/dry_run_processed.db \
    --integrity-csv /data/output/integrity_audit_report.csv \
    --sample-csv /data/output/verification_sample.csv \
    --html-output /data/output/verification_dashboard.html
```

---

## Part 2 — Learning Guide: Lab `Containerfile` vs. Hardened Production Build

Here is a direct security comparison starting from the fast lab pattern in `AWS_chatbot_experiment/Containerfile` and showing **why** each hardening layer matters in production:

| Security Control | Quick Lab Pattern (`AWS_chatbot_experiment`) | Hardened Production Pattern | Threat Mitigated |
| :--- | :--- | :--- | :--- |
| **1. Base image pinning** | `FROM docker.io/amazon/aws-cli:latest` (mutable tag) | `FROM docker.io/library/python:3.12-slim@sha256:<digest>` | Tag hijacking / silent upstream drift; ensures reproducible builds. |
| **2. Multi-stage build** | Single stage; `yum` & download tools stay in final image | Builder stage builds `/opt/venv`; runtime copies ONLY `/opt/venv` + `libmagic1` | Shrinks CVE attack surface; removes compilers, `curl`, and package managers from runtime. |
| **3. Dependency integrity** | `pip install -r requirements.txt` (version ranges) / unverified `curl` zip | **`uv.lock` + `uv sync --frozen`** (built into this repo's `Containerfile`, verifying SHA-256 hashes of every wheel with zero `pip`/`setuptools` in runtime) | Supply-chain tampering / dependency confusion / compromised PyPI wheel. |
| **4. Build context hygiene** | Relies only on `.gitignore` | Strict `.containerignore` & `.dockerignore` excluding `.git`, `.env*`, `*.db`, `.aws`, docs | Prevents accidentally baking secrets, customer documents, or `.git` history into image layers. |
| **5. Non-root user** | Runs as `root` (UID 0) | Dedicated `appuser` (`UID 10001`, `GID 10001`) | Limits blast radius of container escape or RCE inside the container. |
| **6. Runtime kernel & FS lockdown** | Writable rootfs, default Linux capabilities | `--read-only`, `--tmpfs /tmp:noexec,nosuid,size=64m`, `--cap-drop=ALL`, `--security-opt=no-new-privileges:true` | Prevents attacker from dropping binaries, modifying Python code at runtime, or escalating privileges. |
| **7. Source data protection** | `-v "$PWD:/work:Z"` (read-write) | Input corpus mounted strictly **read-only** (`:ro`); only `/data/output` is writable | Enforces read-only advisory guarantee at the OS kernel level, not just in Python code. |
| **8. AWS credentials** | `-v "$HOME/.aws:/root/.aws:Z"` (read-write host profile) | Dev: short-lived STS/SSO env vars. Prod: **ECS Fargate Task Role** or **EKS Pod Identity (IRSA)** scoped to `eu-west-2` — **zero static keys** | Eliminates long-lived credential theft and prevents containers from writing back to host `~/.aws`. |
| **9. Cloud metadata (IMDS)** | Default IMDS enabled | `AWS_EC2_METADATA_DISABLED=true` locally; IMDSv2 (`HttpTokens=required`, hop limit `1`) in AWS | Blocks SSRF theft of EC2 host IAM credentials (`169.254.169.254`). |
| **10. Network & region lockdown** | Open internet egress | Private VPC subnets (no IGW/NAT), PrivateLink VPC endpoints (`bedrock-runtime`, `bedrock`, `sagemaker.runtime`, `textract`), Org SCP denying non-pinned regions & `*:inference-profile/*` | Guarantees zero data leaves UK (`eu-west-2`) or Ireland (`eu-west-1`) even if code is misconfigured. |
| **11. CI/CD supply-chain gates** | Manual local `podman build` | `hadolint` + `trivy` CVE gate + SBOM/provenance + Cosign signing + private ECR (`eu-west-2`, KMS, immutable tags, scan-on-push) | Blocks vulnerable images before deployment and creates an auditable software bill of materials. |

---

## Part 3 — Hands-On Security Commands to Practice Locally (All Free / Open Source)

### 1. Pin Your Base Image to an Immutable SHA-256 Digest
```bash
# Inspect the exact digest for your architecture:
podman pull docker.io/library/python:3.12-slim
podman inspect --format '{{index .RepoDigests 0}}' docker.io/library/python:3.12-slim
# Paste the returned `docker.io/library/python@sha256:...` into both FROM lines of Containerfile.
```

### 2. Refresh the Hash-Locked `uv.lock` After Updating Dependencies
```bash
# Edit pyproject.toml, then regenerate deterministic SHA-256 hashes:
uv lock
# Containerfile builds strictly with `uv sync --frozen --no-install-project`
```

### 3. Lint Your `Containerfile` with Hadolint (Containerized, Zero Install)
```bash
podman run --rm -i docker.io/hadolint/hadolint < Containerfile
```

### 4. Scan the Built Image for CVEs & Secrets with Trivy
```bash
# Save or point Trivy at the local image; fail build on HIGH/CRITICAL CVEs:
trivy image --severity HIGH,CRITICAL --exit-code 1 --ignore-unfixed doc-classifier
```

### 5. Generate an SBOM & Build Provenance (Docker Buildx / Syft)
```bash
# With Docker Buildx:
docker buildx build -f Containerfile --sbom=true --provenance=true -t doc-classifier:prod .

# Or with Syft on any Podman/Docker image:
syft doc-classifier -o spdx-json > sbom.spdx.json
```

### 6. Production AWS Deployment Pattern (Zero Idle Cost, Strict `eu-west-2`)
When moving from local testing to your AWS account for a 70k batch:
* Push the signed image to a private **Amazon ECR** repo in `eu-west-2` with **immutable tags**, **KMS encryption**, and **enhanced scanning on push**.
* Run batch jobs on **AWS Fargate (ECS Tasks / AWS Batch on Fargate)** in private subnets — pay **only for the minutes the batch runs** (£0 idle cost), with `readonlyRootFilesystem: true`, `user: "10001:10001"`, `drop: ["ALL"]`, an ECS Task Role using the least-privilege IAM policy in [AWS_UK_IRELAND_MODELS.md](file:///home/reg/Coding/document_classification/AWS_UK_IRELAND_MODELS.md), and VPC Interface Endpoints for `bedrock-runtime`, `bedrock`, and `textract` in `eu-west-2`.
