# UK/Ireland AWS Document Classification & Remediation Pipeline

A read-only, multi-format enterprise document classification pipeline (`.pdf`, `.docx`, `.html`, `.txt`) built on **LangGraph**, **PyMuPDF**, and **strict single-region AWS** (`eu-west-2` London **OR** `eu-west-1` Ireland).

Source documents are **never modified, moved, or deleted**. Every run outputs OpenText-ready manifests (`remediation_manifest.xlsx` & `remediation_manifest.csv`), a resumable SQLite WAL ledger, SHA-256 integrity/duplicate audits, Cochran stratified verification samples, and an offline HTML verification dashboard.

---

## Key Safeguards
* **Strict Single-Region UK/Ireland Data Locality ([locality.py](file:///home/reg/Coding/document_classification/locality.py)):** Unconditionally blocks non-UK/Ireland regions, cross-region drift between `eu-west-2` and `eu-west-1`, Bedrock cross-region inference profiles (`eu.*`, `global.*`, `*:inference-profile/*`), external SaaS APIs, and public LangSmith tracing.
* **True Zero-Cost Pre-Classification Guardrails:** Size checks (`<128 B` / `>5 MB`), SQLite idempotency + SHA-256 content-duplicate reuse, multi-format triage + pluggable OCR hook stub for scanned PDFs ([ocr_hooks.py](file:///home/reg/Coding/document_classification/ocr_hooks.py)), and Stage-0 deterministic rules all execute **before** calling any model.
* **3-Stage Hierarchical LangGraph Routing ([classifier_chain.py](file:///home/reg/Coding/document_classification/classifier_chain.py)):** Classifies `L1 -> L2 -> L3` against externalized [routing.catalog.yaml](file:///home/reg/Coding/document_classification/routing.catalog.yaml) with readability gating (`UNREADABLE_SOURCE` = `0.00`), open-set OOD detection (`NEW_CATEGORY_CANDIDATE`), margin checks, and partial-path `_manual_review` halting.
* **In-Region AWS Backends:** Supports single-region `ON_DEMAND` Amazon Bedrock (`mistral.ministral-3-8b-instruct` default), native `sagemaker_runtime` (IAM/PrivateLink), and in-VPC `sagemaker_vllm`.

---

## Quickstart — Local Container CLI (`./build.sh`)

Matches the ephemeral Podman/Docker workflow from `AWS_chatbot_experiment`, upgraded with multi-stage non-root builds (`UID 10001`), `--read-only` rootfs, `--cap-drop=ALL`, and OCI labels.

```bash
cp config.env.example config.env          # Optional: customize AWS_REGION, tags, paths

./build.sh build                          # Build multi-stage Containerfile (auto-detects Podman/Docker)
./build.sh test                           # Stage 1 (£0.00): 36 offline air-gapped tests
./build.sh preflight ./sample_docs        # Stage 2 (£0.00): offline read-only triage & dedup scan
./build.sh verify-aws                     # Stage 3 (£0.00): live single-region Bedrock ON_DEMAND check
./build.sh dry-run ./sample_docs          # Stage 4 (<£0.01): 5-10 doc dry-run + offline HTML dashboard
./build.sh scan                           # £0.00: Hadolint + Trivy + base digest security check
./build.sh discover-aws                   # £0.00: list all tagged AWS services & single-region models
```

---

## Optional AWS Resource Group & Tagging (`./deploy.sh` / `./teardown.sh`)

To provision lightweight **£0-idle** supporting AWS services (CloudWatch Log Group, least-privilege single-region IAM Execution Role, optional S3 manifest bucket & ECR repo) **all consistently tagged** (`Project`, `Stage`, `Stack`, `CostCentre`, `ResourceID`, `DataLocality`) and grouped in one **AWS Resource Group** console view:

```bash
./deploy.sh                               # Interactive plan + tag + create AWS Resource Group
./build.sh discover-aws                   # List all grouped services and ARNs in one table
./teardown.sh                             # Cleanly delete all provisioned AWS resources
```

---

## Guides & Reference
* [AWS_UK_IRELAND_MODELS.md](file:///home/reg/Coding/document_classification/AWS_UK_IRELAND_MODELS.md) — Verified single-region `ON_DEMAND` models (`eu-west-2` vs `eu-west-1`), SageMaker/vLLM in-VPC setup, PrivateLink VPC endpoints, and IAM/SCP policies.
* [SECURE_DOCKER_BUILD_GUIDE.md](file:///home/reg/Coding/document_classification/SECURE_DOCKER_BUILD_GUIDE.md) — Side-by-side security learning guide comparing lab `Containerfile` builds against hardened production container builds and AWS Fargate deployment.
* [.github/workflows/ci-deploy-test.yml](file:///home/reg/Coding/document_classification/.github/workflows/ci-deploy-test.yml) — GitHub Actions CI (unit tests, Hadolint, Trivy, air-gapped container tests, and optional OIDC deploy-time locality check).
