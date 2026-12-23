# `document_classification` — UK/Ireland AWS Document Classification Pipeline

A modular, read-only, multi-format enterprise document classification pipeline (`.pdf`, `.docx`, `.html`, `.txt`) built on **LangGraph**, **PyMuPDF**, **AWS Step Functions Distributed Map + Split Lambdas**, and **strict single-region AWS** (`eu-west-2` London **OR** `eu-west-1` Ireland).

Source documents are **never modified, moved, or deleted**. Every run writes sharded per-document JSON sidecars (`file_id`), **lock-free individual batch progress files** aggregated into `overall_progress.json` (ADR-006), a DynamoDB/SQLite ledger, live Web HITL review progress bars, OpenText-ready manifests (`remediation_manifest.xlsx` & `remediation_manifest.csv`), SHA-256 integrity/duplicate audits, and Cochran stratified verification samples.

---

## Modular Package Structure

```text
document_classification/
├── core/            # locality.py — UK/Ireland single-region guardrails
├── ingestion/       # extractor.py, ocr_hooks.py, entity_extractor.py
├── storage/         # sidecar.py, progress.py (individual lock-free files), ledger.py
├── classification/  # classifier_chain.py — Bedrock/SageMaker/Mock + LangGraph
├── pipeline/        # batch_runner.py, pipeline_ops.py, handlers.py
├── validation/      # validate_pipeline.py, mock_dataset.py, holdout.py
└── hitl/            # app.py — Web HITL Review & Live Per-Lambda Progress Dashboard
```

---

## Clean Separation of Scripts
| Script | Responsibility | AWS Cost |
| :--- | :--- | :---: |
| **[build.sh](build.sh)** | Build `uv` container image, Hadolint/Trivy scan, and run all **5 test tiers** (Unit, Contract, Integration, E2E, Mutation) locally | **£0.00** |
| **[run.sh](run.sh)** | Execute mock runs, pre-flight scans, live `eu-west-2`/`eu-west-1` verify/dry-runs, sidecar re-classification, and Web HITL dashboard | **£0.00 – <£0.01** |
| **[deploy.sh](deploy.sh)** / **[teardown.sh](teardown.sh)** | Provision & tear down lightweight tagged AWS services + **AWS Resource Group** | **£0.00 idle** |

---

## Quickstart (Build → Test → Run → HITL)

```bash
# 1. Build image, scan, and run all 5 test tiers locally (Unit, Contract, Integration, E2E, Mutation)
./build.sh all

# 2. Run end-to-end synthetic mock pipeline (produces JSON sidecars, progress_events/*.json, overall_progress.json, Excel & holdout report)
./run.sh mock-run

# 3. Open the Web HITL Review & Live Overall/Per-Lambda Progress Dashboard (http://127.0.0.1:8080)
./run.sh hitl
```

---

## Documentation
* **[infra/terraform/README.md](infra/terraform/README.md)** — Modular Terraform IaC for Option 2 (5 ARM64 Lambdas, Step Functions Distributed Map, DynamoDB + GSIs, S3, ECR, optional 2-AZ air-gapped PrivateLink VPC & KMS CMK).
* **[docs/DECISION_LOG.md](docs/DECISION_LOG.md)** — Full Architecture Decision Log (ADR-001 through ADR-013, including ADR-006 on individual progress files prioritizing execution speed over dashboard precision).
* **[docs/BUILD_AND_TEST.md](docs/BUILD_AND_TEST.md)** — Complete build, runtime, local vs. GitHub Actions 5-tier testing pyramid, and `overall_progress.json` instructions.
* **[AWS_UK_IRELAND_MODELS.md](AWS_UK_IRELAND_MODELS.md)** — Verified single-region `ON_DEMAND` models (`eu-west-2` vs `eu-west-1`), SageMaker/vLLM in-VPC setup, PrivateLink VPC endpoints, and IAM/SCP policies.
* **[SECURE_DOCKER_BUILD_GUIDE.md](SECURE_DOCKER_BUILD_GUIDE.md)** — Dev vs. hardened production container build learning guide (`uv.lock`, non-root, `--read-only`, `--cap-drop=ALL`, OIDC, Trivy/Hadolint).
* **[step_functions/remediation_workflow.asl.json](step_functions/remediation_workflow.asl.json)** — Option 2 Step Functions Distributed Map (`EXPRESS`, `ItemBatcher: 50`, conditional OCR branch) targeting ≤ 10 min for 80k docs.
* **[.github/workflows/ci-deploy-test.yml](.github/workflows/ci-deploy-test.yml)** — GitHub Actions CI running all 5 test tiers (host `uv` + air-gapped container), Hadolint, Trivy, and optional OIDC deploy verification on every push/PR.
