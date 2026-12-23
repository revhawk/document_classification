# Build, Run & 5-Tier Testing Guide (`document_classification`)

This repository cleanly separates **Build & Verification (`./build.sh`)**, **Runtime Execution (`./run.sh`)**, and **AWS Infrastructure Provisioning (`./deploy.sh` / `./teardown.sh`)**.

---

## 1. Prerequisites
* **Podman** (recommended) or **Docker** — auto-detected by both `./build.sh` and `./run.sh`.
* *(Optional for host dev)* **uv** (`>=0.12`) and Python `3.12+`.
* *(Optional for Stage 3/4 AWS tests)* **AWS CLI v2** authenticated via `aws sso login` or `aws login --remote` in `eu-west-2` (London) or `eu-west-1` (Ireland).

Optional local configuration (never committed to git):
```bash
cp config.env.example config.env
```

---

## 2. Build & Verify (`./build.sh`) — £0.00 AWS Cost

`./build.sh` builds the multi-stage `uv` container image (`Containerfile`), runs security scans, and executes the complete **5-tier testing pyramid** inside an air-gapped (`--network=none --read-only --cap-drop=ALL`) non-root container (`UID 10001`).

```bash
# Build the uv-locked multi-stage container image
./build.sh image                 # Add --no-cache for a clean rebuild

# Run security scans (Hadolint + base digest check + Trivy if installed)
./build.sh scan

# Run static quality & Python SAST gates (ruff + mypy + bandit)
./build.sh lint

# Validate Option 2 Terraform IaC (fmt + init -backend=false + validate — zero host install)
./build.sh tf-validate

# Run individual test tiers (all £0.00, 100% air-gapped, with pytest-cov reporting)
./build.sh unit                  # Tier 1: Pure logic (locality, entities, sidecars, progress events, Cochran math)
./build.sh contract              # Tier 2: Schemas (Step Functions ASL, Terraform IaC, Lambdas, Sidecar/Progress JSON, YAML catalog)
./build.sh integration           # Tier 3: Multi-format extraction, OCR hooks, LangGraph, Option 2 split ops, DDB/SQLite
./build.sh e2e                   # Tier 4: Full journey (Mock corpus -> Option 2 -> Sidecars -> Web HITL -> Final Excel -> Holdout Eval)
./build.sh mutation              # Tier 5: Security & guardrail mutation tests (must kill 100% of mutants)

# Or run all pytest tiers (1-4) at once:
./build.sh test

# Or run the ENTIRE local CI gate (image + scan + lint + tiers 1-4 w/ >=70% cov + mutation + tf-validate):
./build.sh all
```

### Testing Pyramid Summary
| Tier | Location | What It Verifies |
| :--- | :--- | :--- |
| **1. Unit Tests** | `tests/unit/` | Single-region UK/Ireland guardrails (`eu-west-2`/`eu-west-1`), zero cross-region escape hatch, Bedrock ON_DEMAND verification, entity extraction/weighting, sidecar `file_id`/PII redaction, Cochran bounds & small-stratum guarantee. |
| **2. Contract Tests** | `tests/contract/` | Step Functions ASL (`DISTRIBUTED` + `EXPRESS` + `ItemBatcher: 50` + OCR branch), Lambda handler I/O payloads, JSON Sidecar v1.0 & `overall_progress.json` schemas, `routing.catalog.yaml` weights/paths, DynamoDB vs SQLite `LedgerStore` parity. |
| **3. Integration Tests** | `tests/integration/` | Multi-format extraction (`.pdf`, `.docx` tables, `.html` script strip, encrypted/disguised/scanned PDFs), OCR stub & custom hook, 3-stage LangGraph zero-cost short-circuiting, Option 2 split batch ops, SHA-256 dedup, filename collision detection. |
| **4. End-to-End (E2E) Tests** | `tests/e2e/` | Complete user journey: generate synthetic multi-format corpus → run Option 2 pipeline → verify `overall_progress.json` & sharded JSON sidecars → review & bulk-approve ambiguous docs via live Web HITL HTTP server → export & inspect final approved `remediation_manifest.xlsx` → run holdout evaluation → verify zero-waste restart. |
| **5. Mutation Tests** | `tests/mutation_test.py` | Deliberately injects security & logic regressions into isolated copies of `document_classification/core/locality.py`, `document_classification/ingestion/entity_extractor.py`, and `document_classification/storage/sidecar.py` (e.g., allowing `eu.*` profiles, dropping region pinning, breaking entity weighting or restart checks) and asserts our test suite **kills 100% of mutants**. |

### Running Locally vs. GitHub Actions CI
* **GitHub Actions CI (`.github/workflows/ci-deploy-test.yml`)** automatically runs all **5 test tiers** (Unit, Contract, Integration, E2E, and Mutation) on every `git push` and Pull Request to `main` — both directly via `uv run` AND inside the hardened air-gapped container (`--network=none --read-only --cap-drop=ALL`), plus Hadolint + Trivy CVE scanning.
* **Locally**, you have two options:
  1. **Hardened Container (mirrors CI 1:1):** `./build.sh unit | contract | integration | e2e | mutation | test | all`
  2. **Direct Host `uv` (sub-second feedback loop):**
     ```bash
     uv sync --frozen --no-install-project
     uv run pytest -v tests/unit tests/contract tests/integration tests/e2e
     uv run python tests/mutation_test.py
     ```

### Modular Package Architecture (`document_classification/`)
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

## 3. Run Locally (`./run.sh`)

```bash
# 1. End-to-end mock run (£0.00 — generates synthetic corpus, runs Option 2 stages, writes sidecars + overall_progress.json + Excel + holdout eval)
./run.sh mock-run

# 2. Open the Web HITL Review & Live Overall/Per-Lambda Progress Dashboard
./run.sh hitl                    # Opens on http://127.0.0.1:8080

# 3. Re-classify directly from existing JSON sidecars (after editing routing.catalog.yaml — zero PDF/OCR re-read!)
./run.sh reclassify mock         # Or: ./run.sh reclassify bedrock

# 4. Read-only pre-flight scan on real/sample documents (£0.00)
./run.sh preflight ./sample_docs

# 5. Live single-region AWS Bedrock ON_DEMAND verification (£0.00)
./run.sh verify-aws

# 6. Live small-batch dry-run in eu-west-2 / eu-west-1 (<£0.01 for 5-10 docs)
./run.sh dry-run ./sample_docs

# 7. Discover all tagged project services, Resource Groups & active Bedrock models (£0.00)
./run.sh discover-aws
```

### Lock-Free Individual Progress Files & `overall_progress.json` (ADR-006)
To preserve **80,000-document / ≤ 10-minute execution speed** without DynamoDB hot-partition throttling, each Lambda stage batch emits ONE tiny, immutable, fire-and-forget JSON file under **`output/work/progress_events/<run_id>/<epoch_ms>_<stage>_<batch_id>.json`** (or `s3://<work_bucket>/progress_events/<run_id>/...` in AWS).

The Web HITL Dashboard (`GET /api/progress`) and Stage 4 exporter aggregate those individual files on-demand into **`output/overall_progress.json`** (and `s3://<work_bucket>/progress/<run_id>/overall_progress.json`), containing:
* `status` (`RUNNING` | `AWAITING_HITL` | `READY_TO_EXPORT` | `EXPORTED`)
* `total_discovered`, `automated_completed_total`, `overall_pct`, `event_files_count`
* Per-stage counts and `stage_pct` (`triage_extract`, `ocr`, `classify`, `hitl_review`, `export_excel`)
* Savings & outcome totals (`auto_apply_count`, `review_ambiguous_count`, `new_category_count`, `unreadable_count`, `error_count`, `dedup_saved_count`, `stage0_saved_count`, `hitl_pending_count`)

See **[docs/DECISION_LOG.md](DECISION_LOG.md)** (ADR-006) for why execution speed is explicitly prioritized over real-time dashboard counter accuracy and why restart metric drift is accepted.

---

## 4. Optional AWS Deployment & Teardown (`./deploy.sh` / `./teardown.sh`)
```bash
./deploy.sh                      # Provisions £0-idle Log Group, S3 bucket, IAM Role & AWS Resource Group
./run.sh discover-aws            # Lists all tagged services together in one table
./teardown.sh                    # Cleanly deletes every provisioned AWS resource
```
