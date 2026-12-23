# Architecture & Engineering Decision Log (`document_classification`)

This log records every major architectural, security, performance, cost, and testing decision taken for the `document_classification` enterprise pipeline.

---

## Summary Table

| ID | Decision | Status | Primary Driver |
| :--- | :--- | :--- | :--- |
| **ADR-001** | Strict Single-Region AWS Locality (`eu-west-2` London **OR** `eu-west-1` Ireland) | Accepted | Data Sovereignty & Compliance |
| **ADR-002** | Read-Only Source Guarantee & OpenText Remediation Manifest Output (`.xlsx` / `.csv`) | Accepted | Enterprise Safety & Auditability |
| **ADR-003** | Option 2 Serverless Split Lambdas + Step Functions Distributed Map (`EXPRESS`, `ItemBatcher=50`) | Accepted | Speed (80k docs in ≤ 10 min) & Cost (~$0.10–$0.15 SFN) |
| **ADR-004** | Single-Pass Leaf Classification + Bedrock Prompt Caching + Weighted Entity Extraction + Escalation | Accepted | Speed (3× fewer LLM calls) & Classification Quality |
| **ADR-005** | Sharded Per-Document JSON Sidecars (`file_id`, PII Masking, Zero-Waste Restarts) | Accepted | Resumability, Audit Trail & Re-Classification Speed |
| **ADR-006** | **Lock-Free Individual Progress Files for Dashboard (Speed > Dashboard Accuracy; Restart Drift Accepted)** | **Accepted** | **Execution Throughput & Zero Hot-Key Throttling** |
| **ADR-007** | Dual-Backend Ledger (`DynamoDB` in AWS VPC + `SQLite WAL` Locally/CI) | Accepted | Client VPC Parity & £0 Local Testing |
| **ADR-008** | 100% Synthetic Mock Corpus & Mock Descriptions Outside Client VPC + Sealed Holdout Evaluation | Accepted | Client Data Confidentiality & Objective Accuracy Metrics |
| **ADR-009** | Zero-Dependency Web HITL Review & Live Per-Lambda Progress Dashboard | Accepted | Reviewer Velocity, Zero Extra CVEs, Final Excel Export |
| **ADR-010** | Hardened Multi-Stage `uv` Container (`python:3.12-slim`, No `pip`, UID `10001`, Air-Gapped Tests) | Accepted | Fast Builds (5–15×), 0 HIGH/CRITICAL CVEs, Least Privilege |
| **ADR-011** | Strict Script Separation: `build.sh` (Build/Scan/Test), `run.sh` (Runtime), `deploy.sh`/`teardown.sh` (AWS) | Accepted | Operational Clarity & Reproducibility |
| **ADR-012** | Modular Python Package (`document_classification/`) + 5-Tier Testing Pyramid in GitHub Actions & Local | Accepted | Maintainability, Guardrail Assurance & CI/Local Parity |
| **ADR-013** | Modular Terraform IaC for Option 2 (Personal AWS £0 Idle vs. Client VPC Air-Gapped PrivateLink + CMK) | Accepted | Reproducible Deployments & Client VPC Handoff |
| **ADR-014** | Free On-Disk Metadata, PII/OpenText Manifest Columns & `.eml`/`.xlsx` Support (£0 New Deps) | Accepted | Higher Classification Accuracy & Client Business Value |
| **ADR-015** | SimHash Template Clustering + Multi-Doc Bedrock Micro-Batching + AIMD Adaptive Rate Limiter | Accepted | 3–5× Lower Bedrock RPM/Cost & Guaranteed ≤10-Min 80k SLA |

---

## Detailed Decisions

### ADR-001: Strict Single-Region AWS Locality (`eu-west-2` OR `eu-west-1`)
- **Context:** Client enterprise documents must never leave the chosen UK (`eu-west-2`) or Ireland (`eu-west-1`) AWS region — including during LLM inference, OCR, sidecar storage, and telemetry.
- **Decision:** Enforce strict fail-closed single-region guardrails in [locality.py](file:///home/reg/Coding/document_classification/document_classification/core/locality.py):
  - Reject any region outside `{"eu-west-2", "eu-west-1"}` and any runtime `AWS_REGION` / `AWS_DEFAULT_REGION` drift.
  - Reject all cross-region Bedrock inference profile prefixes (`eu.`, `global.`, `us.`, `apac.`), `:inference-profile/`, `:application-inference-profile/`, and prompt routers.
  - Require native single-region `ON_DEMAND` Bedrock foundation models verified via `GetFoundationModel` (`mistral.ministral-3-8b-instruct` default, `mistral.ministral-3-14b-instruct` escalation; avoid `anthropic.claude-3-haiku-20240307-v1:0` due to EOL in `eu-west-2`).
  - Block external SaaS endpoints (OpenAI, LangSmith, TypeSafe/Jev) and cross-region VPC endpoints.
- **Consequences:** Guaranteed data locality proven by unit, contract, and mutation tests (M1–M5).

### ADR-002: Read-Only Source Guarantee & OpenText Remediation Manifest Output
- **Context:** Modifying or moving 80,000 production documents in place carries unacceptable operational risk.
- **Decision:** Source directories/buckets are mounted read-only (`:ro` locally; `s3:GetObject`/`s3:ListBucket` only in AWS). Every run produces an OpenText-ready [remediation_manifest.xlsx](file:///home/reg/Coding/document_classification/document_classification/pipeline/pipeline_ops.py) (`Remediation_Manifest`, `Manual_Review`, `Skipped_And_Errors`, `Executive_Summary`) + `.csv` + Cochran stratified `verification_sample.csv`, with CSV/Excel formula-injection neutralization (`=`, `+`, `-`, `@` prefixed).
- **Consequences:** Zero risk of destructive changes during automated runs; downstream OpenText migration tools consume the approved Excel workbook.

### ADR-003: Option 2 Serverless Split Lambdas + Step Functions Distributed Map (`EXPRESS`, `ItemBatcher=50`)
- **Context:** A sequential/client-VPC run of ~80,000 documents previously took ~5 hours. The client requires a serverless Lambda architecture targeting **≤ 10 minutes** for 80,000 documents without incurring the ~$14 cost of 80,000 individual Standard Step Function executions.
- **Decision:** Adopt **Option 2** ([remediation_workflow.asl.json](file:///home/reg/Coding/document_classification/step_functions/remediation_workflow.asl.json)):
  - Step Functions **Distributed Map** (`Mode: DISTRIBUTED`, `ExecutionType: EXPRESS`, `MaxConcurrency: 200`, `ItemBatcher: MaxItemsPerBatch: 50` → 1,600 batches instead of 80,000 executions).
  - Split into 4 decoupled Lambda stages:
    1. `TriageAndExtractBatch` (PyMuPDF / DOCX / HTML / TXT, SHA-256 dedup, deterministic regex entities)
    2. Conditional `RunOcrBatch` (invoked **only** when `has_scanned_pdfs == true`, so scanned PDFs never slow down the digital fast track)
    3. `ClassifyBatch` (Stage-0 rules + concurrent single-pass Bedrock + entity weighting)
    4. `ExportFinalExcelManifest` (Excel + CSV + Cochran sample + aggregated `overall_progress.json`)
- **Consequences:** Step Functions cost drops from ~$14 to **~$0.10–$0.15 per 80k run**; total serverless orchestration overhead < £0.80 per 80k run and £0 idle; projected throughput achieves the ≤ 10-minute target at 200 concurrent Lambdas × 10 internal async calls.

### ADR-004: Single-Pass Leaf Classification + Prompt Caching + Structured Entity Weighting + Borderline Escalation
- **Context:** Multi-hop 3-stage LLM traversal triples latency and token cost on 80,000 documents, while pure LLM confidence alone can misroute structurally distinct documents.
- **Decision:**
  - Use **single-pass leaf classification** across all 18 leaves with rich `document_description` and weighted `expected_entities` in [routing.catalog.yaml](file:///home/reg/Coding/document_classification/routing.catalog.yaml).
  - Enable **Bedrock Prompt Caching** (`cachePoint`) on the static taxonomy prompt to cut repeated input token latency and cost by up to ~80–90%.
  - Extract deterministic regex entities (£0) + LLM tool-schema `extracted_entities` and compute `weighted_confidence = (1 - 0.20) * model_conf + 0.20 * entity_match_score`.
  - Optionally escalate only borderline documents (`review_threshold <= conf < auto_apply_threshold`) to a stronger single-region model (`mistral.ministral-3-14b-instruct`).
- **Consequences:** ~3× faster than 3-stage traversal while preserving or improving `AUTO_APPLY` precision.

### ADR-005: Sharded Per-Document JSON Sidecars (`file_id`)
- **Context:** Re-reading PDFs or re-running OCR/LLM after partial failures or prompt/taxonomy updates wastes hours and money.
- **Decision:** Persist one sharded JSON sidecar per document (`sidecars/<file_id[:2]>/<file_id>.json(.gz)`) in [sidecar.py](file:///home/reg/Coding/document_classification/document_classification/storage/sidecar.py) keyed by deterministic `file_id = sha256(source_path | content_sha256)[:24]`, tracking stage progression (`DISCOVERED → TRIAGED → OCR_DONE → CLASSIFIED → HITL_APPROVED → EXPORTED`), PII masking (NI numbers, emails, phones, card numbers), and latency/token telemetry.
- **Consequences:** Enables zero-waste restarts (verifying `content_sha256` and `catalog_version`) and `--reclassify-only` (`./run.sh reclassify`) without re-reading source files.

### ADR-006: Lock-Free Individual Progress Files for Dashboard (Speed Over Accuracy; Restart Drift Accepted)
- **Context:** With 200 concurrent Lambdas updating progress during an 80,000-document run, synchronously locking or updating a single shared DynamoDB counter item (`RUN#<id>`) or a single shared `overall_progress.json` file on every batch risks DynamoDB hot-partition throttling, write contention, and added latency on the critical execution path.
- **Decision:** Prioritize **execution speed over exact real-time dashboard counter accuracy** ([progress.py](file:///home/reg/Coding/document_classification/document_classification/storage/progress.py)):
  - Each Lambda batch invocation writes **one individual, immutable, lock-free JSON event file**:
    - Local: `<work_dir>/progress_events/<run_id>/<epoch_ms>_<stage>_<batch_id>.json`
    - AWS S3: `s3://<work_bucket>/progress_events/<run_id>/<epoch_ms>_<stage>_<batch_id>.json`
  - **Best-effort / fire-and-forget:** If a progress event file fails to write transiently, it logs a warning and **never fails, retries, or blocks** document classification.
  - **Eventual consistency & restart drift accepted:** The HITL dashboard (`GET /api/progress`) and Stage 4 exporter roll up individual event files on-demand into `overall_progress.json`. On restarts, retried batches simply append new event files without expensive deduplication scans during the hot loop — minor metric drift on restarted runs is explicitly accepted because operators already know when a run has been restarted, and percentages are safely capped at `100.0%`.
- **Consequences:** Zero progress-tracking bottleneck or DynamoDB hot-key throttling at 200+ concurrent Lambdas; dashboard remains responsive and informative with simple S3/local file aggregation.

### ADR-007: Dual-Backend Ledger (`DynamoDB` + `SQLite WAL`)
- **Context:** The client VPC runs on DynamoDB, while local dev and CI must run completely offline at £0.00.
- **Decision:** Define a shared `LedgerStore` protocol in [ledger.py](file:///home/reg/Coding/document_classification/document_classification/storage/ledger.py) implemented identically by `DynamoDBLedgerStore` (with GSIs `action_code-index` for instant HITL queues and `sha256-index` for instant dedup) and `SQLiteLedgerStore` (WAL mode). Parity is enforced by contract tests.
- **Consequences:** Seamless parity between local testing and client VPC production with £0 local/CI execution cost.

### ADR-008: 100% Synthetic Mock Corpus & Mock Descriptions Outside Client VPC + Sealed Holdout Evaluation
- **Context:** Real client documents and real client document descriptions are confidential and must never leave the client's AWS VPC.
- **Decision:** Use [mock_dataset.py](file:///home/reg/Coding/document_classification/document_classification/validation/mock_dataset.py) to generate synthetic `.pdf`, `.docx`, `.html`, and `.txt` documents split into `dev/` and a sealed `holdout/` set (including ambiguous, out-of-domain, scanned PDF, tiny, and duplicate edge cases) paired with mock descriptions in `routing.catalog.yaml`. Score pipeline accuracy objectively via [holdout.py](file:///home/reg/Coding/document_classification/document_classification/validation/holdout.py) (per-class P/R/F1, Macro F1, `AUTO_APPLY` precision/error rate, top confusions).
- **Consequences:** Full end-to-end engineering, benchmarking, and regression testing in personal AWS/local environments with zero exposure of client data.

### ADR-009: Zero-Dependency Web HITL Review & Live Per-Lambda Progress Dashboard
- **Context:** Reviewing ambiguous and new-category documents directly in Excel is slow and error-prone, while adding heavy web frameworks inflates container CVE surface.
- **Decision:** Build [app.py](file:///home/reg/Coding/document_classification/document_classification/hitl/app.py) on Python stdlib `ThreadingHTTPServer` (zero extra dependencies/CVEs) sharing the exact API contract as `hitl_api_handler`. Includes top Overall Progress Bar + 5 Per-Lambda Progress Bars (aggregated from individual progress files), lowest-margin priority queue, keyboard shortcuts (`A`/`N`/`U`/`J`/`K`), bulk-approve same candidate, JSON sidecar inspector, and one-click Final Approved Excel export.
- **Consequences:** Fast human review UX with zero additional third-party security surface.

### ADR-010: Hardened Multi-Stage `uv` Container (`python:3.12-slim`, No `pip`, UID `10001`)
- **Context:** `pip` installs were slow and system `pip`'s vendored `setuptools==70.3.0` triggered Trivy `CVE-2025-47273`.
- **Decision:** Use Astral `uv` (`0.14.0`) with hash-verified `uv.lock` (`uv sync --frozen --no-install-project`) in Stage 1, copy only `/opt/venv` + `libmagic1` + package code into Stage 2, strip `pip*`/`ensurepip`, run as non-root UID `10001`, and execute local/CI container runs with `--read-only`, `--cap-drop=ALL`, `--security-opt=no-new-privileges:true`, and `--network=none` for tests.
- **Consequences:** 5–15× faster deterministic builds and **0 HIGH / 0 CRITICAL CVEs** in Trivy.

### ADR-011: Clean Separation of `build.sh`, `run.sh`, and `deploy.sh` / `teardown.sh`
- **Context:** Mixing container builds, testing, runtime execution, and AWS provisioning in one script caused confusion and accidental side effects.
- **Decision:** Split into [build.sh](file:///home/reg/Coding/document_classification/build.sh) (image build, Hadolint/Trivy scans, 5-tier tests ONLY), [run.sh](file:///home/reg/Coding/document_classification/run.sh) (mock runs, preflight, verify-aws, dry-run, reclassify, HITL dashboard ONLY), and [deploy.sh](file:///home/reg/Coding/document_classification/deploy.sh)/[teardown.sh](file:///home/reg/Coding/document_classification/teardown.sh) (AWS Resource Group & tagging lifecycle mirroring `AWS_chatbot_experiment`).
- **Consequences:** Clear developer ergonomics and safe CI/runtime separation.

### ADR-012: Modular Python Package + 5-Tier Testing Pyramid (GitHub Actions & Local)
- **Context:** Flat root scripts became harder to navigate as Option 2 Lambdas, sidecars, entity extraction, progress tracking, holdout evaluation, and HITL grew.
- **Decision:** Organize all Python source code into a cohesive domain-driven package `document_classification/` (`core`, `ingestion`, `storage`, `classification`, `pipeline`, `validation`, `hitl`) with thin `lambdas/handlers.py` compatibility shims. Enforce a **5-tier test pyramid** (`tests/unit`, `tests/contract`, `tests/integration`, `tests/e2e`, `tests/mutation_test.py`) running automatically on every push/PR in [.github/workflows/ci-deploy-test.yml](file:///home/reg/Coding/document_classification/.github/workflows/ci-deploy-test.yml) (both host `uv` and air-gapped container) AND locally on demand via `./build.sh`.
- **Consequences:** Clean module boundaries, high refactor confidence, and 100% automated guardrail enforcement on every commit.

### ADR-013: Modular Terraform IaC for Option 2 (Personal Lab £0 Idle vs. Client VPC Hardened Mode)
- **Context:** Manually clicking or scripting 5 Lambdas, Step Functions Distributed Map, DynamoDB + 2 GSIs, TLS-only S3 buckets, ECR, KMS CMKs, and PrivateLink VPC endpoints across personal lab and client VPC accounts is error-prone and hard to audit.
- **Decision:** Mirror the `AWS_chatbot_experiment` modular Terraform structure under [infra/terraform/](file:///home/reg/Coding/document_classification/infra/terraform/README.md) (`modules/kms`, `modules/vpc_endpoints`, `modules/storage`, `modules/pipeline_compute`, `stacks/option2`) plus [Containerfile.lambda](file:///home/reg/Coding/document_classification/Containerfile.lambda):
  - **Personal AWS Lab Mode (default):** `enable_vpc_isolation = false`, `enable_kms_cmk = false` → £0.00 idle cost (SSE-S3, `PAY_PER_REQUEST` DynamoDB, single ARM64 ECR image shared by all 5 Lambdas).
  - **Client VPC Hardened Mode:** Flip `enable_vpc_isolation = true` & `enable_kms_cmk = true` → provisions a 2-AZ isolated VPC (zero IGW, zero NAT), S3/DynamoDB Gateway Endpoints, PrivateLink Interface Endpoints (Bedrock, Textract, Logs, STS, Step Functions, ECR), VPC Flow Logs, and a rotating Customer-Managed KMS Key.
  - **Strict Locality Baked into IaC:** Variable validation blocks reject non-UK/Ireland regions and cross-region Bedrock profiles at `terraform plan` time; IAM roles include explicit `Deny` statements on foreign regions and `:inference-profile/*`; Step Functions renders [remediation_workflow.asl.json](file:///home/reg/Coding/document_classification/step_functions/remediation_workflow.asl.json) directly via `templatefile(...)` (zero drift).
  - Validated automatically on every push/PR via `terraform fmt -check`, `terraform validate`, Trivy IaC config scanning, and contract tests — and locally via `./build.sh tf-validate`.
- **Consequences:** One-stack reproducible Option 2 deployment across both £0-idle personal testing and air-gapped enterprise VPCs.

### ADR-014: Free On-Disk Metadata, PII/OpenText Manifest Columns & `.eml`/`.xlsx` Support
- **Context:** Real enterprise drives include ~15–25% emails (`.eml`) and spreadsheets (`.xlsx`), and files already carry high-signal folder paths and embedded document metadata (`author`, `subject`, `keywords`, `category`) at £0 cost. Meanwhile, we already run PII regexes during extraction without surfacing GDPR exposure or OpenText metadata columns in `remediation_manifest.xlsx`.
- **Decision:**
  - Expand [extractor.py](file:///home/reg/Coding/document_classification/document_classification/ingestion/extractor.py) with pure-stdlib `.eml` and read-only streaming `.xlsx` (`openpyxl`) extractors — zero new dependencies / zero CVE impact.
  - Harvest `parent_folder_tokens` (up to 3 meaningful directory levels) and embedded `doc_metadata` into sidecars and classification evidence.
  - Persist zero-raw-PII `detect_pii_summary()` (`has_pii`, `types`, `counts`) in [sidecar.py](file:///home/reg/Coding/document_classification/document_classification/storage/sidecar.py) and export dedicated `has_pii`, `pii_types_detected`, `OT_Document_Type`, `OT_Date`, `OT_Reference_ID`, `OT_Counterparty`, `OT_Amount` columns plus a 5th Excel sheet (`Cost_And_Savings`) in [export.py](file:///home/reg/Coding/document_classification/document_classification/pipeline/stages/export.py).
- **Consequences:** Higher classification accuracy on sparse files, expanded enterprise format coverage, and an immediately actionable OpenText + GDPR audit workbook.

### ADR-015: SimHash Template Clustering, Multi-Doc Micro-Batching & AIMD Rate Limiter
- **Context:** At 80,000 documents in ≤ 10 minutes, individual Bedrock calls can hit regional Requests-Per-Minute (RPM) quotas (~130 req/sec) and redundantly re-classify thousands of near-identical vendor invoices or NDA templates that differ only in numbers/dates (different SHA-256).
- **Decision:**
  - Implement pure-stdlib 64-bit boilerplate SimHash ([simhash.py](file:///home/reg/Coding/document_classification/document_classification/ingestion/simhash.py)) masking numbers/dates/currency before shingling; cluster template siblings (`hamming_distance <= 4`) in [classify.py](file:///home/reg/Coding/document_classification/document_classification/pipeline/stages/classify.py) so only canonical representatives invoke Bedrock while siblings keep their own per-doc extracted entities & entity-weighted confidence.
  - Pack up to `micro_batch_size: 5` short documents into a single Bedrock `Converse` tool-use call (`classify_batch` in [backends.py](file:///home/reg/Coding/document_classification/document_classification/classification/backends.py)) with automatic single-doc fallback for any missing ID — cutting Bedrock RPM pressure by ~5×.
  - Wrap concurrent LLM calls in an async AIMD controller ([microbatch.py](file:///home/reg/Coding/document_classification/document_classification/classification/microbatch.py)) that halves concurrency on `ThrottlingException` / HTTP 429 and recovers additively on clean responses.
- **Consequences:** 3–5× lower Bedrock API call volume and smooth throttling resilience across 200 concurrent Lambdas without compromising classification quality.
