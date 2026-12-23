"""Tier 1: Fast Unit Tests (Locality Guardrails, Sidecars, Entity Weighting, Progress & Cochran Math)."""

from __future__ import annotations

import json
import os
from typing import List

import pandas as pd
import pytest

from document_classification.classification.classifier_chain import (
    AWSBedrockClassifier,
    AWSSageMakerVLLMClassifier,
    load_catalog,
)
from document_classification.core.locality import (
    DataLocalityError,
    enforce_no_external_tracing,
    validate_aws_region,
    validate_bedrock_model_id,
    validate_runtime_region_alignment,
    validate_vpc_endpoint_url,
    verify_bedrock_model_in_region,
)
from document_classification.ingestion.entity_extractor import (
    combine_weighted_confidence,
    compute_entity_match_score,
    extract_deterministic_entities,
    flatten_leaf_taxonomy,
)
from document_classification.ingestion.extractor import compute_sha256
from document_classification.ingestion.ocr_hooks import AWSTextractOCRHook, build_ocr_hook
from document_classification.storage.ledger import compute_overall_progress_snapshot, write_overall_progress_file
from document_classification.storage.sidecar import (
    LocalSidecarStore,
    advance_sidecar_stage,
    can_skip_stage,
    compute_file_id,
    new_sidecar,
    redact_pii_text,
)
from document_classification.validation.validate_pipeline import (
    calculate_sample_size,
    draw_stratified_sample,
    verify_integrity_and_duplicates,
)

CATALOG_PATH = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "routing.catalog.yaml"))


@pytest.mark.parametrize("region", ["eu-west-2", "eu-west-1"])
def test_locality_allows_uk_and_ireland(region):
    assert validate_aws_region(region) == region


@pytest.mark.parametrize("region", ["us-east-1", "eu-central-1", "eu-west-3", "ap-southeast-1", ""])
def test_locality_blocks_non_uk_ireland_regions(region):
    with pytest.raises(DataLocalityError):
        validate_aws_region(region)


@pytest.mark.parametrize(
    "model_id",
    [
        "eu.anthropic.claude-3-5-sonnet-20240620-v1:0",
        "global.anthropic.claude-sonnet-4-5-20250929-v1:0",
        "us.amazon.nova-micro-v1:0",
        "apac.amazon.nova-lite-v1:0",
        "arn:aws:bedrock:eu-west-2:123456789012:inference-profile/eu.anthropic.claude-3-5-sonnet-v1:0",
        "arn:aws:bedrock:eu-west-2:123456789012:application-inference-profile/my-profile",
        "arn:aws:bedrock:eu-west-2:123456789012:default-prompt-router/anthropic.claude:1",
        "arn:aws:bedrock:eu-west-1::foundation-model/mistral.ministral-3-8b-instruct",
    ],
)
def test_locality_blocks_cross_region_bedrock_profiles_and_arns(model_id):
    with pytest.raises(DataLocalityError):
        validate_bedrock_model_id(model_id, region="eu-west-2")


def test_locality_has_no_cross_region_escape_hatch():
    with pytest.raises(TypeError):
        validate_bedrock_model_id("eu.amazon.nova-micro-v1:0", allow_cross_region_inference_profiles=True)  # type: ignore


def test_locality_allows_single_region_bedrock_and_in_vpc_endpoints(monkeypatch):
    monkeypatch.delenv("AWS_REGION", raising=False)
    monkeypatch.delenv("AWS_DEFAULT_REGION", raising=False)

    clf = AWSBedrockClassifier(region="eu-west-2", model_id="mistral.ministral-3-8b-instruct")
    assert clf.region == "eu-west-2"

    vllm = AWSSageMakerVLLMClassifier(
        endpoint_url="http://10.0.12.45:8000",
        model_name="Qwen/Qwen2.5-7B-Instruct",
        region="eu-west-1",
    )
    assert vllm.region == "eu-west-1"

    hook = AWSTextractOCRHook(region="eu-west-2", pinned_region="eu-west-2")
    assert hook.region == "eu-west-2"


@pytest.mark.parametrize(
    "bad_url",
    [
        "https://api.openai.com/v1/chat/completions",
        "https://api.typesafe.ai/v1/classify",
        "https://runtime.sagemaker.us-east-1.amazonaws.com/endpoints/foo",
        "https://runtime.sagemaker.eu-west-1.amazonaws.com/endpoints/foo",
        "https://vpce-12345.bedrock-runtime.eu-west-1.vpce.amazonaws.com",
        "https://ip-10-0-0-1.eu-west-1.compute.internal",
        "https://ip-10-0-0-1.ec2.internal",
        "https://169.254.169.254/latest/meta-data/",
        "https://8.8.8.8/v1/chat/completions",
    ],
)
def test_locality_blocks_external_saas_and_foreign_aws_endpoints(bad_url):
    with pytest.raises(DataLocalityError):
        validate_vpc_endpoint_url(bad_url, region="eu-west-2")


def test_locality_blocks_runtime_env_and_ocr_region_drift(monkeypatch):
    monkeypatch.setenv("AWS_DEFAULT_REGION", "eu-west-1")
    with pytest.raises(DataLocalityError):
        validate_runtime_region_alignment("eu-west-2")

    monkeypatch.delenv("AWS_DEFAULT_REGION", raising=False)
    with pytest.raises(DataLocalityError):
        AWSTextractOCRHook(region="eu-west-1", pinned_region="eu-west-2")

    with pytest.raises(DataLocalityError):
        build_ocr_hook("stub", region="eu-west-1", pinned_region="eu-west-2")


def test_locality_blocks_external_langsmith_tracing(monkeypatch):
    monkeypatch.setenv("LANGSMITH_TRACING", "true")
    monkeypatch.delenv("LANGSMITH_ENDPOINT", raising=False)
    with pytest.raises(DataLocalityError):
        enforce_no_external_tracing(strict=True)


def test_verify_bedrock_model_in_region_on_demand_vs_inference_profile(monkeypatch):
    monkeypatch.delenv("AWS_REGION", raising=False)
    monkeypatch.delenv("AWS_DEFAULT_REGION", raising=False)

    class _Meta:
        def __init__(self, region_name: str):
            self.region_name = region_name

    class FakeBedrockControlClient:
        def __init__(self, region_name: str, inference_types: List[str], status: str = "ACTIVE"):
            self.meta = _Meta(region_name)
            self._types = inference_types
            self._status = status

        def get_foundation_model(self, modelIdentifier: str):
            return {
                "modelDetails": {
                    "modelId": modelIdentifier,
                    "modelArn": f"arn:aws:bedrock:{self.meta.region_name}::foundation-model/{modelIdentifier}",
                    "inferenceTypesSupported": self._types,
                    "modelLifecycle": {"status": self._status},
                }
            }

    ok = verify_bedrock_model_in_region(
        "mistral.ministral-3-8b-instruct",
        "eu-west-2",
        client=FakeBedrockControlClient("eu-west-2", ["ON_DEMAND"]),
    )
    assert ok["verified_on_demand"] is True

    with pytest.raises(DataLocalityError):
        verify_bedrock_model_in_region(
            "amazon.nova-micro-v1:0",
            "eu-west-2",
            client=FakeBedrockControlClient("eu-west-2", ["INFERENCE_PROFILE"]),
        )

    with pytest.raises(DataLocalityError):
        verify_bedrock_model_in_region(
            "anthropic.claude-3-haiku-20240307-v1:0",
            "eu-west-2",
            client=FakeBedrockControlClient("eu-west-2", ["ON_DEMAND"], status="EOL"),
        )

    with pytest.raises(DataLocalityError):
        verify_bedrock_model_in_region(
            "mistral.ministral-3-8b-instruct",
            "eu-west-2",
            client=FakeBedrockControlClient("eu-west-1", ["ON_DEMAND"]),
        )


def test_sidecar_determinism_compression_pii_redaction_and_restart(tmp_path):
    fid1 = compute_file_id("/data/in/inv.pdf", "abc123")
    fid2 = compute_file_id("/data/in/inv.pdf", "abc123")
    fid3 = compute_file_id("/data/in/inv.pdf", "def456")
    assert fid1 == fid2 and len(fid1) == 16
    assert fid1 != fid3

    redacted = redact_pii_text("Contact jane@corp.co.uk NINO AB123456C SSN 123-45-6789")
    assert "jane@corp.co.uk" not in redacted
    assert "AB123456C" not in redacted
    assert "123-45-6789" not in redacted

    store = LocalSidecarStore(str(tmp_path), compressed=True)
    sc = new_sidecar(
        file_id=fid1,
        run_id="r1",
        source_path="/data/in/inv.pdf",
        file_name="inv.pdf",
        content_sha256="abc123",
        file_size=500,
        format_ext=".pdf",
        catalog_version="2.1",
    )
    advance_sidecar_stage(sc, "TRIAGED", note="ok")
    path = store.put(sc)
    assert path.endswith(".json.gz")

    loaded = store.get(fid1)
    assert loaded is not None
    assert can_skip_stage(loaded, target_stage="TRIAGED", content_sha256="abc123") is True
    assert can_skip_stage(loaded, target_stage="TRIAGED", content_sha256="DIFFERENT") is False
    assert can_skip_stage(loaded, target_stage="CLASSIFIED", content_sha256="abc123") is False

    advance_sidecar_stage(loaded, "CLASSIFIED", note="AUTO_APPLY")
    store.put(loaded)
    reloaded = store.get(fid1)
    assert can_skip_stage(reloaded, target_stage="CLASSIFIED", content_sha256="abc123", catalog_version="2.1") is True
    assert can_skip_stage(reloaded, target_stage="CLASSIFIED", content_sha256="abc123", catalog_version="2.2") is False


def test_structured_entity_extraction_and_weighted_confidence():
    text = (
        "Accounts Payable Invoice #INV-2026-991\nPurchase Order: PO-4412\n"
        "VAT Number: GB123456789\nTotal Amount Due: GBP 2,450.00\nDue Date: Net 30"
    )
    entities = extract_deterministic_entities(text)
    assert "invoice_number" in entities and "po_number" in entities and "total_amount" in entities

    catalog = load_catalog(CATALOG_PATH)
    leaves = flatten_leaf_taxonomy(catalog["taxonomy"])
    inv_score, matched = compute_entity_match_score(
        entities, leaves["Finance/Accounts_Payable/Vendor_Invoices"]["expected_entities"]
    )
    nda_score, _ = compute_entity_match_score(
        entities, leaves["Legal/Contracts/NDAs"]["expected_entities"]
    )
    assert inv_score >= 0.85 and "invoice_number" in matched
    assert nda_score == 0.0

    assert combine_weighted_confidence(0.84, inv_score, entity_weight=0.20) > 0.85
    assert combine_weighted_confidence(0.84, nda_score, entity_weight=0.20) < 0.70


def test_overall_progress_file_snapshot_and_cochran_sampling(tmp_path):
    snap = compute_overall_progress_snapshot(
        {
            "run_id": "r-100",
            "total_discovered": 100,
            "triaged_count": 100,
            "ocr_queued_count": 10,
            "ocr_done_count": 10,
            "classified_count": 80,
            "dedup_saved_count": 15,
            "unreadable_count": 5,
            "review_ambiguous_count": 8,
            "new_category_count": 2,
            "hitl_reviewed_count": 4,
            "exported_count": 0,
        }
    )
    assert snap["overall_pct"] == 100.0
    assert snap["status"] == "AWAITING_HITL"
    assert snap["hitl_pending_count"] == 6
    assert snap["stage_pct"]["ocr"] == 100.0
    assert snap["stage_pct"]["hitl_review"] == 40.0

    pfile = str(tmp_path / "overall_progress.json")
    write_overall_progress_file(snap, pfile)
    loaded = json.loads(open(pfile, encoding="utf-8").read())
    assert loaded["overall_pct"] == 100.0

    doc = tmp_path / "clean.txt"
    doc.write_text("Clean financial statement document content exceeding minimum length.")
    h = compute_sha256(str(doc))
    audit_df, _ = verify_integrity_and_duplicates(
        pd.DataFrame([{"file_name": doc.name, "source_path": str(doc), "sha256": h}])
    )
    assert audit_df.empty
    assert calculate_sample_size(0) == 0
    assert 381 <= calculate_sample_size(70000) <= 385

    rows = (
        [{"id": i, "stratum": "Finance:AUTO_APPLY"} for i in range(100)]
        + [{"id": 100 + i, "stratum": "HR:AUTO_APPLY"} for i in range(20)]
        + [{"id": 200 + i, "stratum": "Legal:REVIEW_AMBIGUOUS"} for i in range(2)]
    )
    sampled = draw_stratified_sample(pd.DataFrame(rows), target_n=10, strata_col="stratum", seed=42)
    assert len(sampled) == 10 and "Legal:REVIEW_AMBIGUOUS" in sampled["stratum"].values


def test_individual_progress_event_files_speed_first_and_restart_cap(tmp_path):
    from document_classification.storage.progress import LocalProgressEventStore

    store = LocalProgressEventStore(str(tmp_path))
    store.init_run("run-speed-01", total_discovered=100)

    ev1 = store.emit_event("run-speed-01", "triage_extract", {"triaged_count": 50}, batch_id="b1")
    ev2 = store.emit_event("run-speed-01", "triage_extract", {"triaged_count": 50}, batch_id="b2")
    ev3 = store.emit_event("run-speed-01", "classify", {"classified_count": 100, "auto_apply_count": 90}, batch_id="b3")
    # Simulate a restarted batch appending extra deltas (ADR-006 accepts drift; percentages stay <= 100%)
    ev4 = store.emit_event("run-speed-01", "classify", {"classified_count": 20}, batch_id="b4_restart")

    assert all(p and os.path.exists(p) for p in (ev1, ev2, ev3, ev4))
    assert len(store.list_events("run-speed-01")) == 4

    snap = store.aggregate_progress("run-speed-01")
    assert snap["event_files_count"] == 4
    assert snap["triaged_count"] == 100
    assert snap["overall_pct"] == 100.0
    assert snap["stage_pct"]["classify"] == 100.0
    assert snap["automated_completed_total"] == 100


def test_simhash_boilerplate_clustering_and_pii_summary():
    from document_classification.ingestion.extractor import extract_parent_folder_tokens
    from document_classification.ingestion.simhash import (
        cluster_near_duplicates,
        compute_simhash64,
        hamming_distance,
    )
    from document_classification.storage.sidecar import detect_pii_summary

    inv_a = (
        "ACME SUPPLIES LTD VENDOR TAX INVOICE Invoice Number INV-1001 Date 2025-01-14 "
        "Bill To Client Operations Ltd Payment Terms Net 30 Days Subtotal £1,250.00 VAT £250.00 Total Due £1,500.00 "
        "Please remit payment via BACS quoting the invoice reference number on all remittance advice."
    )
    inv_b = (
        "ACME SUPPLIES LTD VENDOR TAX INVOICE Invoice Number INV-9842 Date 2025-11-29 "
        "Bill To Client Operations Ltd Payment Terms Net 30 Days Subtotal £4,800.00 VAT £960.00 Total Due £5,760.00 "
        "Please remit payment via BACS quoting the invoice reference number on all remittance advice."
    )
    nda = (
        "MUTUAL NON-DISCLOSURE AGREEMENT CONFIDENTIALITY OBLIGATIONS Governing Law England and Wales "
        "The Receiving Party shall hold all Confidential Information in strict confidence for five years."
    )

    fp_a = compute_simhash64(inv_a)
    fp_b = compute_simhash64(inv_b)
    fp_nda = compute_simhash64(nda)
    assert fp_a and fp_b and fp_nda
    assert hamming_distance(fp_a, fp_b) <= 4
    assert hamming_distance(fp_a, fp_nda) > 8

    clusters = cluster_near_duplicates([("d1", fp_a), ("d2", fp_b), ("d3", fp_nda)], max_hamming=4)
    assert clusters["d1"] == "d1" and clusters["d2"] == "d1" and clusters["d3"] == "d3"

    pii = detect_pii_summary("Contact jane.doe@example.co.uk with NINO AB 12 34 56 C and sort code 20-40-60.")
    assert pii["has_pii"] is True
    assert set(pii["types"]) >= {"EMAIL", "UK_NINO", "SORT_ACCT"}

    tokens = extract_parent_folder_tokens("/data/input/Finance/Accounts_Payable/2025/inv_1001.pdf")
    assert tokens == ["Finance", "Accounts_Payable", "2025"]


@pytest.mark.asyncio
async def test_bedrock_microbatch_packs_multiple_docs_and_amortizes_tokens():
    from document_classification.classification.backends import AWSBedrockClassifier

    class FakeBedrockRuntime:
        def __init__(self) -> None:
            self.calls = 0

        def converse(self, **kwargs):
            self.calls += 1
            return {
                "usage": {"inputTokens": 400, "outputTokens": 120, "cacheReadInputTokens": 300},
                "output": {
                    "message": {
                        "content": [
                            {
                                "toolUse": {
                                    "name": "classify_document_batch",
                                    "input": {
                                        "results": [
                                            {
                                                "doc_id": "d1",
                                                "selected_choice": "Finance/Accounts_Payable/Vendor_Invoices",
                                                "confidence": 0.94,
                                                "probabilities": {
                                                    "Finance/Accounts_Payable/Vendor_Invoices": 0.94,
                                                    "Legal/Contracts/NDAs": 0.06,
                                                },
                                                "is_readable": 0.99,
                                                "in_scope": 0.98,
                                                "reasoning": "Invoice match",
                                                "extracted_entities": {"invoice_number": "INV-101"},
                                            },
                                            {
                                                "doc_id": "d2",
                                                "selected_choice": "Legal/Contracts/NDAs",
                                                "confidence": 0.91,
                                                "probabilities": {
                                                    "Legal/Contracts/NDAs": 0.91,
                                                    "Finance/Accounts_Payable/Vendor_Invoices": 0.09,
                                                },
                                                "is_readable": 0.98,
                                                "in_scope": 0.97,
                                                "reasoning": "NDA match",
                                                "extracted_entities": {},
                                            },
                                        ]
                                    },
                                }
                            }
                        ]
                    }
                },
            }

    fake = FakeBedrockRuntime()
    clf = AWSBedrockClassifier(
        model_id="mistral.ministral-3-8b-instruct",
        region="eu-west-2",
        client=fake,
        enable_prompt_caching=True,
    )
    out = await clf.classify_batch(
        documents=[("d1", "Vendor Invoice INV-101"), ("d2", "Mutual NDA Confidentiality")],
        instructions="Classify documents",
        criteria={
            "Finance/Accounts_Payable/Vendor_Invoices": "Vendor invoices",
            "Legal/Contracts/NDAs": "Non-disclosure agreements",
        },
        evaluate_readability=True,
        evaluate_in_scope=True,
    )
    assert fake.calls == 1
    assert set(out.keys()) == {"d1", "d2"}
    assert out["d1"].selected_choice == "Finance/Accounts_Payable/Vendor_Invoices"
    assert out["d1"].input_tokens == 200 and out["d1"].cache_read_tokens == 150
    assert out["d2"].selected_choice == "Legal/Contracts/NDAs"


@pytest.mark.asyncio
async def test_aimd_adaptive_rate_limiter_halves_on_throttle_and_recovers():
    from document_classification.classification.microbatch import AdaptiveRateLimiter, limiter_slot

    limiter = AdaptiveRateLimiter(initial_limit=8, min_limit=2, max_limit=12, increase_every=2)
    with pytest.raises(RuntimeError):
        async with limiter_slot(limiter):
            raise RuntimeError("ThrottlingException: Rate exceeded")
    assert limiter.current_limit == 4
    assert limiter.throttle_events == 1

    for _ in range(2):
        async with limiter_slot(limiter):
            pass
    assert limiter.current_limit == 5


