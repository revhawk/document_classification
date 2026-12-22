"""Comprehensive verification suite for the UK/Ireland AWS-locked document pipeline."""

from __future__ import annotations

import io
import os
import sqlite3
import zipfile
from typing import Dict, List, Optional

import fitz  # PyMuPDF
import pandas as pd
import pytest

from classifier_chain import (
    AWSBedrockClassifier,
    AWSSageMakerRuntimeClassifier,
    AWSSageMakerVLLMClassifier,
    ClassificationDecision,
    StateStore,
    build_classification_graph,
    build_classifier_backend,
    load_catalog,
)
from extractor import compute_sha256, extract_document_signature
from locality import (
    DataLocalityError,
    enforce_no_external_tracing,
    validate_aws_region,
    validate_bedrock_model_id,
    validate_runtime_region_alignment,
    validate_vpc_endpoint_url,
    verify_bedrock_model_in_region,
)
from ocr_hooks import AWSTextractOCRHook, OCRResult, StubOCRHook, build_ocr_hook
from run_remediation_batch import discover_files, execute_batch_remediation, run_preflight_scan
from validate_pipeline import (
    calculate_sample_size,
    draw_stratified_sample,
    run_validation,
    verify_integrity_and_duplicates,
)

CATALOG_PATH = os.path.join(os.path.dirname(__file__), "..", "routing.catalog.yaml")


# ==============================================================================
# Test Helpers
# ==============================================================================
def make_text_pdf(path: str, text: str, title: str = "") -> None:
    doc = fitz.open()
    page = doc.new_page()
    page.insert_text((50, 72), text, fontsize=12)
    if title:
        doc.set_metadata({"title": title})
    doc.save(path)
    doc.close()


def make_scanned_image_pdf(path: str) -> None:
    """Create a valid PDF with an embedded PNG image and zero text layer."""
    # Render a small pixmap to PNG bytes
    pix = fitz.Pixmap(fitz.csRGB, fitz.IRect(0, 0, 200, 100), 0)
    pix.clear_with(240)
    img_bytes = pix.tobytes("png")

    doc = fitz.open()
    page = doc.new_page()
    page.insert_image(fitz.Rect(20, 20, 220, 120), stream=img_bytes)
    doc.save(path)
    doc.close()


def make_encrypted_pdf(path: str) -> None:
    doc = fitz.open()
    page = doc.new_page()
    page.insert_text((50, 72), "Confidential financial audit report content for encryption test.")
    doc.save(path, encryption=fitz.PDF_ENCRYPT_AES_256, owner_pw="owner123", user_pw="user123")
    doc.close()


def make_table_only_docx(path: str, table_text: str) -> None:
    """Build a minimal valid .docx archive whose content lives strictly inside a table."""
    document_xml = f"""<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
    <w:document xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main">
      <w:body>
        <w:tbl>
          <w:tr>
            <w:tc><w:p><w:r><w:t>{table_text}</w:t></w:r></w:p></w:tc>
          </w:tr>
        </w:tbl>
      </w:body>
    </w:document>"""
    content_types = """<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
    <Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">
      <Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>
      <Default Extension="xml" ContentType="application/xml"/>
      <Override PartName="/word/document.xml" ContentType="application/vnd.openxmlformats-officedocument.wordprocessingml.document.main+xml"/>
    </Types>"""
    rels = """<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
    <Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
      <Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="word/document.xml"/>
    </Relationships>"""

    with zipfile.ZipFile(path, "w") as zf:
        zf.writestr("[Content_Types].xml", content_types)
        zf.writestr("_rels/.rels", rels)
        zf.writestr("word/document.xml", document_xml)


class ScriptedClassifier:
    """Deterministic async mock implementing ClassifierBackend."""

    def __init__(self, responses: List[ClassificationDecision], fail_with: Optional[Exception] = None):
        self.responses = list(responses)
        self.fail_with = fail_with
        self.call_count = 0

    async def classify(
        self,
        *,
        document_state: str,
        instructions: str,
        criteria: Dict[str, str],
        evaluate_readability: bool = False,
        evaluate_in_scope: bool = False,
    ) -> ClassificationDecision:
        self.call_count += 1
        if self.fail_with is not None:
            raise self.fail_with
        if not self.responses:
            raise AssertionError("ScriptedClassifier received more calls than expected.")
        return self.responses.pop(0)


class FakeOCRHook:
    name = "fake_uk_textract"

    def __init__(self, text: str):
        self.text = text
        self.calls = 0

    def extract_text(self, file_path: str, max_pages: int = 5) -> OCRResult:
        self.calls += 1
        return OCRResult(
            text=self.text,
            engine=self.name,
            performed=True,
            confidence=0.97,
            pages_processed=1,
        )


# ==============================================================================
# 1. AWS UK / Ireland Data Locality Tests
# ==============================================================================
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

    clf = AWSBedrockClassifier(
        region="eu-west-2",
        model_id="mistral.ministral-3-8b-instruct",
    )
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

    # Native ON_DEMAND active model passes
    ok = verify_bedrock_model_in_region(
        "mistral.ministral-3-8b-instruct",
        "eu-west-2",
        client=FakeBedrockControlClient("eu-west-2", ["ON_DEMAND"]),
    )
    assert ok["verified_on_demand"] is True
    assert ok["region"] == "eu-west-2"

    # INFERENCE_PROFILE-only model fails
    with pytest.raises(DataLocalityError):
        verify_bedrock_model_in_region(
            "amazon.nova-micro-v1:0",
            "eu-west-2",
            client=FakeBedrockControlClient("eu-west-2", ["INFERENCE_PROFILE"]),
        )

    # EOL model fails
    with pytest.raises(DataLocalityError):
        verify_bedrock_model_in_region(
            "anthropic.claude-3-haiku-20240307-v1:0",
            "eu-west-2",
            client=FakeBedrockControlClient("eu-west-2", ["ON_DEMAND"], status="EOL"),
        )

    # Wrong-region client fails
    with pytest.raises(DataLocalityError):
        verify_bedrock_model_in_region(
            "mistral.ministral-3-8b-instruct",
            "eu-west-2",
            client=FakeBedrockControlClient("eu-west-1", ["ON_DEMAND"]),
        )


@pytest.mark.asyncio
async def test_sagemaker_runtime_classifier_single_region(monkeypatch):
    monkeypatch.delenv("AWS_REGION", raising=False)
    monkeypatch.delenv("AWS_DEFAULT_REGION", raising=False)

    class _Meta:
        def __init__(self, region_name: str):
            self.region_name = region_name

    class FakeSageMakerRuntimeClient:
        def __init__(self, region_name: str):
            self.meta = _Meta(region_name)
            self.calls = 0

        def invoke_endpoint(self, **kwargs):
            self.calls += 1
            payload = (
                '{"choices":[{"message":{"content":"{\\"selected_choice\\":\\"Finance\\",'
                '\\"confidence\\":0.95,\\"probabilities\\":{\\"Finance\\":0.95,\\"HR\\":0.05},'
                '\\"is_readable\\":0.99,\\"in_scope\\":0.98,\\"reasoning\\":\\"Invoice matched\\"}"}}]}'
            )
            return {"Body": io.BytesIO(payload.encode("utf-8"))}

    # Rejects client from another region
    with pytest.raises(DataLocalityError):
        AWSSageMakerRuntimeClassifier(
            endpoint_name="uk-doc-clf-ep",
            region="eu-west-2",
            client=FakeSageMakerRuntimeClient("eu-west-1"),
        )

    fake_client = FakeSageMakerRuntimeClient("eu-west-2")
    sm_clf = AWSSageMakerRuntimeClassifier(
        endpoint_name="uk-doc-clf-ep",
        region="eu-west-2",
        client=fake_client,
    )
    dec = await sm_clf.classify(
        document_state="Vendor Invoice GBP 1200",
        instructions="Classify document",
        criteria={"Finance": "Financial docs", "HR": "HR docs"},
        evaluate_readability=True,
        evaluate_in_scope=True,
    )
    assert fake_client.calls == 1
    assert dec.selected_choice == "Finance"
    assert dec.confidence == 0.95
    assert dec.model_used == "sagemaker_runtime:eu-west-2:uk-doc-clf-ep"

    # Verify catalog factory supports sagemaker_runtime
    catalog = load_catalog(CATALOG_PATH)
    monkeypatch.setenv("SAGEMAKER_RUNTIME_ENDPOINT", "uk-doc-clf-ep")
    built = build_classifier_backend(catalog, region_override="eu-west-2", backend_override="sagemaker_runtime")
    assert isinstance(built, AWSSageMakerRuntimeClassifier)
    assert built.region == "eu-west-2"


def test_locality_blocks_external_langsmith_tracing(monkeypatch):
    monkeypatch.setenv("LANGSMITH_TRACING", "true")
    monkeypatch.delenv("LANGSMITH_ENDPOINT", raising=False)
    with pytest.raises(DataLocalityError):
        enforce_no_external_tracing(strict=True)


# ==============================================================================
# 2. Multi-Format Extraction, Triage & OCR Hook Tests
# ==============================================================================
def test_extract_multiformat_and_guardrails(tmp_path):
    # 1. HTML strips <script> and <style>
    html_file = tmp_path / "memo.html"
    html_file.write_text(
        "<html><head><title>Q4 Finance</title><style>.x{color:red;}</style>"
        "<script>const secret='junk'; alert(1);</script></head>"
        "<body><h1>Quarterly Financial Statement</h1>"
        "<p>Total revenue increased 18 percent year over year across UK operations.</p></body></html>",
        encoding="utf-8",
    )
    sig_html = extract_document_signature(str(html_file))
    assert sig_html["triage_status"] == "ok"
    assert "alert(1)" not in sig_html["text_snippet"]
    assert "Quarterly Financial Statement" in sig_html["text_snippet"]
    assert sig_html["title"] == "Q4 Finance"

    # 2. DOCX with table-only invoice content is extracted (not falsely empty)
    docx_file = tmp_path / "table_invoice.docx"
    make_table_only_docx(str(docx_file), "Accounts Payable Vendor Invoice #INV-2026-445 Amount Due GBP 4,200.00")
    sig_docx = extract_document_signature(str(docx_file))
    assert sig_docx["triage_status"] == "ok"
    assert "INV-2026-445" in sig_docx["text_snippet"]

    # 3. Undersized file (<128B)
    tiny_file = tmp_path / "tiny.txt"
    tiny_file.write_bytes(b"short")
    sig_tiny = extract_document_signature(str(tiny_file), min_file_bytes=128)
    assert sig_tiny["triage_status"] == "under_min_bytes"
    assert sig_tiny["is_corrupt_or_empty"] is True

    # 4. Oversized cap enforced
    big_file = tmp_path / "big.txt"
    big_file.write_bytes(b"A" * 2048)
    sig_big = extract_document_signature(str(big_file), max_bytes=1024)
    assert sig_big["triage_status"] == "oversized"
    assert sig_big["is_corrupt_or_empty"] is True

    # 5. Encrypted PDF detected
    enc_pdf = tmp_path / "locked.pdf"
    make_encrypted_pdf(str(enc_pdf))
    sig_enc = extract_document_signature(str(enc_pdf))
    assert sig_enc["triage_status"] == "encrypted"
    assert sig_enc["is_corrupt_or_empty"] is True

    # 6. Disguised HTML saved as .pdf caught via magic bytes
    fake_pdf = tmp_path / "disguised.pdf"
    fake_pdf.write_text("<html><body><h1>404 Not Found Error Page</h1>" + "x" * 200 + "</body></html>")
    sig_fake = extract_document_signature(str(fake_pdf))
    assert sig_fake["triage_status"] == "corrupt"
    assert sig_fake["is_corrupt_or_empty"] is True


def test_scanned_pdf_triggers_ocr_stub_and_custom_hook(tmp_path):
    scanned_pdf = tmp_path / "scan.pdf"
    make_scanned_image_pdf(str(scanned_pdf))

    # Default StubOCRHook cleanly flags scanned_needs_ocr
    sig_stub = extract_document_signature(str(scanned_pdf), ocr_hook=StubOCRHook())
    assert sig_stub["triage_status"] == "scanned_needs_ocr"
    assert sig_stub["is_corrupt_or_empty"] is True
    assert sig_stub["ocr_engine"] == "stub"

    # Active OCR hook supplies text and unlocks classification
    ocr = FakeOCRHook("Vendor Invoice #8821 Payable to Acme UK Ltd Total GBP 1,950.00")
    sig_ocr = extract_document_signature(str(scanned_pdf), ocr_hook=ocr)
    assert ocr.calls == 1
    assert sig_ocr["triage_status"] == "ocr_extracted"
    assert sig_ocr["is_corrupt_or_empty"] is False
    assert "Acme UK Ltd" in sig_ocr["text_snippet"]


# ==============================================================================
# 3. LangGraph 3-Stage Classification & Guardrail Tests
# ==============================================================================
@pytest.mark.asyncio
async def test_zero_cost_guardrails_never_call_model(tmp_path):
    catalog = load_catalog(CATALOG_PATH)
    store = StateStore(str(tmp_path / "state.db"))
    clf = ScriptedClassifier([])  # Any model call would fail!
    graph = build_classification_graph(catalog, classifier=clf, state_store=store, ocr_hook=StubOCRHook())

    # Tiny file, scanned PDF (stub OCR), and Stage-0 deterministic W-2 rule
    tiny = tmp_path / "tiny.txt"
    tiny.write_bytes(b"too small")

    scan = tmp_path / "scan.pdf"
    make_scanned_image_pdf(str(scan))

    w2 = tmp_path / "w2_2025.txt"
    w2.write_text("Form W-2 Wage and Tax Statement 2025 Employer Payroll Summary " + "details " * 20)

    r_tiny = await graph.ainvoke({"file_path": str(tiny), "file_name": tiny.name, "route_path": []})
    r_scan = await graph.ainvoke({"file_path": str(scan), "file_name": scan.name, "route_path": []})
    r_w2 = await graph.ainvoke({"file_path": str(w2), "file_name": w2.name, "route_path": []})

    assert clf.call_count == 0
    assert r_tiny["action_code"] == "UNREADABLE_SOURCE"
    assert r_tiny["confidence_score"] == 0.0
    assert r_scan["triage_status"] == "scanned_needs_ocr"
    assert r_scan["action_code"] == "UNREADABLE_SOURCE"
    assert r_w2["action_code"] == "AUTO_APPLY"
    assert "/".join(r_w2["route_path"]) == "Finance/Taxation/Payroll_Tax"


@pytest.mark.asyncio
async def test_three_stage_auto_apply_and_partial_halts_and_gates(tmp_path):
    catalog = load_catalog(CATALOG_PATH)
    store = StateStore(str(tmp_path / "state.db"))

    # Case A: Full 3-stage AUTO_APPLY
    pdf_a = tmp_path / "vendor_inv.pdf"
    make_text_pdf(str(pdf_a), "Accounts Payable Vendor Invoice #99102 Total GBP 1,200 Due in 30 Days")
    clf_a = ScriptedClassifier(
        [
            ClassificationDecision("Finance", 0.96, {"Finance": 0.96, "Legal": 0.04}, "Legal", 0.92, 0.99, 0.98),
            ClassificationDecision("Accounts_Payable", 0.94, {"Accounts_Payable": 0.94, "Taxation": 0.06}, "Taxation", 0.88),
            ClassificationDecision("Vendor_Invoices", 0.91, {"Vendor_Invoices": 0.91, "Utility_Bills": 0.09}, "Utility_Bills", 0.82),
        ]
    )
    graph_a = build_classification_graph(catalog, classifier=clf_a, state_store=store)
    res_a = await graph_a.ainvoke({"file_path": str(pdf_a), "file_name": pdf_a.name, "route_path": []})
    assert res_a["action_code"] == "AUTO_APPLY"
    assert "/".join(res_a["route_path"]) == "Finance/Accounts_Payable/Vendor_Invoices"
    assert res_a["confidence_score"] == 0.91
    assert clf_a.call_count == 3

    # Case B: Halt at L2 (should produce HR/_manual_review and NEVER invoke L3!)
    pdf_b = tmp_path / "hr_unclear.pdf"
    make_text_pdf(str(pdf_b), "Human resources internal note regarding candidate and annual review process")
    clf_b = ScriptedClassifier(
        [
            ClassificationDecision("HR", 0.93, {"HR": 0.93, "Legal": 0.07}, "Legal", 0.86, 0.98, 0.95),
            ClassificationDecision("Recruitment", 0.68, {"Recruitment": 0.68, "Personnel": 0.32}, "Personnel", 0.36),
        ]
    )
    graph_b = build_classification_graph(catalog, classifier=clf_b, state_store=store)
    res_b = await graph_b.ainvoke({"file_path": str(pdf_b), "file_name": pdf_b.name, "route_path": []})
    assert clf_b.call_count == 2
    assert res_b["action_code"] == "REVIEW_AMBIGUOUS"
    assert "/".join(res_b["route_path"]) == "HR/_manual_review"

    # Case C: Low readability -> UNREADABLE_SOURCE with exact score = 0.00
    pdf_c = tmp_path / "garbled.pdf"
    make_text_pdf(str(pdf_c), "xk39!! @@## %%^^ &&** garbled mojibake ocr artifact stream 001122")
    clf_c = ScriptedClassifier(
        [ClassificationDecision("Finance", 0.80, {"Finance": 0.80, "HR": 0.20}, "HR", 0.60, is_readable=0.18, in_scope=0.50)]
    )
    graph_c = build_classification_graph(catalog, classifier=clf_c, state_store=store)
    res_c = await graph_c.ainvoke({"file_path": str(pdf_c), "file_name": pdf_c.name, "route_path": []})
    assert res_c["action_code"] == "UNREADABLE_SOURCE"
    assert res_c["assigned_category"] == "UNREADABLE"
    assert res_c["confidence_score"] == 0.0

    # Case D: Out-of-scope document -> NEW_CATEGORY_CANDIDATE
    pdf_d = tmp_path / "marketing.pdf"
    make_text_pdf(str(pdf_d), "Spring 2026 Brand Launch Campaign Social Media Influencer Lookbook")
    clf_d = ScriptedClassifier(
        [ClassificationDecision("Engineering", 0.72, {"Engineering": 0.72, "HR": 0.28}, "HR", 0.44, is_readable=0.98, in_scope=0.20)]
    )
    graph_d = build_classification_graph(catalog, classifier=clf_d, state_store=store)
    res_d = await graph_d.ainvoke({"file_path": str(pdf_d), "file_name": pdf_d.name, "route_path": []})
    assert res_d["action_code"] == "NEW_CATEGORY_CANDIDATE"
    assert res_d["target_path"] == "/archive/unclassified_review/"


# ==============================================================================
# 4. End-to-End Batch, Deduplication, Collisions, Empty Batch & Validation Tests
# ==============================================================================
@pytest.mark.asyncio
async def test_batch_dedup_collision_case_insensitive_and_validation(tmp_path):
    in_dir = tmp_path / "corpus"
    (in_dir / "dept_a").mkdir(parents=True)
    (in_dir / "dept_b").mkdir(parents=True)

    # Identical invoice in two different folders with SAME basename (tests dedup + collision!)
    content_inv = "Accounts Payable Vendor Invoice #5501 Total GBP 990.00 Net 30 Days"
    f1 = in_dir / "dept_a" / "INVOICE.PDF"  # Uppercase extension!
    f2 = in_dir / "dept_b" / "INVOICE.PDF"
    make_text_pdf(str(f1), content_inv)
    f2.write_bytes(f1.read_bytes())  # Byte-exact duplicate

    # Unsupported file should be tallied, not crash
    (in_dir / "dept_a" / "budget.xlsx").write_bytes(b"fake spreadsheet" * 20)

    files, unsupported = discover_files(str(in_dir))
    assert len(files) == 2
    assert unsupported == {".xlsx": 1}

    # Pre-flight scan
    pf_df = run_preflight_scan(str(in_dir), catalog_path=CATALOG_PATH, output_csv=str(tmp_path / "pf.csv"))
    assert len(pf_df) == 2
    assert int(pf_df["is_duplicate"].sum()) == 1

    # Full batch run with max_workers=1 so second identical file reliably hits SHA-256 cache
    clf = ScriptedClassifier(
        [
            ClassificationDecision("Finance", 0.97, {"Finance": 0.97, "Legal": 0.03}, "Legal", 0.94, 0.99, 0.99),
            ClassificationDecision("Accounts_Payable", 0.95, {"Accounts_Payable": 0.95, "Taxation": 0.05}, "Taxation", 0.90),
            ClassificationDecision("Vendor_Invoices", 0.93, {"Vendor_Invoices": 0.93, "Utility_Bills": 0.07}, "Utility_Bills", 0.86),
        ]
    )
    db_file = str(tmp_path / "dry_run.db")
    df_out = await execute_batch_remediation(
        str(in_dir),
        catalog_path=CATALOG_PATH,
        output_excel=str(tmp_path / "manifest.xlsx"),
        output_csv=str(tmp_path / "manifest.csv"),
        db_path=db_file,
        dry_run=True,
        dry_run_manifest_path=str(tmp_path / "dry_run.jsonl"),
        max_workers=1,
        classifier_override=clf,
    )
    assert clf.call_count == 3  # Only classified ONCE; duplicate reused cache!
    assert len(df_out) == 2
    assert int(df_out["is_duplicate"].sum()) == 1
    assert df_out["collision_warning"].all()  # Both INVOICE.PDF route to same target folder!

    # Run two-tier validation & offline HTML dashboard
    audit_df, sample_df = run_validation(
        db_path=db_file,
        integrity_report_csv=str(tmp_path / "integrity.csv"),
        sample_output_csv=str(tmp_path / "sample.csv"),
        html_output=str(tmp_path / "dashboard.html"),
    )
    assert int((audit_df["issue_type"] == "duplicate_content").sum()) == 2
    assert len(sample_df) == 2
    assert os.path.exists(tmp_path / "dashboard.html")


@pytest.mark.asyncio
async def test_empty_directory_and_processing_error_isolation(tmp_path):
    empty_dir = tmp_path / "empty"
    empty_dir.mkdir()
    df_empty = await execute_batch_remediation(
        str(empty_dir),
        catalog_path=CATALOG_PATH,
        output_excel=str(tmp_path / "empty.xlsx"),
        output_csv=str(tmp_path / "empty.csv"),
        db_path=str(tmp_path / "empty.db"),
        classifier_override=ScriptedClassifier([]),
    )
    assert df_empty.empty

    # Transient API error -> recorded as PROCESSING_ERROR, never UNREADABLE_SOURCE
    err_dir = tmp_path / "err_docs"
    err_dir.mkdir()
    make_text_pdf(str(err_dir / "doc.pdf"), "Standard legal agreement text for error isolation verification.")
    df_err = await execute_batch_remediation(
        str(err_dir),
        catalog_path=CATALOG_PATH,
        output_excel=str(tmp_path / "err.xlsx"),
        output_csv=str(tmp_path / "err.csv"),
        db_path=str(tmp_path / "err.db"),
        classifier_override=ScriptedClassifier([], fail_with=RuntimeError("Bedrock ThrottlingException")),
    )
    assert len(df_err) == 1
    assert df_err.iloc[0]["action_code"] == "PROCESSING_ERROR"


def test_validation_clean_run_and_stratified_small_strata_guarantee(tmp_path):
    # Clean single file -> 0 audit rows -> must not raise KeyError or EmptyDataError
    doc = tmp_path / "clean.txt"
    doc.write_text("Clean financial statement document content exceeding minimum length.")
    h = compute_sha256(str(doc))
    df_clean = pd.DataFrame([{"file_name": doc.name, "source_path": str(doc), "sha256": h}])
    audit_df, _ = verify_integrity_and_duplicates(df_clean)
    assert audit_df.empty
    assert list(audit_df.columns) == ["file_name", "source_path", "issue_type", "details"]

    # Cochran bounds
    assert calculate_sample_size(0) == 0
    assert 381 <= calculate_sample_size(70000) <= 385

    # Stratified sample preserves small stratum even when trimming to target_n
    rows = (
        [{"id": i, "stratum": "Finance:AUTO_APPLY"} for i in range(100)]
        + [{"id": 100 + i, "stratum": "HR:AUTO_APPLY"} for i in range(20)]
        + [{"id": 200 + i, "stratum": "Legal:REVIEW_AMBIGUOUS"} for i in range(2)]
    )
    sampled = draw_stratified_sample(pd.DataFrame(rows), target_n=10, strata_col="stratum", seed=42)
    assert len(sampled) == 10
    assert "Legal:REVIEW_AMBIGUOUS" in sampled["stratum"].values
