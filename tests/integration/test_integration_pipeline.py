"""Tier 3: Integration Tests (Multi-Format Extractor, OCR Hooks, 3-Stage LangGraph,
SageMaker Runtime, DynamoDB Atomic Counters, Dedup, Collisions & Validation Dashboard).
"""

from __future__ import annotations

import io
import os
import zipfile
from decimal import Decimal
from typing import List, Optional

import pymupdf
import pytest

from document_classification.classification.classifier_chain import (
    AWSSageMakerRuntimeClassifier,
    ClassificationDecision,
    StateStore,
    build_classification_graph,
    build_classifier_backend,
    load_catalog,
)
from document_classification.core.locality import DataLocalityError
from document_classification.ingestion.extractor import extract_document_signature
from document_classification.ingestion.ocr_hooks import OCRResult, StubOCRHook
from document_classification.pipeline.batch_runner import discover_files, execute_batch_remediation, run_preflight_scan
from document_classification.storage.ledger import DynamoDBLedgerStore
from document_classification.validation.validate_pipeline import run_validation

CATALOG_PATH = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "routing.catalog.yaml"))


def make_text_pdf(path: str, text: str, title: str = "") -> None:
    doc = pymupdf.open()
    page = doc.new_page()
    page.insert_text((50, 72), text, fontsize=12)
    if title:
        doc.set_metadata({"title": title})
    doc.save(path)
    doc.close()


def make_scanned_image_pdf(path: str) -> None:
    pix = pymupdf.Pixmap(pymupdf.csRGB, pymupdf.IRect(0, 0, 200, 100), 0)
    pix.clear_with(240)
    doc = pymupdf.open()
    page = doc.new_page()
    page.insert_image(pymupdf.Rect(20, 20, 220, 120), stream=pix.tobytes("png"))
    doc.save(path)
    doc.close()


def make_encrypted_pdf(path: str) -> None:
    doc = pymupdf.open()
    page = doc.new_page()
    page.insert_text((50, 72), "Confidential financial audit report content for encryption test.")
    doc.save(path, encryption=pymupdf.PDF_ENCRYPT_AES_256, owner_pw="owner123", user_pw="user123")
    doc.close()


def make_table_only_docx(path: str, table_text: str) -> None:
    document_xml = f"""<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
    <w:document xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main">
      <w:body><w:tbl><w:tr><w:tc><w:p><w:r><w:t>{table_text}</w:t></w:r></w:p></w:tc></w:tr></w:tbl></w:body>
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
    def __init__(self, responses: List[ClassificationDecision], fail_with: Optional[Exception] = None):
        self.responses = list(responses)
        self.fail_with = fail_with
        self.call_count = 0

    async def classify(self, **kwargs) -> ClassificationDecision:
        self.call_count += 1
        if self.fail_with is not None:
            raise self.fail_with
        return self.responses.pop(0)


class FakeOCRHook:
    name = "fake_uk_textract"

    def __init__(self, text: str):
        self.text = text
        self.calls = 0

    def extract_text(self, file_path: str, max_pages: int = 5) -> OCRResult:
        self.calls += 1
        return OCRResult(text=self.text, engine=self.name, performed=True, confidence=0.97, pages_processed=1)


def test_extract_multiformat_and_guardrails(tmp_path):
    html_file = tmp_path / "memo.html"
    html_file.write_text(
        "<html><head><title>Q4 Finance</title><style>.x{color:red;}</style>"
        "<script>alert(1);</script></head><body><h1>Quarterly Financial Statement</h1>"
        "<p>Total revenue increased 18 percent year over year across UK operations.</p></body></html>",
        encoding="utf-8",
    )
    sig_html = extract_document_signature(str(html_file))
    assert sig_html["triage_status"] == "ok" and "alert(1)" not in sig_html["text_snippet"]

    docx_file = tmp_path / "table_invoice.docx"
    make_table_only_docx(str(docx_file), "Accounts Payable Vendor Invoice #INV-2026-445 Amount Due GBP 4,200.00")
    sig_docx = extract_document_signature(str(docx_file))
    assert sig_docx["triage_status"] == "ok" and "INV-2026-445" in sig_docx["text_snippet"]

    tiny_file = tmp_path / "tiny.txt"
    tiny_file.write_bytes(b"short")
    assert extract_document_signature(str(tiny_file), min_file_bytes=128)["triage_status"] == "under_min_bytes"

    big_file = tmp_path / "big.txt"
    big_file.write_bytes(b"A" * 2048)
    assert extract_document_signature(str(big_file), max_bytes=1024)["triage_status"] == "oversized"

    enc_pdf = tmp_path / "locked.pdf"
    make_encrypted_pdf(str(enc_pdf))
    assert extract_document_signature(str(enc_pdf))["triage_status"] == "encrypted"

    fake_pdf = tmp_path / "disguised.pdf"
    fake_pdf.write_text("<html><body><h1>404 Not Found</h1>" + "x" * 200 + "</body></html>")
    assert extract_document_signature(str(fake_pdf))["triage_status"] == "corrupt"


def test_scanned_pdf_triggers_ocr_stub_and_custom_hook(tmp_path):
    scanned_pdf = tmp_path / "scan.pdf"
    make_scanned_image_pdf(str(scanned_pdf))

    sig_stub = extract_document_signature(str(scanned_pdf), ocr_hook=StubOCRHook())
    assert sig_stub["triage_status"] == "scanned_needs_ocr" and sig_stub["is_corrupt_or_empty"] is True

    ocr = FakeOCRHook("Vendor Invoice #8821 Payable to Acme UK Ltd Total GBP 1,950.00")
    sig_ocr = extract_document_signature(str(scanned_pdf), ocr_hook=ocr)
    assert ocr.calls == 1 and sig_ocr["triage_status"] == "ocr_extracted"


@pytest.mark.asyncio
async def test_langgraph_zero_cost_guardrails_and_three_stage_routing(tmp_path):
    catalog = load_catalog(CATALOG_PATH)
    store = StateStore(str(tmp_path / "state.db"))
    zero_clf = ScriptedClassifier([])
    graph = build_classification_graph(catalog, classifier=zero_clf, state_store=store, ocr_hook=StubOCRHook())

    tiny = tmp_path / "tiny.txt"
    tiny.write_bytes(b"too small")
    w2 = tmp_path / "w2_2025.txt"
    w2.write_text("Form W-2 Wage and Tax Statement 2025 Employer Payroll Summary " + "details " * 20)

    r_tiny = await graph.ainvoke({"file_path": str(tiny), "file_name": tiny.name, "route_path": []})
    r_w2 = await graph.ainvoke({"file_path": str(w2), "file_name": w2.name, "route_path": []})
    assert zero_clf.call_count == 0
    assert r_tiny["action_code"] == "UNREADABLE_SOURCE" and r_tiny["confidence_score"] == 0.0
    assert r_w2["action_code"] == "AUTO_APPLY"

    pdf_a = tmp_path / "vendor_inv.pdf"
    make_text_pdf(str(pdf_a), "Accounts Payable Vendor Invoice #99102 Total GBP 1,200 Due in 30 Days")
    clf_a = ScriptedClassifier(
        [
            ClassificationDecision("Finance", 0.96, {"Finance": 0.96, "Legal": 0.04}, "Legal", 0.92, 0.99, 0.98),
            ClassificationDecision("Accounts_Payable", 0.94, {"Accounts_Payable": 0.94, "Taxation": 0.06}, "Taxation", 0.88),
            ClassificationDecision("Vendor_Invoices", 0.91, {"Vendor_Invoices": 0.91, "Utility_Bills": 0.09}, "Utility_Bills", 0.82),
        ]
    )
    res_a = await build_classification_graph(catalog, classifier=clf_a, state_store=store).ainvoke(
        {"file_path": str(pdf_a), "file_name": pdf_a.name, "route_path": []}
    )
    assert res_a["action_code"] == "AUTO_APPLY"
    assert "/".join(res_a["route_path"]) == "Finance/Accounts_Payable/Vendor_Invoices"

    pdf_b = tmp_path / "garbled.pdf"
    make_text_pdf(str(pdf_b), "xk39!! @@## %%^^ &&** garbled mojibake ocr artifact stream 001122")
    clf_b = ScriptedClassifier(
        [ClassificationDecision("Finance", 0.80, {"Finance": 0.80, "HR": 0.20}, "HR", 0.60, is_readable=0.18, in_scope=0.50)]
    )
    res_b = await build_classification_graph(catalog, classifier=clf_b, state_store=store).ainvoke(
        {"file_path": str(pdf_b), "file_name": pdf_b.name, "route_path": []}
    )
    assert res_b["action_code"] == "UNREADABLE_SOURCE" and res_b["confidence_score"] == 0.0


@pytest.mark.asyncio
async def test_sagemaker_runtime_and_dynamodb_atomic_counters(monkeypatch):
    monkeypatch.delenv("AWS_REGION", raising=False)
    monkeypatch.delenv("AWS_DEFAULT_REGION", raising=False)

    class _Meta:
        def __init__(self, region_name: str):
            self.region_name = region_name

    class FakeSageMakerRuntimeClient:
        def __init__(self, region_name: str):
            self.meta = _Meta(region_name)

        def invoke_endpoint(self, **kwargs):
            payload = (
                '{"choices":[{"message":{"content":"{\\"selected_choice\\":\\"Finance\\",'
                '\\"confidence\\":0.95,\\"probabilities\\":{\\"Finance\\":0.95,\\"HR\\":0.05},'
                '\\"is_readable\\":0.99,\\"in_scope\\":0.98,\\"reasoning\\":\\"Invoice\\"}"}}]}'
            )
            return {"Body": io.BytesIO(payload.encode("utf-8"))}

    with pytest.raises(DataLocalityError):
        AWSSageMakerRuntimeClassifier(
            endpoint_name="uk-ep", region="eu-west-2", client=FakeSageMakerRuntimeClient("eu-west-1")
        )

    sm = AWSSageMakerRuntimeClassifier(
        endpoint_name="uk-ep", region="eu-west-2", client=FakeSageMakerRuntimeClient("eu-west-2")
    )
    dec = await sm.classify(
        document_state="Vendor Invoice GBP 1200",
        instructions="Classify",
        criteria={"Finance": "Finance", "HR": "HR"},
    )
    assert dec.selected_choice == "Finance"

    monkeypatch.setenv("SAGEMAKER_RUNTIME_ENDPOINT", "uk-ep")
    built = build_classifier_backend(load_catalog(CATALOG_PATH), region_override="eu-west-2", backend_override="sagemaker_runtime")
    assert isinstance(built, AWSSageMakerRuntimeClassifier)

    class FakeDynamoTable:
        def __init__(self):
            self.items = {}

        def put_item(self, Item):
            self.items[Item["file_id"]] = dict(Item)

        def get_item(self, Key):
            item = self.items.get(Key["file_id"])
            return {"Item": item} if item else {}

        def update_item(self, Key, UpdateExpression, ExpressionAttributeNames=None, ExpressionAttributeValues=None):
            row = self.items.setdefault(Key["file_id"], {"file_id": Key["file_id"]})
            for k, v in (ExpressionAttributeValues or {}).items():
                if k.startswith(":") and isinstance(v, Decimal):
                    field = k[1:]
                    row[field] = row.get(field, Decimal(0)) + v

    ddb = DynamoDBLedgerStore("lab-doc-ledger", region="eu-west-2", table_resource=FakeDynamoTable())
    ddb.init_run_progress("run-80k", total_discovered=80000)
    ddb.increment_progress("run-80k", {"triaged_count": 50, "classified_count": 48, "dedup_saved_count": 2})
    prog = ddb.get_run_progress("run-80k")
    assert prog["triaged_count"] == 50 and prog["dedup_saved_count"] == 2


@pytest.mark.asyncio
async def test_batch_dedup_collisions_empty_dir_and_validation(tmp_path):
    in_dir = tmp_path / "corpus"
    (in_dir / "dept_a").mkdir(parents=True)
    (in_dir / "dept_b").mkdir(parents=True)

    f1 = in_dir / "dept_a" / "INVOICE.PDF"
    f2 = in_dir / "dept_b" / "INVOICE.PDF"
    make_text_pdf(str(f1), "Accounts Payable Vendor Invoice #5501 Total GBP 990.00 Net 30 Days")
    f2.write_bytes(f1.read_bytes())
    (in_dir / "dept_a" / "deck.pptx").write_bytes(b"fake slides" * 20)

    files, unsupported = discover_files(str(in_dir))
    assert len(files) == 2 and unsupported == {".pptx": 1}

    pf_df = run_preflight_scan(str(in_dir), catalog_path=CATALOG_PATH, output_csv=str(tmp_path / "pf.csv"))
    assert int(pf_df["is_duplicate"].sum()) == 1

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
    assert clf.call_count == 3 and df_out["collision_warning"].all()

    audit_df, sample_df = run_validation(
        db_path=db_file,
        integrity_report_csv=str(tmp_path / "integrity.csv"),
        sample_output_csv=str(tmp_path / "sample.csv"),
        html_output=str(tmp_path / "dashboard.html"),
    )
    assert int((audit_df["issue_type"] == "duplicate_content").sum()) == 2
    assert len(sample_df) == 2 and os.path.exists(tmp_path / "dashboard.html")

    # Empty dir + transient API error isolation
    empty_dir = tmp_path / "empty"
    empty_dir.mkdir()
    assert (
        await execute_batch_remediation(
            str(empty_dir),
            catalog_path=CATALOG_PATH,
            output_excel=str(tmp_path / "empty.xlsx"),
            output_csv=str(tmp_path / "empty.csv"),
            db_path=str(tmp_path / "empty.db"),
            classifier_override=ScriptedClassifier([]),
        )
    ).empty

    err_dir = tmp_path / "err_docs"
    err_dir.mkdir()
    make_text_pdf(str(err_dir / "doc.pdf"), "Standard legal agreement text for error isolation verification.")
    df_err = await execute_batch_remediation(
        str(err_dir),
        catalog_path=CATALOG_PATH,
        output_excel=str(tmp_path / "err.xlsx"),
        output_csv=str(tmp_path / "err.csv"),
        db_path=str(tmp_path / "err.db"),
        classifier_override=ScriptedClassifier([], fail_with=RuntimeError("ThrottlingException")),
    )
    assert df_err.iloc[0]["action_code"] == "PROCESSING_ERROR"


@pytest.mark.asyncio
async def test_eml_xlsx_simhash_microbatch_and_opentext_cost_excel_sheets(tmp_path):
    import openpyxl

    from document_classification.classification.backends import MockClassifier
    from document_classification.classification.catalog import load_catalog
    from document_classification.pipeline.stages import (
        run_classify_batch,
        run_export_excel,
        run_triage_extract_batch,
    )
    from document_classification.storage.ledger import SQLiteLedgerStore
    from document_classification.storage.progress import LocalProgressEventStore
    from document_classification.storage.sidecar import LocalSidecarStore

    # 1. Create .eml and .xlsx inside meaningful parent folders + 2 near-duplicate template invoices
    fin_dir = tmp_path / "Finance" / "Accounts_Payable"
    fin_dir.mkdir(parents=True)

    eml_path = fin_dir / "vendor_invoice_email.eml"
    eml_path.write_text(
        "From: billing@acmesupplies.co.uk\n"
        "To: ap@clientcorp.co.uk\n"
        "Subject: Vendor Invoice INV-2025-7788 Payment Due\n"
        "Date: Tue, 14 Jan 2025 10:00:00 +0000\n"
        "Content-Type: text/plain; charset=utf-8\n\n"
        "Please find Vendor Invoice INV-2025-7788 for GBP 2,400.00 payable Net 30 days. "
        "Contact billing@acmesupplies.co.uk with any remittance questions.\n",
        encoding="utf-8",
    )

    xlsx_path = fin_dir / "monthly_utility_bills.xlsx"
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = "Utility_Bills"
    ws.append(["Account Number", "Utility Provider", "Billing Period", "Amount Due"])
    ws.append(["UT-88210", "Thames Electric & Water Utility Bill", "2025-02-01", "£645.20"])
    ws.append(["UT-88211", "Thames Electric & Water Utility Bill", "2025-03-01", "£612.80"])
    wb.save(str(xlsx_path))
    wb.close()

    template_body = (
        "ACME SUPPLIES LIMITED COMMERCIAL VENDOR INVOICE\n"
        "Invoice Number: {inv}\n"
        "Invoice Date: {dt}\n"
        "Bill To: Client Operations Limited\n"
        "Payment Terms: Net 30 Days from invoice date\n"
        "Total Amount Due: {amt}\n"
        "Please remit via BACS transfer and quote your invoice reference on all payment notices.\n"
    )
    inv1 = fin_dir / "acme_inv_1.txt"
    inv2 = fin_dir / "acme_inv_2.txt"
    inv1.write_text(template_body.format(inv="INV-2025-1001", dt="2025-01-10", amt="£1,200.00"), encoding="utf-8")
    inv2.write_text(template_body.format(inv="INV-2025-9999", dt="2025-11-22", amt="£8,750.00"), encoding="utf-8")

    # Verify .eml and .xlsx extract cleanly with metadata & folder tokens
    sig_eml = extract_document_signature(str(eml_path))
    assert sig_eml["triage_status"] == "ok"
    assert sig_eml["parent_folder_tokens"][-2:] == ["Finance", "Accounts_Payable"]
    assert "subject" in sig_eml["doc_metadata"]

    sig_xlsx = extract_document_signature(str(xlsx_path))
    assert sig_xlsx["triage_status"] == "ok"
    assert "Utility_Bills" in sig_xlsx["doc_metadata"].get("sheet_names", "")

    # 2. Run Option 2 stages & confirm SimHash saved 1 LLM call on the near-duplicate invoice
    catalog = load_catalog(CATALOG_PATH)
    work_dir = str(tmp_path / "work")
    sidecars = LocalSidecarStore(work_dir)
    ledger = SQLiteLedgerStore(os.path.join(work_dir, "doc_ledger.db"))
    progress = LocalProgressEventStore(work_dir)

    items = [{"source_path": str(p)} for p in (eml_path, xlsx_path, inv1, inv2)]
    progress.init_run("run-b-test", total_discovered=len(items))

    triage_out = await run_triage_extract_batch(
        items, run_id="run-b-test", catalog=catalog, sidecar_store=sidecars, ledger_store=ledger, progress_store=progress
    )
    clf_out = await run_classify_batch(
        triage_out,
        catalog=catalog,
        sidecar_store=sidecars,
        ledger_store=ledger,
        classifier=MockClassifier(region="eu-west-2"),
        progress_store=progress,
    )
    assert clf_out["deltas"]["simhash_saved_count"] == 1

    out_xlsx = str(tmp_path / "manifest.xlsx")
    out_csv = str(tmp_path / "manifest.csv")
    run_export_excel(
        run_id="run-b-test",
        ledger_store=ledger,
        progress_store=progress,
        output_excel=out_xlsx,
        output_csv=out_csv,
        sample_csv=str(tmp_path / "sample.csv"),
    )

    # 3. Verify OpenText columns, PII flag, and 5th Excel sheet Cost_And_Savings
    import pandas as pd

    df = pd.read_csv(out_csv)
    for col in ("has_pii", "pii_types_detected", "OT_Document_Type", "OT_Date", "OT_Reference_ID", "OT_Amount"):
        assert col in df.columns
    eml_row = df[df["file_name"] == "vendor_invoice_email.eml"].iloc[0]
    assert bool(eml_row["has_pii"]) is True and "EMAIL" in str(eml_row["pii_types_detected"])

    wb_out = openpyxl.load_workbook(out_xlsx, read_only=True)
    assert "Cost_And_Savings" in wb_out.sheetnames
    wb_out.close()

