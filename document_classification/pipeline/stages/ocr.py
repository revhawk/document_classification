"""Stage 2: Conditional OCR Lambda (Runs ONLY on Scanned PDFs — Never Slows Fast Track)."""

from __future__ import annotations

import asyncio
import os
import time
from typing import Any, Dict, List, Optional, Tuple

from document_classification.ingestion.entity_extractor import extract_deterministic_entities
from document_classification.ingestion.ocr_hooks import OCRHook, build_ocr_hook
from document_classification.pipeline.stages.common import (
    _emit_stage_progress,
    _materialize_item_to_local,
)
from document_classification.storage.ledger import LedgerStore
from document_classification.storage.progress import ProgressEventStore
from document_classification.storage.sidecar import (
    SidecarStore,
    advance_sidecar_stage,
    can_skip_stage,
    redact_pii_text,
)


async def run_ocr_batch(
    batch_payload: Dict[str, Any],
    *,
    catalog: Dict[str, Any],
    sidecar_store: SidecarStore,
    ledger_store: LedgerStore,
    progress_store: Optional[ProgressEventStore] = None,
    ocr_hook: Optional[OCRHook] = None,
    s3_client: Any = None,
) -> Dict[str, Any]:
    """Run configured UK/Ireland OCRHook ONLY on `needs_ocr == True` items in the batch."""
    run_id = str(batch_payload.get("run_id") or "default")
    items = list(batch_payload.get("batch_items", []))
    settings = catalog.get("settings", {})
    loc = catalog.get("aws_locality", {})
    min_chars = int(settings.get("min_text_chars", 20))
    max_chars = int(settings.get("max_text_chars", 8_000))
    pdf_max_pages = int(settings.get("pdf_max_pages_to_scan", 3))
    redact_pii = bool(settings.get("redact_sidecar_pii", True))

    hook = ocr_hook or build_ocr_hook(
        loc.get("ocr_backend", "stub"),
        region=loc.get("region", "eu-west-2"),
        pinned_region=loc.get("region", "eu-west-2"),
        allowed_regions=loc.get("allowed_regions", ["eu-west-2", "eu-west-1"]),
    )

    ocr_done_count = 0
    unreadable_count = 0
    unreadable_records: List[Dict[str, Any]] = []
    updated_items: List[Dict[str, Any]] = []

    def _ocr_one(item: Dict[str, Any]) -> Tuple[Dict[str, Any], Optional[Dict[str, Any]], int, int]:
        if not item.get("needs_ocr"):
            return item, None, 0, 0

        file_id = str(item["file_id"])
        sc = sidecar_store.get(file_id)
        if not sc:
            return item, None, 0, 0

        # Zero-waste restart check: never re-pay for Textract if OCR already completed
        if can_skip_stage(sc, target_stage="OCR_DONE", content_sha256=str(sc.get("content_sha256"))):
            ok = not sc.get("extraction", {}).get("is_corrupt_or_empty", True)
            updated = dict(item, needs_ocr=False, skip_classify=not ok)
            return updated, None, 1, 0

        t0 = time.perf_counter()
        local_path, _logical, _fname, is_tmp = _materialize_item_to_local(item, s3_client=s3_client)
        try:
            res = hook.extract_text(local_path, max_pages=pdf_max_pages)
            elapsed_ms = int((time.perf_counter() - t0) * 1000)
            sc["telemetry"]["ocr_ms"] = elapsed_ms
            sc["ocr"] = {
                "performed": res.performed,
                "engine": res.engine,
                "confidence": res.confidence,
                "pages_processed": res.pages_processed,
                "error": res.error,
            }

            clean_ocr = " ".join((res.text or "").split())[:max_chars]
            if res.performed and len(clean_ocr) >= min_chars:
                sc["extraction"]["triage_status"] = "ocr_extracted"
                sc["extraction"]["snippet"] = redact_pii_text(clean_ocr) if redact_pii else clean_ocr
                sc["extraction"]["text_length"] = len(clean_ocr)
                sc["extraction"]["is_corrupt_or_empty"] = False
                sc["extraction"]["error_log"] = None
                sc["entities"]["extracted"] = extract_deterministic_entities(
                    clean_ocr, redact_pii=redact_pii
                )
                advance_sidecar_stage(sc, "OCR_DONE", note=res.engine)
                sidecar_store.put(sc)
                return dict(item, needs_ocr=False, skip_classify=False, triage_status="ocr_extracted"), None, 1, 0

            # OCR stub or empty OCR output -> mark UNREADABLE_SOURCE cleanly
            sc["classification"] = {
                "action_code": "UNREADABLE_SOURCE",
                "assigned_category": "UNREADABLE",
                "computed_route": "_unreadable",
                "target_path": "N/A - QUEUED FOR UK/IRELAND OCR",
                "model_confidence": 0.0,
                "entity_match_score": 0.0,
                "weighted_confidence": 0.0,
                "classification_source": f"ocr_{res.engine}",
                "reasoning": res.error or "Scanned PDF queued for OCR.",
            }
            advance_sidecar_stage(sc, "OCR_DONE", note=f"unreadable:{res.engine}")
            advance_sidecar_stage(sc, "CLASSIFIED", note="ocr_stub_or_empty")
            uri = sidecar_store.put(sc)
            rec = {
                "file_id": file_id,
                "run_id": run_id,
                "source_path": sc["source_path"],
                "file_name": sc["file_name"],
                "content_sha256": sc["content_sha256"],
                "file_size": sc["file_size"],
                "format_ext": sc["format_ext"],
                "mime_type": sc["extraction"].get("mime_type", ""),
                "stage": "CLASSIFIED",
                "catalog_version": sc["catalog_version"],
                "triage_status": "scanned_needs_ocr",
                "ocr_engine": res.engine,
                "is_duplicate": False,
                "action_code": "UNREADABLE_SOURCE",
                "assigned_category": "UNREADABLE",
                "computed_route": "_unreadable",
                "target_path": "N/A - QUEUED FOR UK/IRELAND OCR",
                "model_confidence": 0.0,
                "entity_match_score": 0.0,
                "weighted_confidence": 0.0,
                "extracted_entities": {},
                "classification_source": f"ocr_{res.engine}",
                "reasoning": res.error or "Scanned PDF queued for OCR.",
                "sidecar_uri": uri,
                "error_log": res.error,
            }
            return dict(item, needs_ocr=False, skip_classify=True), rec, 1, 1
        finally:
            if is_tmp and os.path.exists(local_path):
                try:
                    os.remove(local_path)
                except OSError:
                    pass

    results = await asyncio.gather(*(asyncio.to_thread(_ocr_one, it) for it in items))
    for upd, urec, done_inc, unr_inc in results:
        updated_items.append(upd)
        if urec is not None:
            unreadable_records.append(urec)
        ocr_done_count += done_inc
        unreadable_count += unr_inc

    if unreadable_records:
        await asyncio.to_thread(ledger_store.batch_put_records, unreadable_records)
    await asyncio.to_thread(
        _emit_stage_progress,
        run_id,
        "ocr",
        {"ocr_done_count": ocr_done_count, "unreadable_count": unreadable_count},
        progress_store=progress_store,
        ledger_store=ledger_store,
    )
    return {
        "run_id": run_id,
        "has_scanned_pdfs": False,
        "batch_items": updated_items,
    }


