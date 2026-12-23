"""Option 2 High-Throughput Split Pipeline Operations (10-Minute 80k-Doc Target).

Four decoupled stage operations shared identically between:
  - AWS Lambda Container Functions (invoked by Step Functions Distributed Map EXPRESS)
  - Local container batch & test runs (zero parity drift between local and client VPC)

Speed & quality optimizations:
  1. Batch concurrency (`ItemBatcher: 50` + internal `asyncio.gather`)
  2. Single-pass leaf classification + structured entity extraction + Bedrock Prompt Caching
  3. Entity-weighted confidence (`(1 - w) * model_conf + w * entity_score`)
  4. Optional borderline auto-escalation to a stronger single-region model
  5. Sharded JSON sidecars (`file_id`) enabling zero-waste restarts & `--reclassify-from-sidecars`
  6. Atomic O(1) per-Lambda progress counter updates in DynamoDB / SQLite for live HITL bars
"""

from __future__ import annotations

import asyncio
import json
import os
import tempfile
import time
from typing import Any, Dict, List, Optional, Tuple

import pandas as pd

from document_classification.classification.classifier_chain import (
    ClassifierBackend,
    _match_deterministic_rule,
    resolve_target_path,
)
from document_classification.ingestion.entity_extractor import (
    combine_weighted_confidence,
    compute_entity_match_score,
    extract_deterministic_entities,
    flatten_leaf_taxonomy,
    merge_entities,
)
from document_classification.ingestion.extractor import compute_sha256, extract_document_signature
from document_classification.storage.ledger import LedgerStore
from document_classification.storage.progress import (
    ProgressEventStore,
    write_overall_progress_file,
)
from document_classification.ingestion.ocr_hooks import OCRHook, StubOCRHook, build_ocr_hook
from document_classification.pipeline.batch_runner import ACTION_CODES, _annotate_target_collisions, sanitize_excel_value, style_excel_output
from document_classification.storage.sidecar import (
    SidecarStore,
    advance_sidecar_stage,
    can_skip_stage,
    compute_file_id,
    new_sidecar,
    redact_pii_text,
)
from document_classification.validation.validate_pipeline import calculate_sample_size, draw_stratified_sample


def _materialize_item_to_local(
    item: Dict[str, Any],
    s3_client: Any = None,
    tmp_dir: Optional[str] = None,
) -> Tuple[str, str, str, bool]:
    """Resolve an input item (`source_path` or S3 `Bucket`/`Key`) to a local readable path.

    Returns `(local_path, logical_source_path, file_name, is_temp_file)`.
    """
    if "source_path" in item and os.path.exists(str(item["source_path"])):
        sp = str(item["source_path"])
        return sp, sp, os.path.basename(sp), False

    bucket = item.get("Bucket") or item.get("bucket")
    key = item.get("Key") or item.get("key")
    if bucket and key:
        if s3_client is None:
            raise RuntimeError("s3_client is required to read S3 input objects.")
        fname = os.path.basename(str(key)) or "document"
        work_dir = tmp_dir or tempfile.gettempdir()
        safe_name = f"{abs(hash(key))}_{fname}"
        local_path = os.path.join(work_dir, safe_name)
        s3_client.download_file(bucket, key, local_path)
        return local_path, f"s3://{bucket}/{key}", fname, True

    sp = str(item.get("source_path") or item.get("Key") or "")
    return sp, sp, os.path.basename(sp), False


def _emit_stage_progress(
    run_id: str,
    stage: str,
    deltas: Dict[str, int],
    *,
    progress_store: Optional[ProgressEventStore],
    ledger_store: LedgerStore,
    status: Optional[str] = None,
) -> None:
    """Record batch progress using lock-free individual event files (ADR-006) when available."""
    if progress_store is not None:
        progress_store.emit_event(run_id, stage, deltas, status=status)
    else:
        ledger_store.increment_progress(run_id, deltas)


# ==============================================================================
# Stage 1: Triage & Extract Lambda (Fast Track — 200+ concurrent Lambdas)
# ==============================================================================
async def run_triage_extract_batch(
    items: List[Dict[str, Any]],
    *,
    run_id: str,
    catalog: Dict[str, Any],
    sidecar_store: SidecarStore,
    ledger_store: LedgerStore,
    progress_store: Optional[ProgressEventStore] = None,
    s3_client: Any = None,
    reclassify_only: bool = False,
) -> Dict[str, Any]:
    """Triage, hash, extract text + deterministic entities, and persist JSON sidecars."""
    settings = catalog.get("settings", {})
    catalog_version = str(catalog.get("version", "2.1"))
    min_bytes = int(settings.get("min_file_bytes", 128))
    max_bytes = int(settings.get("extract_max_bytes", 5_242_880))
    min_chars = int(settings.get("min_text_chars", 20))
    max_chars = int(settings.get("max_text_chars", 8_000))
    pdf_max_pages = int(settings.get("pdf_max_pages_to_scan", 3))
    redact_pii = bool(settings.get("redact_sidecar_pii", True))

    deltas: Dict[str, int] = {
        "triaged_count": 0,
        "ocr_queued_count": 0,
        "dedup_saved_count": 0,
        "unreadable_count": 0,
    }
    immediate_records: List[Dict[str, Any]] = []
    out_items: List[Dict[str, Any]] = []
    has_scanned = False

    def _process_one(item: Dict[str, Any]) -> Tuple[Dict[str, Any], Optional[Dict[str, Any]], Dict[str, int]]:
        t0 = time.perf_counter()
        local_deltas = {"triaged_count": 1, "ocr_queued_count": 0, "dedup_saved_count": 0, "unreadable_count": 0}

        # Reclassify-from-sidecar fast path (skip source file reading & PyMuPDF completely!)
        if reclassify_only and item.get("file_id"):
            existing = sidecar_store.get(str(item["file_id"]))
            if existing:
                return (
                    {
                        "file_id": existing["file_id"],
                        "source_path": existing["source_path"],
                        "triage_status": existing.get("extraction", {}).get("triage_status", "ok"),
                        "needs_ocr": False,
                        "skip_classify": existing.get("extraction", {}).get("is_corrupt_or_empty", False),
                    },
                    None,
                    local_deltas,
                )

        local_path, logical_source, file_name, is_tmp = _materialize_item_to_local(item, s3_client=s3_client)
        try:
            file_size = os.path.getsize(local_path) if os.path.exists(local_path) else 0
            ext = os.path.splitext(file_name)[1].lower()
            content_sha = (
                compute_sha256(local_path)
                if (os.path.exists(local_path) and file_size > 0 and file_size <= max_bytes)
                else f"meta:{file_size}"
            )
            file_id = compute_file_id(logical_source, content_sha)

            # Zero-waste restart check: skip triage if sidecar already >= TRIAGED
            existing = sidecar_store.get(file_id)
            if can_skip_stage(existing, target_stage="TRIAGED", content_sha256=content_sha):
                assert existing is not None
                same_run = str(existing.get("run_id") or "") == run_id
                if same_run:
                    local_deltas["triaged_count"] = 0
                t_status = existing.get("extraction", {}).get("triage_status", "ok")
                needs_ocr = t_status == "scanned_needs_ocr" and not can_skip_stage(
                    existing, target_stage="OCR_DONE", content_sha256=content_sha
                )
                if needs_ocr and not same_run:
                    local_deltas["ocr_queued_count"] = 1
                existing_clf = existing.get("classification") or {}
                is_dedup = existing_clf.get("classification_source") == "dedup_sha256_cache"
                skip_clf = bool(
                    (existing.get("extraction", {}).get("is_corrupt_or_empty") and not needs_ocr)
                    or is_dedup
                )
                if not same_run and skip_clf:
                    if is_dedup:
                        local_deltas["dedup_saved_count"] = 1
                    elif existing_clf.get("action_code") == "UNREADABLE_SOURCE":
                        local_deltas["unreadable_count"] = 1
                return (
                    {
                        "file_id": file_id,
                        "source_path": logical_source,
                        "triage_status": t_status,
                        "needs_ocr": needs_ocr,
                        "skip_classify": skip_clf,
                        "resumed": True,
                    },
                    None,
                    local_deltas,
                )

            sc = new_sidecar(
                file_id=file_id,
                run_id=run_id,
                source_path=logical_source,
                file_name=file_name,
                content_sha256=content_sha,
                file_size=file_size,
                format_ext=ext,
                catalog_version=catalog_version,
            )

            # Check exact SHA-256 duplicate in ledger BEFORE extraction/classification
            prior_dup = (
                ledger_store.lookup_reusable_by_sha256(content_sha)
                if not content_sha.startswith("meta:")
                else None
            )
            if prior_dup and prior_dup.get("file_id") != file_id:
                sc["extraction"] = {
                    "triage_status": prior_dup.get("triage_status") or "ok",
                    "mime_type": prior_dup.get("mime_type") or "",
                    "is_corrupt_or_empty": False,
                    "title": "",
                    "top_heading": "",
                    "snippet": "",
                }
                sc["entities"] = {
                    "extracted": prior_dup.get("extracted_entities") or {},
                    "entity_match_score": float(prior_dup.get("entity_match_score") or 0.0),
                    "matched_fields": [],
                }
                sc["classification"] = {
                    "action_code": prior_dup.get("action_code"),
                    "assigned_category": prior_dup.get("assigned_category"),
                    "computed_route": prior_dup.get("computed_route"),
                    "target_path": prior_dup.get("target_path"),
                    "model_confidence": float(prior_dup.get("model_confidence") or 0.0),
                    "entity_match_score": float(prior_dup.get("entity_match_score") or 0.0),
                    "weighted_confidence": float(prior_dup.get("weighted_confidence") or 0.0),
                    "classification_source": "dedup_sha256_cache",
                    "reasoning": f"Byte-exact duplicate of file_id={prior_dup['file_id']} (reused at zero cost).",
                }
                sc["telemetry"]["triage_ms"] = int((time.perf_counter() - t0) * 1000)
                advance_sidecar_stage(sc, "TRIAGED", note="sha256_dedup_hit")
                advance_sidecar_stage(sc, "CLASSIFIED", note="reused_from_sha256_ledger")
                uri = sidecar_store.put(sc)
                local_deltas["dedup_saved_count"] = 1
                rec = {
                    "file_id": file_id,
                    "run_id": run_id,
                    "source_path": logical_source,
                    "file_name": file_name,
                    "content_sha256": content_sha,
                    "file_size": file_size,
                    "format_ext": ext,
                    "mime_type": prior_dup.get("mime_type") or "",
                    "stage": "CLASSIFIED",
                    "catalog_version": catalog_version,
                    "triage_status": prior_dup.get("triage_status") or "ok",
                    "is_duplicate": True,
                    "action_code": prior_dup.get("action_code"),
                    "assigned_category": prior_dup.get("assigned_category"),
                    "computed_route": prior_dup.get("computed_route"),
                    "target_path": prior_dup.get("target_path"),
                    "model_confidence": float(prior_dup.get("model_confidence") or 0.0),
                    "entity_match_score": float(prior_dup.get("entity_match_score") or 0.0),
                    "weighted_confidence": float(prior_dup.get("weighted_confidence") or 0.0),
                    "runner_up_category": prior_dup.get("runner_up_category"),
                    "runner_up_score": prior_dup.get("runner_up_score"),
                    "margin": prior_dup.get("margin"),
                    "extracted_entities": prior_dup.get("extracted_entities") or {},
                    "classification_source": "dedup_sha256_cache",
                    "reasoning": sc["classification"]["reasoning"],
                    "sidecar_uri": uri,
                }
                return (
                    {
                        "file_id": file_id,
                        "source_path": logical_source,
                        "triage_status": "dedup_reused",
                        "needs_ocr": False,
                        "skip_classify": True,
                    },
                    rec,
                    local_deltas,
                )

            # Run fast multi-format extraction (with StubOCRHook so scans branch cleanly to Stage 2!)
            sig = extract_document_signature(
                local_path,
                min_file_bytes=min_bytes,
                max_bytes=max_bytes,
                min_text_chars=min_chars,
                max_text_chars=max_chars,
                pdf_max_pages=pdf_max_pages,
                ocr_hook=StubOCRHook(),
            )
            triage_status = sig["triage_status"]
            needs_ocr = triage_status == "scanned_needs_ocr"

            snippet_saved = (
                redact_pii_text(sig["text_snippet"]) if redact_pii else sig["text_snippet"]
            )
            det_entities = (
                extract_deterministic_entities(
                    sig["text_snippet"],
                    title=sig["title"],
                    top_heading=sig["top_heading"],
                    redact_pii=redact_pii,
                )
                if sig["text_snippet"]
                else {}
            )

            sc["extraction"] = {
                "triage_status": triage_status,
                "mime_type": sig["mime_type"],
                "title": redact_pii_text(sig["title"]) if redact_pii else sig["title"],
                "top_heading": redact_pii_text(sig["top_heading"]) if redact_pii else sig["top_heading"],
                "snippet": snippet_saved,
                "text_length": sig["text_length"],
                "is_corrupt_or_empty": sig["is_corrupt_or_empty"],
                "error_log": sig["error_log"],
            }
            sc["entities"]["extracted"] = det_entities
            sc["telemetry"]["triage_ms"] = int((time.perf_counter() - t0) * 1000)
            advance_sidecar_stage(sc, "TRIAGED", note=triage_status)

            immediate_rec: Optional[Dict[str, Any]] = None
            skip_classify = False

            if needs_ocr:
                local_deltas["ocr_queued_count"] = 1
            elif sig["is_corrupt_or_empty"]:
                skip_classify = True
                local_deltas["unreadable_count"] = 1
                sc["classification"] = {
                    "action_code": "UNREADABLE_SOURCE",
                    "assigned_category": "UNREADABLE",
                    "computed_route": "_unreadable",
                    "target_path": "N/A - MANUAL REPAIR OR DECRYPTION REQUIRED",
                    "model_confidence": 0.0,
                    "entity_match_score": 0.0,
                    "weighted_confidence": 0.0,
                    "classification_source": f"guardrail_{triage_status}",
                    "reasoning": sig["error_log"] or f"Zero-cost triage stopped file ({triage_status}).",
                }
                advance_sidecar_stage(sc, "CLASSIFIED", note="zero_cost_guardrail")

            uri = sidecar_store.put(sc)
            if skip_classify:
                immediate_rec = {
                    "file_id": file_id,
                    "run_id": run_id,
                    "source_path": logical_source,
                    "file_name": file_name,
                    "content_sha256": content_sha,
                    "file_size": file_size,
                    "format_ext": ext,
                    "mime_type": sig["mime_type"],
                    "stage": "CLASSIFIED",
                    "catalog_version": catalog_version,
                    "triage_status": triage_status,
                    "is_duplicate": False,
                    "action_code": "UNREADABLE_SOURCE",
                    "assigned_category": "UNREADABLE",
                    "computed_route": "_unreadable",
                    "target_path": "N/A - MANUAL REPAIR OR DECRYPTION REQUIRED",
                    "model_confidence": 0.0,
                    "entity_match_score": 0.0,
                    "weighted_confidence": 0.0,
                    "extracted_entities": det_entities,
                    "classification_source": f"guardrail_{triage_status}",
                    "reasoning": sig["error_log"] or f"Guardrail stopped file ({triage_status}).",
                    "sidecar_uri": uri,
                    "error_log": sig["error_log"],
                }

            return (
                {
                    "file_id": file_id,
                    "source_path": logical_source,
                    "Bucket": item.get("Bucket") or item.get("bucket"),
                    "Key": item.get("Key") or item.get("key"),
                    "triage_status": triage_status,
                    "needs_ocr": needs_ocr,
                    "skip_classify": skip_classify,
                },
                immediate_rec,
                local_deltas,
            )
        finally:
            if is_tmp and os.path.exists(local_path):
                try:
                    os.remove(local_path)
                except OSError:
                    pass

    results = await asyncio.gather(*(asyncio.to_thread(_process_one, it) for it in items))
    for item_out, imm_rec, d in results:
        out_items.append(item_out)
        if item_out.get("needs_ocr"):
            has_scanned = True
        if imm_rec is not None:
            immediate_records.append(imm_rec)
        for k, v in d.items():
            deltas[k] = deltas.get(k, 0) + v

    if immediate_records:
        await asyncio.to_thread(ledger_store.batch_put_records, immediate_records)
    await asyncio.to_thread(
        _emit_stage_progress,
        run_id,
        "triage_extract",
        deltas,
        progress_store=progress_store,
        ledger_store=ledger_store,
    )

    return {
        "run_id": run_id,
        "has_scanned_pdfs": has_scanned,
        "batch_items": out_items,
    }


# ==============================================================================
# Stage 2: OCR Lambda (Runs ONLY on Scanned PDFs — Never Slows Fast Track!)
# ==============================================================================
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


# ==============================================================================
# Stage 3: Classify Lambda (Single-Pass + Prompt Caching + Entity Weighting)
# ==============================================================================
async def run_classify_batch(
    batch_payload: Dict[str, Any],
    *,
    catalog: Dict[str, Any],
    sidecar_store: SidecarStore,
    ledger_store: LedgerStore,
    classifier: ClassifierBackend,
    progress_store: Optional[ProgressEventStore] = None,
    escalation_classifier: Optional[ClassifierBackend] = None,
    internal_concurrency: int = 10,
) -> Dict[str, Any]:
    """Classify a batch of triaged sidecars concurrently with entity-weighted scoring."""
    run_id = str(batch_payload.get("run_id") or "default")
    items = list(batch_payload.get("batch_items", []))
    settings = catalog.get("settings", {})
    taxonomy = catalog["taxonomy"]
    rules = catalog.get("deterministic_rules", [])
    catalog_version = str(catalog.get("version", "2.1"))
    redact_pii = bool(settings.get("redact_sidecar_pii", True))

    entity_weight = float(settings.get("entity_weight", 0.20))
    auto_apply_threshold = float(settings.get("auto_apply_threshold", 0.85))
    review_threshold = float(settings.get("review_threshold", 0.60))
    readability_threshold = float(settings.get("readability_threshold", 0.40))
    min_margin_threshold = float(settings.get("min_margin_threshold", 0.15))
    in_scope_threshold = float(settings.get("in_scope_threshold", 0.45))

    leaves = flatten_leaf_taxonomy(taxonomy)
    leaf_criteria = {
        route_key: f"{meta['document_description']} (Expected fields: {', '.join(meta['expected_entities'].keys()) or 'general'})"
        for route_key, meta in leaves.items()
    }

    sem = asyncio.Semaphore(max(1, internal_concurrency))
    records_to_write: List[Dict[str, Any]] = []
    deltas: Dict[str, int] = {
        "classified_count": 0,
        "auto_apply_count": 0,
        "review_ambiguous_count": 0,
        "new_category_count": 0,
        "unreadable_count": 0,
        "error_count": 0,
        "stage0_saved_count": 0,
    }

    async def _classify_one(item: Dict[str, Any]) -> Tuple[Optional[Dict[str, Any]], Dict[str, int]]:
        local_deltas: Dict[str, int] = {}
        if item.get("skip_classify"):
            return None, local_deltas

        file_id = str(item["file_id"])
        sc = await asyncio.to_thread(sidecar_store.get, file_id)
        if not sc:
            return None, local_deltas

        # Zero-waste restart check: skip Bedrock if already classified under current catalog_version
        if can_skip_stage(
            sc,
            target_stage="CLASSIFIED",
            content_sha256=str(sc.get("content_sha256")),
            catalog_version=catalog_version,
        ):
            if str(sc.get("run_id") or "") != run_id:
                clf = sc.get("classification") or {}
                if clf.get("classification_source") != "dedup_sha256_cache":
                    ac = clf.get("action_code")
                    local_deltas["classified_count"] = 1
                    if ac == "AUTO_APPLY":
                        local_deltas["auto_apply_count"] = 1
                    elif ac == "REVIEW_AMBIGUOUS":
                        local_deltas["review_ambiguous_count"] = 1
                    elif ac == "NEW_CATEGORY_CANDIDATE":
                        local_deltas["new_category_count"] = 1
                    elif ac == "UNREADABLE_SOURCE":
                        local_deltas["unreadable_count"] = 1
                    elif ac == "PROCESSING_ERROR":
                        local_deltas["error_count"] = 1
            return None, local_deltas

        ext_info = sc.get("extraction", {})
        title = ext_info.get("title", "")
        top_heading = ext_info.get("top_heading", "")
        snippet = ext_info.get("snippet", "")
        det_entities = dict(sc.get("entities", {}).get("extracted") or {})

        t0 = time.perf_counter()

        # Stage-0 Deterministic Fast-Path (0ms LLM cost!)
        matched_rule = _match_deterministic_rule(rules, title, top_heading, snippet)
        if matched_rule:
            route_list = list(matched_rule["route"])
            route_str = "/".join(route_list)
            target_path = resolve_target_path(taxonomy, route_list)
            leaf_meta = leaves.get(route_str, {})
            ent_score, matched_fields = compute_entity_match_score(
                det_entities, leaf_meta.get("expected_entities", {})
            )
            sc["catalog_version"] = catalog_version
            sc["entities"] = {
                "extracted": det_entities,
                "entity_match_score": ent_score,
                "matched_fields": matched_fields,
            }
            sc["classification"] = {
                "action_code": "AUTO_APPLY",
                "assigned_category": route_str,
                "computed_route": route_str,
                "target_path": target_path,
                "model_confidence": 1.0,
                "entity_match_score": ent_score,
                "weighted_confidence": 1.0,
                "runner_up_category": None,
                "runner_up_score": None,
                "margin": 1.0,
                "readability_score": 1.0,
                "in_scope_score": 1.0,
                "classification_source": f"stage0_rule:{matched_rule.get('name', 'rule')}",
                "reasoning": f"Matched Stage-0 deterministic rule '{matched_rule.get('name')}'.",
            }
            sc["telemetry"]["classify_ms"] = int((time.perf_counter() - t0) * 1000)
            advance_sidecar_stage(sc, "CLASSIFIED", note="stage0_fast_path")
            uri = await asyncio.to_thread(sidecar_store.put, sc)
            local_deltas = {"classified_count": 1, "auto_apply_count": 1, "stage0_saved_count": 1}
            return _sidecar_to_ledger_record(sc, uri), local_deltas

        # Single-Pass Classification + Structured Entity Extraction
        doc_evidence = (
            f"File Name: {sc['file_name']}\n"
            f"Format: {sc['format_ext']}\n"
            f"Document Title: {title or 'N/A'}\n"
            f"Top Heading: {top_heading or 'N/A'}\n"
            f"Pre-Extracted Entities: {json.dumps(det_entities, ensure_ascii=False)}\n"
            f"Content Snippet:\n{snippet}"
        )

        async with sem:
            try:
                decision = await classifier.classify(
                    document_state=doc_evidence,
                    instructions=(
                        "Select the single best leaf folder route (`Domain/SubDomain/Leaf`) "
                        "matching the document description, and extract key structured fields."
                    ),
                    criteria=leaf_criteria,
                    evaluate_readability=True,
                    evaluate_in_scope=True,
                )
            except Exception as exc:
                sc["telemetry"]["classify_ms"] = int((time.perf_counter() - t0) * 1000)
                sc["classification"] = {
                    "action_code": "PROCESSING_ERROR",
                    "assigned_category": "ERROR",
                    "computed_route": "_processing_error",
                    "target_path": "N/A - RETRYABLE PROCESSING ERROR",
                    "model_confidence": 0.0,
                    "entity_match_score": 0.0,
                    "weighted_confidence": 0.0,
                    "classification_source": "runtime_exception",
                    "reasoning": f"Classification failed ({type(exc).__name__}): {exc}",
                }
                uri = await asyncio.to_thread(sidecar_store.put, sc)
                local_deltas = {"error_count": 1}
                rec = _sidecar_to_ledger_record(sc, uri)
                rec["error_log"] = str(exc)
                return rec, local_deltas

        # Optional borderline escalation to stronger single-region model (zero quality loss!)
        if (
            escalation_classifier is not None
            and decision.is_readable >= readability_threshold
            and decision.in_scope >= in_scope_threshold
            and review_threshold <= decision.confidence < auto_apply_threshold
        ):
            async with sem:
                try:
                    esc_dec = await escalation_classifier.classify(
                        document_state=doc_evidence,
                        instructions=(
                            "Borderline document escalated for high-precision leaf classification "
                            "and structured entity extraction."
                        ),
                        criteria=leaf_criteria,
                        evaluate_readability=True,
                        evaluate_in_scope=True,
                    )
                    decision = esc_dec
                except Exception:
                    pass

        merged_entities = merge_entities(
            det_entities, decision.extracted_entities, redact_pii=redact_pii
        )
        selected_leaf = decision.selected_choice
        leaf_meta = leaves.get(selected_leaf, {})
        expected_ent = leaf_meta.get("expected_entities", {})
        ent_score, matched_fields = compute_entity_match_score(merged_entities, expected_ent)
        weighted_conf = combine_weighted_confidence(
            decision.confidence,
            ent_score,
            entity_weight=entity_weight,
            has_expected_entities=bool(expected_ent),
        )
        runner_up_score = (
            decision.probabilities.get(decision.runner_up) if decision.runner_up else None
        )

        # Apply action-code gates using weighted confidence + readability + in_scope + margin
        if decision.is_readable < readability_threshold:
            action_code = "UNREADABLE_SOURCE"
            assigned_cat = "UNREADABLE"
            computed_route = "_unreadable"
            target_path = "N/A - UNREADABLE CONTENT"
            final_weighted = 0.0
            local_deltas = {"classified_count": 1, "unreadable_count": 1}
        elif decision.in_scope < in_scope_threshold or weighted_conf < review_threshold:
            action_code = "NEW_CATEGORY_CANDIDATE"
            assigned_cat = "NEW_CATEGORY_CANDIDATE"
            computed_route = "_new_category_candidate"
            target_path = "/archive/unclassified_review/"
            final_weighted = weighted_conf
            local_deltas = {"classified_count": 1, "new_category_count": 1}
        elif weighted_conf < auto_apply_threshold or decision.margin < min_margin_threshold:
            action_code = "REVIEW_AMBIGUOUS"
            assigned_cat = selected_leaf
            route_parts = selected_leaf.split("/")
            computed_route = "/".join(route_parts[:-1] + ["_manual_review"]) if len(route_parts) > 1 else "_manual_review"
            target_path = resolve_target_path(taxonomy, computed_route.split("/"))
            final_weighted = weighted_conf
            local_deltas = {"classified_count": 1, "review_ambiguous_count": 1}
        else:
            action_code = "AUTO_APPLY"
            assigned_cat = selected_leaf
            computed_route = selected_leaf
            target_path = leaf_meta.get("target_path") or resolve_target_path(taxonomy, selected_leaf.split("/"))
            final_weighted = weighted_conf
            local_deltas = {"classified_count": 1, "auto_apply_count": 1}

        sc["catalog_version"] = catalog_version
        sc["entities"] = {
            "extracted": merged_entities,
            "entity_match_score": ent_score,
            "matched_fields": matched_fields,
        }
        sc["classification"] = {
            "action_code": action_code,
            "assigned_category": assigned_cat,
            "computed_route": computed_route,
            "target_path": target_path,
            "model_confidence": round(decision.confidence, 4),
            "entity_match_score": ent_score,
            "weighted_confidence": final_weighted,
            "runner_up_category": decision.runner_up,
            "runner_up_score": runner_up_score,
            "margin": decision.margin,
            "readability_score": round(decision.is_readable, 4),
            "in_scope_score": round(decision.in_scope, 4),
            "classification_source": decision.model_used,
            "reasoning": decision.reasoning,
        }
        sc["hitl"]["status"] = (
            "PENDING" if action_code in ("REVIEW_AMBIGUOUS", "NEW_CATEGORY_CANDIDATE") else "NOT_REQUIRED"
        )
        sc["telemetry"]["classify_ms"] = int((time.perf_counter() - t0) * 1000)
        sc["telemetry"]["input_tokens"] = decision.input_tokens
        sc["telemetry"]["output_tokens"] = decision.output_tokens
        sc["telemetry"]["cache_read_tokens"] = decision.cache_read_tokens

        advance_sidecar_stage(sc, "CLASSIFIED", note=action_code)
        uri = await asyncio.to_thread(sidecar_store.put, sc)
        return _sidecar_to_ledger_record(sc, uri), local_deltas

    batch_out = await asyncio.gather(*(_classify_one(it) for it in items))
    for rec, d in batch_out:
        if rec is not None:
            records_to_write.append(rec)
        for k, v in d.items():
            deltas[k] = deltas.get(k, 0) + v

    if records_to_write:
        await asyncio.to_thread(ledger_store.batch_put_records, records_to_write)
    await asyncio.to_thread(
        _emit_stage_progress,
        run_id,
        "classify",
        deltas,
        progress_store=progress_store,
        ledger_store=ledger_store,
    )

    return {
        "run_id": run_id,
        "processed_in_batch": len(records_to_write),
        "deltas": deltas,
    }


def _sidecar_to_ledger_record(sc: Dict[str, Any], sidecar_uri: str) -> Dict[str, Any]:
    clf = sc.get("classification", {})
    ext = sc.get("extraction", {})
    ent = sc.get("entities", {})
    ocr = sc.get("ocr", {})
    hitl = sc.get("hitl", {})
    return {
        "file_id": sc["file_id"],
        "run_id": sc.get("run_id"),
        "source_path": sc["source_path"],
        "file_name": sc["file_name"],
        "content_sha256": sc.get("content_sha256"),
        "file_size": sc.get("file_size", 0),
        "format_ext": sc.get("format_ext"),
        "mime_type": ext.get("mime_type"),
        "stage": sc.get("stage"),
        "catalog_version": sc.get("catalog_version"),
        "triage_status": ext.get("triage_status"),
        "ocr_engine": ocr.get("engine"),
        "is_duplicate": False,
        "action_code": clf.get("action_code"),
        "assigned_category": clf.get("assigned_category"),
        "computed_route": clf.get("computed_route"),
        "target_path": clf.get("target_path"),
        "model_confidence": float(clf.get("model_confidence") or 0.0),
        "entity_match_score": float(clf.get("entity_match_score") or 0.0),
        "weighted_confidence": float(clf.get("weighted_confidence") or 0.0),
        "runner_up_category": clf.get("runner_up_category"),
        "runner_up_score": clf.get("runner_up_score"),
        "margin": clf.get("margin"),
        "readability_score": clf.get("readability_score"),
        "in_scope_score": clf.get("in_scope_score"),
        "extracted_entities": ent.get("extracted") or {},
        "classification_source": clf.get("classification_source"),
        "reasoning": clf.get("reasoning"),
        "sidecar_uri": sidecar_uri,
        "hitl_status": hitl.get("status", "NOT_REQUIRED"),
        "final_route": clf.get("computed_route"),
        "final_target_path": clf.get("target_path"),
        "final_action_code": clf.get("action_code"),
    }


# ==============================================================================
# Stage 4: Export Final Approved Excel Manifest + Cochran Verification Sample
# ==============================================================================
def run_export_excel(
    *,
    run_id: str,
    ledger_store: LedgerStore,
    progress_store: Optional[ProgressEventStore] = None,
    output_excel: str = "remediation_manifest.xlsx",
    output_csv: str = "remediation_manifest.csv",
    sample_csv: Optional[str] = "verification_sample.csv",
    s3_bucket: Optional[str] = None,
    s3_prefix: str = "exports",
    s3_client: Any = None,
) -> Dict[str, Any]:
    """Export final approved OpenText Excel workbook & CSV merging AUTO_APPLY + HITL overrides."""
    records = ledger_store.list_all_records()

    # Flatten extracted_entities for clean tabular export
    flat_rows: List[Dict[str, Any]] = []
    for r in records:
        row = dict(r)
        ent = row.pop("extracted_entities", {}) or {}
        if "extracted_entities_json" not in row or not row["extracted_entities_json"]:
            row["extracted_entities_json"] = json.dumps(ent, ensure_ascii=False)
        row["sha256"] = row.get("content_sha256") or ""
        row["confidence_score"] = float(row.get("weighted_confidence") or 0.0)
        flat_rows.append(row)

    if flat_rows:
        df = pd.DataFrame(flat_rows)
        df = _annotate_target_collisions(df)
    else:
        df = pd.DataFrame(
            columns=[
                "file_id",
                "source_path",
                "file_name",
                "sha256",
                "action_code",
                "final_action_code",
                "assigned_category",
                "final_route",
                "final_target_path",
                "model_confidence",
                "entity_match_score",
                "weighted_confidence",
                "hitl_status",
                "collision_warning",
                "suggested_safe_filename",
            ]
        )

    os.makedirs(os.path.dirname(os.path.abspath(output_csv)), exist_ok=True)
    df.to_csv(output_csv, index=False, encoding="utf-8")

    # Executive Summary using final_action_code (reflects HITL approvals!)
    total = len(df)
    summary_rows = []
    code_col = "final_action_code" if "final_action_code" in df.columns else "action_code"
    for code in (*ACTION_CODES, "HITL_APPROVED"):
        sub = df[df[code_col] == code] if total > 0 else df
        cnt = len(sub)
        summary_rows.append(
            {
                "Action Code": code,
                "Total Document Count": cnt,
                "Percentage of Batch": round((cnt / total) if total > 0 else 0.0, 4),
                "Mean Weighted Confidence": round(float(sub["weighted_confidence"].mean()), 4)
                if cnt > 0
                else 0.0,
            }
        )
    df_summary = pd.DataFrame(summary_rows)

    df_manual = (
        df[df["hitl_status"] == "PENDING"]
        if (total > 0 and "hitl_status" in df.columns)
        else df.iloc[0:0]
    )
    df_errors = (
        df[df[code_col].isin(["UNREADABLE_SOURCE", "PROCESSING_ERROR"])]
        if total > 0
        else df.iloc[0:0]
    )

    excel_written = False
    try:
        import openpyxl  # noqa: F401

        os.makedirs(os.path.dirname(os.path.abspath(output_excel)), exist_ok=True)
        with pd.ExcelWriter(output_excel, engine="openpyxl") as writer:
            df.apply(lambda c: c.map(sanitize_excel_value)).to_excel(
                writer, sheet_name="Remediation_Manifest", index=False
            )
            df_manual.apply(lambda c: c.map(sanitize_excel_value)).to_excel(
                writer, sheet_name="Manual_Review", index=False
            )
            df_errors.apply(lambda c: c.map(sanitize_excel_value)).to_excel(
                writer, sheet_name="Skipped_And_Errors", index=False
            )
            df_summary.to_excel(writer, sheet_name="Executive_Summary", index=False)
        style_excel_output(output_excel)
        excel_written = True
    except ImportError:
        pass

    # Stratified Cochran audit sample
    sample_count = 0
    if sample_csv and total > 0:
        df_s = df.copy()
        df_s["stratum"] = (
            df_s["assigned_category"].fillna("Unclassified").astype(str)
            + ":"
            + df_s[code_col].fillna("UNKNOWN").astype(str)
        )
        sample_n = calculate_sample_size(len(df_s))
        sampled = draw_stratified_sample(df_s, target_n=sample_n, strata_col="stratum")
        sampled["human_verified_route"] = ""
        sampled["is_correct"] = ""
        sampled.to_csv(sample_csv, index=False, encoding="utf-8")
        sample_count = len(sampled)

    # Optional upload to S3 export bucket
    uploaded: List[str] = []
    if s3_bucket and s3_client is not None:
        prefix = s3_prefix.strip("/")
        targets = [(output_csv, os.path.basename(output_csv))]
        if excel_written:
            targets.append((output_excel, os.path.basename(output_excel)))
        if sample_csv and os.path.exists(sample_csv):
            targets.append((sample_csv, os.path.basename(sample_csv)))
        for local_f, fname in targets:
            key = f"{prefix}/{run_id}/{fname}" if prefix else f"{run_id}/{fname}"
            s3_client.upload_file(
                local_f, s3_bucket, key, ExtraArgs={"ServerSideEncryption": "AES256"}
            )
            uploaded.append(f"s3://{s3_bucket}/{key}")

    _emit_stage_progress(
        run_id,
        "export_excel",
        {"exported_count": total},
        progress_store=progress_store,
        ledger_store=ledger_store,
        status="EXPORTED",
    )
    if progress_store is not None:
        progress_snapshot = progress_store.aggregate_progress(run_id)
    else:
        progress_snapshot = ledger_store.get_run_progress(run_id)
    progress_file = os.path.join(
        os.path.dirname(os.path.abspath(output_csv)), "overall_progress.json"
    )
    progress_uri = write_overall_progress_file(
        progress_snapshot,
        progress_file,
        s3_bucket=s3_bucket,
        s3_client=s3_client,
    )
    if s3_bucket and progress_uri.startswith("s3://"):
        uploaded.append(progress_uri)

    return {
        "run_id": run_id,
        "total_exported": total,
        "pending_hitl": len(df_manual),
        "sample_count": sample_count,
        "output_excel": output_excel if excel_written else None,
        "output_csv": output_csv,
        "overall_progress_file": progress_file,
        "uploaded_s3": uploaded,
    }
