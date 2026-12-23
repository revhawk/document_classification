"""Stage 1: Triage & Extract Lambda (Fast Track — 200+ concurrent Lambdas)."""

from __future__ import annotations

import asyncio
import os
import time
from typing import Any, Dict, List, Optional, Tuple

from document_classification.ingestion.entity_extractor import extract_deterministic_entities
from document_classification.ingestion.extractor import (
    compute_sha256,
    extract_document_signature,
    extract_parent_folder_tokens,
)
from document_classification.ingestion.ocr_hooks import StubOCRHook
from document_classification.ingestion.simhash import compute_simhash64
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
    compute_file_id,
    detect_pii_summary,
    new_sidecar,
    redact_pii_text,
)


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

            pii_summary = detect_pii_summary(sig["text_snippet"])
            simhash64 = compute_simhash64(sig["text_snippet"]) if sig["text_snippet"] else None
            folder_tokens = extract_parent_folder_tokens(logical_source) or sig.get("parent_folder_tokens", [])
            raw_meta = sig.get("doc_metadata") or {}
            safe_meta = (
                {k: redact_pii_text(str(v)) for k, v in raw_meta.items()}
                if redact_pii
                else dict(raw_meta)
            )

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

            sc["simhash64"] = simhash64
            sc["pii"] = pii_summary
            sc["extraction"] = {
                "triage_status": triage_status,
                "mime_type": sig["mime_type"],
                "title": redact_pii_text(sig["title"]) if redact_pii else sig["title"],
                "top_heading": redact_pii_text(sig["top_heading"]) if redact_pii else sig["top_heading"],
                "parent_folder_tokens": folder_tokens,
                "doc_metadata": safe_meta,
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


