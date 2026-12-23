"""Shared helpers for Option 2 Split Pipeline Stages."""

from __future__ import annotations

import os
import tempfile
from typing import Any, Dict, Optional, Tuple

from document_classification.storage.ledger import LedgerStore
from document_classification.storage.progress import ProgressEventStore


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




def _sidecar_to_ledger_record(sc: Dict[str, Any], sidecar_uri: str) -> Dict[str, Any]:
    clf = sc.get("classification", {})
    ext = sc.get("extraction", {})
    ent = sc.get("entities", {})
    ocr = sc.get("ocr", {})
    hitl = sc.get("hitl", {})
    pii = sc.get("pii") or {}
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
        "has_pii": bool(pii.get("has_pii", False)),
        "pii_types": ", ".join(pii.get("types") or []),
        "simhash64": sc.get("simhash64"),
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


