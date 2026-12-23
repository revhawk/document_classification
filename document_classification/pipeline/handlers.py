"""AWS Lambda Container Entrypoints for Option 2 Split Workflow.

All 5 handlers run from the SAME `uv` container image (different CMD/Handler override):
  1. lambdas.handlers.triage_extract_handler
  2. lambdas.handlers.ocr_handler
  3. lambdas.handlers.classify_handler
  4. lambdas.handlers.export_excel_handler
  5. lambdas.handlers.hitl_api_handler

Strictly pinned to ONE UK/Ireland AWS region (`eu-west-2` OR `eu-west-1`).
"""

from __future__ import annotations

import asyncio
import json
import os
import tempfile
from typing import Any, Dict

from document_classification.classification.classifier_chain import (
    build_classifier_backend,
    load_catalog,
    resolve_pinned_region,
    resolve_target_path,
)
from document_classification.hitl.app import _DASHBOARD_HTML
from document_classification.ingestion.entity_extractor import flatten_leaf_taxonomy
from document_classification.pipeline.pipeline_ops import (
    run_classify_batch,
    run_export_excel,
    run_ocr_batch,
    run_triage_extract_batch,
)
from document_classification.storage.ledger import DynamoDBLedgerStore, SQLiteLedgerStore
from document_classification.storage.progress import (
    LocalProgressEventStore,
    S3ProgressEventStore,
)
from document_classification.storage.sidecar import LocalSidecarStore, S3SidecarStore, advance_sidecar_stage


def _build_runtime_deps():
    catalog_path = os.getenv("CATALOG_PATH", "routing.catalog.yaml")
    catalog = load_catalog(catalog_path)
    loc = catalog.get("aws_locality", {})
    allowed = loc.get("allowed_regions", ["eu-west-2", "eu-west-1"])
    region = resolve_pinned_region(catalog, region_override=os.getenv("AWS_REGION"))

    work_bucket = os.getenv("WORK_S3_BUCKET", "")
    ddb_table = os.getenv("DYNAMODB_TABLE", "")

    if work_bucket:
        import boto3
        from botocore.config import Config

        s3_client = boto3.client(
            "s3",
            region_name=region,
            config=Config(max_pool_connections=32, retries={"max_attempts": 4, "mode": "adaptive"}),
        )
        sidecar_store = S3SidecarStore(
            work_bucket,
            region=region,
            compressed=bool(catalog.get("settings", {}).get("compress_sidecars", True)),
            allowed_regions=allowed,
            client=s3_client,
        )
        progress_store = S3ProgressEventStore(work_bucket, s3_client=s3_client)
    else:
        s3_client = None
        local_work = os.getenv("LOCAL_WORK_DIR", os.path.join(tempfile.gettempdir(), "work"))
        sidecar_store = LocalSidecarStore(local_work)
        progress_store = LocalProgressEventStore(local_work)

    if ddb_table:
        ledger_store = DynamoDBLedgerStore(ddb_table, region=region, allowed_regions=allowed)
    else:
        default_db = os.path.join(tempfile.gettempdir(), "work", "doc_ledger.db")
        ledger_store = SQLiteLedgerStore(os.getenv("LOCAL_DB_PATH", default_db))

    return catalog, region, s3_client, sidecar_store, ledger_store, progress_store


def triage_extract_handler(event: Dict[str, Any], context: Any = None) -> Dict[str, Any]:
    """Step Functions Stage 1: Triage & Extract batch of up to 50 S3 objects."""
    catalog, _region, s3_client, sidecar_store, ledger_store, progress_store = _build_runtime_deps()
    run_id = str(event.get("run_id") or os.getenv("RUN_ID", "default-run"))
    items = event.get("Items") or event.get("batch_items") or []
    return asyncio.run(
        run_triage_extract_batch(
            items,
            run_id=run_id,
            catalog=catalog,
            sidecar_store=sidecar_store,
            ledger_store=ledger_store,
            progress_store=progress_store,
            s3_client=s3_client,
            reclassify_only=bool(event.get("reclassify_only", False)),
        )
    )


def ocr_handler(event: Dict[str, Any], context: Any = None) -> Dict[str, Any]:
    """Step Functions Stage 2: OCR ONLY scanned PDFs in the batch."""
    catalog, _region, s3_client, sidecar_store, ledger_store, progress_store = _build_runtime_deps()
    return asyncio.run(
        run_ocr_batch(
            event,
            catalog=catalog,
            sidecar_store=sidecar_store,
            ledger_store=ledger_store,
            progress_store=progress_store,
            s3_client=s3_client,
        )
    )


def classify_handler(event: Dict[str, Any], context: Any = None) -> Dict[str, Any]:
    """Step Functions Stage 3: Stage-0 rules + Single-pass Bedrock + Entity Weighting."""
    catalog, region, _s3, sidecar_store, ledger_store, progress_store = _build_runtime_deps()
    loc = catalog.get("aws_locality", {})
    classifier = build_classifier_backend(catalog, region_override=region)
    esc_clf = (
        build_classifier_backend(
            catalog,
            region_override=region,
            model_id_override=loc.get("escalation_model_id"),
        )
        if loc.get("enable_borderline_escalation") and loc.get("escalation_model_id")
        else None
    )
    return asyncio.run(
        run_classify_batch(
            event,
            catalog=catalog,
            sidecar_store=sidecar_store,
            ledger_store=ledger_store,
            classifier=classifier,
            progress_store=progress_store,
            escalation_classifier=esc_clf,
        )
    )


def export_excel_handler(event: Dict[str, Any], context: Any = None) -> Dict[str, Any]:
    """Step Functions Stage 4: Export Final Approved Excel Manifest + Cochran Sample to S3."""
    _catalog, _region, s3_client, _sidecar, ledger_store, progress_store = _build_runtime_deps()
    run_id = str(
        event.get("run_id")
        or progress_store.latest_run_id()
        or ledger_store.get_latest_run_id()
        or "default-run"
    )
    work_bucket = os.getenv("WORK_S3_BUCKET") or None
    out_dir = os.path.join(tempfile.gettempdir(), "exports")
    os.makedirs(out_dir, exist_ok=True)
    return run_export_excel(
        run_id=run_id,
        ledger_store=ledger_store,
        progress_store=progress_store,
        output_excel=os.path.join(out_dir, "remediation_manifest.xlsx"),
        output_csv=os.path.join(out_dir, "remediation_manifest.csv"),
        sample_csv=os.path.join(out_dir, "verification_sample.csv"),
        s3_bucket=work_bucket,
        s3_prefix="exports",
        s3_client=s3_client,
    )


def hitl_api_handler(event: Dict[str, Any], context: Any = None) -> Dict[str, Any]:
    """Serverless API Gateway / Function URL handler for Web HITL Dashboard & Progress API."""
    catalog, _region, s3_client, sidecar_store, ledger_store, progress_store = _build_runtime_deps()
    taxonomy = catalog["taxonomy"]

    method = (
        event.get("httpMethod")
        or event.get("requestContext", {}).get("http", {}).get("method")
        or "GET"
    ).upper()
    path = event.get("rawPath") or event.get("path") or "/api/progress"
    params = event.get("queryStringParameters") or {}
    raw_body = event.get("body") or "{}"
    body = json.loads(raw_body) if isinstance(raw_body, str) else dict(raw_body)

    def _resp(status: int, payload: Any) -> Dict[str, Any]:
        return {
            "statusCode": status,
            "headers": {"Content-Type": "application/json"},
            "body": json.dumps(payload, ensure_ascii=False),
        }

    if method == "GET" and path in ("/", "/index.html"):
        return {
            "statusCode": 200,
            "headers": {"Content-Type": "text/html; charset=utf-8"},
            "body": _DASHBOARD_HTML,
        }

    if method == "GET" and path.endswith("/api/taxonomy"):
        return _resp(200, {"routes": sorted(flatten_leaf_taxonomy(taxonomy).keys())})

    if method == "GET" and path.endswith("/api/progress"):
        run_id = (
            params.get("run_id")
            or progress_store.latest_run_id()
            or ledger_store.get_latest_run_id()
            or "default-run"
        )
        ev_snap = progress_store.aggregate_progress(run_id)
        if ev_snap.get("event_files_count", 0) > 0 or ev_snap.get("total_discovered", 0) > 0:
            return _resp(200, ev_snap)
        return _resp(200, ledger_store.get_run_progress(run_id))

    if method == "GET" and path.endswith("/api/queue"):
        limit = max(1, min(1000, int(params.get("limit", 100))))
        offset = max(0, int(params.get("offset", 0)))
        search_q = str(params.get("q") or "").strip().lower()
        action_filter = str(params.get("action") or "").strip()
        codes = (
            [action_filter]
            if action_filter in ("REVIEW_AMBIGUOUS", "NEW_CATEGORY_CANDIDATE")
            else ["REVIEW_AMBIGUOUS", "NEW_CATEGORY_CANDIDATE"]
        )
        all_items = ledger_store.query_by_action_codes(codes, limit=max(5000, offset + limit))
        if search_q:
            all_items = [
                it
                for it in all_items
                if search_q in str(it.get("file_name") or "").lower()
                or search_q in str(it.get("assigned_category") or "").lower()
                or search_q in str(it.get("source_path") or "").lower()
            ]
        page_items = all_items[offset : offset + limit]
        return _resp(
            200,
            {
                "count": len(page_items),
                "total_matched": len(all_items),
                "offset": offset,
                "limit": limit,
                "items": page_items,
            },
        )

    if method == "GET" and "/api/sidecar/" in path:
        file_id = path.rsplit("/api/sidecar/", 1)[-1].strip("/")
        sc = sidecar_store.get(file_id)
        return _resp(200, sc) if sc else _resp(404, {"error": f"Sidecar '{file_id}' not found"})

    if method == "POST" and path.endswith("/api/review"):
        file_ids = body.get("file_ids") or ([body["file_id"]] if body.get("file_id") else [])
        decision_route = str(body.get("final_route") or "").strip()
        reviewer = str(body.get("reviewer") or "hitl_reviewer").strip()
        reason = str(body.get("override_reason") or "").strip()
        action_override = str(body.get("final_action_code") or "HITL_APPROVED").strip()

        updated = []
        for fid in file_ids:
            target = (
                resolve_target_path(taxonomy, decision_route.split("/"))
                if decision_route and not decision_route.startswith("_")
                else ("N/A - UNREADABLE CONTENT" if action_override == "UNREADABLE_SOURCE" else "/archive/unclassified_review/")
            )
            rec = ledger_store.record_hitl_decision(
                str(fid),
                status="APPROVED" if action_override == "HITL_APPROVED" else action_override,
                reviewer=reviewer,
                final_route=decision_route or "_unclassified",
                final_target_path=target,
                final_action_code=action_override,
                override_reason=reason,
            )
            sc = sidecar_store.get(str(fid))
            if sc:
                sc["hitl"] = {
                    "status": "APPROVED" if action_override == "HITL_APPROVED" else action_override,
                    "reviewer": reviewer,
                    "override_route": decision_route,
                    "override_target_path": target,
                    "override_reason": reason,
                }
                advance_sidecar_stage(sc, "HITL_APPROVED", note=f"by:{reviewer}")
                sidecar_store.put(sc)
            if rec:
                updated.append(rec)
        if updated:
            active_run = (
                progress_store.latest_run_id()
                or ledger_store.get_latest_run_id()
                or "default-run"
            )
            progress_store.emit_event(
                active_run,
                "hitl_review",
                {"hitl_reviewed_count": len(updated)},
            )
        return _resp(200, {"updated_count": len(updated), "items": updated})

    if method == "POST" and path.endswith("/api/export"):
        run_id = (
            body.get("run_id")
            or progress_store.latest_run_id()
            or ledger_store.get_latest_run_id()
            or "default-run"
        )
        result = export_excel_handler({"run_id": run_id})
        return _resp(200, result)

    return _resp(404, {"error": f"Unsupported route: {method} {path}"})
