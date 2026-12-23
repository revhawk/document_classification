"""Stage 3: Classify Lambda (Stage-0 Rules + Single-Pass Bedrock + Entity Weighting)."""

from __future__ import annotations

import asyncio
import json
import time
from typing import Any, Dict, List, Optional, Tuple

from document_classification.classification.backends import ClassifierBackend
from document_classification.classification.catalog import (
    _match_deterministic_rule,
    resolve_target_path,
)
from document_classification.ingestion.entity_extractor import (
    combine_weighted_confidence,
    compute_entity_match_score,
    flatten_leaf_taxonomy,
    merge_entities,
)
from document_classification.pipeline.stages.common import (
    _emit_stage_progress,
    _sidecar_to_ledger_record,
)
from document_classification.storage.ledger import LedgerStore
from document_classification.storage.progress import ProgressEventStore
from document_classification.storage.sidecar import (
    SidecarStore,
    advance_sidecar_stage,
    can_skip_stage,
)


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


