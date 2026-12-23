"""Stage 3: Classify Lambda (Stage-0 Rules + SimHash Clustering + Micro-Batched Bedrock + AIMD)."""

from __future__ import annotations

import asyncio
import json
import time
from typing import Any, Dict, List, Optional, Tuple

from document_classification.classification.backends import (
    ClassificationDecision,
    ClassifierBackend,
)
from document_classification.classification.catalog import (
    _match_deterministic_rule,
    resolve_target_path,
)
from document_classification.classification.microbatch import (
    AdaptiveRateLimiter,
    limiter_slot,
)
from document_classification.ingestion.entity_extractor import (
    combine_weighted_confidence,
    compute_entity_match_score,
    flatten_leaf_taxonomy,
    merge_entities,
)
from document_classification.ingestion.simhash import cluster_near_duplicates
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


def _build_doc_evidence(sc: Dict[str, Any], det_entities: Dict[str, Any]) -> str:
    """Build rich classification evidence including free on-disk folder path & embedded metadata."""
    ext_info = sc.get("extraction", {})
    title = ext_info.get("title", "")
    top_heading = ext_info.get("top_heading", "")
    snippet = ext_info.get("snippet", "")
    folder_tokens = ext_info.get("parent_folder_tokens") or []
    doc_meta = ext_info.get("doc_metadata") or {}

    lines = [
        f"File Name: {sc['file_name']}",
        f"Format: {sc['format_ext']}",
    ]
    if folder_tokens:
        lines.append(f"Parent Folder Path: {' / '.join(str(t) for t in folder_tokens)}")
    if doc_meta:
        lines.append(f"Embedded Metadata: {json.dumps(doc_meta, ensure_ascii=False)}")
    lines.append(f"Document Title: {title or 'N/A'}")
    lines.append(f"Top Heading: {top_heading or 'N/A'}")
    lines.append(f"Pre-Extracted Entities: {json.dumps(det_entities, ensure_ascii=False)}")
    lines.append(f"Content Snippet:\n{snippet}")
    return "\n".join(lines)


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
    """Classify a batch of triaged sidecars with SimHash clustering, micro-batching & AIMD."""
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

    enable_simhash = bool(settings.get("enable_simhash_clustering", True))
    simhash_max_hamming = int(settings.get("simhash_max_hamming", 4))
    micro_batch_size = max(1, int(settings.get("micro_batch_size", 5)))
    micro_batch_max_chars = int(settings.get("micro_batch_max_chars", 1_600))

    leaves = flatten_leaf_taxonomy(taxonomy)
    leaf_criteria = {
        route_key: f"{meta['document_description']} (Expected fields: {', '.join(meta['expected_entities'].keys()) or 'general'})"
        for route_key, meta in leaves.items()
    }
    classify_instructions = (
        "Select the single best leaf folder route (`Domain/SubDomain/Leaf`) "
        "matching the document description, and extract key structured fields."
    )

    limiter = AdaptiveRateLimiter(
        initial_limit=max(1, internal_concurrency),
        min_limit=max(1, min(2, internal_concurrency)),
        max_limit=max(internal_concurrency, 20),
    )

    records_to_write: List[Dict[str, Any]] = []
    deltas: Dict[str, int] = {
        "classified_count": 0,
        "auto_apply_count": 0,
        "review_ambiguous_count": 0,
        "new_category_count": 0,
        "unreadable_count": 0,
        "error_count": 0,
        "stage0_saved_count": 0,
        "simhash_saved_count": 0,
    }

    def _add_deltas(d: Dict[str, int]) -> None:
        for k, v in d.items():
            deltas[k] = deltas.get(k, 0) + v

    # --- Phase 1: Load sidecars, handle zero-waste restarts & Stage-0 deterministic rules ---
    pending_llm: List[Dict[str, Any]] = []

    for item in items:
        if item.get("skip_classify"):
            continue
        file_id = str(item["file_id"])
        sc = await asyncio.to_thread(sidecar_store.get, file_id)
        if not sc:
            continue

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
                    resumed_d: Dict[str, int] = {"classified_count": 1}
                    if ac == "AUTO_APPLY":
                        resumed_d["auto_apply_count"] = 1
                    elif ac == "REVIEW_AMBIGUOUS":
                        resumed_d["review_ambiguous_count"] = 1
                    elif ac == "NEW_CATEGORY_CANDIDATE":
                        resumed_d["new_category_count"] = 1
                    elif ac == "UNREADABLE_SOURCE":
                        resumed_d["unreadable_count"] = 1
                    elif ac == "PROCESSING_ERROR":
                        resumed_d["error_count"] = 1
                    _add_deltas(resumed_d)
            continue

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
            records_to_write.append(_sidecar_to_ledger_record(sc, uri))
            _add_deltas({"classified_count": 1, "auto_apply_count": 1, "stage0_saved_count": 1})
            continue

        pending_llm.append(
            {
                "file_id": file_id,
                "sc": sc,
                "det_entities": det_entities,
                "evidence": _build_doc_evidence(sc, det_entities),
                "simhash64": sc.get("simhash64"),
                "t0": t0,
            }
        )

    # --- Phase 2: SimHash Near-Duplicate / Template Clustering (ADR-015) ---
    if enable_simhash and len(pending_llm) > 1:
        cluster_map = cluster_near_duplicates(
            [(p["file_id"], p["simhash64"]) for p in pending_llm],
            max_hamming=simhash_max_hamming,
        )
    else:
        cluster_map = {p["file_id"]: p["file_id"] for p in pending_llm}

    canonical_items = [p for p in pending_llm if cluster_map[p["file_id"]] == p["file_id"]]
    sibling_items = [p for p in pending_llm if cluster_map[p["file_id"]] != p["file_id"]]

    # --- Phase 3: Classify Canonical Reps via Micro-Batching + AIMD Rate Limiter ---
    decisions: Dict[str, ClassificationDecision] = {}
    errors: Dict[str, Exception] = {}

    batch_fn = getattr(classifier, "classify_batch", None)
    has_batch_api = callable(batch_fn)
    short_reps = [
        p
        for p in canonical_items
        if has_batch_api and micro_batch_size > 1 and len(p["evidence"]) <= micro_batch_max_chars
    ]
    single_reps = [p for p in canonical_items if p not in short_reps]

    async def _run_micro_batch(chunk: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Run one packed Bedrock/Mock micro-batch; return any missing items for single fallback."""
        if not callable(batch_fn):
            return chunk
        docs = [(p["file_id"], p["evidence"]) for p in chunk]
        async with limiter_slot(limiter):
            try:
                batch_res = await batch_fn(
                    documents=docs,
                    instructions=classify_instructions,
                    criteria=leaf_criteria,
                    evaluate_readability=True,
                    evaluate_in_scope=True,
                )
            except Exception:
                # Safe fallback: retry each doc individually
                return chunk

        missing: List[Dict[str, Any]] = []
        for p in chunk:
            fid = p["file_id"]
            if fid in batch_res:
                decisions[fid] = batch_res[fid]
            else:
                missing.append(p)
        return missing

    if short_reps:
        mb_chunks = [
            short_reps[i : i + micro_batch_size]
            for i in range(0, len(short_reps), micro_batch_size)
        ]
        fallback_lists = await asyncio.gather(*(_run_micro_batch(c) for c in mb_chunks))
        for fl in fallback_lists:
            single_reps.extend(fl)

    async def _run_single(p: Dict[str, Any]) -> None:
        fid = p["file_id"]
        async with limiter_slot(limiter):
            try:
                decisions[fid] = await classifier.classify(
                    document_state=p["evidence"],
                    instructions=classify_instructions,
                    criteria=leaf_criteria,
                    evaluate_readability=True,
                    evaluate_in_scope=True,
                )
            except Exception as exc:
                errors[fid] = exc

    if single_reps:
        await asyncio.gather(*(_run_single(p) for p in single_reps))

    # Optional borderline escalation for canonical reps (zero quality loss!)
    async def _maybe_escalate(p: Dict[str, Any]) -> None:
        fid = p["file_id"]
        dec = decisions.get(fid)
        if (
            escalation_classifier is None
            or dec is None
            or dec.is_readable < readability_threshold
            or dec.in_scope < in_scope_threshold
            or not (review_threshold <= dec.confidence < auto_apply_threshold)
        ):
            return
        async with limiter_slot(limiter):
            try:
                decisions[fid] = await escalation_classifier.classify(
                    document_state=p["evidence"],
                    instructions=(
                        "Borderline document escalated for high-precision leaf classification "
                        "and structured entity extraction."
                    ),
                    criteria=leaf_criteria,
                    evaluate_readability=True,
                    evaluate_in_scope=True,
                )
            except Exception:
                pass

    if escalation_classifier is not None and canonical_items:
        await asyncio.gather(*(_maybe_escalate(p) for p in canonical_items))

    # --- Phase 4: Finalize Canonical Reps & Propagate to SimHash Template Siblings ---
    async def _finalize_item(
        p: Dict[str, Any], *, canonical_id: Optional[str] = None
    ) -> Tuple[Dict[str, Any], Dict[str, int]]:
        fid = p["file_id"]
        sc = p["sc"]
        det_entities = p["det_entities"]
        t0 = p["t0"]
        lookup_id = canonical_id or fid

        if lookup_id in errors or lookup_id not in decisions:
            exc = errors.get(lookup_id) or RuntimeError("Classifier returned no decision.")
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
            rec = _sidecar_to_ledger_record(sc, uri)
            rec["error_log"] = str(exc)
            return rec, {"error_count": 1}

        decision = decisions[lookup_id]
        is_sibling = canonical_id is not None

        # Siblings keep their OWN deterministic entities (never copy counterparty/dates from rep!)
        merged_entities = (
            det_entities
            if is_sibling
            else merge_entities(det_entities, decision.extracted_entities, redact_pii=redact_pii)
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

        if decision.is_readable < readability_threshold:
            action_code = "UNREADABLE_SOURCE"
            assigned_cat = "UNREADABLE"
            computed_route = "_unreadable"
            target_path = "N/A - UNREADABLE CONTENT"
            final_weighted = 0.0
            local_deltas: Dict[str, int] = {"classified_count": 1, "unreadable_count": 1}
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
            computed_route = (
                "/".join(route_parts[:-1] + ["_manual_review"])
                if len(route_parts) > 1
                else "_manual_review"
            )
            target_path = resolve_target_path(taxonomy, computed_route.split("/"))
            final_weighted = weighted_conf
            local_deltas = {"classified_count": 1, "review_ambiguous_count": 1}
        else:
            action_code = "AUTO_APPLY"
            assigned_cat = selected_leaf
            computed_route = selected_leaf
            target_path = leaf_meta.get("target_path") or resolve_target_path(
                taxonomy, selected_leaf.split("/")
            )
            final_weighted = weighted_conf
            local_deltas = {"classified_count": 1, "auto_apply_count": 1}

        if is_sibling:
            local_deltas["simhash_saved_count"] = 1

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
            "classification_source": (
                f"simhash_template:{canonical_id}" if is_sibling else decision.model_used
            ),
            "reasoning": (
                f"Near-duplicate template sibling of file_id={canonical_id} (zero LLM cost). {decision.reasoning}"
                if is_sibling
                else decision.reasoning
            ),
        }
        sc["hitl"]["status"] = (
            "PENDING"
            if action_code in ("REVIEW_AMBIGUOUS", "NEW_CATEGORY_CANDIDATE")
            else "NOT_REQUIRED"
        )
        sc["telemetry"]["classify_ms"] = int((time.perf_counter() - t0) * 1000)
        sc["telemetry"]["input_tokens"] = 0 if is_sibling else decision.input_tokens
        sc["telemetry"]["output_tokens"] = 0 if is_sibling else decision.output_tokens
        sc["telemetry"]["cache_read_tokens"] = 0 if is_sibling else decision.cache_read_tokens

        advance_sidecar_stage(sc, "CLASSIFIED", note=action_code)
        uri = await asyncio.to_thread(sidecar_store.put, sc)
        return _sidecar_to_ledger_record(sc, uri), local_deltas

    finalize_tasks = [
        _finalize_item(p, canonical_id=None) for p in canonical_items
    ] + [
        _finalize_item(p, canonical_id=cluster_map[p["file_id"]]) for p in sibling_items
    ]
    if finalize_tasks:
        finalized = await asyncio.gather(*finalize_tasks)
        for rec, d in finalized:
            records_to_write.append(rec)
            _add_deltas(d)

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
        "throttle_events": limiter.throttle_events,
    }
