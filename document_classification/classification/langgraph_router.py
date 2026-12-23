"""Resumable SQLite StateStore & 3-Stage LangGraph Classification Router."""

from __future__ import annotations

import asyncio
import json
import os
import sqlite3
from typing import Any, Dict, List, Optional, TypedDict

from langgraph.graph import END, StateGraph

from document_classification.classification.backends import (
    ClassifierBackend,
    resolve_pinned_region,
)
from document_classification.classification.catalog import (
    _extract_criteria,
    _match_deterministic_rule,
    resolve_target_path,
)
from document_classification.ingestion.extractor import compute_sha256, extract_document_signature
from document_classification.ingestion.ocr_hooks import OCRHook, build_ocr_hook


class StateStore:
    """Thread-safe SQLite WAL ledger for idempotency, SHA-256 dedup, and routing results."""

    def __init__(self, db_path: str) -> None:
        self.db_path = db_path
        self.init_db()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, timeout=30.0)
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA busy_timeout=15000;")
        return conn

    def init_db(self) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS processed_files (
                    idempotency_key TEXT PRIMARY KEY,
                    source_path TEXT NOT NULL,
                    file_name TEXT NOT NULL,
                    sha256 TEXT NOT NULL,
                    status TEXT NOT NULL,
                    processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS routing_results (
                    source_path TEXT PRIMARY KEY,
                    file_name TEXT NOT NULL,
                    sha256 TEXT,
                    idempotency_key TEXT,
                    file_size INTEGER DEFAULT 0,
                    format_ext TEXT,
                    mime_type TEXT,
                    triage_status TEXT,
                    ocr_engine TEXT,
                    is_duplicate INTEGER DEFAULT 0,
                    assigned_category TEXT,
                    computed_route TEXT,
                    target_path TEXT,
                    action_code TEXT,
                    confidence_score REAL DEFAULT 0.0,
                    runner_up_category TEXT,
                    runner_up_score REAL,
                    margin REAL,
                    readability_score REAL,
                    in_scope_score REAL,
                    level_1_choice TEXT,
                    level_1_conf REAL,
                    level_2_choice TEXT,
                    level_2_conf REAL,
                    level_3_choice TEXT,
                    level_3_conf REAL,
                    classification_source TEXT,
                    reasoning TEXT,
                    error_log TEXT,
                    processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
                """
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_routing_sha256 ON routing_results(sha256);"
            )
            conn.commit()

    def is_processed(self, idempotency_key: str) -> bool:
        with self._connect() as conn:
            cur = conn.execute(
                "SELECT 1 FROM processed_files WHERE idempotency_key = ?", (idempotency_key,)
            )
            return cur.fetchone() is not None

    def lookup_reusable_by_sha256(self, sha256: str) -> Optional[Dict[str, Any]]:
        """Return a prior completed classification for an exact content duplicate."""
        with self._connect() as conn:
            conn.row_factory = sqlite3.Row
            cur = conn.execute(
                """
                SELECT * FROM routing_results
                WHERE sha256 = ?
                  AND action_code IN ('AUTO_APPLY', 'REVIEW_AMBIGUOUS', 'NEW_CATEGORY_CANDIDATE')
                LIMIT 1
                """,
                (sha256,),
            )
            row = cur.fetchone()
            return dict(row) if row else None

    def save_result(self, state: "ClassifierState") -> None:
        route_str = "/".join(state.get("route_path", []))
        with self._connect() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO routing_results (
                    source_path, file_name, sha256, idempotency_key, file_size, format_ext,
                    mime_type, triage_status, ocr_engine, is_duplicate, assigned_category,
                    computed_route, target_path, action_code, confidence_score,
                    runner_up_category, runner_up_score, margin, readability_score,
                    in_scope_score, level_1_choice, level_1_conf, level_2_choice,
                    level_2_conf, level_3_choice, level_3_conf, classification_source,
                    reasoning, error_log
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    state["file_path"],
                    state["file_name"],
                    state.get("sha256"),
                    state.get("idempotency_key"),
                    state.get("file_size", 0),
                    state.get("format_ext"),
                    state.get("mime_type"),
                    state.get("triage_status"),
                    state.get("ocr_engine"),
                    1 if state.get("is_duplicate") else 0,
                    state.get("assigned_category"),
                    route_str,
                    state.get("target_path"),
                    state.get("action_code"),
                    state.get("confidence_score", 0.0),
                    state.get("runner_up_category"),
                    state.get("runner_up_score"),
                    state.get("margin"),
                    state.get("readability_score"),
                    state.get("in_scope_score"),
                    state.get("level_1_choice"),
                    state.get("level_1_conf"),
                    state.get("level_2_choice"),
                    state.get("level_2_conf"),
                    state.get("level_3_choice"),
                    state.get("level_3_conf"),
                    state.get("classification_source"),
                    state.get("reasoning"),
                    state.get("error_log"),
                ),
            )
            if state.get("idempotency_key"):
                conn.execute(
                    """
                    INSERT OR REPLACE INTO processed_files
                    (idempotency_key, source_path, file_name, sha256, status)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (
                        state["idempotency_key"],
                        state["file_path"],
                        state["file_name"],
                        state.get("sha256") or "",
                        state.get("action_code") or "PROCESSED",
                    ),
                )
            conn.commit()


# ==============================================================================
# LangGraph State & 3-Stage Hierarchical Workflow
# ==============================================================================
class ClassifierState(TypedDict, total=False):
    file_path: str
    file_name: str
    file_size: int
    format_ext: str
    mime_type: str
    sha256: Optional[str]
    idempotency_key: Optional[str]
    is_duplicate: bool
    skipped_already_processed: bool
    triage_status: str
    ocr_engine: Optional[str]
    title: str
    top_heading: str
    extracted_text: Optional[str]
    route_path: List[str]
    assigned_category: str
    target_path: str
    action_code: str
    confidence_score: float
    runner_up_category: Optional[str]
    runner_up_score: Optional[float]
    margin: Optional[float]
    readability_score: Optional[float]
    in_scope_score: Optional[float]
    level_1_choice: Optional[str]
    level_1_conf: Optional[float]
    level_2_choice: Optional[str]
    level_2_conf: Optional[float]
    level_3_choice: Optional[str]
    level_3_conf: Optional[float]
    classification_source: str
    reasoning: str
    error_log: Optional[str]


def _format_document_evidence(state: ClassifierState) -> str:
    return (
        f"File Name: {state.get('file_name', 'N/A')}\n"
        f"Format: {state.get('format_ext', 'N/A')}\n"
        f"Document Title: {state.get('title') or 'N/A'}\n"
        f"Top Heading: {state.get('top_heading') or 'N/A'}\n"
        f"Extracted Content Snippet:\n{state.get('extracted_text') or ''}"
    )



def build_classification_graph(
    catalog: Dict[str, Any],
    *,
    classifier: ClassifierBackend,
    state_store: StateStore,
    ocr_hook: Optional[OCRHook] = None,
    dry_run: bool = False,
    dry_run_manifest_path: str = "dry_run_manifest.jsonl",
):
    """Compile the 3-stage LangGraph document classification workflow."""
    settings = catalog.get("settings", {})
    taxonomy = catalog["taxonomy"]
    rules = catalog.get("deterministic_rules", [])
    loc = catalog.get("aws_locality", {})

    min_file_bytes = int(settings.get("min_file_bytes", 128))
    extract_max_bytes = int(settings.get("extract_max_bytes", 5_242_880))
    min_text_chars = int(settings.get("min_text_chars", 20))
    max_text_chars = int(settings.get("max_text_chars", 12_000))
    pdf_max_pages = int(settings.get("pdf_max_pages_to_scan", 5))
    auto_apply_threshold = float(settings.get("auto_apply_threshold", 0.85))
    review_threshold = float(settings.get("review_threshold", 0.60))
    readability_threshold = float(settings.get("readability_threshold", 0.40))
    min_margin_threshold = float(settings.get("min_margin_threshold", 0.15))
    in_scope_threshold = float(settings.get("in_scope_threshold", 0.45))

    pinned_region = resolve_pinned_region(catalog)
    resolved_ocr_hook = ocr_hook or build_ocr_hook(
        loc.get("ocr_backend", "stub"),
        region=pinned_region,
        pinned_region=pinned_region,
        allowed_regions=loc.get("allowed_regions", ["eu-west-2", "eu-west-1"]),
    )
    manifest_lock = asyncio.Lock()

    # --- Node 1: Size Guardrail (Zero-Cost) ---
    async def check_size_node(state: ClassifierState) -> Dict[str, Any]:
        file_path = state["file_path"]
        ext = os.path.splitext(file_path)[1].lower()
        try:
            file_size = await asyncio.to_thread(os.path.getsize, file_path)
        except OSError as exc:
            return {
                "file_size": 0,
                "format_ext": ext,
                "triage_status": "corrupt",
                "assigned_category": "UNREADABLE",
                "route_path": ["_unreadable"],
                "target_path": resolve_target_path(taxonomy, ["_unreadable"]),
                "action_code": "UNREADABLE_SOURCE",
                "confidence_score": 0.0,
                "classification_source": "guardrail_io",
                "reasoning": f"Unable to stat file: {exc}",
                "error_log": str(exc),
            }

        if file_size < min_file_bytes:
            return {
                "file_size": file_size,
                "format_ext": ext,
                "triage_status": "under_min_bytes",
                "assigned_category": "UNREADABLE",
                "route_path": ["_unreadable"],
                "target_path": resolve_target_path(taxonomy, ["_unreadable"]),
                "action_code": "UNREADABLE_SOURCE",
                "confidence_score": 0.0,
                "classification_source": "guardrail_size",
                "reasoning": f"Zero-cost guardrail: file size ({file_size} B) < {min_file_bytes} B.",
                "error_log": f"under_min_bytes:{file_size}",
            }

        if file_size > extract_max_bytes:
            return {
                "file_size": file_size,
                "format_ext": ext,
                "triage_status": "oversized",
                "assigned_category": "UNREADABLE",
                "route_path": ["_unreadable"],
                "target_path": resolve_target_path(taxonomy, ["_unreadable"]),
                "action_code": "UNREADABLE_SOURCE",
                "confidence_score": 0.0,
                "classification_source": "guardrail_size",
                "reasoning": f"Zero-cost guardrail: file size ({file_size} B) > {extract_max_bytes} B safety cap.",
                "error_log": f"oversized:{file_size}",
            }

        return {"file_size": file_size, "format_ext": ext}

    # --- Node 2: Idempotency & SHA-256 Deduplication (Zero-Cost Reuse) ---
    async def check_idempotency_node(state: ClassifierState) -> Dict[str, Any]:
        file_path = state["file_path"]
        sha = await asyncio.to_thread(compute_sha256, file_path)
        idempotency_key = f"{file_path}:{sha}"

        if await asyncio.to_thread(state_store.is_processed, idempotency_key):
            return {
                "sha256": sha,
                "idempotency_key": idempotency_key,
                "skipped_already_processed": True,
            }

        prior = await asyncio.to_thread(state_store.lookup_reusable_by_sha256, sha)
        if prior:
            route = [seg for seg in (prior.get("computed_route") or "").split("/") if seg]
            return {
                "sha256": sha,
                "idempotency_key": idempotency_key,
                "is_duplicate": True,
                "triage_status": prior.get("triage_status") or "ok",
                "mime_type": prior.get("mime_type") or "",
                "assigned_category": prior.get("assigned_category") or "",
                "route_path": route,
                "target_path": prior.get("target_path") or resolve_target_path(taxonomy, route),
                "action_code": prior.get("action_code") or "REVIEW_AMBIGUOUS",
                "confidence_score": float(prior.get("confidence_score") or 0.0),
                "runner_up_category": prior.get("runner_up_category"),
                "runner_up_score": prior.get("runner_up_score"),
                "margin": prior.get("margin"),
                "readability_score": prior.get("readability_score"),
                "in_scope_score": prior.get("in_scope_score"),
                "level_1_choice": prior.get("level_1_choice"),
                "level_1_conf": prior.get("level_1_conf"),
                "level_2_choice": prior.get("level_2_choice"),
                "level_2_conf": prior.get("level_2_conf"),
                "level_3_choice": prior.get("level_3_choice"),
                "level_3_conf": prior.get("level_3_conf"),
                "classification_source": "dedup_sha256_cache",
                "reasoning": f"Byte-exact duplicate of '{prior['source_path']}' (SHA-256 reused at zero model cost).",
                "error_log": None,
            }

        return {
            "sha256": sha,
            "idempotency_key": idempotency_key,
            "is_duplicate": False,
            "skipped_already_processed": False,
        }

    # --- Node 3: Multi-Format Extraction, Triage & OCR Hook ---
    async def extract_and_triage_node(state: ClassifierState) -> Dict[str, Any]:
        sig = await asyncio.to_thread(
            extract_document_signature,
            state["file_path"],
            min_file_bytes=min_file_bytes,
            max_bytes=extract_max_bytes,
            min_text_chars=min_text_chars,
            max_text_chars=max_text_chars,
            pdf_max_pages=pdf_max_pages,
            ocr_hook=resolved_ocr_hook,
        )

        if sig["is_corrupt_or_empty"]:
            triage = sig["triage_status"]
            target = (
                "N/A - QUEUED FOR UK/IRELAND OCR"
                if triage == "scanned_needs_ocr"
                else "N/A - MANUAL REPAIR OR DECRYPTION REQUIRED"
            )
            return {
                "mime_type": sig["mime_type"],
                "triage_status": triage,
                "ocr_engine": sig["ocr_engine"],
                "assigned_category": "UNREADABLE",
                "route_path": ["_unreadable"],
                "target_path": target,
                "action_code": "UNREADABLE_SOURCE",
                "confidence_score": 0.0,
                "classification_source": f"guardrail_{triage}",
                "reasoning": sig["error_log"] or f"Zero-cost triage stopped file ({triage}).",
                "error_log": sig["error_log"],
            }

        return {
            "mime_type": sig["mime_type"],
            "triage_status": sig["triage_status"],
            "ocr_engine": sig["ocr_engine"],
            "title": sig["title"],
            "top_heading": sig["top_heading"],
            "extracted_text": sig["text_snippet"],
        }

    # --- Node 4: Stage-0 Deterministic Fast-Path Rules ---
    async def stage0_rules_node(state: ClassifierState) -> Dict[str, Any]:
        matched = _match_deterministic_rule(
            rules,
            state.get("title", ""),
            state.get("top_heading", ""),
            state.get("extracted_text") or "",
        )
        if not matched:
            return {}

        route = list(matched["route"])
        return {
            "route_path": route,
            "assigned_category": "/".join(route),
            "target_path": resolve_target_path(taxonomy, route),
            "action_code": "AUTO_APPLY",
            "confidence_score": 1.0,
            "margin": 1.0,
            "readability_score": 1.0,
            "in_scope_score": 1.0,
            "level_1_choice": route[0] if len(route) > 0 else None,
            "level_1_conf": 1.0 if len(route) > 0 else None,
            "level_2_choice": route[1] if len(route) > 1 else None,
            "level_2_conf": 1.0 if len(route) > 1 else None,
            "level_3_choice": route[2] if len(route) > 2 else None,
            "level_3_conf": 1.0 if len(route) > 2 else None,
            "classification_source": f"stage0_rule:{matched.get('name', 'unnamed')}",
            "reasoning": f"Matched deterministic Stage-0 template rule '{matched.get('name')}'.",
            "error_log": None,
        }

    # --- Node 5: Level 1 Classification (+ Readability & Open-Set OOD Gate) ---
    async def classify_level_1_node(state: ClassifierState) -> Dict[str, Any]:
        criteria = _extract_criteria(taxonomy)
        decision = await classifier.classify(
            document_state=_format_document_evidence(state),
            instructions="Classify this document into the single best top-level enterprise domain.",
            criteria=criteria,
            evaluate_readability=True,
            evaluate_in_scope=True,
        )

        # Readability gate (enforces Action Code spec: UNREADABLE_SOURCE has score = 0.00)
        if decision.is_readable < readability_threshold:
            return {
                "route_path": ["_unreadable"],
                "assigned_category": "UNREADABLE",
                "target_path": "N/A - UNREADABLE CONTENT",
                "action_code": "UNREADABLE_SOURCE",
                "confidence_score": 0.0,
                "readability_score": round(decision.is_readable, 4),
                "in_scope_score": round(decision.in_scope, 4),
                "classification_source": decision.model_used,
                "reasoning": (
                    f"Low readability score ({decision.is_readable:.2f} < {readability_threshold}); "
                    f"likely garbled OCR or noise. {decision.reasoning}"
                ).strip(),
            }

        # Open-set / Out-of-Distribution gate
        if decision.in_scope < in_scope_threshold or decision.confidence < review_threshold:
            return {
                "route_path": ["_new_category_candidate"],
                "assigned_category": "NEW_CATEGORY_CANDIDATE",
                "target_path": "/archive/unclassified_review/",
                "action_code": "NEW_CATEGORY_CANDIDATE",
                "confidence_score": round(decision.confidence, 4),
                "runner_up_category": decision.runner_up,
                "runner_up_score": decision.probabilities.get(decision.runner_up)
                if decision.runner_up
                else None,
                "margin": decision.margin,
                "readability_score": round(decision.is_readable, 4),
                "in_scope_score": round(decision.in_scope, 4),
                "level_1_choice": decision.selected_choice,
                "level_1_conf": round(decision.confidence, 4),
                "classification_source": decision.model_used,
                "reasoning": (
                    f"Out-of-taxonomy or low L1 confidence (choice={decision.selected_choice}, "
                    f"conf={decision.confidence:.4f}, in_scope={decision.in_scope:.2f}). "
                    f"{decision.reasoning}"
                ).strip(),
            }

        runner_up_score = (
            decision.probabilities.get(decision.runner_up) if decision.runner_up else None
        )
        ambiguous = (
            decision.confidence < auto_apply_threshold or decision.margin < min_margin_threshold
        )

        if ambiguous:
            route = ["_manual_review"]
            return {
                "route_path": route,
                "assigned_category": decision.selected_choice,
                "target_path": resolve_target_path(taxonomy, [decision.selected_choice, "_manual_review"]),
                "action_code": "REVIEW_AMBIGUOUS",
                "confidence_score": round(decision.confidence, 4),
                "runner_up_category": decision.runner_up,
                "runner_up_score": runner_up_score,
                "margin": decision.margin,
                "readability_score": round(decision.is_readable, 4),
                "in_scope_score": round(decision.in_scope, 4),
                "level_1_choice": decision.selected_choice,
                "level_1_conf": round(decision.confidence, 4),
                "classification_source": decision.model_used,
                "reasoning": (
                    f"Ambiguous L1 match '{decision.selected_choice}' (conf={decision.confidence:.4f}, "
                    f"runner_up={decision.runner_up}, margin={decision.margin:.4f}). {decision.reasoning}"
                ).strip(),
            }

        route = [decision.selected_choice]
        has_children = bool(taxonomy.get(decision.selected_choice, {}).get("children"))
        update: Dict[str, Any] = {
            "route_path": route,
            "assigned_category": decision.selected_choice,
            "target_path": resolve_target_path(taxonomy, route),
            "confidence_score": round(decision.confidence, 4),
            "runner_up_category": decision.runner_up,
            "runner_up_score": runner_up_score,
            "margin": decision.margin,
            "readability_score": round(decision.is_readable, 4),
            "in_scope_score": round(decision.in_scope, 4),
            "level_1_choice": decision.selected_choice,
            "level_1_conf": round(decision.confidence, 4),
            "classification_source": decision.model_used,
            "reasoning": decision.reasoning,
        }
        if not has_children:
            update["action_code"] = "AUTO_APPLY"
        return update

    # --- Node 6: Level 2 Classification ---
    async def classify_level_2_node(state: ClassifierState) -> Dict[str, Any]:
        l1 = state["level_1_choice"]
        assert l1 is not None
        l2_nodes = taxonomy[l1]["children"]
        criteria = _extract_criteria(l2_nodes)
        decision = await classifier.classify(
            document_state=_format_document_evidence(state),
            instructions=f"Select the single best sub-category under '{l1}'.",
            criteria=criteria,
        )

        runner_up_score = (
            decision.probabilities.get(decision.runner_up) if decision.runner_up else None
        )
        joint_conf = round(min(float(state.get("level_1_conf") or 1.0), decision.confidence), 4)
        ambiguous = (
            decision.confidence < auto_apply_threshold or decision.margin < min_margin_threshold
        )

        if ambiguous:
            route = [l1, "_manual_review"]
            return {
                "route_path": route,
                "assigned_category": f"{l1}/{decision.selected_choice}",
                "target_path": resolve_target_path(taxonomy, route),
                "action_code": "REVIEW_AMBIGUOUS",
                "confidence_score": joint_conf,
                "runner_up_category": f"{l1}/{decision.runner_up}" if decision.runner_up else None,
                "runner_up_score": runner_up_score,
                "margin": decision.margin,
                "level_2_choice": decision.selected_choice,
                "level_2_conf": round(decision.confidence, 4),
                "reasoning": (
                    f"Halted at L2 under {l1}: candidate '{decision.selected_choice}' "
                    f"(conf={decision.confidence:.4f}, margin={decision.margin:.4f}). {decision.reasoning}"
                ).strip(),
            }

        route = [l1, decision.selected_choice]
        has_children = bool(l2_nodes.get(decision.selected_choice, {}).get("children"))
        update: Dict[str, Any] = {
            "route_path": route,
            "assigned_category": "/".join(route),
            "target_path": resolve_target_path(taxonomy, route),
            "confidence_score": joint_conf,
            "runner_up_category": f"{l1}/{decision.runner_up}" if decision.runner_up else None,
            "runner_up_score": runner_up_score,
            "margin": decision.margin,
            "level_2_choice": decision.selected_choice,
            "level_2_conf": round(decision.confidence, 4),
            "reasoning": decision.reasoning,
        }
        if not has_children:
            update["action_code"] = "AUTO_APPLY"
        return update

    # --- Node 7: Level 3 Leaf Classification ---
    async def classify_level_3_node(state: ClassifierState) -> Dict[str, Any]:
        l1 = state["level_1_choice"]
        l2 = state["level_2_choice"]
        assert l1 is not None and l2 is not None
        l3_nodes = taxonomy[l1]["children"][l2]["children"]
        criteria = _extract_criteria(l3_nodes)
        decision = await classifier.classify(
            document_state=_format_document_evidence(state),
            instructions=f"Select the single best leaf folder under '{l1}/{l2}'.",
            criteria=criteria,
        )

        runner_up_score = (
            decision.probabilities.get(decision.runner_up) if decision.runner_up else None
        )
        joint_conf = round(
            min(
                float(state.get("level_1_conf") or 1.0),
                float(state.get("level_2_conf") or 1.0),
                decision.confidence,
            ),
            4,
        )
        ambiguous = (
            decision.confidence < auto_apply_threshold or decision.margin < min_margin_threshold
        )

        if ambiguous:
            route = [l1, l2, "_manual_review"]
            return {
                "route_path": route,
                "assigned_category": f"{l1}/{l2}/{decision.selected_choice}",
                "target_path": resolve_target_path(taxonomy, route),
                "action_code": "REVIEW_AMBIGUOUS",
                "confidence_score": joint_conf,
                "runner_up_category": f"{l1}/{l2}/{decision.runner_up}" if decision.runner_up else None,
                "runner_up_score": runner_up_score,
                "margin": decision.margin,
                "level_3_choice": decision.selected_choice,
                "level_3_conf": round(decision.confidence, 4),
                "reasoning": (
                    f"Halted at L3 under {l1}/{l2}: candidate '{decision.selected_choice}' "
                    f"(conf={decision.confidence:.4f}, margin={decision.margin:.4f}). {decision.reasoning}"
                ).strip(),
            }

        route = [l1, l2, decision.selected_choice]
        return {
            "route_path": route,
            "assigned_category": "/".join(route),
            "target_path": resolve_target_path(taxonomy, route),
            "action_code": "AUTO_APPLY",
            "confidence_score": joint_conf,
            "runner_up_category": f"{l1}/{l2}/{decision.runner_up}" if decision.runner_up else None,
            "runner_up_score": runner_up_score,
            "margin": decision.margin,
            "level_3_choice": decision.selected_choice,
            "level_3_conf": round(decision.confidence, 4),
            "reasoning": (
                f"Matched '{'/'.join(route)}' with joint confidence {joint_conf:.4f}. "
                f"{decision.reasoning}"
            ).strip(),
        }

    # --- Node 8: Read-Only Result Persistence (Production & Dry-Run) ---
    async def record_results_node(state: ClassifierState) -> Dict[str, Any]:
        await asyncio.to_thread(state_store.save_result, state)

        if dry_run:
            entry = {
                "file_name": state["file_name"],
                "source_path": state["file_path"],
                "idempotency_key": state.get("idempotency_key"),
                "computed_route": "/".join(state.get("route_path", [])),
                "target_path": state.get("target_path"),
                "action_code": state.get("action_code"),
                "confidence_score": state.get("confidence_score", 0.0),
                "triage_status": state.get("triage_status"),
                "dry_run": True,
            }
            async with manifest_lock:
                await asyncio.to_thread(_append_jsonl_line, dry_run_manifest_path, entry)
        return {}

    # --- Conditional Routers ---
    def route_after_size(state: ClassifierState) -> str:
        if state.get("action_code") == "UNREADABLE_SOURCE":
            return "record_results"
        return "check_idempotency"

    def route_after_idempotency(state: ClassifierState) -> str:
        if state.get("skipped_already_processed"):
            return "end"
        if state.get("is_duplicate"):
            return "record_results"
        return "extract_and_triage"

    def route_after_extraction(state: ClassifierState) -> str:
        if state.get("action_code") == "UNREADABLE_SOURCE" or not state.get("extracted_text"):
            return "record_results"
        return "stage0_rules"

    def route_after_stage0(state: ClassifierState) -> str:
        if state.get("action_code") == "AUTO_APPLY":
            return "record_results"
        return "classify_level_1"

    def route_after_level_1(state: ClassifierState) -> str:
        if state.get("action_code") in ("UNREADABLE_SOURCE", "NEW_CATEGORY_CANDIDATE", "REVIEW_AMBIGUOUS", "AUTO_APPLY"):
            return "record_results"
        l1 = state.get("level_1_choice")
        if l1 and taxonomy.get(l1, {}).get("children"):
            return "classify_level_2"
        return "record_results"

    def route_after_level_2(state: ClassifierState) -> str:
        if state.get("action_code") in ("REVIEW_AMBIGUOUS", "AUTO_APPLY"):
            return "record_results"
        l1 = state.get("level_1_choice")
        l2 = state.get("level_2_choice")
        if l1 and l2 and taxonomy.get(l1, {}).get("children", {}).get(l2, {}).get("children"):
            return "classify_level_3"
        return "record_results"

    builder = StateGraph(ClassifierState)
    builder.add_node("check_size", check_size_node)
    builder.add_node("check_idempotency", check_idempotency_node)
    builder.add_node("extract_and_triage", extract_and_triage_node)
    builder.add_node("stage0_rules", stage0_rules_node)
    builder.add_node("classify_level_1", classify_level_1_node)
    builder.add_node("classify_level_2", classify_level_2_node)
    builder.add_node("classify_level_3", classify_level_3_node)
    builder.add_node("record_results", record_results_node)

    builder.set_entry_point("check_size")
    builder.add_conditional_edges(
        "check_size", route_after_size, {"record_results": "record_results", "check_idempotency": "check_idempotency"}
    )
    builder.add_conditional_edges(
        "check_idempotency",
        route_after_idempotency,
        {"end": END, "record_results": "record_results", "extract_and_triage": "extract_and_triage"},
    )
    builder.add_conditional_edges(
        "extract_and_triage",
        route_after_extraction,
        {"record_results": "record_results", "stage0_rules": "stage0_rules"},
    )
    builder.add_conditional_edges(
        "stage0_rules",
        route_after_stage0,
        {"record_results": "record_results", "classify_level_1": "classify_level_1"},
    )
    builder.add_conditional_edges(
        "classify_level_1",
        route_after_level_1,
        {"record_results": "record_results", "classify_level_2": "classify_level_2"},
    )
    builder.add_conditional_edges(
        "classify_level_2",
        route_after_level_2,
        {"record_results": "record_results", "classify_level_3": "classify_level_3"},
    )
    builder.add_edge("classify_level_3", "record_results")
    builder.add_edge("record_results", END)

    return builder.compile()


def _append_jsonl_line(path: str, payload: Dict[str, Any]) -> None:
    with open(path, "a", encoding="utf-8") as f:
        f.write(json.dumps(payload, ensure_ascii=False) + "\n")
