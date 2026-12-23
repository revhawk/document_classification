"""Unified Ledger Store (SQLite local + DynamoDB AWS) with Atomic Per-Lambda Progress Counters.

Mirrors the client VPC architecture directly:
  - Production / Personal AWS: `DynamoDBLedgerStore` (strictly eu-west-2 OR eu-west-1)
      * PK: `file_id` (String)
      * GSI1 (`action_code-index`): instant Web HITL queue queries
      * GSI2 (`sha256-index`): instant exact-duplicate reuse before calling Bedrock
      * Atomic per-Lambda progress row (`file_id = "RUN#<run_id>"`) updated via
        `UpdateItem ADD` once per 50-doc batch -> live dashboard progress bars in <5ms
        with ZERO full-table scans!
  - Local Dev / Air-Gapped CI: `SQLiteLedgerStore` (WAL mode, exact same protocol)
"""

from __future__ import annotations

import json
import os
import sqlite3
from decimal import Decimal
from typing import Any, Dict, Iterable, List, Optional, Protocol

from document_classification.core.locality import validate_runtime_region_alignment
from document_classification.storage.progress import (
    PROGRESS_FIELDS,
    PROGRESS_SCHEMA_VERSION,
    compute_overall_progress_snapshot,
    write_overall_progress_file,
)
from document_classification.storage.sidecar import utc_now_iso

__all__ = [
    "PROGRESS_FIELDS",
    "PROGRESS_SCHEMA_VERSION",
    "compute_overall_progress_snapshot",
    "write_overall_progress_file",
    "LedgerStore",
    "SQLiteLedgerStore",
    "DynamoDBLedgerStore",
]


def _to_ddb_value(val: Any) -> Any:
    if isinstance(val, float):
        return Decimal(str(round(val, 6)))
    if isinstance(val, dict):
        return {str(k): _to_ddb_value(v) for k, v in val.items() if v is not None}
    if isinstance(val, list):
        return [_to_ddb_value(v) for v in val if v is not None]
    return val


def _from_ddb_value(val: Any) -> Any:
    if isinstance(val, Decimal):
        return int(val) if val == int(val) else float(val)
    if isinstance(val, dict):
        return {k: _from_ddb_value(v) for k, v in val.items()}
    if isinstance(val, list):
        return [_from_ddb_value(v) for v in val]
    return val


class LedgerStore(Protocol):
    def put_record(self, record: Dict[str, Any]) -> None: ...
    def batch_put_records(self, records: List[Dict[str, Any]]) -> None: ...
    def get_record(self, file_id: str) -> Optional[Dict[str, Any]]: ...
    def lookup_reusable_by_sha256(self, content_sha256: str) -> Optional[Dict[str, Any]]: ...
    def query_by_action_codes(self, action_codes: List[str], limit: int = 200) -> List[Dict[str, Any]]: ...
    def list_all_records(self) -> List[Dict[str, Any]]: ...
    def record_hitl_decision(
        self,
        file_id: str,
        *,
        status: str,
        reviewer: str,
        final_route: str,
        final_target_path: str,
        final_action_code: str,
        override_reason: str = "",
    ) -> Optional[Dict[str, Any]]: ...
    def init_run_progress(self, run_id: str, total_discovered: int) -> Dict[str, Any]: ...
    def increment_progress(self, run_id: str, deltas: Dict[str, int]) -> None: ...
    def get_run_progress(self, run_id: str) -> Dict[str, Any]: ...
    def get_latest_run_id(self) -> Optional[str]: ...


class SQLiteLedgerStore:
    """Thread-safe SQLite WAL ledger mirroring the DynamoDB schema for local/CI runs."""

    def __init__(self, db_path: str, *, progress_file_path: Optional[str] = None) -> None:
        self.db_path = db_path
        self.progress_file_path = progress_file_path or os.path.join(
            os.path.dirname(os.path.abspath(db_path)), "overall_progress.json"
        )
        self._init_db()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, timeout=30.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA busy_timeout=15000;")
        return conn

    def _init_db(self) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS doc_ledger (
                    file_id TEXT PRIMARY KEY,
                    run_id TEXT,
                    source_path TEXT NOT NULL,
                    file_name TEXT NOT NULL,
                    content_sha256 TEXT,
                    file_size INTEGER DEFAULT 0,
                    format_ext TEXT,
                    mime_type TEXT,
                    stage TEXT,
                    catalog_version TEXT,
                    triage_status TEXT,
                    ocr_engine TEXT,
                    is_duplicate INTEGER DEFAULT 0,
                    action_code TEXT,
                    assigned_category TEXT,
                    computed_route TEXT,
                    target_path TEXT,
                    model_confidence REAL DEFAULT 0.0,
                    entity_match_score REAL DEFAULT 0.0,
                    weighted_confidence REAL DEFAULT 0.0,
                    runner_up_category TEXT,
                    runner_up_score REAL,
                    margin REAL,
                    readability_score REAL,
                    in_scope_score REAL,
                    extracted_entities_json TEXT,
                    doc_date TEXT,
                    doc_ref_id TEXT,
                    total_amount TEXT,
                    has_pii INTEGER DEFAULT 0,
                    pii_types TEXT,
                    simhash64 TEXT,
                    classification_source TEXT,
                    reasoning TEXT,
                    sidecar_uri TEXT,
                    hitl_status TEXT DEFAULT 'NOT_REQUIRED',
                    hitl_reviewer TEXT,
                    hitl_override_route TEXT,
                    hitl_override_target_path TEXT,
                    hitl_override_reason TEXT,
                    hitl_reviewed_at TEXT,
                    final_route TEXT,
                    final_target_path TEXT,
                    final_action_code TEXT,
                    error_log TEXT,
                    updated_at TEXT
                )
                """
            )
            conn.execute("CREATE INDEX IF NOT EXISTS idx_ledger_action ON doc_ledger(action_code);")
            conn.execute("CREATE INDEX IF NOT EXISTS idx_ledger_sha ON doc_ledger(content_sha256);")
            conn.execute("CREATE INDEX IF NOT EXISTS idx_ledger_hitl ON doc_ledger(hitl_status);")

            cols_sql = ", ".join(f"{f} INTEGER DEFAULT 0" for f in PROGRESS_FIELDS)
            conn.execute(
                f"""
                CREATE TABLE IF NOT EXISTS run_progress (
                    run_id TEXT PRIMARY KEY,
                    status TEXT DEFAULT 'RUNNING',
                    {cols_sql},
                    started_at TEXT,
                    updated_at TEXT
                )
                """
            )
            conn.commit()

    def _row_to_dict(self, row: sqlite3.Row) -> Dict[str, Any]:
        d = dict(row)
        raw_ent = d.get("extracted_entities_json")
        if isinstance(raw_ent, str) and raw_ent:
            try:
                d["extracted_entities"] = json.loads(raw_ent)
            except json.JSONDecodeError:
                d["extracted_entities"] = {}
        else:
            d["extracted_entities"] = {}
        d["is_duplicate"] = bool(d.get("is_duplicate"))
        d["has_pii"] = bool(d.get("has_pii"))
        return d

    def put_record(self, record: Dict[str, Any]) -> None:
        self.batch_put_records([record])

    def batch_put_records(self, records: List[Dict[str, Any]]) -> None:
        if not records:
            return
        now = utc_now_iso()
        with self._connect() as conn:
            for rec in records:
                ent_dict = rec.get("extracted_entities") or {}
                ent_json = rec.get("extracted_entities_json") or json.dumps(ent_dict, ensure_ascii=False)
                route = rec.get("computed_route") or ""
                target = rec.get("target_path") or ""
                action = rec.get("action_code") or ""
                hitl_status = rec.get("hitl_status") or (
                    "PENDING" if action in ("REVIEW_AMBIGUOUS", "NEW_CATEGORY_CANDIDATE") else "NOT_REQUIRED"
                )
                conn.execute(
                    """
                    INSERT OR REPLACE INTO doc_ledger (
                        file_id, run_id, source_path, file_name, content_sha256, file_size,
                        format_ext, mime_type, stage, catalog_version, triage_status, ocr_engine,
                        is_duplicate, action_code, assigned_category, computed_route, target_path,
                        model_confidence, entity_match_score, weighted_confidence,
                        runner_up_category, runner_up_score, margin, readability_score, in_scope_score,
                        extracted_entities_json, doc_date, doc_ref_id, total_amount,
                        has_pii, pii_types, simhash64,
                        classification_source, reasoning, sidecar_uri,
                        hitl_status, hitl_reviewer, hitl_override_route, hitl_override_target_path,
                        hitl_override_reason, hitl_reviewed_at,
                        final_route, final_target_path, final_action_code, error_log, updated_at
                    ) VALUES (
                        ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
                        ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
                    )
                    """,
                    (
                        rec["file_id"],
                        rec.get("run_id"),
                        rec["source_path"],
                        rec["file_name"],
                        rec.get("content_sha256"),
                        int(rec.get("file_size") or 0),
                        rec.get("format_ext"),
                        rec.get("mime_type"),
                        rec.get("stage"),
                        rec.get("catalog_version"),
                        rec.get("triage_status"),
                        rec.get("ocr_engine"),
                        1 if rec.get("is_duplicate") else 0,
                        action,
                        rec.get("assigned_category"),
                        route,
                        target,
                        float(rec.get("model_confidence") or 0.0),
                        float(rec.get("entity_match_score") or 0.0),
                        float(rec.get("weighted_confidence") or 0.0),
                        rec.get("runner_up_category"),
                        rec.get("runner_up_score"),
                        rec.get("margin"),
                        rec.get("readability_score"),
                        rec.get("in_scope_score"),
                        ent_json,
                        rec.get("doc_date") or ent_dict.get("document_date"),
                        rec.get("doc_ref_id")
                        or ent_dict.get("invoice_number")
                        or ent_dict.get("po_number"),
                        rec.get("total_amount")
                        or ent_dict.get("total_amount")
                        or ent_dict.get("currency_amount"),
                        1 if rec.get("has_pii") else 0,
                        rec.get("pii_types") or "",
                        rec.get("simhash64"),
                        rec.get("classification_source"),
                        rec.get("reasoning"),
                        rec.get("sidecar_uri"),
                        hitl_status,
                        rec.get("hitl_reviewer"),
                        rec.get("hitl_override_route"),
                        rec.get("hitl_override_target_path"),
                        rec.get("hitl_override_reason"),
                        rec.get("hitl_reviewed_at"),
                        rec.get("final_route") or route,
                        rec.get("final_target_path") or target,
                        rec.get("final_action_code") or action,
                        rec.get("error_log"),
                        rec.get("updated_at") or now,
                    ),
                )
            conn.commit()

    def get_record(self, file_id: str) -> Optional[Dict[str, Any]]:
        with self._connect() as conn:
            row = conn.execute("SELECT * FROM doc_ledger WHERE file_id = ?", (file_id,)).fetchone()
            return self._row_to_dict(row) if row else None

    def lookup_reusable_by_sha256(self, content_sha256: str) -> Optional[Dict[str, Any]]:
        with self._connect() as conn:
            row = conn.execute(
                """
                SELECT * FROM doc_ledger
                WHERE content_sha256 = ?
                  AND action_code IN ('AUTO_APPLY', 'REVIEW_AMBIGUOUS', 'NEW_CATEGORY_CANDIDATE')
                LIMIT 1
                """,
                (content_sha256,),
            ).fetchone()
            return self._row_to_dict(row) if row else None

    def query_by_action_codes(self, action_codes: List[str], limit: int = 200) -> List[Dict[str, Any]]:
        if not action_codes:
            return []
        placeholders = ",".join("?" for _ in action_codes)
        with self._connect() as conn:
            # placeholders contains only '?' literals; values are parameterized bindings
            rows = conn.execute(
                f"""
                SELECT * FROM doc_ledger
                WHERE action_code IN ({placeholders})
                ORDER BY
                    CASE WHEN hitl_status = 'PENDING' THEN 0 ELSE 1 END,
                    COALESCE(margin, 1.0) ASC,
                    weighted_confidence ASC
                LIMIT ?
                """,  # nosec B608
                (*action_codes, limit),
            ).fetchall()
            return [self._row_to_dict(r) for r in rows]

    def list_all_records(self) -> List[Dict[str, Any]]:
        with self._connect() as conn:
            rows = conn.execute("SELECT * FROM doc_ledger ORDER BY source_path").fetchall()
            return [self._row_to_dict(r) for r in rows]

    def record_hitl_decision(
        self,
        file_id: str,
        *,
        status: str,
        reviewer: str,
        final_route: str,
        final_target_path: str,
        final_action_code: str,
        override_reason: str = "",
    ) -> Optional[Dict[str, Any]]:
        now = utc_now_iso()
        with self._connect() as conn:
            existing = conn.execute(
                "SELECT run_id, hitl_status FROM doc_ledger WHERE file_id = ?", (file_id,)
            ).fetchone()
            if not existing:
                return None
            was_pending = existing["hitl_status"] == "PENDING"
            conn.execute(
                """
                UPDATE doc_ledger
                SET hitl_status = ?,
                    hitl_reviewer = ?,
                    hitl_override_route = ?,
                    hitl_override_target_path = ?,
                    hitl_override_reason = ?,
                    hitl_reviewed_at = ?,
                    final_route = ?,
                    final_target_path = ?,
                    final_action_code = ?,
                    stage = 'HITL_APPROVED',
                    updated_at = ?
                WHERE file_id = ?
                """,
                (
                    status,
                    reviewer,
                    final_route,
                    final_target_path,
                    override_reason,
                    now,
                    final_route,
                    final_target_path,
                    final_action_code,
                    now,
                    file_id,
                ),
            )
            conn.commit()
        if was_pending and existing["run_id"]:
            self.increment_progress(existing["run_id"], {"hitl_reviewed_count": 1})
        return self.get_record(file_id)

    def init_run_progress(self, run_id: str, total_discovered: int) -> Dict[str, Any]:
        now = utc_now_iso()
        with self._connect() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO run_progress (run_id, status, total_discovered, started_at, updated_at)
                VALUES (?, 'RUNNING', ?, ?, ?)
                """,
                (run_id, int(total_discovered), now, now),
            )
            conn.commit()
        snap = self.get_run_progress(run_id)
        if self.progress_file_path:
            write_overall_progress_file(snap, self.progress_file_path)
        return snap

    def increment_progress(self, run_id: str, deltas: Dict[str, int]) -> None:
        valid = {k: int(v) for k, v in deltas.items() if k in PROGRESS_FIELDS and int(v) != 0}
        if not valid:
            return
        now = utc_now_iso()
        set_clauses = ", ".join(f"{k} = COALESCE({k}, 0) + ?" for k in valid)
        with self._connect() as conn:
            conn.execute(
                "INSERT OR IGNORE INTO run_progress (run_id, status, started_at, updated_at) VALUES (?, 'RUNNING', ?, ?)",
                (run_id, now, now),
            )
            # set_clauses column names are validated strictly against PROGRESS_FIELDS allowlist
            conn.execute(
                f"UPDATE run_progress SET {set_clauses}, updated_at = ? WHERE run_id = ?",  # nosec B608
                (*valid.values(), now, run_id),
            )
            conn.commit()
        if self.progress_file_path:
            write_overall_progress_file(self.get_run_progress(run_id), self.progress_file_path)

    def get_run_progress(self, run_id: str) -> Dict[str, Any]:
        with self._connect() as conn:
            row = conn.execute("SELECT * FROM run_progress WHERE run_id = ?", (run_id,)).fetchone()
            if not row:
                return compute_overall_progress_snapshot(
                    {"run_id": run_id, "status": "IDLE", **{f: 0 for f in PROGRESS_FIELDS}}
                )
            return compute_overall_progress_snapshot(dict(row))

    def get_latest_run_id(self) -> Optional[str]:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT run_id FROM run_progress ORDER BY started_at DESC LIMIT 1"
            ).fetchone()
            return str(row["run_id"]) if row else None


class DynamoDBLedgerStore:
    """Strict single-region AWS DynamoDB ledger (eu-west-2 OR eu-west-1).

    Uses:
      - `BatchWriteItem` (25 items per RPC) for high-throughput Lambda writes
      - Atomic `UpdateItem ADD` on `file_id = "RUN#<run_id>"` for O(1) live dashboard progress
      - `action_code-index` GSI for instant Web HITL review queue queries
      - `sha256-index` GSI for zero-cost exact duplicate reuse
    """

    def __init__(
        self,
        table_name: str,
        *,
        region: str = "eu-west-2",
        allowed_regions: Optional[Iterable[str]] = None,
        table_resource: Any = None,
    ) -> None:
        self.region = validate_runtime_region_alignment(region, allowed_regions=allowed_regions)
        self.table_name = table_name
        self._table = table_resource

    def _get_table(self):
        if self._table is None:
            import boto3
            from botocore.config import Config

            ddb = boto3.resource(
                "dynamodb",
                region_name=self.region,
                config=Config(max_pool_connections=32, retries={"max_attempts": 5, "mode": "adaptive"}),
            )
            self._table = ddb.Table(self.table_name)
        return self._table

    def put_record(self, record: Dict[str, Any]) -> None:
        item = dict(record)
        item.setdefault("updated_at", utc_now_iso())
        item.setdefault("final_route", item.get("computed_route") or "")
        item.setdefault("final_target_path", item.get("target_path") or "")
        item.setdefault("final_action_code", item.get("action_code") or "")
        item.setdefault(
            "hitl_status",
            "PENDING"
            if item.get("action_code") in ("REVIEW_AMBIGUOUS", "NEW_CATEGORY_CANDIDATE")
            else "NOT_REQUIRED",
        )
        cleaned = {k: _to_ddb_value(v) for k, v in item.items() if v is not None and v != ""}
        self._get_table().put_item(Item=cleaned)

    def batch_put_records(self, records: List[Dict[str, Any]]) -> None:
        if not records:
            return
        now = utc_now_iso()
        with self._get_table().batch_writer(overwrite_by_pkeys=["file_id"]) as batch:
            for rec in records:
                item = dict(rec)
                item.setdefault("updated_at", now)
                item.setdefault("final_route", item.get("computed_route") or "")
                item.setdefault("final_target_path", item.get("target_path") or "")
                item.setdefault("final_action_code", item.get("action_code") or "")
                item.setdefault(
                    "hitl_status",
                    "PENDING"
                    if item.get("action_code") in ("REVIEW_AMBIGUOUS", "NEW_CATEGORY_CANDIDATE")
                    else "NOT_REQUIRED",
                )
                cleaned = {k: _to_ddb_value(v) for k, v in item.items() if v is not None and v != ""}
                batch.put_item(Item=cleaned)

    def get_record(self, file_id: str) -> Optional[Dict[str, Any]]:
        resp = self._get_table().get_item(Key={"file_id": file_id})
        item = resp.get("Item")
        return _from_ddb_value(item) if item else None

    def lookup_reusable_by_sha256(self, content_sha256: str) -> Optional[Dict[str, Any]]:
        from boto3.dynamodb.conditions import Key

        resp = self._get_table().query(
            IndexName="sha256-index",
            KeyConditionExpression=Key("content_sha256").eq(content_sha256),
            Limit=5,
        )
        for item in resp.get("Items", []):
            converted = _from_ddb_value(item)
            if converted.get("action_code") in (
                "AUTO_APPLY",
                "REVIEW_AMBIGUOUS",
                "NEW_CATEGORY_CANDIDATE",
            ):
                return converted
        return None

    def query_by_action_codes(self, action_codes: List[str], limit: int = 200) -> List[Dict[str, Any]]:
        from boto3.dynamodb.conditions import Key

        results: List[Dict[str, Any]] = []
        for code in action_codes:
            resp = self._get_table().query(
                IndexName="action_code-index",
                KeyConditionExpression=Key("action_code").eq(code),
                Limit=limit,
            )
            results.extend(_from_ddb_value(i) for i in resp.get("Items", []))
        results.sort(
            key=lambda r: (
                0 if r.get("hitl_status") == "PENDING" else 1,
                float(1.0 if r.get("margin") is None else r["margin"]),
                float(r.get("weighted_confidence") or 0.0),
            )
        )
        return results[:limit]

    def list_all_records(self) -> List[Dict[str, Any]]:
        items: List[Dict[str, Any]] = []
        scan_kwargs: Dict[str, Any] = {}
        while True:
            resp = self._get_table().scan(**scan_kwargs)
            for item in resp.get("Items", []):
                if not str(item.get("file_id", "")).startswith("RUN#"):
                    items.append(_from_ddb_value(item))
            if "LastEvaluatedKey" not in resp:
                break
            scan_kwargs["ExclusiveStartKey"] = resp["LastEvaluatedKey"]
        return sorted(items, key=lambda r: str(r.get("source_path") or ""))

    def record_hitl_decision(
        self,
        file_id: str,
        *,
        status: str,
        reviewer: str,
        final_route: str,
        final_target_path: str,
        final_action_code: str,
        override_reason: str = "",
    ) -> Optional[Dict[str, Any]]:
        existing = self.get_record(file_id)
        if not existing:
            return None
        now = utc_now_iso()
        self._get_table().update_item(
            Key={"file_id": file_id},
            UpdateExpression=(
                "SET hitl_status = :hs, hitl_reviewer = :rev, hitl_override_route = :fr, "
                "hitl_override_target_path = :fp, hitl_override_reason = :rr, "
                "hitl_reviewed_at = :now, final_route = :fr, final_target_path = :fp, "
                "final_action_code = :fa, stage = :st, updated_at = :now"
            ),
            ExpressionAttributeValues={
                ":hs": status,
                ":rev": reviewer,
                ":fr": final_route,
                ":fp": final_target_path,
                ":rr": override_reason,
                ":fa": final_action_code,
                ":st": "HITL_APPROVED",
                ":now": now,
            },
        )
        if existing.get("hitl_status") == "PENDING" and existing.get("run_id"):
            self.increment_progress(str(existing["run_id"]), {"hitl_reviewed_count": 1})
        return self.get_record(file_id)

    def init_run_progress(self, run_id: str, total_discovered: int) -> Dict[str, Any]:
        now = utc_now_iso()
        item: Dict[str, Any] = {
            "file_id": f"RUN#{run_id}",
            "run_id": run_id,
            "status": "RUNNING",
            "started_at": now,
            "updated_at": now,
            **{f: 0 for f in PROGRESS_FIELDS},
        }
        item["total_discovered"] = int(total_discovered)
        self._get_table().put_item(Item=item)
        return self.get_run_progress(run_id)

    def increment_progress(self, run_id: str, deltas: Dict[str, int]) -> None:
        valid = {k: int(v) for k, v in deltas.items() if k in PROGRESS_FIELDS and int(v) != 0}
        if not valid:
            return
        now = utc_now_iso()
        add_parts = [f"#{k} :{k}" for k in valid]
        expr_names = {f"#{k}": k for k in valid}
        expr_vals: Dict[str, Any] = {f":{k}": Decimal(str(v)) for k, v in valid.items()}
        expr_vals[":now"] = now
        expr_vals[":rid"] = run_id
        self._get_table().update_item(
            Key={"file_id": f"RUN#{run_id}"},
            UpdateExpression=f"SET updated_at = :now, run_id = if_not_exists(run_id, :rid) ADD {', '.join(add_parts)}",
            ExpressionAttributeNames=expr_names,
            ExpressionAttributeValues=expr_vals,
        )

    def get_run_progress(self, run_id: str) -> Dict[str, Any]:
        resp = self._get_table().get_item(Key={"file_id": f"RUN#{run_id}"})
        item = resp.get("Item")
        if not item:
            return compute_overall_progress_snapshot(
                {"run_id": run_id, "status": "IDLE", **{f: 0 for f in PROGRESS_FIELDS}}
            )
        return compute_overall_progress_snapshot(_from_ddb_value(item))

    def get_latest_run_id(self) -> Optional[str]:
        resp = self._get_table().scan(
            FilterExpression="begins_with(file_id, :p)",
            ExpressionAttributeValues={":p": "RUN#"},
        )
        runs = [_from_ddb_value(i) for i in resp.get("Items", [])]
        if not runs:
            return None
        runs.sort(key=lambda r: str(r.get("started_at") or ""), reverse=True)
        return str(runs[0].get("run_id") or "")
