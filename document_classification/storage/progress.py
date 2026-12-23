"""Lock-free individual progress event files for high-speed pipeline execution (ADR-006).

Design principle:
  Preserve 80,000-doc / <=10-minute execution speed over real-time exactness of
  the HITL dashboard progress counters.

Instead of contending on a single shared DynamoDB counter item or a single shared
JSON file across 200 concurrent Lambdas, each Lambda batch invocation emits ONE
tiny, immutable, fire-and-forget JSON file:

  Local: <work_dir>/progress_events/<run_id>/<stage>_<epoch_ms>_<uuid8>.json
  S3:    s3://<work_bucket>/progress_events/<run_id>/<stage>_<epoch_ms>_<uuid8>.json

Properties:
  - Zero lock contention / zero DynamoDB hot-partition throttling.
  - Best-effort telemetry: write failures log a warning and NEVER block or fail
    document classification.
  - Restart metric drift is explicitly accepted (operators know when a run was
    restarted); percentages are capped cleanly at 100.0%.
  - The HITL dashboard (`GET /api/progress`) and Excel exporter aggregate the
    individual event files on-demand into `overall_progress.json`.
"""

from __future__ import annotations

import json
import logging
import os
import time
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Protocol

logger = logging.getLogger(__name__)

PROGRESS_SCHEMA_VERSION = "1.0"

PROGRESS_FIELDS = (
    "total_discovered",
    "triaged_count",
    "ocr_queued_count",
    "ocr_done_count",
    "classified_count",
    "auto_apply_count",
    "review_ambiguous_count",
    "new_category_count",
    "unreadable_count",
    "error_count",
    "dedup_saved_count",
    "simhash_saved_count",
    "stage0_saved_count",
    "hitl_reviewed_count",
    "exported_count",
)


def _utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def compute_overall_progress_snapshot(progress: Dict[str, Any]) -> Dict[str, Any]:
    """Enrich raw progress counters with overall & per-Lambda percentages and status."""
    raw = dict(progress or {})
    total = int(raw.get("total_discovered") or 0)
    triaged = int(raw.get("triaged_count") or 0)
    ocr_queued = int(raw.get("ocr_queued_count") or 0)
    ocr_done = int(raw.get("ocr_done_count") or 0)
    classified = int(raw.get("classified_count") or 0)
    dedup = int(raw.get("dedup_saved_count") or 0)
    unreadable = int(raw.get("unreadable_count") or 0)
    errors = int(raw.get("error_count") or 0)
    review_amb = int(raw.get("review_ambiguous_count") or 0)
    new_cat = int(raw.get("new_category_count") or 0)
    hitl_total = review_amb + new_cat
    hitl_reviewed = int(raw.get("hitl_reviewed_count") or 0)
    exported = int(raw.get("exported_count") or 0)

    # Terminal automated count (capped at total so restart drift stays <= 100%)
    automated_done = min(total, classified + dedup + unreadable + errors) if total > 0 else 0
    overall_pct = round((automated_done / total) * 100.0, 2) if total > 0 else 0.0

    def _pct(done: int, denom: int) -> float:
        if denom <= 0:
            return 100.0 if done > 0 else 0.0
        return round(min(100.0, (done / denom) * 100.0), 2)

    classifiable = max(classified, max(0, total - dedup - unreadable))
    status = str(raw.get("status") or "IDLE")
    if total > 0 and exported >= total:
        status = "EXPORTED"
    elif total > 0 and automated_done >= total:
        status = "AWAITING_HITL" if hitl_reviewed < hitl_total else "READY_TO_EXPORT"

    snapshot = {**{f: int(raw.get(f) or 0) for f in PROGRESS_FIELDS}, **raw}
    snapshot.update(
        {
            "schema_version": PROGRESS_SCHEMA_VERSION,
            "status": status,
            "automated_completed_total": automated_done,
            "overall_pct": overall_pct,
            "hitl_total": hitl_total,
            "hitl_pending_count": max(0, hitl_total - hitl_reviewed),
            "stage_pct": {
                "triage_extract": _pct(triaged, total),
                "ocr": _pct(ocr_done, ocr_queued),
                "classify": _pct(classified, classifiable),
                "hitl_review": _pct(hitl_reviewed, hitl_total),
                "export_excel": _pct(exported, total),
            },
        }
    )
    return snapshot


def write_overall_progress_file(
    progress: Dict[str, Any],
    output_path: str,
    *,
    s3_bucket: Optional[str] = None,
    s3_key: Optional[str] = None,
    s3_client: Any = None,
) -> str:
    """Atomically write the rolled-up `overall_progress.json` file locally (and optionally S3)."""
    snapshot = compute_overall_progress_snapshot(progress)
    os.makedirs(os.path.dirname(os.path.abspath(output_path)), exist_ok=True)
    tmp_path = f"{output_path}.tmp.{os.getpid()}"
    payload = json.dumps(snapshot, indent=2, ensure_ascii=False)
    with open(tmp_path, "w", encoding="utf-8") as f:
        f.write(payload)
    os.replace(tmp_path, output_path)

    if s3_bucket and s3_client is not None:
        run_id = snapshot.get("run_id") or "default"
        key = s3_key or f"progress/{run_id}/overall_progress.json"
        s3_client.put_object(
            Bucket=s3_bucket,
            Key=key,
            Body=payload.encode("utf-8"),
            ContentType="application/json",
            ServerSideEncryption="AES256",
        )
        return f"s3://{s3_bucket}/{key}"
    return output_path


class ProgressEventStore(Protocol):
    """Protocol for lock-free per-batch individual progress event files."""

    def init_run(self, run_id: str, total_discovered: int) -> str: ...
    def emit_event(
        self,
        run_id: str,
        stage: str,
        deltas: Dict[str, int],
        *,
        status: Optional[str] = None,
        batch_id: Optional[str] = None,
    ) -> Optional[str]: ...
    def list_events(self, run_id: str) -> List[Dict[str, Any]]: ...
    def aggregate_progress(self, run_id: Optional[str] = None) -> Dict[str, Any]: ...
    def latest_run_id(self) -> Optional[str]: ...


def _aggregate_meta_and_events(
    run_id: str,
    meta: Optional[Dict[str, Any]],
    events: List[Dict[str, Any]],
) -> Dict[str, Any]:
    """Fold a run's `_meta.json` and individual event files into one progress snapshot."""
    totals: Dict[str, Any] = {f: 0 for f in PROGRESS_FIELDS}
    totals["run_id"] = run_id
    totals["status"] = "RUNNING"
    totals["started_at"] = (meta or {}).get("started_at") or _utc_now()
    totals["updated_at"] = totals["started_at"]
    totals["event_files_count"] = len(events)
    if meta:
        totals["total_discovered"] = int(meta.get("total_discovered") or 0)

    latest_status: Optional[str] = None
    latest_ts = totals["started_at"]
    for ev in events:
        ts = str(ev.get("ts") or "")
        if ts >= latest_ts:
            latest_ts = ts
            if ev.get("status"):
                latest_status = str(ev["status"])
        deltas = ev.get("deltas") or {}
        for field, val in deltas.items():
            if field in PROGRESS_FIELDS and val:
                totals[field] = int(totals[field]) + int(val)

    totals["updated_at"] = latest_ts
    if latest_status:
        totals["status"] = latest_status
    return compute_overall_progress_snapshot(totals)


class LocalProgressEventStore:
    """Lock-free local filesystem progress event store (`<work_dir>/progress_events/<run_id>/`)."""

    def __init__(self, base_dir: str) -> None:
        self.base_dir = os.path.abspath(base_dir)
        self.events_root = os.path.join(self.base_dir, "progress_events")
        os.makedirs(self.events_root, exist_ok=True)

    def _run_dir(self, run_id: str) -> str:
        safe_run = "".join(c if c.isalnum() or c in ("-", "_", ".") else "_" for c in str(run_id))
        return os.path.join(self.events_root, safe_run)

    def init_run(self, run_id: str, total_discovered: int) -> str:
        rdir = self._run_dir(run_id)
        os.makedirs(rdir, exist_ok=True)
        meta_path = os.path.join(rdir, "_meta.json")
        now = _utc_now()
        payload = {
            "run_id": run_id,
            "total_discovered": int(total_discovered),
            "started_at": now,
            "updated_at": now,
            "tracking_mode": "individual_event_files",
        }
        tmp = f"{meta_path}.tmp.{os.getpid()}"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(payload, f, indent=2, ensure_ascii=False)
        os.replace(tmp, meta_path)
        return meta_path

    def emit_event(
        self,
        run_id: str,
        stage: str,
        deltas: Dict[str, int],
        *,
        status: Optional[str] = None,
        batch_id: Optional[str] = None,
    ) -> Optional[str]:
        """Best-effort write of a single individual progress event JSON file (never raises)."""
        filtered = {k: int(v) for k, v in (deltas or {}).items() if k in PROGRESS_FIELDS and int(v) != 0}
        if not filtered and not status:
            return None
        try:
            rdir = self._run_dir(run_id)
            os.makedirs(rdir, exist_ok=True)
            bid = batch_id or uuid.uuid4().hex[:8]
            epoch_ms = int(time.time() * 1000)
            safe_stage = "".join(c if c.isalnum() or c in ("-", "_") else "_" for c in stage)
            fname = f"{epoch_ms:013d}_{safe_stage}_{bid}.json"
            fpath = os.path.join(rdir, fname)
            payload = {
                "run_id": run_id,
                "stage": stage,
                "batch_id": bid,
                "ts": _utc_now(),
                "deltas": filtered,
            }
            if status:
                payload["status"] = status
            with open(fpath, "w", encoding="utf-8") as f:
                json.dump(payload, f, separators=(",", ":"), ensure_ascii=False)
            return fpath
        except Exception as exc:
            logger.warning("Progress event write skipped (speed-first ADR-006): %s", exc)
            return None

    def latest_run_id(self) -> Optional[str]:
        if not os.path.isdir(self.events_root):
            return None
        candidates: List[tuple[float, str]] = []
        for name in os.listdir(self.events_root):
            rdir = os.path.join(self.events_root, name)
            meta = os.path.join(rdir, "_meta.json")
            if os.path.isdir(rdir):
                mtime = os.path.getmtime(meta) if os.path.exists(meta) else os.path.getmtime(rdir)
                candidates.append((mtime, name))
        if not candidates:
            return None
        candidates.sort(key=lambda x: x[0], reverse=True)
        return candidates[0][1]

    def list_events(self, run_id: str) -> List[Dict[str, Any]]:
        rdir = self._run_dir(run_id)
        if not os.path.isdir(rdir):
            return []
        events: List[Dict[str, Any]] = []
        for fname in sorted(os.listdir(rdir)):
            if not fname.endswith(".json") or fname.startswith("_") or ".tmp." in fname:
                continue
            fpath = os.path.join(rdir, fname)
            try:
                with open(fpath, "r", encoding="utf-8") as f:
                    events.append(json.load(f))
            except (OSError, json.JSONDecodeError):
                # Best-effort eventual consistency: skip partial/corrupt telemetry file
                continue
        return events

    def aggregate_progress(self, run_id: Optional[str] = None) -> Dict[str, Any]:
        target_run = run_id or self.latest_run_id()
        if not target_run:
            return compute_overall_progress_snapshot({"run_id": None, "status": "IDLE"})
        rdir = self._run_dir(target_run)
        meta_path = os.path.join(rdir, "_meta.json")
        meta: Optional[Dict[str, Any]] = None
        if os.path.exists(meta_path):
            try:
                with open(meta_path, "r", encoding="utf-8") as f:
                    meta = json.load(f)
            except (OSError, json.JSONDecodeError):
                meta = None
        events = self.list_events(target_run)
        return _aggregate_meta_and_events(target_run, meta, events)


class S3ProgressEventStore:
    """Lock-free single-region S3 individual progress event store for Lambda swarms."""

    def __init__(self, bucket: str, s3_client: Any, prefix: str = "progress_events") -> None:
        self.bucket = bucket
        self.s3 = s3_client
        self.prefix = prefix.strip("/")

    def _run_prefix(self, run_id: str) -> str:
        safe_run = "".join(c if c.isalnum() or c in ("-", "_", ".") else "_" for c in str(run_id))
        return f"{self.prefix}/{safe_run}"

    def init_run(self, run_id: str, total_discovered: int) -> str:
        key = f"{self._run_prefix(run_id)}/_meta.json"
        now = _utc_now()
        payload = {
            "run_id": run_id,
            "total_discovered": int(total_discovered),
            "started_at": now,
            "updated_at": now,
            "tracking_mode": "individual_event_files",
        }
        self.s3.put_object(
            Bucket=self.bucket,
            Key=key,
            Body=json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8"),
            ContentType="application/json",
            ServerSideEncryption="AES256",
        )
        return f"s3://{self.bucket}/{key}"

    def emit_event(
        self,
        run_id: str,
        stage: str,
        deltas: Dict[str, int],
        *,
        status: Optional[str] = None,
        batch_id: Optional[str] = None,
    ) -> Optional[str]:
        filtered = {k: int(v) for k, v in (deltas or {}).items() if k in PROGRESS_FIELDS and int(v) != 0}
        if not filtered and not status:
            return None
        try:
            bid = batch_id or uuid.uuid4().hex[:8]
            epoch_ms = int(time.time() * 1000)
            safe_stage = "".join(c if c.isalnum() or c in ("-", "_") else "_" for c in stage)
            key = f"{self._run_prefix(run_id)}/{epoch_ms:013d}_{safe_stage}_{bid}.json"
            payload = {
                "run_id": run_id,
                "stage": stage,
                "batch_id": bid,
                "ts": _utc_now(),
                "deltas": filtered,
            }
            if status:
                payload["status"] = status
            self.s3.put_object(
                Bucket=self.bucket,
                Key=key,
                Body=json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8"),
                ContentType="application/json",
                ServerSideEncryption="AES256",
            )
            return f"s3://{self.bucket}/{key}"
        except Exception as exc:
            logger.warning("S3 progress event write skipped (speed-first ADR-006): %s", exc)
            return None

    def latest_run_id(self) -> Optional[str]:
        resp = self.s3.list_objects_v2(Bucket=self.bucket, Prefix=f"{self.prefix}/", Delimiter="/")
        prefixes = [p.get("Prefix", "") for p in resp.get("CommonPrefixes", [])]
        if not prefixes:
            return None
        run_ids = sorted(p.rstrip("/").split("/")[-1] for p in prefixes if p)
        return run_ids[-1] if run_ids else None

    def list_events(self, run_id: str) -> List[Dict[str, Any]]:
        prefix = f"{self._run_prefix(run_id)}/"
        events: List[Dict[str, Any]] = []
        paginator = self.s3.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=self.bucket, Prefix=prefix):
            for obj in page.get("Contents", []):
                key = obj["Key"]
                fname = key.rsplit("/", 1)[-1]
                if not fname.endswith(".json") or fname.startswith("_"):
                    continue
                try:
                    raw = self.s3.get_object(Bucket=self.bucket, Key=key)["Body"].read()
                    events.append(json.loads(raw.decode("utf-8")))
                except Exception:
                    continue
        return events

    def aggregate_progress(self, run_id: Optional[str] = None) -> Dict[str, Any]:
        target_run = run_id or self.latest_run_id()
        if not target_run:
            return compute_overall_progress_snapshot({"run_id": None, "status": "IDLE"})
        meta: Optional[Dict[str, Any]] = None
        try:
            raw = self.s3.get_object(
                Bucket=self.bucket, Key=f"{self._run_prefix(target_run)}/_meta.json"
            )["Body"].read()
            meta = json.loads(raw.decode("utf-8"))
        except Exception:
            meta = None
        events = self.list_events(target_run)
        return _aggregate_meta_and_events(target_run, meta, events)
