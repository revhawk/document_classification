"""Sharded JSON Sidecar Store with Deterministic `file_id`, Stage Progression & Restart Support.

Never writes into the read-only source corpus. Sidecars live under a dedicated
output/work prefix sharded by the first 2 hex chars of `file_id`:
    <base>/sidecars/<file_id[:2]>/<file_id>.json(.gz)

Key features:
  - Deterministic `file_id = sha256(f"{source_path}:{content_sha256}")[:16]`
  - Progression stages: DISCOVERED -> TRIAGED -> OCR_DONE -> CLASSIFIED -> HITL_APPROVED -> EXPORTED
  - Zero-waste restarts: skip completed stages when `content_sha256` & `catalog_version` match
  - `--reclassify-from-sidecars` support: re-run classification after updating catalog without
    re-reading PDFs or re-paying for Textract OCR
  - Optional PII masking on persisted snippet previews and extracted entities
  - Per-stage latency (ms) and Bedrock token/cache telemetry for 10-min SLA profiling
  - Pluggable LocalSidecarStore (dev/CI) and S3SidecarStore (strict eu-west-2 / eu-west-1)
"""

from __future__ import annotations

import gzip
import hashlib
import json
import os
import re
from datetime import datetime, timezone
from typing import Any, Dict, Iterable, List, Optional, Protocol

from document_classification.core.locality import validate_runtime_region_alignment

SIDECAR_SCHEMA_VERSION = "1.0"

STAGE_ORDER: Dict[str, int] = {
    "DISCOVERED": 0,
    "TRIAGED": 1,
    "OCR_DONE": 2,
    "CLASSIFIED": 3,
    "HITL_APPROVED": 4,
    "EXPORTED": 5,
}

# Lightweight regexes for redacting common UK/US PII before persisting sidecar previews
_PII_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("REDACTED_SSN", re.compile(r"\b\d{3}-\d{2}-\d{4}\b")),
    ("REDACTED_UK_NINO", re.compile(r"\b[A-CEGHJ-PR-TW-Z]{2}\s?\d{2}\s?\d{2}\s?\d{2}\s?[A-D]\b", re.IGNORECASE)),
    ("REDACTED_SORT_ACCT", re.compile(r"\b\d{2}-\d{2}-\d{2}\b")),
    ("REDACTED_EMAIL", re.compile(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b")),
)


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def compute_file_id(source_path: str, content_sha256: str) -> str:
    """Deterministic 16-hex-char file_id uniquely identifying (source_path, content_sha256)."""
    raw = f"{source_path}:{content_sha256}".encode("utf-8")
    return hashlib.sha256(raw).hexdigest()[:16]


def redact_pii_text(text: str) -> str:
    """Mask common UK/US PII tokens in text stored inside sidecar JSON files."""
    if not text:
        return text
    masked = text
    for label, pattern in _PII_PATTERNS:
        masked = pattern.sub(f"[{label}]", masked)
    return masked


def detect_pii_summary(text: str) -> Dict[str, Any]:
    """Count PII categories without storing raw PII values (GDPR/compliance heatmap)."""
    if not text:
        return {"has_pii": False, "types": [], "counts": {}}
    counts: Dict[str, int] = {}
    for label, pattern in _PII_PATTERNS:
        hits = len(pattern.findall(text))
        if hits > 0:
            short_name = label.removeprefix("REDACTED_")
            counts[short_name] = hits
    types = sorted(counts.keys())
    return {"has_pii": bool(types), "types": types, "counts": counts}


def sidecar_relative_key(file_id: str, *, compressed: bool = False) -> str:
    shard = file_id[:2] if len(file_id) >= 2 else "00"
    ext = ".json.gz" if compressed else ".json"
    return f"sidecars/{shard}/{file_id}{ext}"


def stage_at_least(current_stage: Optional[str], target_stage: str) -> bool:
    return STAGE_ORDER.get(current_stage or "", -1) >= STAGE_ORDER.get(target_stage, 999)


def new_sidecar(
    *,
    file_id: str,
    run_id: str,
    source_path: str,
    file_name: str,
    content_sha256: str,
    file_size: int,
    format_ext: str,
    catalog_version: str,
) -> Dict[str, Any]:
    now = utc_now_iso()
    return {
        "schema_version": SIDECAR_SCHEMA_VERSION,
        "file_id": file_id,
        "run_id": run_id,
        "source_path": source_path,
        "file_name": file_name,
        "content_sha256": content_sha256,
        "file_size": file_size,
        "format_ext": format_ext,
        "catalog_version": catalog_version,
        "stage": "DISCOVERED",
        "simhash64": None,
        "pii": {"has_pii": False, "types": [], "counts": {}},
        "extraction": {},
        "ocr": {"performed": False, "engine": None, "confidence": None, "pages_processed": 0},
        "entities": {"extracted": {}, "entity_match_score": 0.0, "matched_fields": []},
        "classification": {},
        "hitl": {
            "status": "NOT_REQUIRED",
            "reviewer": None,
            "override_route": None,
            "override_target_path": None,
            "override_reason": None,
            "reviewed_at": None,
        },
        "telemetry": {
            "triage_ms": 0,
            "ocr_ms": 0,
            "classify_ms": 0,
            "input_tokens": 0,
            "output_tokens": 0,
            "cache_read_tokens": 0,
        },
        "stage_history": [{"stage": "DISCOVERED", "at": now}],
        "created_at": now,
        "updated_at": now,
    }


def advance_sidecar_stage(
    sidecar: Dict[str, Any],
    new_stage: str,
    *,
    note: Optional[str] = None,
) -> Dict[str, Any]:
    now = utc_now_iso()
    sidecar["stage"] = new_stage
    sidecar["updated_at"] = now
    entry: Dict[str, Any] = {"stage": new_stage, "at": now}
    if note:
        entry["note"] = note
    sidecar.setdefault("stage_history", []).append(entry)
    return sidecar


def can_skip_stage(
    existing: Optional[Dict[str, Any]],
    *,
    target_stage: str,
    content_sha256: str,
    catalog_version: Optional[str] = None,
) -> bool:
    """Return True if an existing sidecar proves `target_stage` is already valid & complete."""
    if not existing:
        return False
    if existing.get("content_sha256") != content_sha256:
        return False
    if not stage_at_least(existing.get("stage"), target_stage):
        return False
    if catalog_version is not None and target_stage in ("CLASSIFIED", "HITL_APPROVED", "EXPORTED"):
        if existing.get("catalog_version") != catalog_version:
            return False
    return True


class SidecarStore(Protocol):
    def get(self, file_id: str) -> Optional[Dict[str, Any]]: ...
    def put(self, sidecar: Dict[str, Any]) -> str: ...
    def list_file_ids(self) -> List[str]: ...


class LocalSidecarStore:
    """Filesystem JSON/GZIP sidecar store with atomic temp-file rename."""

    def __init__(self, base_dir: str, *, compressed: bool = False) -> None:
        self.base_dir = base_dir
        self.compressed = compressed
        os.makedirs(os.path.join(self.base_dir, "sidecars"), exist_ok=True)

    def _path_for(self, file_id: str) -> str:
        return os.path.join(self.base_dir, sidecar_relative_key(file_id, compressed=self.compressed))

    def get(self, file_id: str) -> Optional[Dict[str, Any]]:
        path = self._path_for(file_id)
        if not os.path.exists(path):
            return None
        if self.compressed:
            with gzip.open(path, "rt", encoding="utf-8") as f:
                return json.load(f)
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)

    def put(self, sidecar: Dict[str, Any]) -> str:
        file_id = str(sidecar["file_id"])
        path = self._path_for(file_id)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        tmp_path = f"{path}.tmp.{os.getpid()}"
        payload = json.dumps(sidecar, ensure_ascii=False, indent=2)
        if self.compressed:
            with gzip.open(tmp_path, "wt", encoding="utf-8") as f:
                f.write(payload)
        else:
            with open(tmp_path, "w", encoding="utf-8") as f:
                f.write(payload)
        os.replace(tmp_path, path)
        return path

    def list_file_ids(self) -> List[str]:
        root = os.path.join(self.base_dir, "sidecars")
        if not os.path.exists(root):
            return []
        ids: List[str] = []
        for _dirpath, _dirs, files in os.walk(root):
            for fname in sorted(files):
                if fname.endswith(".json.gz"):
                    ids.append(fname[:-8])
                elif fname.endswith(".json"):
                    ids.append(fname[:-5])
        return ids


class S3SidecarStore:
    """Strict single-region S3 JSON/GZIP sidecar store (eu-west-2 OR eu-west-1)."""

    def __init__(
        self,
        bucket: str,
        *,
        region: str = "eu-west-2",
        prefix: str = "",
        compressed: bool = True,
        allowed_regions: Optional[Iterable[str]] = None,
        client: Any = None,
    ) -> None:
        self.region = validate_runtime_region_alignment(region, allowed_regions=allowed_regions)
        self.bucket = bucket
        self.prefix = prefix.strip("/")
        self.compressed = compressed
        self._client = client

    def _get_client(self):
        if self._client is None:
            import boto3
            from botocore.config import Config

            self._client = boto3.client(
                "s3",
                region_name=self.region,
                config=Config(max_pool_connections=32, retries={"max_attempts": 4, "mode": "adaptive"}),
            )
        return self._client

    def _key_for(self, file_id: str) -> str:
        rel = sidecar_relative_key(file_id, compressed=self.compressed)
        return f"{self.prefix}/{rel}" if self.prefix else rel

    def get(self, file_id: str) -> Optional[Dict[str, Any]]:
        key = self._key_for(file_id)
        try:
            resp = self._get_client().get_object(Bucket=self.bucket, Key=key)
            raw = resp["Body"].read()
            if self.compressed:
                raw = gzip.decompress(raw)
            return json.loads(raw.decode("utf-8"))
        except Exception as exc:
            code = getattr(exc, "response", {}).get("Error", {}).get("Code", "")
            if code in ("NoSuchKey", "404") or isinstance(exc, KeyError):
                return None
            raise

    def put(self, sidecar: Dict[str, Any]) -> str:
        file_id = str(sidecar["file_id"])
        key = self._key_for(file_id)
        raw = json.dumps(sidecar, ensure_ascii=False).encode("utf-8")
        kwargs: Dict[str, Any] = {
            "Bucket": self.bucket,
            "Key": key,
            "ContentType": "application/json",
            "ServerSideEncryption": "AES256",
        }
        if self.compressed:
            raw = gzip.compress(raw)
            kwargs["ContentEncoding"] = "gzip"
        kwargs["Body"] = raw
        self._get_client().put_object(**kwargs)
        return f"s3://{self.bucket}/{key}"

    def list_file_ids(self) -> List[str]:
        base_prefix = f"{self.prefix}/sidecars/" if self.prefix else "sidecars/"
        paginator = self._get_client().get_paginator("list_objects_v2")
        ids: List[str] = []
        for page in paginator.paginate(Bucket=self.bucket, Prefix=base_prefix):
            for obj in page.get("Contents", []):
                fname = obj["Key"].rsplit("/", 1)[-1]
                if fname.endswith(".json.gz"):
                    ids.append(fname[:-8])
                elif fname.endswith(".json"):
                    ids.append(fname[:-5])
        return ids
