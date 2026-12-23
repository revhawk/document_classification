"""Pure-stdlib 64-bit Boilerplate SimHash for Near-Duplicate / Template Clustering (ADR-015).

Zero external dependencies (~0.2ms/doc). Masks volatile numbers, dates, and monetary
amounts before shingling so two documents from the same template (e.g., vendor invoices
or standard NDAs with different counterparty dates/totals) map to a small Hamming distance.
"""

from __future__ import annotations

import hashlib
import re
from typing import Dict, List, Optional, Tuple

_VOLATILE_RE = re.compile(
    r"\b(?:\d{1,4}[-/]\d{1,2}[-/]\d{1,4}|[£$€]\s?\d[\d,]*(?:\.\d+)?|\d[\d,.]*)\b"
)
_WORD_RE = re.compile(r"[a-z]{2,}")


def normalize_for_template_hash(text: str) -> List[str]:
    """Strip volatile numbers/dates/currency so structural template tokens dominate."""
    cleaned = _VOLATILE_RE.sub(" <num> ", (text or "").lower())
    return _WORD_RE.findall(cleaned)


def compute_simhash64(text: str, *, shingle_size: int = 3) -> Optional[str]:
    """Compute a deterministic 16-hex-char 64-bit SimHash fingerprint (or None if too short)."""
    tokens = normalize_for_template_hash(text)
    if len(tokens) < 8:
        return None

    shingles: List[str] = []
    if len(tokens) >= shingle_size:
        shingles = [
            " ".join(tokens[i : i + shingle_size])
            for i in range(len(tokens) - shingle_size + 1)
        ]
    else:
        shingles = tokens

    weights = [0] * 64
    for sh in shingles:
        digest = hashlib.blake2b(sh.encode("utf-8"), digest_size=8).digest()
        val = int.from_bytes(digest, "big")
        for bit in range(64):
            if (val >> bit) & 1:
                weights[bit] += 1
            else:
                weights[bit] -= 1

    fp = 0
    for bit in range(64):
        if weights[bit] > 0:
            fp |= 1 << bit
    return f"{fp:016x}"


def hamming_distance(hex_a: str, hex_b: str) -> int:
    """Bitwise Hamming distance between two 64-bit hex SimHash fingerprints."""
    if not hex_a or not hex_b:
        return 64
    return (int(hex_a, 16) ^ int(hex_b, 16)).bit_count()


def is_near_duplicate(hex_a: Optional[str], hex_b: Optional[str], *, max_hamming: int = 4) -> bool:
    """Return True iff two documents share the same template within `max_hamming` bits."""
    if not hex_a or not hex_b:
        return False
    return hamming_distance(hex_a, hex_b) <= max_hamming


def cluster_near_duplicates(
    items: List[Tuple[str, Optional[str]]],
    *,
    max_hamming: int = 4,
) -> Dict[str, str]:
    """Map each near-duplicate `doc_id` to its cluster's canonical representative `doc_id`.

    Canonical representatives map to themselves; items without a fingerprint are solo clusters.
    """
    reps: List[Tuple[str, str]] = []
    mapping: Dict[str, str] = {}
    for doc_id, fp in items:
        if not fp:
            mapping[doc_id] = doc_id
            continue
        matched_rep: Optional[str] = None
        for rep_id, rep_fp in reps:
            if hamming_distance(fp, rep_fp) <= max_hamming:
                matched_rep = rep_id
                break
        if matched_rep is not None:
            mapping[doc_id] = matched_rep
        else:
            reps.append((doc_id, fp))
            mapping[doc_id] = doc_id
    return mapping
