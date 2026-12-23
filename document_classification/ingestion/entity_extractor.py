"""Deterministic Structured Entity Extractor & Classification Weighting Engine.

Runs at £0.00 cost during `triage_extract` (and merges cleanly with Bedrock's
structured `extracted_entities` output when available) to:
  1. Extract high-signal enterprise document entities (invoice #, PO #, VAT/Tax ID,
     monetary amounts, dates, governing law, confidentiality terms, payroll tax codes,
     appraisal ratings, OpenAPI/runbook markers) with automatic PII masking.
  2. Score how well extracted entities align with a candidate category's
     `expected_entities` schema in `routing.catalog.yaml`.
  3. Compute weighted confidence:
        weighted_confidence = (1 - w) * model_confidence + w * entity_match_score
  4. Populate OpenText-ready metadata columns in the final Excel manifest.
"""

from __future__ import annotations

import re
from typing import Any, Dict, List, Optional, Tuple

from document_classification.storage.sidecar import redact_pii_text

# High-precision deterministic entity extractors (zero API cost)
_ENTITY_REGEXES: Dict[str, re.Pattern[str]] = {
    "invoice_number": re.compile(
        r"(?i)\b(?:invoice|inv)\s*(?:no\.?|number|#)?\s*[:#-]?\s*([A-Z0-9][A-Z0-9\-/]{2,24})\b"
    ),
    "po_number": re.compile(
        r"(?i)\b(?:purchase\s+order|p\.?o\.?)\s*(?:no\.?|number|#)?\s*[:#-]?\s*([A-Z0-9][A-Z0-9\-/]{2,20})\b"
    ),
    "total_amount": re.compile(
        r"(?i)\b(?:total|amount\s+due|balance\s+due|subtotal|gross\s+pay)\s*[:\-]?\s*((?:GBP|USD|EUR|£|\$|€)\s?[0-9][0-9,]*(?:\.[0-9]{2})?)"
    ),
    "currency_amount": re.compile(
        r"\b((?:GBP|USD|EUR)\s?[0-9][0-9,]*(?:\.[0-9]{2})?)|((?:£|\$|€)[0-9][0-9,]*(?:\.[0-9]{2})?)"
    ),
    "due_date": re.compile(
        r"(?i)\b(?:due\s+date|payment\s+due|net\s+30|net\s+60|payable\s+by)\s*[:\-]?\s*([A-Za-z0-9,\-\s/]{4,24})"
    ),
    "vat_or_tax_id": re.compile(
        r"(?i)\b(?:vat|ein|tin|utr|tax\s+id)\s*(?:no\.?|number|#)?\s*[:#-]?\s*([A-Z0-9\-]{5,20})\b"
    ),
    "utility_meter_or_account": re.compile(
        r"(?i)\b(?:mpan|mprn|meter\s+reading|kwh|electricity|water\s+supply|broadband|telecom|utility\s+bill)\b"
    ),
    "document_date": re.compile(
        r"\b(\d{4}-\d{2}-\d{2}|\d{1,2}/\d{1,2}/\d{2,4}|(?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)[a-z]*\s+\d{1,2},?\s+\d{4})\b",
        re.IGNORECASE,
    ),
    "tax_year": re.compile(
        r"(?i)\b(?:tax\s+year|fiscal\s+year|fy|year\s+ended)\s*[:\-]?\s*(20\d{2}(?:[-/]20?\d{2})?)\b"
    ),
    "payroll_form_code": re.compile(
        r"(?i)\b(form\s+w-?2|form\s+1099|p60|p45|p11d|paye\s+summary|national\s+insurance)\b"
    ),
    "financial_statement_term": re.compile(
        r"(?i)\b(balance\s+sheet|income\s+statement|profit\s+and\s+loss|cash\s+flow\s+statement|general\s+ledger|ebitda)\b"
    ),
    "auditor_opinion_term": re.compile(
        r"(?i)\b(independent\s+auditor|unqualified\s+opinion|statutory\s+audit|true\s+and\s+fair\s+view|isa\s+\(uk\))\b"
    ),
    "confidentiality_term": re.compile(
        r"(?i)\b(non-?disclosure\s+agreement|confidential\s+information|disclosing\s+party|receiving\s+party|nda)\b"
    ),
    "contract_clause": re.compile(
        r"(?i)\b(master\s+service\s+agreement|statement\s+of\s+work|service\s+level\s+agreement|indemnification|governing\s+law|whereas)\b"
    ),
    "governing_law": re.compile(
        r"(?i)\b(?:governed\s+by\s+the\s+laws\s+of|jurisdiction\s+of)\s+([A-Za-z\s]{3,40})"
    ),
    "regulatory_authority": re.compile(
        r"(?i)\b(fca|ico|gdpr|uk\s+gdpr|sec\s+filing|consent\s+decree|regulatory\s+filing|statutory\s+notice)\b"
    ),
    "resume_markers": re.compile(
        r"(?i)\b(curriculum\s+vitae|work\s+experience|professional\s+summary|education|skills|references\s+available)\b"
    ),
    "interview_markers": re.compile(
        r"(?i)\b(interview\s+scorecard|candidate\s+evaluation|hiring\s+recommendation|strong\s+hire|interviewer\s+feedback)\b"
    ),
    "appraisal_markers": re.compile(
        r"(?i)\b(performance\s+review|annual\s+appraisal|exceeds\s+expectations|meets\s+expectations|development\s+goals|pip)\b"
    ),
    "hr_onboarding_markers": re.compile(
        r"(?i)\b(offer\s+letter|employee\s+handbook|onboarding\s+checklist|benefits\s+enrollment|termination\s+notice|policy\s+acknowledgment)\b"
    ),
    "api_schema_markers": re.compile(
        r"(?i)\b(openapi|swagger|graphql|endpoint|create\s+table|foreign\s+key|json\s+schema|http\s+200|rest\s+api)\b"
    ),
    "architecture_markers": re.compile(
        r"(?i)\b(architecture\s+decision|rfc-|system\s+design|vpc\s+privatelink|microservice|sequence\s+diagram|data\s+flow)\b"
    ),
    "runbook_markers": re.compile(
        r"(?i)\b(runbook|incident\s+response|on-?call|rollback\s+procedure|disaster\s+recovery|postmortem|sev-?[12])\b"
    ),
    "security_assessment_markers": re.compile(
        r"(?i)\b(penetration\s+test|vulnerability\s+assessment|cvss|owasp|soc\s?2|iso\s?27001|threat\s+model)\b"
    ),
}


def extract_deterministic_entities(
    text: str,
    *,
    title: str = "",
    top_heading: str = "",
    redact_pii: bool = True,
) -> Dict[str, str]:
    """Extract normalized key-value entities from document text at zero model cost."""
    haystack = f"{title}\n{top_heading}\n{text}"
    found: Dict[str, str] = {}

    for field_name, pattern in _ENTITY_REGEXES.items():
        match = pattern.search(haystack)
        if not match:
            continue
        # Pick the first non-empty capture group, else the full matched span
        val = ""
        if match.groups():
            for grp in match.groups():
                if grp and grp.strip():
                    val = grp.strip()
                    break
        if not val:
            val = match.group(0).strip()
        val = " ".join(val.split())[:120]
        if redact_pii:
            val = redact_pii_text(val)
        if val:
            found[field_name] = val

    return found


def merge_entities(
    deterministic: Dict[str, Any],
    model_entities: Optional[Dict[str, Any]] = None,
    *,
    redact_pii: bool = True,
) -> Dict[str, str]:
    """Merge deterministic and model-extracted entities cleanly (model fills gaps)."""
    merged: Dict[str, str] = {}
    for k, v in (deterministic or {}).items():
        if v is not None and str(v).strip():
            s = str(v).strip()[:120]
            merged[str(k)] = redact_pii_text(s) if redact_pii else s

    for k, v in (model_entities or {}).items():
        key = str(k).strip()
        if not key or v is None:
            continue
        s = str(v).strip()[:120]
        if not s or s.lower() in ("none", "n/a", "null", "unknown"):
            continue
        if key not in merged:
            merged[key] = redact_pii_text(s) if redact_pii else s

    return merged


def flatten_leaf_taxonomy(taxonomy: Dict[str, Any]) -> Dict[str, Dict[str, Any]]:
    """Flatten nested taxonomy tree into `L1/L2/L3` -> leaf metadata dict."""
    leaves: Dict[str, Dict[str, Any]] = {}

    def _walk(node: Dict[str, Any], prefix: List[str], inherited_path: str) -> None:
        for key, val in node.items():
            cur_route = prefix + [key]
            if isinstance(val, dict):
                cur_path = str(val.get("target_path") or inherited_path)
                children = val.get("children")
                if isinstance(children, dict) and children:
                    _walk(children, cur_route, cur_path)
                else:
                    leaves["/".join(cur_route)] = {
                        "route": cur_route,
                        "target_path": cur_path,
                        "description": str(val.get("description", key)).strip(),
                        "document_description": str(
                            val.get("document_description") or val.get("description", key)
                        ).strip(),
                        "expected_entities": dict(val.get("expected_entities") or {}),
                    }
            else:
                leaves["/".join(cur_route)] = {
                    "route": cur_route,
                    "target_path": inherited_path,
                    "description": str(val).strip(),
                    "document_description": str(val).strip(),
                    "expected_entities": {},
                }

    _walk(taxonomy, [], "/archive/unclassified_review/")
    return leaves


def compute_entity_match_score(
    extracted_entities: Dict[str, Any],
    expected_entities: Dict[str, float],
) -> Tuple[float, List[str]]:
    """Score extracted entities against a category's weighted `expected_entities` schema.

    Returns `(score_in_0_to_1, matched_entity_keys)`.
    When a category has no `expected_entities` configured, returns `(0.5, [])` (neutral).
    """
    if not expected_entities:
        return 0.5, []

    total_weight = sum(max(0.0, float(w)) for w in expected_entities.values())
    if total_weight <= 0.0:
        return 0.5, []

    matched_weight = 0.0
    matched_keys: List[str] = []
    present = {
        k for k, v in (extracted_entities or {}).items() if v is not None and str(v).strip() != ""
    }

    for entity_key, weight in expected_entities.items():
        if entity_key in present:
            matched_weight += max(0.0, float(weight))
            matched_keys.append(entity_key)

    return round(min(1.0, matched_weight / total_weight), 4), matched_keys


def combine_weighted_confidence(
    model_confidence: float,
    entity_match_score: float,
    *,
    entity_weight: float = 0.20,
    has_expected_entities: bool = True,
) -> float:
    """Blend model confidence with structured entity alignment score without risking quality.

    If a category defines no expected entities, returns raw `model_confidence`.
    Otherwise computes `(1 - w) * model_confidence + w * entity_match_score`.
    """
    mc = min(1.0, max(0.0, float(model_confidence)))
    if not has_expected_entities:
        return round(mc, 4)
    w = min(0.50, max(0.0, float(entity_weight)))
    es = min(1.0, max(0.0, float(entity_match_score)))
    return round((1.0 - w) * mc + w * es, 4)
