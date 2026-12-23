"""Catalog loading, taxonomy route resolution, and Stage-0 deterministic rule matching."""

from __future__ import annotations

import re
from typing import Any, Dict, List, Optional

import yaml


def load_catalog(catalog_path: str = "routing.catalog.yaml") -> Dict[str, Any]:
    with open(catalog_path, "r", encoding="utf-8") as f:
        catalog = yaml.safe_load(f)
    if not isinstance(catalog, dict) or "taxonomy" not in catalog:
        raise ValueError(f"Invalid catalog at '{catalog_path}': missing 'taxonomy' section.")
    return catalog


def resolve_target_path(taxonomy: Dict[str, Any], route_path: List[str]) -> str:
    """Resolve the OpenText target path for a full or partial route."""
    if not route_path:
        return "/archive/unclassified_review/"
    if route_path[0] == "_unreadable":
        return "N/A - MANUAL REPAIR OR OCR REQUIRED"
    if route_path[0] == "_new_category_candidate":
        return "/archive/unclassified_review/"

    node: Dict[str, Any] = taxonomy
    resolved = "/archive/unclassified_review/"
    for segment in route_path:
        if segment == "_manual_review":
            return f"{resolved.rstrip('/')}/_manual_review/"
        if isinstance(node, dict) and segment in node:
            entry = node[segment]
            if isinstance(entry, dict):
                if "target_path" in entry:
                    resolved = entry["target_path"]
                node = entry.get("children", {})
            else:
                break
        else:
            break
    return resolved


def _extract_criteria(nodes: Dict[str, Any]) -> Dict[str, str]:
    criteria: Dict[str, str] = {}
    for key, val in nodes.items():
        if isinstance(val, dict):
            criteria[key] = str(val.get("description", key)).strip()
        else:
            criteria[key] = str(val).strip()
    return criteria




def _match_deterministic_rule(
    rules: List[Dict[str, Any]],
    title: str,
    top_heading: str,
    text: str,
) -> Optional[Dict[str, Any]]:
    haystack = f"{title}\n{top_heading}\n{text}"
    for rule in rules:
        patterns = rule.get("patterns", [])
        if patterns and any(re.search(pat, haystack, flags=re.DOTALL) for pat in patterns):
            return rule
    return None


