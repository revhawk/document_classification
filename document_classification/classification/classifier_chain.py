"""Unified Classification Facade (Re-exports catalog, single-region backends, and LangGraph router)."""

from document_classification.classification.backends import (
    AWSBedrockClassifier,
    AWSSageMakerRuntimeClassifier,
    AWSSageMakerVLLMClassifier,
    ClassificationDecision,
    ClassifierBackend,
    MockClassifier,
    _build_classification_prompt,
    _normalize_probabilities,
    build_classifier_backend,
    resolve_pinned_region,
)
from document_classification.classification.catalog import (
    _extract_criteria,
    _match_deterministic_rule,
    load_catalog,
    resolve_target_path,
)
from document_classification.classification.langgraph_router import (
    ClassifierState,
    StateStore,
    _append_jsonl_line,
    _format_document_evidence,
    build_classification_graph,
)

__all__ = [
    "load_catalog",
    "resolve_target_path",
    "_extract_criteria",
    "_match_deterministic_rule",
    "ClassificationDecision",
    "ClassifierBackend",
    "_normalize_probabilities",
    "_build_classification_prompt",
    "AWSBedrockClassifier",
    "MockClassifier",
    "AWSSageMakerRuntimeClassifier",
    "AWSSageMakerVLLMClassifier",
    "resolve_pinned_region",
    "build_classifier_backend",
    "StateStore",
    "ClassifierState",
    "_format_document_evidence",
    "build_classification_graph",
    "_append_jsonl_line",
]
