"""Multi-format read-only extraction, single-region OCR hooks, and entity extraction."""

from document_classification.ingestion.entity_extractor import (
    combine_weighted_confidence,
    compute_entity_match_score,
    extract_deterministic_entities,
    flatten_leaf_taxonomy,
    merge_entities,
)
from document_classification.ingestion.extractor import (
    SUPPORTED_EXTENSIONS,
    compute_sha256,
    extract_document_signature,
)
from document_classification.ingestion.ocr_hooks import (
    AWSTextractOCRHook,
    LocalInVPCOCRHook,
    OCRHook,
    OCRResult,
    StubOCRHook,
    build_ocr_hook,
)

__all__ = [
    "SUPPORTED_EXTENSIONS",
    "compute_sha256",
    "extract_document_signature",
    "OCRHook",
    "OCRResult",
    "StubOCRHook",
    "AWSTextractOCRHook",
    "LocalInVPCOCRHook",
    "build_ocr_hook",
    "extract_deterministic_entities",
    "merge_entities",
    "flatten_leaf_taxonomy",
    "compute_entity_match_score",
    "combine_weighted_confidence",
]
