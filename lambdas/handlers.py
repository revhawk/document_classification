"""Backward-compatible AWS Lambda handler shims delegating to the modular package."""

from document_classification.pipeline.handlers import (
    classify_handler,
    export_excel_handler,
    hitl_api_handler,
    ocr_handler,
    triage_extract_handler,
)

__all__ = [
    "triage_extract_handler",
    "ocr_handler",
    "classify_handler",
    "export_excel_handler",
    "hitl_api_handler",
]
