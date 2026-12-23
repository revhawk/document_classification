"""Pluggable OCR Hook Interface & Stubs for Scanned / Image-Only PDFs.

All cloud OCR implementations enforce strict single-region AWS UK/Ireland data
locality (pinned to ONE region: eu-west-2 London OR eu-west-1 Ireland).
Local in-VPC OCR executes entirely within the worker container with zero egress.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Iterable, Optional, Protocol

from document_classification.core.locality import (
    DataLocalityError,
    validate_aws_region,
    validate_runtime_region_alignment,
)


@dataclass(frozen=True)
class OCRResult:
    """Standardized return payload from any OCRHook implementation."""

    text: str
    engine: str
    performed: bool
    confidence: Optional[float] = None
    pages_processed: int = 0
    error: Optional[str] = None


class OCRHook(Protocol):
    """Protocol implemented by OCR hooks invoked when PDF triage detects a scan."""

    name: str

    def extract_text(self, file_path: str, max_pages: int = 5) -> OCRResult:
        """Extract text from a scanned/image-only PDF without modifying the source file."""
        ...


def _validate_single_ocr_region(
    region: str,
    *,
    pinned_region: Optional[str] = None,
    allowed_regions: Optional[Iterable[str]] = None,
) -> str:
    validated_region = validate_aws_region(region, allowed_regions=allowed_regions)
    if pinned_region is not None:
        validated_pinned = validate_aws_region(pinned_region, allowed_regions=allowed_regions)
        if validated_region != validated_pinned:
            raise DataLocalityError(
                f"OCR region '{validated_region}' mismatches pinned AWS region "
                f"'{validated_pinned}'. Strict single-region locality forbids cross-region OCR."
            )
    return validate_runtime_region_alignment(validated_region, allowed_regions=allowed_regions)


class StubOCRHook:
    """Default read-only OCR hook stub.

    Does not invoke any OCR engine. Cleanly flags scanned PDFs as
    `scanned_needs_ocr` so downstream operations can route them to an
    approved in-region Textract or in-VPC OCR batch queue.
    """

    name = "stub"

    def extract_text(self, file_path: str, max_pages: int = 5) -> OCRResult:
        return OCRResult(
            text="",
            engine=self.name,
            performed=False,
            confidence=None,
            pages_processed=0,
            error="OCR stub active: scanned PDF queued for external OCR pipeline.",
        )


class AWSTextractOCRHook:
    """Strict single-region Amazon Textract OCR hook (eu-west-2 OR eu-west-1).

    Renders up to `max_pages` to PNG in memory via PyMuPDF and invokes synchronous
    `detect_document_text` directly in the single pinned region (no S3 staging writes).
    """

    name = "aws_textract"

    def __init__(
        self,
        region: str = "eu-west-2",
        max_bytes: int = 5 * 1024 * 1024,
        *,
        pinned_region: Optional[str] = None,
        allowed_regions: Optional[Iterable[str]] = None,
        client: Any = None,
    ) -> None:
        self.region = _validate_single_ocr_region(
            region,
            pinned_region=pinned_region,
            allowed_regions=allowed_regions,
        )
        self.allowed_regions = tuple(allowed_regions) if allowed_regions is not None else None
        self.max_bytes = max_bytes
        if client is not None:
            meta = getattr(client, "meta", None)
            client_region = getattr(meta, "region_name", None)
            if isinstance(client_region, str) and client_region.strip():
                if client_region.strip().lower() != self.region:
                    raise DataLocalityError(
                        f"Provided Textract client region '{client_region}' mismatches "
                        f"pinned region '{self.region}'."
                    )
        self._client = client

    def _get_client(self):
        validate_runtime_region_alignment(self.region, allowed_regions=self.allowed_regions)
        if self._client is None:
            try:
                import boto3
            except ImportError as exc:
                raise RuntimeError(
                    "boto3 is required for AWSTextractOCRHook. Install with: pip install boto3"
                ) from exc
            self._client = boto3.client("textract", region_name=self.region)
        return self._client

    def extract_text(self, file_path: str, max_pages: int = 5) -> OCRResult:
        """Render up to `max_pages` to PNG in memory and run single-region Textract."""
        try:
            import fitz  # PyMuPDF

            client = self._get_client()
            collected_lines: list[str] = []
            confidences: list[float] = []
            pages_done = 0

            with fitz.open(file_path) as doc:
                for page_idx in range(min(len(doc), max_pages)):
                    pix = doc[page_idx].get_pixmap(dpi=200)
                    img_bytes = pix.tobytes("png")
                    if len(img_bytes) > self.max_bytes:
                        pix = doc[page_idx].get_pixmap(dpi=150)
                        img_bytes = pix.tobytes("png")

                    resp = client.detect_document_text(Document={"Bytes": img_bytes})
                    pages_done += 1
                    for block in resp.get("Blocks", []):
                        if block.get("BlockType") == "LINE" and block.get("Text"):
                            collected_lines.append(block["Text"])
                            if "Confidence" in block:
                                confidences.append(float(block["Confidence"]) / 100.0)

            text = "\n".join(collected_lines).strip()
            mean_conf = round(sum(confidences) / len(confidences), 4) if confidences else None
            return OCRResult(
                text=text,
                engine=f"{self.name}:{self.region}",
                performed=True,
                confidence=mean_conf,
                pages_processed=pages_done,
                error=None if text else "Textract returned zero text lines.",
            )
        except DataLocalityError:
            raise
        except Exception as exc:
            return OCRResult(
                text="",
                engine=f"{self.name}:{self.region}",
                performed=False,
                confidence=None,
                pages_processed=0,
                error=f"Textract OCR failed ({type(exc).__name__}): {exc}",
            )


class LocalInVPCOCRHook:
    """Stub for in-VPC local OCR (e.g., PaddleOCR, Tesseract, or Docling on AWS ECS/EC2).

    Runs 100% locally inside your single pinned UK/Ireland VPC with zero external calls.
    """

    name = "local_vpc_ocr"

    def extract_text(self, file_path: str, max_pages: int = 5) -> OCRResult:
        return OCRResult(
            text="",
            engine=self.name,
            performed=False,
            confidence=None,
            pages_processed=0,
            error=(
                "LocalInVPCOCRHook is a stub. Wire PaddleOCR, Tesseract, or Docling "
                "inside your pinned-region worker container to enable local OCR."
            ),
        )


def build_ocr_hook(
    ocr_backend: str = "stub",
    region: str = "eu-west-2",
    *,
    pinned_region: Optional[str] = None,
    allowed_regions: Optional[Iterable[str]] = None,
) -> OCRHook:
    """Factory returning the configured single-region UK/Ireland-compliant OCR hook."""
    # Always verify region alignment even for stub/local hooks so misconfigured regions fail fast
    validated_region = _validate_single_ocr_region(
        region,
        pinned_region=pinned_region,
        allowed_regions=allowed_regions,
    )
    backend = (ocr_backend or "stub").strip().lower()
    if backend == "stub":
        return StubOCRHook()
    if backend == "textract":
        return AWSTextractOCRHook(
            region=validated_region,
            pinned_region=validated_region,
            allowed_regions=allowed_regions,
        )
    if backend in ("local", "local_vpc", "local_vpc_ocr"):
        return LocalInVPCOCRHook()
    raise ValueError(
        f"Unsupported ocr_backend '{ocr_backend}'. Use 'stub', 'textract', or 'local_vpc'."
    )
