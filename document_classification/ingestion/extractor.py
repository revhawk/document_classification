"""Multi-format Document Extractor, Triage Classifier & Streaming SHA-256 Hasher.

Read-only by design: never modifies, renames, or alters source files.
Supports: .pdf, .docx, .html, .htm, .txt (case-insensitive).

Includes:
  - Byte-size guardrails (min_file_bytes & extract_max_bytes from catalog)
  - Magic-byte / MIME verification to detect disguised/corrupt files
  - PDF triage: digital_native vs scanned_needs_ocr vs encrypted vs corrupt
  - Pluggable OCRHook invocation for scanned PDFs (stub by default)
  - Layout-sorted multi-page PDF extraction + multi-span heading merge
  - DOCX paragraphs, tables, headers/footers (with stdlib ZIP/XML fallback)
  - HTML script/style stripping with bounded reads
  - Head + tail snippet preservation (captures headers AND signature/total blocks)
"""

from __future__ import annotations

import hashlib
import os
import xml.etree.ElementTree as ET
import zipfile
from typing import Any, Dict, Optional

import pymupdf
from bs4 import BeautifulSoup

from document_classification.ingestion.ocr_hooks import OCRHook, StubOCRHook

SUPPORTED_EXTENSIONS: frozenset[str] = frozenset({".pdf", ".html", ".htm", ".docx", ".txt"})

_DOCX_NS = {"w": "http://schemas.openxmlformats.org/wordprocessingml/2006/main"}


def compute_sha256(file_path: str, chunk_size: int = 65536) -> str:
    """Stream-compute SHA-256 hex digest in memory-safe 64 KB chunks."""
    hasher = hashlib.sha256()
    with open(file_path, "rb") as f:
        while chunk := f.read(chunk_size):
            hasher.update(chunk)
    return hasher.hexdigest()


def detect_mime_type(file_path: str) -> str:
    """Best-effort magic-byte MIME detection (uses python-magic when available)."""
    try:
        import magic  # type: ignore

        return str(magic.from_file(file_path, mime=True))
    except Exception:
        pass

    try:
        with open(file_path, "rb") as f:
            header = f.read(512)
    except OSError:
        return "application/octet-stream"

    if header.startswith(b"%PDF"):
        return "application/pdf"
    if header.startswith(b"PK\x03\x04"):
        return "application/zip"
    stripped = header.lstrip().lower()
    if stripped.startswith((b"<!doctype html", b"<html", b"<head", b"<body")):
        return "text/html"
    if b"\x00" not in header:
        return "text/plain"
    return "application/octet-stream"


def build_head_tail_snippet(text: str, max_chars: int = 12000) -> str:
    """Keep leading content (75%) and trailing content (25%) when truncating."""
    cleaned = " ".join(text.split())
    if len(cleaned) <= max_chars:
        return cleaned
    marker = " ... [TRUNCATED] ... "
    budget = max(0, max_chars - len(marker))
    head_len = int(budget * 0.75)
    tail_len = budget - head_len
    if tail_len <= 0:
        return cleaned[:max_chars]
    return f"{cleaned[:head_len].rstrip()}{marker}{cleaned[-tail_len:].lstrip()}"


def _decode_bytes_with_fallback(raw: bytes) -> str:
    for enc in ("utf-8-sig", "utf-8", "cp1252", "latin-1"):
        try:
            return raw.decode(enc)
        except UnicodeDecodeError:
            continue
    return raw.decode("utf-8", errors="ignore")


def _extract_pdf_top_heading(page: pymupdf.Page) -> str:
    """Merge contiguous spans at the largest font size on Page 1 into a full heading."""
    blocks = page.get_text("dict").get("blocks", [])
    max_size = 0.0
    spans_with_size: list[tuple[float, str]] = []

    for b in blocks:
        for line in b.get("lines", []):
            for span in line.get("spans", []):
                txt = span.get("text", "").strip()
                size = float(span.get("size", 0.0))
                if txt and size > 0:
                    spans_with_size.append((size, txt))
                    if size > max_size:
                        max_size = size

    if max_size <= 0:
        return ""

    # Include all spans within 0.5pt of the largest font size
    heading_parts = [txt for size, txt in spans_with_size if abs(size - max_size) <= 0.5]
    return " ".join(heading_parts).strip()


def _safe_parse_xml(xml_bytes: bytes) -> ET.Element:
    """Parse DOCX XML safely, rejecting DTD/ENTITY expansion attacks (XXE / Billion Laughs)."""
    upper_head = xml_bytes[:2048].upper()
    if b"<!DOCTYPE" in upper_head or b"<!ENTITY" in upper_head:
        raise ValueError("Rejected XML containing DTD/ENTITY declaration.")
    # DTD/ENTITY rejected above; Python 3.12 expat blocks external entities
    return ET.fromstring(xml_bytes)  # nosec B314


def _extract_docx(file_path: str, max_bytes: int) -> tuple[str, str, str]:
    """Extract title, top heading, and full text (paragraphs + tables + headers) from DOCX."""
    # Prefer python-docx when available; fall back to stdlib ZIP/XML parser
    try:
        from docx import Document  # type: ignore

        doc = Document(file_path)
        parts: list[str] = []

        # Section headers
        seen_headers: set[str] = set()
        for section in doc.sections:
            for hdr in (section.header, section.first_page_header):
                if hdr:
                    h_txt = " ".join(p.text.strip() for p in hdr.paragraphs if p.text.strip())
                    if h_txt and h_txt not in seen_headers:
                        seen_headers.add(h_txt)
                        parts.append(h_txt)

        # Body paragraphs
        para_texts = [p.text.strip() for p in doc.paragraphs if p.text.strip()]
        parts.extend(para_texts)

        # Body tables (critical for invoices, HR forms, financial statements)
        for table in doc.tables:
            for row in table.rows:
                cells = [c.text.strip() for c in row.cells if c.text.strip()]
                if cells:
                    parts.append(" | ".join(cells))

        top_heading = para_texts[0] if para_texts else (parts[0] if parts else "")
        meta_title = (doc.core_properties.title or "").strip() if doc.core_properties else ""
        title = meta_title or top_heading
        return title, top_heading, "\n".join(parts)
    except ImportError:
        pass

    # Pure-stdlib DOCX XML fallback (also enforces uncompressed size cap against zip bombs)
    with zipfile.ZipFile(file_path, "r") as zf:
        total_uncompressed = sum(info.file_size for info in zf.infolist())
        if total_uncompressed > max_bytes * 4:
            raise ValueError(
                f"DOCX uncompressed XML size ({total_uncompressed} bytes) exceeds safety limit."
            )

        meta_title = ""
        if "docProps/core.xml" in zf.namelist():
            core_root = _safe_parse_xml(zf.read("docProps/core.xml"))
            for elem in core_root.iter():
                if elem.tag.endswith("}title") and elem.text and elem.text.strip():
                    meta_title = elem.text.strip()
                    break

        parts = []
        xml_targets = [
            name
            for name in zf.namelist()
            if name == "word/document.xml"
            or (name.startswith("word/header") and name.endswith(".xml"))
        ]
        for target in sorted(xml_targets):
            root = _safe_parse_xml(zf.read(target))
            for para in root.findall(".//w:p", _DOCX_NS):
                runs = [t.text for t in para.findall(".//w:t", _DOCX_NS) if t.text]
                line = "".join(runs).strip()
                if line:
                    parts.append(line)

        top_heading = parts[0] if parts else ""
        title = meta_title or top_heading
        return title, top_heading, "\n".join(parts)


def extract_document_signature(
    file_path: str,
    *,
    min_file_bytes: int = 128,
    max_bytes: int = 5_242_880,
    min_text_chars: int = 20,
    max_text_chars: int = 12_000,
    pdf_max_pages: int = 5,
    ocr_hook: Optional[OCRHook] = None,
) -> Dict[str, Any]:
    """Extract structural metadata, triage state, and bounded text snippet.

    Returns a dictionary containing:
      - file_name, file_path, format_ext, file_size, mime_type
      - title, top_heading, text_snippet, text_length
      - triage_status: ok | ocr_extracted | scanned_needs_ocr | encrypted |
                       under_min_bytes | oversized | unsupported_format |
                       empty_text | corrupt
      - ocr_engine: engine identifier if OCR was attempted, else None
      - is_corrupt_or_empty: bool (True if downstream classification must short-circuit)
      - error_log: optional diagnostic detail
    """
    file_name = os.path.basename(file_path)
    ext = os.path.splitext(file_path)[1].lower()

    def _fail(
        triage_status: str,
        error_log: Optional[str],
        *,
        file_size: int = 0,
        mime_type: str = "",
        ocr_engine: Optional[str] = None,
    ) -> Dict[str, Any]:
        return {
            "file_name": file_name,
            "file_path": file_path,
            "format_ext": ext,
            "file_size": file_size,
            "mime_type": mime_type,
            "title": "",
            "top_heading": "",
            "text_snippet": "",
            "text_length": 0,
            "triage_status": triage_status,
            "ocr_engine": ocr_engine,
            "is_corrupt_or_empty": True,
            "error_log": error_log,
        }

    if not os.path.exists(file_path):
        return _fail("corrupt", f"File not found: {file_path}")

    file_size = os.path.getsize(file_path)
    if file_size < min_file_bytes:
        return _fail(
            "under_min_bytes",
            f"File size ({file_size} bytes) is below min_file_bytes ({min_file_bytes}).",
            file_size=file_size,
        )

    if file_size > max_bytes:
        return _fail(
            "oversized",
            f"File size ({file_size} bytes) exceeds extract_max_bytes ({max_bytes}).",
            file_size=file_size,
        )

    mime_type = detect_mime_type(file_path)

    if ext not in SUPPORTED_EXTENSIONS:
        return _fail(
            "unsupported_format",
            f"Unsupported extension '{ext}' (MIME: {mime_type}).",
            file_size=file_size,
            mime_type=mime_type,
        )

    title = ""
    top_heading = ""
    raw_text = ""
    triage_status = "ok"
    ocr_engine: Optional[str] = None

    try:
        if ext == ".pdf":
            # Detect disguised non-PDF files (e.g. HTML error page saved with .pdf extension)
            if mime_type not in ("application/pdf", "application/octet-stream"):
                with open(file_path, "rb") as f:
                    if b"%PDF" not in f.read(1024):
                        return _fail(
                            "corrupt",
                            f"Extension is .pdf but magic bytes indicate '{mime_type}'.",
                            file_size=file_size,
                            mime_type=mime_type,
                        )

            with pymupdf.open(file_path) as doc:
                if doc.is_encrypted or getattr(doc, "needs_pass", False):
                    return _fail(
                        "encrypted",
                        "PDF is password-protected / encrypted.",
                        file_size=file_size,
                        mime_type=mime_type,
                    )

                num_pages = len(doc)
                if num_pages == 0:
                    return _fail(
                        "empty_text",
                        "PDF contains 0 pages.",
                        file_size=file_size,
                        mime_type=mime_type,
                    )

                # Scan first N pages plus last page (captures totals/signatures)
                page_indices = list(range(min(num_pages, pdf_max_pages)))
                if num_pages > pdf_max_pages:
                    page_indices.append(num_pages - 1)

                page_texts: list[str] = []
                total_images = 0
                for idx in page_indices:
                    page = doc[idx]
                    page_texts.append(page.get_text("text", sort=True))
                    total_images += len(page.get_images(full=False))

                raw_text = "\n".join(page_texts).strip()
                top_heading = _extract_pdf_top_heading(doc[0])
                meta = doc.metadata or {}
                title = (meta.get("title") or "").strip() or top_heading

            # PDF Triage: if minimal text and embedded images exist -> scanned PDF -> OCR hook
            clean_check = " ".join(raw_text.split())
            if len(clean_check) < min_text_chars and total_images > 0:
                hook = ocr_hook or StubOCRHook()
                ocr_res = hook.extract_text(file_path, max_pages=pdf_max_pages)
                ocr_engine = ocr_res.engine
                if ocr_res.performed and len(" ".join(ocr_res.text.split())) >= min_text_chars:
                    raw_text = ocr_res.text
                    lines = [ln.strip() for ln in raw_text.splitlines() if ln.strip()]
                    if not top_heading and lines:
                        top_heading = lines[0]
                    if not title:
                        title = top_heading
                    triage_status = "ocr_extracted"
                else:
                    return _fail(
                        "scanned_needs_ocr",
                        ocr_res.error
                        or "Scanned/image-only PDF detected with insufficient embedded text.",
                        file_size=file_size,
                        mime_type=mime_type,
                        ocr_engine=ocr_engine,
                    )

        elif ext in (".html", ".htm"):
            with open(file_path, "rb") as f:
                html_str = _decode_bytes_with_fallback(f.read(max_bytes))
            soup = BeautifulSoup(html_str, "html.parser")
            title = soup.title.get_text(strip=True) if soup.title else ""
            h1 = soup.find("h1")
            top_heading = h1.get_text(" ", strip=True) if h1 else ""
            for noisy in soup(["script", "style", "noscript", "svg", "nav"]):
                noisy.decompose()
            raw_text = soup.get_text(separator=" ", strip=True)

        elif ext == ".docx":
            title, top_heading, raw_text = _extract_docx(file_path, max_bytes=max_bytes)

        elif ext == ".txt":
            with open(file_path, "rb") as f:
                raw_text = _decode_bytes_with_fallback(f.read(max_bytes)).strip()
            lines = [ln.strip() for ln in raw_text.splitlines() if ln.strip()]
            top_heading = lines[0] if lines else ""
            title = top_heading

    except Exception as exc:
        return _fail(
            "corrupt",
            f"Extraction failed ({type(exc).__name__}): {exc}",
            file_size=file_size,
            mime_type=mime_type,
            ocr_engine=ocr_engine,
        )

    snippet = build_head_tail_snippet(raw_text, max_chars=max_text_chars)
    text_len = len(snippet)

    if text_len < min_text_chars:
        return _fail(
            "empty_text",
            f"Extracted text length ({text_len}) is below min_text_chars ({min_text_chars}).",
            file_size=file_size,
            mime_type=mime_type,
            ocr_engine=ocr_engine,
        )

    return {
        "file_name": file_name,
        "file_path": file_path,
        "format_ext": ext,
        "file_size": file_size,
        "mime_type": mime_type,
        "title": title[:200],
        "top_heading": top_heading[:200],
        "text_snippet": snippet,
        "text_length": text_len,
        "triage_status": triage_status,
        "ocr_engine": ocr_engine,
        "is_corrupt_or_empty": False,
        "error_log": None,
    }
