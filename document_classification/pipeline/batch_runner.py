"""High-Throughput Async Multi-Format Document Remediation Runner & OpenText Exporter.

Read-only advisory architecture: never modifies, moves, or deletes source files.
Features:
  - Recursive, case-insensitive discovery across .pdf, .docx, .html, .htm, .txt
  - Pre-flight scan mode (--preflight-only) to profile sizes, formats, scans & duplicates
  - Chunked asyncio execution with bounded Semaphore concurrency
  - Resumable SQLite WAL checkpointing + dry-run isolation (--dry-run)
  - Explicit PROCESSING_ERROR separation (never masks transient API failures as corrupt files)
  - Target filename collision detection for downstream OpenText bulk ingestion
  - Multi-tab Excel workbook + UTF-8 CSV export with openpyxl control-char sanitization
"""

from __future__ import annotations

import argparse
import asyncio
import os
import re
import sqlite3
from collections import Counter
from typing import Any, Dict, List, Optional, Tuple

import pandas as pd

from document_classification.classification.classifier_chain import (
    ClassifierBackend,
    ClassifierState,
    StateStore,
    build_classification_graph,
    build_classifier_backend,
    load_catalog,
    resolve_pinned_region,
)
from document_classification.core.locality import verify_bedrock_model_in_region
from document_classification.ingestion.extractor import SUPPORTED_EXTENSIONS, compute_sha256, extract_document_signature
from document_classification.ingestion.ocr_hooks import OCRHook, StubOCRHook, build_ocr_hook

# Control characters illegal in XML 1.0 / OpenPyXL Excel cells
_ILLEGAL_EXCEL_CHARS_RE = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f]")

ACTION_CODES = (
    "AUTO_APPLY",
    "REVIEW_AMBIGUOUS",
    "NEW_CATEGORY_CANDIDATE",
    "UNREADABLE_SOURCE",
    "PROCESSING_ERROR",
)


def sanitize_excel_value(val: Any) -> Any:
    if isinstance(val, str):
        return _ILLEGAL_EXCEL_CHARS_RE.sub("", val)
    return val


def discover_files(input_directory: str) -> Tuple[List[str], Dict[str, int]]:
    """Recursively discover supported files (case-insensitive) and tally unsupported ones."""
    matched: List[str] = []
    unsupported_counts: Counter[str] = Counter()

    for root, _dirs, files in os.walk(input_directory):
        for fname in sorted(files):
            full_path = os.path.join(root, fname)
            ext = os.path.splitext(fname)[1].lower()
            if ext in SUPPORTED_EXTENSIONS:
                matched.append(full_path)
            else:
                unsupported_counts[ext or "<no_ext>"] += 1

    return matched, dict(unsupported_counts)


def run_preflight_scan(
    input_directory: str,
    *,
    catalog_path: str = "routing.catalog.yaml",
    output_csv: str = "preflight_scan_report.csv",
) -> pd.DataFrame:
    """Read-only pre-flight scan profiling formats, sizes, scans, errors, and duplicates."""
    catalog = load_catalog(catalog_path)
    settings = catalog.get("settings", {})
    min_bytes = int(settings.get("min_file_bytes", 128))
    max_bytes = int(settings.get("extract_max_bytes", 5_242_880))
    min_chars = int(settings.get("min_text_chars", 20))
    pdf_max_pages = int(settings.get("pdf_max_pages_to_scan", 5))

    files, unsupported = discover_files(input_directory)
    print(f"Pre-flight scan: {len(files)} supported files, {sum(unsupported.values())} unsupported files.")
    if unsupported:
        print(f"Unsupported extension breakdown: {unsupported}")

    rows: List[Dict[str, Any]] = []
    seen_hashes: Dict[str, str] = {}
    stub_ocr = StubOCRHook()

    for fpath in files:
        sig = extract_document_signature(
            fpath,
            min_file_bytes=min_bytes,
            max_bytes=max_bytes,
            min_text_chars=min_chars,
            pdf_max_pages=pdf_max_pages,
            ocr_hook=stub_ocr,
        )
        sha = ""
        is_dup = False
        if sig["file_size"] >= min_bytes and sig["file_size"] <= max_bytes:
            try:
                sha = compute_sha256(fpath)
                is_dup = sha in seen_hashes
                seen_hashes.setdefault(sha, fpath)
            except OSError:
                pass

        rows.append(
            {
                "file_name": sig["file_name"],
                "source_path": fpath,
                "format_ext": sig["format_ext"],
                "mime_type": sig["mime_type"],
                "size_bytes": sig["file_size"],
                "triage_status": sig["triage_status"],
                "text_length": sig["text_length"],
                "sha256": sha,
                "is_duplicate": is_dup,
                "error_log": sig["error_log"],
            }
        )

    df = pd.DataFrame(rows)
    df.to_csv(output_csv, index=False, encoding="utf-8")
    print(f"Pre-flight profile saved to {output_csv}")
    if not df.empty:
        print("\nTriage status counts:\n", df["triage_status"].value_counts().to_string())
        print(f"\nExact byte duplicates detected: {int(df['is_duplicate'].sum())}")
    return df


def _annotate_target_collisions(df: pd.DataFrame) -> pd.DataFrame:
    """Flag files sharing the same basename routed to the same target_path."""
    df = df.copy()
    df["collision_warning"] = False
    df["suggested_safe_filename"] = df["file_name"] if "file_name" in df.columns else ""

    if df.empty or "target_path" not in df.columns or "file_name" not in df.columns:
        return df

    routable = df["action_code"].isin(["AUTO_APPLY", "REVIEW_AMBIGUOUS"])
    sub = df.loc[routable]
    if sub.empty:
        return df

    dup_mask = sub.duplicated(subset=["target_path", "file_name"], keep=False)
    colliding_indices = sub.index[dup_mask]
    if len(colliding_indices) > 0:
        df.loc[colliding_indices, "collision_warning"] = True
        for idx in colliding_indices:
            fname = str(df.at[idx, "file_name"])
            sha_prefix = str(df.at[idx, "sha256"] or "dup")[:8]
            stem, ext = os.path.splitext(fname)
            df.at[idx, "suggested_safe_filename"] = f"{stem}_{sha_prefix}{ext}"
    return df


def export_remediation_reports(
    db_path: str,
    *,
    output_excel: str = "remediation_manifest.xlsx",
    output_csv: str = "remediation_manifest.csv",
    unsupported_counts: Optional[Dict[str, int]] = None,
) -> pd.DataFrame:
    """Export SQLite routing_results into OpenText-ready CSV and multi-tab Excel workbook."""
    with sqlite3.connect(db_path) as conn:
        df_results = pd.read_sql_query("SELECT * FROM routing_results ORDER BY source_path", conn)

    if df_results.empty:
        empty_cols = [
            "source_path",
            "file_name",
            "sha256",
            "format_ext",
            "triage_status",
            "assigned_category",
            "computed_route",
            "target_path",
            "action_code",
            "confidence_score",
            "collision_warning",
            "suggested_safe_filename",
            "reasoning",
        ]
        df_results = pd.DataFrame(columns=empty_cols)
    else:
        df_results = _annotate_target_collisions(df_results)

    # Always write UTF-8 CSV for OpenText ingestion pipelines
    df_results.to_csv(output_csv, index=False, encoding="utf-8")

    # Build Executive Summary tab safely (works even on 0-row batches)
    total_docs = len(df_results)
    summary_rows: List[Dict[str, Any]] = []
    for code in ACTION_CODES:
        sub = df_results[df_results["action_code"] == code] if total_docs > 0 else df_results
        count = len(sub)
        pct = (count / total_docs) if total_docs > 0 else 0.0
        avg_conf = float(sub["confidence_score"].mean()) if count > 0 else 0.0
        summary_rows.append(
            {
                "Action Code": code,
                "Total Document Count": count,
                "Percentage of Batch": round(pct, 4),
                "Mean Confidence Score": round(avg_conf, 4),
            }
        )
    if unsupported_counts:
        summary_rows.append(
            {
                "Action Code": "SKIPPED_UNSUPPORTED_EXT",
                "Total Document Count": sum(unsupported_counts.values()),
                "Percentage of Batch": 0.0,
                "Mean Confidence Score": 0.0,
            }
        )
    df_summary = pd.DataFrame(summary_rows)

    df_manual = (
        df_results[df_results["action_code"].isin(["REVIEW_AMBIGUOUS", "NEW_CATEGORY_CANDIDATE"])]
        if total_docs > 0
        else df_results
    )
    df_skipped_errors = (
        df_results[df_results["action_code"].isin(["UNREADABLE_SOURCE", "PROCESSING_ERROR"])]
        if total_docs > 0
        else df_results
    )

    # Export Excel workbook if openpyxl is available
    try:
        import openpyxl  # noqa: F401

        sanitized_manifest = df_results.apply(lambda col: col.map(sanitize_excel_value))
        sanitized_manual = df_manual.apply(lambda col: col.map(sanitize_excel_value))
        sanitized_errors = df_skipped_errors.apply(lambda col: col.map(sanitize_excel_value))

        with pd.ExcelWriter(output_excel, engine="openpyxl") as writer:
            sanitized_manifest.to_excel(writer, sheet_name="Remediation_Manifest", index=False)
            sanitized_manual.to_excel(writer, sheet_name="Manual_Review", index=False)
            sanitized_errors.to_excel(writer, sheet_name="Skipped_And_Errors", index=False)
            df_summary.to_excel(writer, sheet_name="Executive_Summary", index=False)

        style_excel_output(output_excel)
        print(f"Exported Excel manifest: {output_excel} and CSV: {output_csv}")
    except ImportError:
        print(
            f"openpyxl is not installed; skipped .xlsx export. UTF-8 CSV exported to: {output_csv}"
        )

    return df_results


def style_excel_output(excel_file: str, max_styled_rows: int = 10_000) -> None:
    """Apply clean header styling, freeze panes, auto-filters, and safe column widths.

    Avoids multi-minute cell-by-cell styling loops on 70k-row sheets by always
    styling headers & Executive_Summary while capping per-cell data loops.
    """
    import openpyxl
    from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
    from openpyxl.utils import get_column_letter

    wb = openpyxl.load_workbook(excel_file)
    header_fill = PatternFill(start_color="F8FAFC", end_color="F8FAFC", fill_type="solid")
    header_font = Font(name="Inter", size=10, bold=True, color="0F172A")
    data_font = Font(name="Inter", size=9.5, color="334155")
    thin_border = Border(
        top=Side(style="thin", color="CBD5E1"),
        bottom=Side(style="thin", color="CBD5E1"),
    )

    for sheet_name in wb.sheetnames:
        ws = wb[sheet_name]
        ws.views.sheetView[0].showGridLines = True
        ws.freeze_panes = "A2"
        if ws.max_row >= 1 and ws.max_column >= 1:
            ws.auto_filter.ref = ws.dimensions

        for cell in ws[1]:
            cell.fill = header_fill
            cell.font = header_font
            cell.alignment = Alignment(horizontal="left", vertical="center")

        # Style data rows only up to threshold (or always for Executive_Summary)
        if sheet_name == "Executive_Summary" or ws.max_row <= max_styled_rows:
            for row in ws.iter_rows(min_row=2):
                for cell in row:
                    cell.font = data_font
                    cell.border = thin_border
                    cell.alignment = Alignment(horizontal="left", vertical="center")
                    if isinstance(cell.value, float):
                        header = str(ws.cell(1, cell.column).value or "")
                        cell.number_format = "0.00%" if "Percentage" in header else "0.0000"

        # Fast column width estimation (sample first 500 rows)
        sample_limit = min(ws.max_row, 500)
        for col_idx in range(1, ws.max_column + 1):
            col_letter = get_column_letter(col_idx)
            max_len = max(
                (len(str(ws.cell(r, col_idx).value or "")) for r in range(1, sample_limit + 1)),
                default=12,
            )
            ws.column_dimensions[col_letter].width = min(max(max_len + 3, 12), 55)

    wb.save(excel_file)


async def _process_single_file(
    file_path: str,
    graph: Any,
    state_store: StateStore,
    semaphore: asyncio.Semaphore,
) -> None:
    async with semaphore:
        file_name = os.path.basename(file_path)
        initial_state: ClassifierState = {
            "file_path": file_path,
            "file_name": file_name,
            "file_size": 0,
            "route_path": [],
            "is_duplicate": False,
            "skipped_already_processed": False,
        }
        try:
            await graph.ainvoke(initial_state)
        except Exception as exc:
            # Record transient/API errors explicitly as PROCESSING_ERROR (never UNREADABLE_SOURCE)
            err_state: ClassifierState = {
                "file_path": file_path,
                "file_name": file_name,
                "format_ext": os.path.splitext(file_path)[1].lower(),
                "triage_status": "processing_error",
                "assigned_category": "ERROR",
                "route_path": ["_processing_error"],
                "target_path": "N/A - RETRYABLE PROCESSING ERROR",
                "action_code": "PROCESSING_ERROR",
                "confidence_score": 0.0,
                "classification_source": "runtime_exception",
                "reasoning": f"Processing failure ({type(exc).__name__}): {exc}",
                "error_log": str(exc),
            }
            await asyncio.to_thread(state_store.save_result, err_state)


async def execute_batch_remediation(
    input_directory: str,
    *,
    catalog_path: str = "routing.catalog.yaml",
    output_excel: str = "remediation_manifest.xlsx",
    output_csv: str = "remediation_manifest.csv",
    db_path: Optional[str] = None,
    dry_run: bool = False,
    dry_run_manifest_path: str = "dry_run_manifest.jsonl",
    region: Optional[str] = None,
    backend: Optional[str] = None,
    model_id: Optional[str] = None,
    verify_model_locality: bool = False,
    max_workers: Optional[int] = None,
    batch_size: Optional[int] = None,
    classifier_override: Optional[ClassifierBackend] = None,
    ocr_hook_override: Optional[OCRHook] = None,
) -> pd.DataFrame:
    """Run the full read-only async multi-format classification pipeline."""
    catalog = load_catalog(catalog_path)
    settings = catalog.get("settings", {})
    loc = catalog.get("aws_locality", {})
    allowed_regions = loc.get("allowed_regions", ["eu-west-2", "eu-west-1"])
    pinned_region = resolve_pinned_region(catalog, region_override=region)

    resolved_db = db_path or ("dry_run_processed.db" if dry_run else "processed_files.db")
    concurrency = int(max_workers or settings.get("max_concurrency", 25))
    chunk_size = int(batch_size or settings.get("batch_size", 1000))

    classifier = classifier_override or build_classifier_backend(
        catalog,
        region_override=pinned_region,
        backend_override=backend,
        model_id_override=model_id,
        verify_model_locality=verify_model_locality,
    )
    ocr_hook = ocr_hook_override or build_ocr_hook(
        loc.get("ocr_backend", "stub"),
        region=pinned_region,
        pinned_region=pinned_region,
        allowed_regions=allowed_regions,
    )
    state_store = StateStore(resolved_db)
    graph = build_classification_graph(
        catalog,
        classifier=classifier,
        state_store=state_store,
        ocr_hook=ocr_hook,
        dry_run=dry_run,
        dry_run_manifest_path=dry_run_manifest_path,
    )

    file_list, unsupported_counts = discover_files(input_directory)
    mode_label = "DRY-RUN" if dry_run else "PRODUCTION (READ-ONLY)"
    print(
        f"[{mode_label}] Discovered {len(file_list)} supported files "
        f"({sum(unsupported_counts.values())} unsupported extensions skipped) in {input_directory}."
    )

    semaphore = asyncio.Semaphore(concurrency)
    for start in range(0, len(file_list), chunk_size):
        chunk = file_list[start : start + chunk_size]
        tasks = [
            _process_single_file(fpath, graph, state_store, semaphore) for fpath in chunk
        ]
        await asyncio.gather(*tasks)
        done = min(start + len(chunk), len(file_list))
        print(f"Processed {done}/{len(file_list)} documents...")

    return export_remediation_reports(
        resolved_db,
        output_excel=output_excel,
        output_csv=output_csv,
        unsupported_counts=unsupported_counts,
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Strict single-region UK/Ireland AWS read-only multi-format document classification pipeline."
    )
    parser.add_argument("--input-dir", default="./unclassified_documents_70k", help="Source directory to scan.")
    parser.add_argument("--catalog", default="routing.catalog.yaml", help="Path to routing catalog YAML.")
    parser.add_argument("--output-excel", default="remediation_manifest.xlsx", help="Output Excel manifest path.")
    parser.add_argument("--output-csv", default="remediation_manifest.csv", help="Output UTF-8 CSV manifest path.")
    parser.add_argument("--db-path", default=None, help="Optional SQLite ledger path override.")
    parser.add_argument("--dry-run", action="store_true", help="Run in isolated dry-run proofing mode.")
    parser.add_argument("--preflight-only", action="store_true", help="Run read-only pre-flight scan without inference.")
    parser.add_argument(
        "--verify-model-locality",
        action="store_true",
        help="Verify the configured Bedrock model supports native ON_DEMAND in the pinned AWS region before running.",
    )
    parser.add_argument("--region", default=None, help="Single pinned AWS region (strictly eu-west-2 or eu-west-1).")
    parser.add_argument(
        "--backend",
        default=None,
        choices=["bedrock", "sagemaker_runtime", "sagemaker_vllm"],
        help="In-region AWS classifier backend.",
    )
    parser.add_argument("--model-id", default=None, help="Single-region Bedrock model ID or in-VPC model name.")
    parser.add_argument("--max-workers", type=int, default=None, help="Async concurrency limit.")
    parser.add_argument("--batch-size", type=int, default=None, help="Chunk size per async gather wave.")
    return parser.parse_args()


def main() -> None:
    args = parse_args()

    if args.verify_model_locality and not os.path.exists(args.input_dir):
        catalog = load_catalog(args.catalog)
        loc = catalog.get("aws_locality", {})
        pinned_region = resolve_pinned_region(catalog, region_override=args.region)
        model_id = args.model_id or os.getenv("BEDROCK_MODEL_ID") or loc.get("bedrock_model_id", "")
        info = verify_bedrock_model_in_region(
            model_id,
            pinned_region,
            allowed_regions=loc.get("allowed_regions", ["eu-west-2", "eu-west-1"]),
        )
        print(f"Verified single-region ON_DEMAND Bedrock model: {info}")
        return

    if not os.path.exists(args.input_dir):
        print(f"Directory '{args.input_dir}' does not exist. Specify a valid path via --input-dir.")
        return

    if args.preflight_only:
        preflight_csv = (
            args.output_csv
            if args.output_csv != "remediation_manifest.csv"
            else "preflight_scan_report.csv"
        )
        run_preflight_scan(args.input_dir, catalog_path=args.catalog, output_csv=preflight_csv)
        return

    asyncio.run(
        execute_batch_remediation(
            args.input_dir,
            catalog_path=args.catalog,
            output_excel=args.output_excel,
            output_csv=args.output_csv,
            db_path=args.db_path,
            dry_run=args.dry_run,
            region=args.region,
            backend=args.backend,
            model_id=args.model_id,
            verify_model_locality=args.verify_model_locality,
            max_workers=args.max_workers,
            batch_size=args.batch_size,
        )
    )


if __name__ == "__main__":
    main()
