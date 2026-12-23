"""Option 2 Local Pipeline Runner & Sealed Holdout Evaluator.

Executes the EXACT Option 2 split stages (`triage_extract` -> conditional `ocr` ->
`classify` -> `export_excel`) in batched chunks (default 50 docs/batch) with live
per-Lambda progress tracking, then optionally scores predictions against a sealed
`holdout_labels.csv` (per-class Precision/Recall/F1, Macro F1, AUTO_APPLY error rate,
and confusion pairs).
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import json
import os
import time
from collections import Counter
from typing import Any, Dict, List, Optional

from document_classification.classification.classifier_chain import (
    ClassifierBackend,
    build_classifier_backend,
    load_catalog,
)
from document_classification.ingestion.ocr_hooks import OCRHook
from document_classification.pipeline.batch_runner import discover_files
from document_classification.pipeline.pipeline_ops import (
    run_classify_batch,
    run_export_excel,
    run_ocr_batch,
    run_triage_extract_batch,
)
from document_classification.storage.ledger import LedgerStore, SQLiteLedgerStore
from document_classification.storage.progress import LocalProgressEventStore, ProgressEventStore
from document_classification.storage.sidecar import LocalSidecarStore, SidecarStore


async def run_option2_local_pipeline(
    input_directory: str,
    *,
    run_id: Optional[str] = None,
    catalog_path: str = "routing.catalog.yaml",
    work_dir: str = "./output/work",
    output_excel: str = "./output/remediation_manifest.xlsx",
    output_csv: str = "./output/remediation_manifest.csv",
    sample_csv: str = "./output/verification_sample.csv",
    region: Optional[str] = None,
    backend: Optional[str] = None,
    model_id: Optional[str] = None,
    batch_size: int = 50,
    reclassify_only: bool = False,
    classifier_override: Optional[ClassifierBackend] = None,
    ocr_hook_override: Optional[OCRHook] = None,
    sidecar_store_override: Optional[SidecarStore] = None,
    ledger_store_override: Optional[LedgerStore] = None,
    progress_store_override: Optional[ProgressEventStore] = None,
) -> Dict[str, Any]:
    """Run all 4 Option 2 stages locally with sharded JSON sidecars & lock-free individual progress files."""
    t_start = time.perf_counter()
    catalog = load_catalog(catalog_path)
    resolved_run_id = run_id or f"run-{int(time.time())}"

    os.makedirs(work_dir, exist_ok=True)
    sidecar_store = sidecar_store_override or LocalSidecarStore(
        work_dir, compressed=bool(catalog.get("settings", {}).get("compress_sidecars", False))
    )
    ledger_store = ledger_store_override or SQLiteLedgerStore(
        os.path.join(work_dir, "doc_ledger.db")
    )
    progress_store = progress_store_override or LocalProgressEventStore(work_dir)
    classifier = classifier_override or build_classifier_backend(
        catalog,
        region_override=region,
        backend_override=backend,
        model_id_override=model_id,
    )

    if reclassify_only:
        file_ids = sidecar_store.list_file_ids()
        work_items = [{"file_id": fid} for fid in file_ids]
        unsupported: Dict[str, int] = {}
    else:
        files, unsupported = discover_files(input_directory)
        work_items = [{"source_path": os.path.abspath(f)} for f in files]

    progress_store.init_run(resolved_run_id, total_discovered=len(work_items))
    ledger_store.init_run_progress(resolved_run_id, total_discovered=len(work_items))

    # Execute in batches of `batch_size` (mirrors Step Functions Distributed Map ItemBatcher=50)
    for start in range(0, len(work_items), batch_size):
        chunk = work_items[start : start + batch_size]
        triage_out = await run_triage_extract_batch(
            chunk,
            run_id=resolved_run_id,
            catalog=catalog,
            sidecar_store=sidecar_store,
            ledger_store=ledger_store,
            progress_store=progress_store,
            reclassify_only=reclassify_only,
        )
        if triage_out["has_scanned_pdfs"]:
            triage_out = await run_ocr_batch(
                triage_out,
                catalog=catalog,
                sidecar_store=sidecar_store,
                ledger_store=ledger_store,
                progress_store=progress_store,
                ocr_hook=ocr_hook_override,
            )
        await run_classify_batch(
            triage_out,
            catalog=catalog,
            sidecar_store=sidecar_store,
            ledger_store=ledger_store,
            classifier=classifier,
            progress_store=progress_store,
        )

    export_summary = run_export_excel(
        run_id=resolved_run_id,
        ledger_store=ledger_store,
        progress_store=progress_store,
        output_excel=output_excel,
        output_csv=output_csv,
        sample_csv=sample_csv,
    )
    elapsed_sec = round(time.perf_counter() - t_start, 3)
    progress = progress_store.aggregate_progress(resolved_run_id)
    docs_per_sec = round(len(work_items) / max(0.001, elapsed_sec), 2)

    return {
        "run_id": resolved_run_id,
        "elapsed_seconds": elapsed_sec,
        "docs_per_second": docs_per_sec,
        "projected_80k_minutes": round((80_000 / max(0.1, docs_per_sec)) / 60.0, 2),
        "unsupported_extensions": unsupported,
        "progress": progress,
        "export": export_summary,
    }


def evaluate_against_holdout(
    ledger_store: LedgerStore,
    labels_csv: str,
    *,
    report_json_path: Optional[str] = None,
) -> Dict[str, Any]:
    """Score ledger predictions against a sealed holdout ground-truth CSV."""
    truth_by_path: Dict[str, Dict[str, str]] = {}
    truth_by_name: Dict[str, Dict[str, str]] = {}
    with open(labels_csv, "r", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            sp = os.path.abspath(row["source_path"])
            truth_by_path[sp] = row
            truth_by_name[row["file_name"]] = row

    records = ledger_store.list_all_records()
    tp: Counter[str] = Counter()
    fp: Counter[str] = Counter()
    fn: Counter[str] = Counter()
    confusions: Counter[str] = Counter()

    evaluated = 0
    exact_route_correct = 0
    auto_apply_total = 0
    auto_apply_correct = 0
    classes: set[str] = set()

    for rec in records:
        sp = os.path.abspath(str(rec.get("source_path") or ""))
        gt = truth_by_path.get(sp) or truth_by_name.get(str(rec.get("file_name") or ""))
        if not gt:
            continue

        evaluated += 1
        expected_route = gt["expected_route"]
        pred_route = str(rec.get("final_route") or rec.get("computed_route") or "")
        pred_action = str(rec.get("final_action_code") or rec.get("action_code") or "")
        classes.add(expected_route)
        classes.add(pred_route)

        is_match = pred_route == expected_route
        if is_match:
            exact_route_correct += 1
            tp[expected_route] += 1
        else:
            fp[pred_route] += 1
            fn[expected_route] += 1
            confusions[f"{expected_route} -> {pred_route}"] += 1

        if pred_action == "AUTO_APPLY":
            auto_apply_total += 1
            if is_match:
                auto_apply_correct += 1

    per_class: Dict[str, Dict[str, float]] = {}
    f1_scores: List[float] = []
    for cls in sorted(classes):
        p = tp[cls] / (tp[cls] + fp[cls]) if (tp[cls] + fp[cls]) > 0 else 0.0
        r = tp[cls] / (tp[cls] + fn[cls]) if (tp[cls] + fn[cls]) > 0 else 0.0
        f1 = (2 * p * r / (p + r)) if (p + r) > 0 else 0.0
        per_class[cls] = {
            "precision": round(p, 4),
            "recall": round(r, 4),
            "f1": round(f1, 4),
            "support": int(tp[cls] + fn[cls]),
        }
        if (tp[cls] + fn[cls]) > 0:
            f1_scores.append(f1)

    auto_apply_precision = (
        round(auto_apply_correct / auto_apply_total, 4) if auto_apply_total > 0 else 1.0
    )
    auto_apply_error_rate = round(1.0 - auto_apply_precision, 4)

    report = {
        "evaluated_docs": evaluated,
        "overall_accuracy": round(exact_route_correct / evaluated, 4) if evaluated > 0 else 0.0,
        "macro_f1": round(sum(f1_scores) / len(f1_scores), 4) if f1_scores else 0.0,
        "auto_apply_count": auto_apply_total,
        "auto_apply_precision": auto_apply_precision,
        "auto_apply_error_rate": auto_apply_error_rate,
        "top_confusions": dict(confusions.most_common(10)),
        "per_class": per_class,
    }

    if report_json_path:
        os.makedirs(os.path.dirname(os.path.abspath(report_json_path)), exist_ok=True)
        with open(report_json_path, "w", encoding="utf-8") as f:
            json.dump(report, f, indent=2, ensure_ascii=False)

    return report


def main() -> None:
    parser = argparse.ArgumentParser(description="Run Option 2 pipeline & holdout evaluation.")
    parser.add_argument("--input-dir", required=True, help="Input corpus directory (e.g. ./mock_corpus/holdout).")
    parser.add_argument("--labels-csv", default=None, help="Optional ground-truth labels CSV for holdout scoring.")
    parser.add_argument("--catalog", default="routing.catalog.yaml")
    parser.add_argument("--work-dir", default="./output/work")
    parser.add_argument("--output-excel", default="./output/remediation_manifest.xlsx")
    parser.add_argument("--output-csv", default="./output/remediation_manifest.csv")
    parser.add_argument("--report-json", default="./output/holdout_evaluation_report.json")
    parser.add_argument("--backend", default="mock", choices=["mock", "bedrock", "sagemaker_runtime", "sagemaker_vllm"])
    parser.add_argument("--region", default="eu-west-2")
    parser.add_argument("--batch-size", type=int, default=50)
    parser.add_argument("--reclassify-only", action="store_true", help="Re-classify directly from existing JSON sidecars.")
    args = parser.parse_args()

    sample_csv = os.path.join(
        os.path.dirname(os.path.abspath(args.output_csv)), "verification_sample.csv"
    )
    summary = asyncio.run(
        run_option2_local_pipeline(
            args.input_dir,
            catalog_path=args.catalog,
            work_dir=args.work_dir,
            output_excel=args.output_excel,
            output_csv=args.output_csv,
            sample_csv=sample_csv,
            region=args.region,
            backend=args.backend,
            batch_size=args.batch_size,
            reclassify_only=args.reclassify_only,
        )
    )
    print(json.dumps(summary, indent=2))

    if args.labels_csv and os.path.exists(args.labels_csv):
        ledger = SQLiteLedgerStore(os.path.join(args.work_dir, "doc_ledger.db"))
        eval_report = evaluate_against_holdout(
            ledger, args.labels_csv, report_json_path=args.report_json
        )
        print("\n=== Holdout Evaluation Summary ===")
        print(json.dumps(eval_report, indent=2))


if __name__ == "__main__":
    main()
