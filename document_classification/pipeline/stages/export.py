"""Stage 4: Export Final Approved OpenText Excel Manifest, Cochran Sample & overall_progress.json."""

from __future__ import annotations

import json
import os
from typing import Any, Dict, List, Optional

import pandas as pd

from document_classification.pipeline.batch_runner import (
    ACTION_CODES,
    _annotate_target_collisions,
    sanitize_excel_value,
    style_excel_output,
)
from document_classification.pipeline.stages.common import _emit_stage_progress
from document_classification.storage.ledger import LedgerStore
from document_classification.storage.progress import (
    ProgressEventStore,
    write_overall_progress_file,
)
from document_classification.validation.validate_pipeline import (
    calculate_sample_size,
    draw_stratified_sample,
)


def run_export_excel(
    *,
    run_id: str,
    ledger_store: LedgerStore,
    progress_store: Optional[ProgressEventStore] = None,
    output_excel: str = "remediation_manifest.xlsx",
    output_csv: str = "remediation_manifest.csv",
    sample_csv: Optional[str] = "verification_sample.csv",
    s3_bucket: Optional[str] = None,
    s3_prefix: str = "exports",
    s3_client: Any = None,
) -> Dict[str, Any]:
    """Export final approved OpenText Excel workbook & CSV merging AUTO_APPLY + HITL overrides."""
    records = ledger_store.list_all_records()

    # Flatten extracted_entities + OpenText metadata + PII compliance columns
    flat_rows: List[Dict[str, Any]] = []
    for r in records:
        row = dict(r)
        ent = row.pop("extracted_entities", {}) or {}
        if "extracted_entities_json" not in row or not row["extracted_entities_json"]:
            row["extracted_entities_json"] = json.dumps(ent, ensure_ascii=False)
        row["sha256"] = row.get("content_sha256") or ""
        row["confidence_score"] = float(row.get("weighted_confidence") or 0.0)
        final_route = str(row.get("final_route") or row.get("computed_route") or "")
        row["has_pii"] = bool(row.get("has_pii", False))
        row["pii_types_detected"] = str(row.get("pii_types") or "")
        row["OT_Document_Type"] = final_route.split("/")[-1] if final_route else ""
        row["OT_Date"] = str(
            row.get("doc_date")
            or ent.get("document_date")
            or ent.get("invoice_date")
            or ent.get("effective_date")
            or ""
        )
        row["OT_Reference_ID"] = str(
            row.get("doc_ref_id")
            or ent.get("invoice_number")
            or ent.get("po_number")
            or ent.get("contract_id")
            or ent.get("tax_id")
            or ent.get("policy_number")
            or ""
        )
        row["OT_Counterparty"] = str(
            ent.get("vendor_name")
            or ent.get("company_name")
            or ent.get("counterparty")
            or ent.get("party_name")
            or ""
        )
        row["OT_Amount"] = str(
            row.get("total_amount")
            or ent.get("total_amount")
            or ent.get("currency_amount")
            or ""
        )
        flat_rows.append(row)

    if flat_rows:
        df = pd.DataFrame(flat_rows)
        df = _annotate_target_collisions(df)
    else:
        df = pd.DataFrame(
            columns=[
                "file_id",
                "source_path",
                "file_name",
                "sha256",
                "action_code",
                "final_action_code",
                "assigned_category",
                "final_route",
                "final_target_path",
                "model_confidence",
                "entity_match_score",
                "weighted_confidence",
                "hitl_status",
                "collision_warning",
                "suggested_safe_filename",
            ]
        )

    os.makedirs(os.path.dirname(os.path.abspath(output_csv)), exist_ok=True)
    df.to_csv(output_csv, index=False, encoding="utf-8")

    # Executive Summary using final_action_code (reflects HITL approvals!)
    total = len(df)
    summary_rows = []
    code_col = "final_action_code" if "final_action_code" in df.columns else "action_code"
    for code in (*ACTION_CODES, "HITL_APPROVED"):
        sub = df[df[code_col] == code] if total > 0 else df
        cnt = len(sub)
        summary_rows.append(
            {
                "Action Code": code,
                "Total Document Count": cnt,
                "Percentage of Batch": round((cnt / total) if total > 0 else 0.0, 4),
                "Mean Weighted Confidence": round(float(sub["weighted_confidence"].mean()), 4)
                if cnt > 0
                else 0.0,
            }
        )
    df_summary = pd.DataFrame(summary_rows)

    df_manual = (
        df[df["hitl_status"] == "PENDING"]
        if (total > 0 and "hitl_status" in df.columns)
        else df.iloc[0:0]
    )
    df_errors = (
        df[df[code_col].isin(["UNREADABLE_SOURCE", "PROCESSING_ERROR"])]
        if total > 0
        else df.iloc[0:0]
    )

    # Cost, Deduplication & PII Compliance Telemetry Sheet (ADR-014 / ADR-015)
    src_col = df["classification_source"].fillna("").astype(str) if (total > 0 and "classification_source" in df.columns) else pd.Series(dtype=str)
    sha_saved = int((src_col == "dedup_sha256_cache").sum()) if total > 0 else 0
    simhash_saved = int(src_col.str.startswith("simhash_template:").sum()) if total > 0 else 0
    stage0_saved = int(src_col.str.startswith("stage0_rule:").sum()) if total > 0 else 0
    guardrail_saved = int(src_col.str.startswith("guardrail_").sum()) if total > 0 else 0
    zero_llm_total = sha_saved + simhash_saved + stage0_saved + guardrail_saved
    llm_called = max(0, total - zero_llm_total)
    pii_flagged = int(df["has_pii"].astype(bool).sum()) if (total > 0 and "has_pii" in df.columns) else 0
    savings_pct = round((zero_llm_total / total) * 100.0, 2) if total > 0 else 0.0
    df_cost = pd.DataFrame(
        [
            {"Metric": "Total Documents Exported", "Value": total},
            {"Metric": "Zero-LLM Exact SHA-256 Duplicates Saved", "Value": sha_saved},
            {"Metric": "Zero-LLM SimHash Template Siblings Saved", "Value": simhash_saved},
            {"Metric": "Zero-LLM Stage-0 Deterministic Rules Saved", "Value": stage0_saved},
            {"Metric": "Zero-LLM Triage Guardrail Short-Circuits", "Value": guardrail_saved},
            {"Metric": "LLM-Classified Documents", "Value": llm_called},
            {"Metric": "LLM Call Avoidance Savings (%)", "Value": savings_pct},
            {"Metric": "Documents Flagged with PII (GDPR Audit)", "Value": pii_flagged},
        ]
    )

    excel_written = False
    try:
        import openpyxl  # noqa: F401

        os.makedirs(os.path.dirname(os.path.abspath(output_excel)), exist_ok=True)
        with pd.ExcelWriter(output_excel, engine="openpyxl") as writer:
            df.apply(lambda c: c.map(sanitize_excel_value)).to_excel(
                writer, sheet_name="Remediation_Manifest", index=False
            )
            df_manual.apply(lambda c: c.map(sanitize_excel_value)).to_excel(
                writer, sheet_name="Manual_Review", index=False
            )
            df_errors.apply(lambda c: c.map(sanitize_excel_value)).to_excel(
                writer, sheet_name="Skipped_And_Errors", index=False
            )
            df_summary.to_excel(writer, sheet_name="Executive_Summary", index=False)
            df_cost.to_excel(writer, sheet_name="Cost_And_Savings", index=False)
        style_excel_output(output_excel)
        excel_written = True
    except ImportError:
        pass

    # Stratified Cochran audit sample
    sample_count = 0
    if sample_csv and total > 0:
        df_s = df.copy()
        df_s["stratum"] = (
            df_s["assigned_category"].fillna("Unclassified").astype(str)
            + ":"
            + df_s[code_col].fillna("UNKNOWN").astype(str)
        )
        sample_n = calculate_sample_size(len(df_s))
        sampled = draw_stratified_sample(df_s, target_n=sample_n, strata_col="stratum")
        sampled["human_verified_route"] = ""
        sampled["is_correct"] = ""
        sampled.to_csv(sample_csv, index=False, encoding="utf-8")
        sample_count = len(sampled)

    # Optional upload to S3 export bucket
    uploaded: List[str] = []
    if s3_bucket and s3_client is not None:
        prefix = s3_prefix.strip("/")
        targets = [(output_csv, os.path.basename(output_csv))]
        if excel_written:
            targets.append((output_excel, os.path.basename(output_excel)))
        if sample_csv and os.path.exists(sample_csv):
            targets.append((sample_csv, os.path.basename(sample_csv)))
        for local_f, fname in targets:
            key = f"{prefix}/{run_id}/{fname}" if prefix else f"{run_id}/{fname}"
            s3_client.upload_file(
                local_f, s3_bucket, key, ExtraArgs={"ServerSideEncryption": "AES256"}
            )
            uploaded.append(f"s3://{s3_bucket}/{key}")

    _emit_stage_progress(
        run_id,
        "export_excel",
        {"exported_count": total},
        progress_store=progress_store,
        ledger_store=ledger_store,
        status="EXPORTED",
    )
    if progress_store is not None:
        progress_snapshot = progress_store.aggregate_progress(run_id)
    else:
        progress_snapshot = ledger_store.get_run_progress(run_id)
    progress_file = os.path.join(
        os.path.dirname(os.path.abspath(output_csv)), "overall_progress.json"
    )
    progress_uri = write_overall_progress_file(
        progress_snapshot,
        progress_file,
        s3_bucket=s3_bucket,
        s3_client=s3_client,
    )
    if s3_bucket and progress_uri.startswith("s3://"):
        uploaded.append(progress_uri)

    return {
        "run_id": run_id,
        "total_exported": total,
        "pending_hitl": len(df_manual),
        "sample_count": sample_count,
        "output_excel": output_excel if excel_written else None,
        "output_csv": output_csv,
        "overall_progress_file": progress_file,
        "uploaded_s3": uploaded,
    }
