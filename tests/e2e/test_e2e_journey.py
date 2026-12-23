"""Tier 4: End-to-End (E2E) Full Journey Test.

Simulates a complete production run from start to finish with 100% synthetic data:
  1. Generate multi-format dev + sealed holdout corpus
  2. Run Option 2 split workflow (triage_extract -> conditional OCR -> classify -> export_excel)
  3. Verify `overall_progress.json` total file + sharded per-doc JSON sidecars
  4. Boot live Web HITL Dashboard, inspect progress bars + queue + sidecar, approve items
  5. Re-export Final Approved `remediation_manifest.xlsx` & `.csv` and verify overrides landed
  6. Score against sealed `holdout_labels.csv`
  7. Verify zero-waste restart from existing sidecars skips re-extraction
"""

from __future__ import annotations

import json
import os
import threading
from urllib.request import Request, urlopen

import pandas as pd
import pytest

from document_classification.classification.classifier_chain import load_catalog
from document_classification.hitl.app import create_hitl_server
from document_classification.pipeline.pipeline_ops import run_triage_extract_batch
from document_classification.storage.ledger import SQLiteLedgerStore
from document_classification.storage.sidecar import LocalSidecarStore
from document_classification.validation.holdout import evaluate_against_holdout, run_option2_local_pipeline
from document_classification.validation.mock_dataset import generate_mock_corpus

CATALOG_PATH = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "routing.catalog.yaml"))


@pytest.mark.asyncio
async def test_e2e_full_option2_sidecar_hitl_progress_and_final_excel_journey(tmp_path):
    # 1. Generate synthetic multi-format corpus
    corpus = generate_mock_corpus(str(tmp_path / "mock"), copies_per_template=1)
    work_dir = str(tmp_path / "work")
    out_xlsx = str(tmp_path / "remediation_manifest.xlsx")
    out_csv = str(tmp_path / "remediation_manifest.csv")
    sample_csv = str(tmp_path / "verification_sample.csv")

    # 2. Run full Option 2 split pipeline
    summary = await run_option2_local_pipeline(
        corpus["holdout_dir"],
        run_id="e2e-run-01",
        catalog_path=CATALOG_PATH,
        work_dir=work_dir,
        output_excel=out_xlsx,
        output_csv=out_csv,
        sample_csv=sample_csv,
        backend="mock",
        region="eu-west-2",
        batch_size=10,
    )

    # 3. Verify Overall Progress Total File + Sharded Sidecars
    progress_file = summary["export"]["overall_progress_file"]
    assert os.path.exists(progress_file)
    overall = json.loads(open(progress_file, encoding="utf-8").read())
    assert overall["total_discovered"] == 23
    assert overall["triaged_count"] == 23
    assert overall["ocr_queued_count"] == 1
    assert overall["ocr_done_count"] == 1
    assert overall["dedup_saved_count"] == 1
    assert overall["stage0_saved_count"] >= 2
    assert overall["overall_pct"] == 100.0
    assert overall["exported_count"] == 23
    assert overall.get("event_files_count", 0) >= 3
    events_dir = os.path.join(work_dir, "progress_events", "e2e-run-01")
    assert os.path.isdir(events_dir) and len(os.listdir(events_dir)) >= 4

    sidecars = LocalSidecarStore(work_dir)
    assert len(sidecars.list_file_ids()) == 23

    # 4. Boot Live Web HITL Dashboard and process pending items
    ledger = SQLiteLedgerStore(os.path.join(work_dir, "doc_ledger.db"))
    server = create_hitl_server(
        catalog_path=CATALOG_PATH,
        work_dir=work_dir,
        output_excel=out_xlsx,
        output_csv=out_csv,
        host="127.0.0.1",
        port=0,
        ledger_store=ledger,
        sidecar_store=sidecars,
    )
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    try:
        base = f"http://127.0.0.1:{port}"
        html_body = urlopen(f"{base}/").read().decode("utf-8")
        assert "Overall Pipeline Progress" in html_body
        assert "1. Triage &amp; Extract Lambda" in html_body

        q = json.loads(urlopen(f"{base}/api/queue?limit=100").read().decode("utf-8"))
        assert q["count"] >= 1
        assert q["total_matched"] >= q["count"]
        # Verify search & pagination query parameters work cleanly
        q_page = json.loads(urlopen(f"{base}/api/queue?limit=1&offset=0&action=REVIEW_AMBIGUOUS").read().decode("utf-8"))
        assert q_page["limit"] == 1 and q_page["offset"] == 0
        first_item = q["items"][0]
        fid = first_item["file_id"]

        # Verify raw sidecar API
        sc_json = json.loads(urlopen(f"{base}/api/sidecar/{fid}").read().decode("utf-8"))
        assert sc_json["file_id"] == fid

        # Approve all pending HITL items via API
        pending_ids = [it["file_id"] for it in q["items"] if it["hitl_status"] == "PENDING"]
        req = Request(
            f"{base}/api/review",
            data=json.dumps(
                {
                    "file_ids": pending_ids,
                    "final_route": "Legal/Contracts/Service_Agreements",
                    "final_action_code": "HITL_APPROVED",
                    "reviewer": "e2e_tester",
                    "override_reason": "Verified in E2E journey",
                }
            ).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        rev = json.loads(urlopen(req).read().decode("utf-8"))
        assert rev["updated_count"] == len(pending_ids)
        assert sidecars.get(fid)["stage"] == "HITL_APPROVED"

        # 5. Export Final Approved Excel & verify HITL approvals landed in manifest
        exp_req = Request(f"{base}/api/export", data=b"{}", headers={"Content-Type": "application/json"}, method="POST")
        exp = json.loads(urlopen(exp_req).read().decode("utf-8"))
        assert exp["pending_hitl"] == 0
        assert os.path.exists(out_csv)

        df_final = pd.read_csv(out_csv)
        row_reviewed = df_final[df_final["file_id"] == fid].iloc[0]
        assert row_reviewed["final_action_code"] == "HITL_APPROVED"
        assert row_reviewed["hitl_reviewer"] == "e2e_tester"

        # Verify overall_progress.json updated with hitl_reviewed_count
        prog_now = json.loads(urlopen(f"{base}/api/progress").read().decode("utf-8"))
        assert prog_now["hitl_reviewed_count"] >= len(pending_ids)
        assert prog_now["hitl_pending_count"] == 0
    finally:
        server.shutdown()
        server.server_close()

    # 6. Sealed Holdout Evaluation
    eval_report = evaluate_against_holdout(
        ledger, corpus["holdout_labels_csv"], report_json_path=str(tmp_path / "holdout_eval.json")
    )
    assert eval_report["evaluated_docs"] == 23
    assert eval_report["auto_apply_precision"] >= 0.85

    # 7. Zero-Waste Restart Check from existing JSON sidecars
    resumed = await run_triage_extract_batch(
        [{"source_path": os.path.join(corpus["holdout_dir"], "holdout_edge_tiny.txt")}],
        run_id="e2e-run-02",
        catalog=load_catalog(CATALOG_PATH),
        sidecar_store=sidecars,
        ledger_store=ledger,
    )
    assert resumed["batch_items"][0].get("resumed") is True
