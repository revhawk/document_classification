"""Tier 2: Contract Tests (Step Functions ASL, YAML Catalog, Sidecar/Progress JSON,
Lambda Handler Payloads, and DynamoDB/SQLite LedgerStore Interface Parity).
"""

from __future__ import annotations

import json
import os

from document_classification.classification.classifier_chain import load_catalog
from document_classification.core.locality import validate_aws_region, validate_bedrock_model_id
from document_classification.ingestion.entity_extractor import flatten_leaf_taxonomy
from document_classification.pipeline.handlers import hitl_api_handler
from document_classification.storage.ledger import (
    PROGRESS_FIELDS,
    PROGRESS_SCHEMA_VERSION,
    DynamoDBLedgerStore,
    SQLiteLedgerStore,
    compute_overall_progress_snapshot,
)
from document_classification.storage.sidecar import SIDECAR_SCHEMA_VERSION, new_sidecar

ROOT_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
CATALOG_PATH = os.path.join(ROOT_DIR, "routing.catalog.yaml")
ASL_PATH = os.path.join(ROOT_DIR, "step_functions", "remediation_workflow.asl.json")


def test_contract_step_functions_asl_structure_and_transitions():
    with open(ASL_PATH, "r", encoding="utf-8") as f:
        asl = json.load(f)

    assert asl["StartAt"] in asl["States"]
    map_state = asl["States"]["ProcessDocumentCorpus"]
    assert map_state["Type"] == "Map"
    assert map_state["MaxConcurrency"] >= 50
    assert map_state["ItemBatcher"]["MaxItemsPerBatch"] == 50

    proc = map_state["ItemProcessor"]
    assert proc["ProcessorConfig"]["Mode"] == "DISTRIBUTED"
    assert proc["ProcessorConfig"]["ExecutionType"] == "EXPRESS"

    inner_states = proc["States"]
    assert proc["StartAt"] in inner_states
    for state_name, cfg in inner_states.items():
        if "Next" in cfg:
            assert cfg["Next"] in inner_states, f"Broken Next in {state_name}"
        if cfg.get("Type") == "Choice":
            for ch in cfg["Choices"]:
                assert ch["Next"] in inner_states
            assert cfg["Default"] in inner_states

    assert map_state["Next"] == "ExportFinalExcelManifest"
    assert asl["States"]["ExportFinalExcelManifest"]["End"] is True


def test_contract_routing_catalog_locality_and_taxonomy_integrity():
    catalog = load_catalog(CATALOG_PATH)
    loc = catalog["aws_locality"]
    assert loc["strict_single_region"] is True
    assert "allow_cross_region_inference_profiles" not in loc

    region = validate_aws_region(loc["region"], allowed_regions=loc["allowed_regions"])
    validate_bedrock_model_id(loc["bedrock_model_id"], region=region)
    if loc.get("escalation_model_id"):
        validate_bedrock_model_id(loc["escalation_model_id"], region=region)

    leaves = flatten_leaf_taxonomy(catalog["taxonomy"])
    assert len(leaves) >= 10
    for route_key, meta in leaves.items():
        assert meta["target_path"].startswith("/archive/"), f"{route_key} target_path must start with /archive/"
        assert len(meta["document_description"]) >= 20, f"{route_key} missing document_description"
        weights = meta["expected_entities"]
        assert len(weights) >= 1, f"{route_key} must define expected_entities"
        assert all(float(w) > 0 for w in weights.values())
        assert abs(sum(float(w) for w in weights.values()) - 1.0) <= 0.05

    # Every Stage-0 deterministic rule must target an existing leaf route
    for rule in catalog.get("deterministic_rules", []):
        assert "/".join(rule["route"]) in leaves, f"Rule {rule.get('name')} points to unknown route"


def test_contract_sidecar_and_overall_progress_schemas():
    sc = new_sidecar(
        file_id="0123456789abcdef",
        run_id="run-1",
        source_path="/data/doc.pdf",
        file_name="doc.pdf",
        content_sha256="deadbeef",
        file_size=1024,
        format_ext=".pdf",
        catalog_version="2.1",
    )
    required_sidecar_keys = {
        "schema_version",
        "file_id",
        "run_id",
        "source_path",
        "file_name",
        "content_sha256",
        "stage",
        "catalog_version",
        "extraction",
        "ocr",
        "entities",
        "classification",
        "hitl",
        "telemetry",
        "stage_history",
    }
    assert sc["schema_version"] == SIDECAR_SCHEMA_VERSION
    assert required_sidecar_keys.issubset(sc.keys())

    prog = compute_overall_progress_snapshot({"run_id": "run-1", "total_discovered": 10})
    assert prog["schema_version"] == PROGRESS_SCHEMA_VERSION
    assert set(PROGRESS_FIELDS).issubset(prog.keys())
    assert {"triage_extract", "ocr", "classify", "hitl_review", "export_excel"} == set(prog["stage_pct"].keys())


def test_contract_ledger_store_sqlite_dynamodb_parity():
    required_methods = {
        "put_record",
        "batch_put_records",
        "get_record",
        "lookup_reusable_by_sha256",
        "query_by_action_codes",
        "list_all_records",
        "record_hitl_decision",
        "init_run_progress",
        "increment_progress",
        "get_run_progress",
        "get_latest_run_id",
    }
    for cls in (SQLiteLedgerStore, DynamoDBLedgerStore):
        for method in required_methods:
            assert callable(getattr(cls, method, None)), f"{cls.__name__} missing {method}"


def test_contract_hitl_lambda_api_gateway_response(tmp_path, monkeypatch):
    monkeypatch.setenv("CATALOG_PATH", CATALOG_PATH)
    monkeypatch.setenv("LOCAL_WORK_DIR", str(tmp_path))
    monkeypatch.setenv("LOCAL_DB_PATH", str(tmp_path / "doc_ledger.db"))
    monkeypatch.delenv("WORK_S3_BUCKET", raising=False)
    monkeypatch.delenv("DYNAMODB_TABLE", raising=False)
    monkeypatch.delenv("AWS_REGION", raising=False)
    monkeypatch.delenv("AWS_DEFAULT_REGION", raising=False)

    resp = hitl_api_handler({"httpMethod": "GET", "path": "/api/progress"})
    assert resp["statusCode"] == 200
    assert resp["headers"]["Content-Type"] == "application/json"
    body = json.loads(resp["body"])
    assert body["schema_version"] == PROGRESS_SCHEMA_VERSION
    assert "overall_pct" in body

    html_resp = hitl_api_handler({"httpMethod": "GET", "path": "/"})
    assert html_resp["statusCode"] == 200
    assert "text/html" in html_resp["headers"]["Content-Type"]
    assert "Overall Pipeline Progress" in html_resp["body"]

    tax_resp = hitl_api_handler({"httpMethod": "GET", "path": "/api/taxonomy"})
    assert tax_resp["statusCode"] == 200
    assert len(json.loads(tax_resp["body"])["routes"]) >= 18


def test_contract_terraform_option2_locality_and_asl_wiring():
    tf_vars = open(
        os.path.join(ROOT_DIR, "infra", "terraform", "stacks", "option2", "variables.tf"),
        "r",
        encoding="utf-8",
    ).read()
    tf_compute = open(
        os.path.join(ROOT_DIR, "infra", "terraform", "modules", "pipeline_compute", "main.tf"),
        "r",
        encoding="utf-8",
    ).read()

    # Strict single-region validation in Terraform variables
    assert 'contains(["eu-west-2", "eu-west-1"], var.aws_region)' in tf_vars
    assert '"eu."' in tf_vars and '"global."' in tf_vars

    # Explicit IAM Deny on cross-region inference profiles and foreign regions
    assert "DenyCrossRegionBedrockProfilesAndForeignRegions" in tf_compute
    assert "DenyAllBedrockInferenceProfilesAndPromptRouters" in tf_compute
    assert "arn:aws:bedrock:*:*:inference-profile/*" in tf_compute

    # All 4 ASL placeholders & all 5 Lambda handler entrypoints wired 1:1
    for placeholder in (
        "TriageExtractLambdaArn",
        "OcrLambdaArn",
        "ClassifyLambdaArn",
        "ExportExcelLambdaArn",
    ):
        assert placeholder in tf_compute
    for handler in (
        "lambdas.handlers.triage_extract_handler",
        "lambdas.handlers.ocr_handler",
        "lambdas.handlers.classify_handler",
        "lambdas.handlers.export_excel_handler",
        "lambdas.handlers.hitl_api_handler",
    ):
        assert handler in tf_compute

