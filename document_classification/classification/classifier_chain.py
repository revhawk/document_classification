"""UK/Ireland AWS-Locked LangGraph 3-Stage Document Classification Engine.

Implements:
  - Strict UK/Ireland AWS data locality (eu-west-2 London / eu-west-1 Ireland)
  - Pluggable AWS backends:
      * AWSBedrockClassifier (single-region Bedrock Converse API, no cross-region leakage)
      * AWSSageMakerVLLMClassifier (self-hosted open-weight model inside your UK/Ireland VPC)
  - True zero-cost short-circuiting BEFORE model invocation:
      1. check_size (<128B or >extract_max_bytes)
      2. check_idempotency (SQLite ledger keyed by source_path:sha256 + SHA-256 dedup reuse)
      3. extract_and_triage (multi-format extractor + OCRHook stub for scanned PDFs)
      4. stage0_rules (deterministic template fast-path from routing.catalog.yaml)
  - 3-stage hierarchical LangGraph routing (L1 -> L2 -> L3) with:
      * Readability gate (catches garbled/mojibake OCR -> UNREADABLE_SOURCE, score=0.00)
      * Open-set in-scope check (catches out-of-taxonomy docs -> NEW_CATEGORY_CANDIDATE)
      * Runner-up & probability margin checks (top1 - top2 < margin -> REVIEW_AMBIGUOUS)
      * Partial-path `_manual_review` halting at any uncertain tier
  - Read-only persistence to SQLite (WAL mode) + dry-run isolation
"""

from __future__ import annotations

import asyncio
import json
import math
import os
import re
import sqlite3
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Protocol, TypedDict

import yaml
from langgraph.graph import END, StateGraph
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential

from document_classification.ingestion.entity_extractor import (
    combine_weighted_confidence,
    compute_entity_match_score,
    extract_deterministic_entities,
    flatten_leaf_taxonomy,
    merge_entities,
)
from document_classification.ingestion.extractor import compute_sha256, extract_document_signature
from document_classification.core.locality import (
    DataLocalityError,
    enforce_no_external_tracing,
    validate_aws_region,
    validate_bedrock_model_id,
    validate_runtime_region_alignment,
    validate_vpc_endpoint_url,
    verify_bedrock_model_in_region,
)
from document_classification.ingestion.ocr_hooks import OCRHook, build_ocr_hook


# ==============================================================================
# Catalog & Taxonomy Helpers
# ==============================================================================
def load_catalog(catalog_path: str = "routing.catalog.yaml") -> Dict[str, Any]:
    with open(catalog_path, "r", encoding="utf-8") as f:
        catalog = yaml.safe_load(f)
    if not isinstance(catalog, dict) or "taxonomy" not in catalog:
        raise ValueError(f"Invalid catalog at '{catalog_path}': missing 'taxonomy' section.")
    return catalog


def resolve_target_path(taxonomy: Dict[str, Any], route_path: List[str]) -> str:
    """Resolve the OpenText target path for a full or partial route."""
    if not route_path:
        return "/archive/unclassified_review/"
    if route_path[0] == "_unreadable":
        return "N/A - MANUAL REPAIR OR OCR REQUIRED"
    if route_path[0] == "_new_category_candidate":
        return "/archive/unclassified_review/"

    node: Dict[str, Any] = taxonomy
    resolved = "/archive/unclassified_review/"
    for segment in route_path:
        if segment == "_manual_review":
            return f"{resolved.rstrip('/')}/_manual_review/"
        if isinstance(node, dict) and segment in node:
            entry = node[segment]
            if isinstance(entry, dict):
                if "target_path" in entry:
                    resolved = entry["target_path"]
                node = entry.get("children", {})
            else:
                break
        else:
            break
    return resolved


def _extract_criteria(nodes: Dict[str, Any]) -> Dict[str, str]:
    criteria: Dict[str, str] = {}
    for key, val in nodes.items():
        if isinstance(val, dict):
            criteria[key] = str(val.get("description", key)).strip()
        else:
            criteria[key] = str(val).strip()
    return criteria


# ==============================================================================
# Decision Schema & Classifier Backend Protocol
# ==============================================================================
@dataclass(frozen=True)
class ClassificationDecision:
    selected_choice: str
    confidence: float
    probabilities: Dict[str, float] = field(default_factory=dict)
    runner_up: Optional[str] = None
    margin: float = 1.0
    is_readable: float = 1.0
    in_scope: float = 1.0
    reasoning: str = ""
    model_used: str = ""
    extracted_entities: Dict[str, str] = field(default_factory=dict)
    input_tokens: int = 0
    output_tokens: int = 0
    cache_read_tokens: int = 0


class ClassifierBackend(Protocol):
    async def classify(
        self,
        *,
        document_state: str,
        instructions: str,
        criteria: Dict[str, str],
        evaluate_readability: bool = False,
        evaluate_in_scope: bool = False,
    ) -> ClassificationDecision:
        ...


def _normalize_probabilities(
    raw_probs: Dict[str, Any],
    criteria_keys: List[str],
    selected_choice: str,
    fallback_confidence: float,
) -> tuple[Dict[str, float], str, float, Optional[str], float]:
    """Normalize probability map across valid criteria keys and compute runner-up & margin."""
    probs: Dict[str, float] = {}
    for key in criteria_keys:
        try:
            val = float(raw_probs.get(key, 0.0))
        except (TypeError, ValueError):
            val = 0.0
        probs[key] = max(0.0, val)

    total = sum(probs.values())
    if total > 0:
        probs = {k: round(v / total, 4) for k, v in probs.items()}
    else:
        clamped = min(1.0, max(0.0, fallback_confidence))
        valid_choice = selected_choice if selected_choice in criteria_keys else criteria_keys[0]
        rem = (1.0 - clamped) / max(1, len(criteria_keys) - 1)
        probs = {k: round(clamped if k == valid_choice else rem, 4) for k in criteria_keys}

    ranked = sorted(probs.items(), key=lambda kv: kv[1], reverse=True)
    top_choice, top_prob = ranked[0]
    if len(ranked) > 1:
        runner_up, runner_up_prob = ranked[1]
        margin = round(max(0.0, top_prob - runner_up_prob), 4)
    else:
        runner_up, margin = None, 1.0

    # Prefer the model's explicit selected_choice if valid, else highest-probability key
    final_choice = selected_choice if selected_choice in probs else top_choice
    final_conf = round(probs.get(final_choice, top_prob), 4)
    return probs, final_choice, final_conf, runner_up, margin


def _build_classification_prompt(
    document_state: str,
    instructions: str,
    criteria: Dict[str, str],
    evaluate_readability: bool,
    evaluate_in_scope: bool,
) -> str:
    options_text = "\n".join(f"- {k}: {v}" for k, v in criteria.items())
    extra_instructions = []
    if evaluate_readability:
        extra_instructions.append(
            "- `is_readable` (0.0 to 1.0): 1.0 if coherent human-readable text; "
            "<0.4 if garbled OCR, mojibake, binary noise, or meaningless fragments."
        )
    if evaluate_in_scope:
        extra_instructions.append(
            "- `in_scope` (0.0 to 1.0): 1.0 if the document clearly belongs to one of the "
            "listed categories; <0.45 if it is an unrelated document type outside this taxonomy."
        )
    extra_block = "\n".join(extra_instructions)
    return (
        f"Task: {instructions}\n\n"
        f"Allowed Categories (choose EXACTLY ONE key):\n{options_text}\n\n"
        f"Provide calibrated probabilities summing to 1.0 across ALL allowed category keys.\n"
        f"{extra_block}\n\n"
        f"Document Evidence:\n{document_state}"
    )


class AWSBedrockClassifier:
    """Strict single-region AWS Bedrock Converse classifier pinned to eu-west-2 OR eu-west-1.

    Unconditionally blocks cross-region inference profiles (eu.*, global.*, etc.) and
    inference-profile ARNs so document data never leaves the single pinned region.
    """

    def __init__(
        self,
        *,
        region: str = "eu-west-2",
        model_id: str = "mistral.ministral-3-8b-instruct",
        allowed_regions: Optional[List[str]] = None,
        max_tokens: int = 512,
        enable_prompt_caching: bool = True,
        client: Any = None,
    ) -> None:
        self.allowed_regions = tuple(allowed_regions) if allowed_regions is not None else None
        self.region = validate_runtime_region_alignment(region, allowed_regions=self.allowed_regions)
        self.model_id = validate_bedrock_model_id(
            model_id,
            region=self.region,
            allowed_regions=self.allowed_regions,
        )
        self.max_tokens = max_tokens
        self.enable_prompt_caching = enable_prompt_caching
        if client is not None:
            meta = getattr(client, "meta", None)
            client_region = getattr(meta, "region_name", None)
            if isinstance(client_region, str) and client_region.strip():
                if client_region.strip().lower() != self.region:
                    raise DataLocalityError(
                        f"Provided Bedrock runtime client region '{client_region}' mismatches "
                        f"pinned region '{self.region}'."
                    )
        self._client = client

    def _get_client(self):
        validate_runtime_region_alignment(self.region, allowed_regions=self.allowed_regions)
        if self._client is None:
            try:
                import boto3
                from botocore.config import Config
            except ImportError as exc:
                raise RuntimeError(
                    "boto3 is required for AWSBedrockClassifier. Install with: pip install boto3"
                ) from exc
            self._client = boto3.client(
                "bedrock-runtime",
                region_name=self.region,
                config=Config(
                    max_pool_connections=32,
                    retries={"max_attempts": 4, "mode": "adaptive"},
                ),
            )
        return self._client

    def _invoke_sync(
        self,
        static_instructions: str,
        document_evidence: str,
        criteria_keys: List[str],
        evaluate_readability: bool,
        evaluate_in_scope: bool,
    ) -> tuple[Dict[str, Any], Dict[str, int]]:
        prob_properties = {k: {"type": "number", "minimum": 0.0, "maximum": 1.0} for k in criteria_keys}
        properties: Dict[str, Any] = {
            "selected_choice": {"type": "string", "enum": criteria_keys},
            "confidence": {"type": "number", "minimum": 0.0, "maximum": 1.0},
            "probabilities": {
                "type": "object",
                "properties": prob_properties,
                "required": criteria_keys,
            },
            "extracted_entities": {
                "type": "object",
                "description": "Key document fields (e.g., invoice_number, total_amount, document_date, governing_law, counterparty).",
                "additionalProperties": {"type": "string"},
            },
            "reasoning": {"type": "string"},
        }
        required = ["selected_choice", "confidence", "probabilities", "reasoning"]
        if evaluate_readability:
            properties["is_readable"] = {"type": "number", "minimum": 0.0, "maximum": 1.0}
            required.append("is_readable")
        if evaluate_in_scope:
            properties["in_scope"] = {"type": "number", "minimum": 0.0, "maximum": 1.0}
            required.append("in_scope")

        tool_config = {
            "tools": [
                {
                    "toolSpec": {
                        "name": "submit_classification",
                        "description": "Submit structured document classification, probabilities, and extracted entities.",
                        "inputSchema": {
                            "json": {
                                "type": "object",
                                "properties": properties,
                                "required": required,
                            }
                        },
                    }
                }
            ],
            "toolChoice": {"tool": {"name": "submit_classification"}},
        }

        system_blocks: List[Dict[str, Any]] = [
            {
                "text": (
                    "You are a deterministic enterprise document classification & entity extraction engine. "
                    "Always respond strictly via the submit_classification tool.\n\n"
                    f"{static_instructions}"
                )
            }
        ]
        if self.enable_prompt_caching:
            system_blocks.append({"cachePoint": {"type": "default"}})

        client = self._get_client()
        try:
            response = client.converse(
                modelId=self.model_id,
                system=system_blocks,
                messages=[{"role": "user", "content": [{"text": f"Document Evidence:\n{document_evidence}"}]}],
                inferenceConfig={"temperature": 0.0, "maxTokens": self.max_tokens},
                toolConfig=tool_config,
            )
        except Exception as exc:
            # Graceful fallback if a specific regional model does not support cachePoint yet
            if self.enable_prompt_caching and "cache" in str(exc).lower():
                response = client.converse(
                    modelId=self.model_id,
                    system=[system_blocks[0]],
                    messages=[{"role": "user", "content": [{"text": f"Document Evidence:\n{document_evidence}"}]}],
                    inferenceConfig={"temperature": 0.0, "maxTokens": self.max_tokens},
                    toolConfig=tool_config,
                )
            else:
                raise

        usage_raw = response.get("usage", {})
        usage = {
            "input_tokens": int(usage_raw.get("inputTokens", 0)),
            "output_tokens": int(usage_raw.get("outputTokens", 0)),
            "cache_read_tokens": int(usage_raw.get("cacheReadInputTokens", 0)),
        }
        content_blocks = response.get("output", {}).get("message", {}).get("content", [])
        for block in content_blocks:
            if "toolUse" in block and block["toolUse"].get("name") == "submit_classification":
                return dict(block["toolUse"].get("input", {})), usage
        raise RuntimeError(f"Bedrock did not return submit_classification tool output: {response}")

    @retry(
        stop=stop_after_attempt(4),
        wait=wait_exponential(multiplier=1, min=1, max=16),
        retry=retry_if_exception_type((RuntimeError, OSError, TimeoutError)),
        reraise=True,
    )
    async def classify(
        self,
        *,
        document_state: str,
        instructions: str,
        criteria: Dict[str, str],
        evaluate_readability: bool = False,
        evaluate_in_scope: bool = False,
    ) -> ClassificationDecision:
        keys = list(criteria.keys())
        static_instructions = _build_classification_prompt(
            "", instructions, criteria, evaluate_readability, evaluate_in_scope
        ).replace("Document Evidence:\n", "").strip()
        payload, usage = await asyncio.to_thread(
            self._invoke_sync,
            static_instructions,
            document_state,
            keys,
            evaluate_readability,
            evaluate_in_scope,
        )
        probs, choice, conf, runner_up, margin = _normalize_probabilities(
            payload.get("probabilities", {}),
            keys,
            str(payload.get("selected_choice", "")),
            float(payload.get("confidence", 0.0)),
        )
        raw_entities = payload.get("extracted_entities")
        entities = (
            {str(k): str(v) for k, v in raw_entities.items() if v is not None}
            if isinstance(raw_entities, dict)
            else {}
        )
        return ClassificationDecision(
            selected_choice=choice,
            confidence=conf,
            probabilities=probs,
            runner_up=runner_up,
            margin=margin,
            is_readable=float(payload.get("is_readable", 1.0)),
            in_scope=float(payload.get("in_scope", 1.0)),
            reasoning=str(payload.get("reasoning", "")),
            model_used=f"bedrock:{self.region}:{self.model_id}",
            extracted_entities=entities,
            input_tokens=usage["input_tokens"],
            output_tokens=usage["output_tokens"],
            cache_read_tokens=usage["cache_read_tokens"],
        )


class MockClassifier:
    """£0.00 deterministic offline & AWS infrastructure-benchmark classifier.

    Scores candidate categories via lexical overlap against `criteria` descriptions
    plus readability/OOD heuristics so you can benchmark the entire AWS Step Functions
    + Lambda + S3 Sidecar + DynamoDB + Web HITL pipeline for £0.00 Bedrock spend.
    """

    def __init__(self, region: str = "eu-west-2") -> None:
        self.region = validate_aws_region(region)

    async def classify(
        self,
        *,
        document_state: str,
        instructions: str,
        criteria: Dict[str, str],
        evaluate_readability: bool = False,
        evaluate_in_scope: bool = False,
    ) -> ClassificationDecision:
        doc_lower = document_state.lower()
        doc_tokens = set(re.findall(r"[a-z0-9]{3,}", doc_lower))

        # Detect obvious gibberish / low-alpha ratio
        alpha_chars = sum(1 for c in document_state if c.isalpha())
        alpha_ratio = alpha_chars / max(1, len(document_state))
        is_readable = 0.20 if (alpha_ratio < 0.35 or "garbled mojibake" in doc_lower) else 0.98

        scores: Dict[str, float] = {}
        for key, desc in criteria.items():
            key_tokens = set(re.findall(r"[a-z0-9]{3,}", f"{key.replace('_', ' ')} {desc}".lower()))
            overlap = doc_tokens & key_tokens
            # Boost exact leaf-name phrase hits
            leaf = key.split("/")[-1].replace("_", " ").lower()
            bonus = 4.0 if leaf in doc_lower else 0.0
            scores[key] = float(len(overlap)) + bonus

        ranked = sorted(scores.items(), key=lambda kv: kv[1], reverse=True)
        top_key, top_raw = ranked[0]
        second_raw = ranked[1][1] if len(ranked) > 1 else 0.0

        if top_raw < 2.0:
            in_scope = 0.25
            raw_probs = {k: 1.0 / len(criteria) for k in criteria}
        else:
            in_scope = 0.96
            # Sharpened softmax over overlap scores for realistic calibrated probabilities
            exps = {k: math.exp(min(15.0, v * 0.55)) for k, v in scores.items()}
            total = sum(exps.values()) or 1.0
            raw_probs = {k: v / total for k, v in exps.items()}

        probs, choice, conf, runner_up, margin = _normalize_probabilities(
            raw_probs, list(criteria.keys()), top_key, raw_probs.get(top_key, 0.5)
        )
        return ClassificationDecision(
            selected_choice=choice,
            confidence=conf,
            probabilities=probs,
            runner_up=runner_up,
            margin=margin,
            is_readable=is_readable,
            in_scope=in_scope,
            reasoning=(
                f"MockClassifier matched '{choice}' (score={top_raw:.1f}, runner_up={runner_up}:{second_raw:.1f})."
            ),
            model_used=f"mock:{self.region}:deterministic",
            extracted_entities=extract_deterministic_entities(document_state),
        )


class AWSSageMakerRuntimeClassifier:
    """Native in-region Amazon SageMaker AI runtime classifier (boto3 sagemaker-runtime).

    Invokes an open-weight model hosted on a SageMaker real-time endpoint (e.g. DJL/LMI
    vLLM container) inside your single pinned region over AWS IAM / PrivateLink — no
    exposed HTTP port and zero data egress outside eu-west-2 / eu-west-1.
    """

    def __init__(
        self,
        *,
        endpoint_name: str,
        region: str = "eu-west-2",
        allowed_regions: Optional[List[str]] = None,
        model_name: str = "Qwen/Qwen2.5-7B-Instruct",
        max_tokens: int = 512,
        client: Any = None,
    ) -> None:
        self.allowed_regions = tuple(allowed_regions) if allowed_regions is not None else None
        self.region = validate_runtime_region_alignment(region, allowed_regions=self.allowed_regions)
        cleaned_endpoint = (endpoint_name or "").strip()
        if not cleaned_endpoint:
            raise DataLocalityError("SageMaker runtime endpoint_name must not be empty.")
        self.endpoint_name = cleaned_endpoint
        self.model_name = model_name
        self.max_tokens = max_tokens
        if client is not None:
            meta = getattr(client, "meta", None)
            client_region = getattr(meta, "region_name", None)
            if isinstance(client_region, str) and client_region.strip():
                if client_region.strip().lower() != self.region:
                    raise DataLocalityError(
                        f"Provided SageMaker runtime client region '{client_region}' mismatches "
                        f"pinned region '{self.region}'."
                    )
        self._client = client

    def _get_client(self):
        validate_runtime_region_alignment(self.region, allowed_regions=self.allowed_regions)
        if self._client is None:
            try:
                import boto3
                from botocore.config import Config
            except ImportError as exc:
                raise RuntimeError(
                    "boto3 is required for AWSSageMakerRuntimeClassifier. Install with: pip install boto3"
                ) from exc
            self._client = boto3.client(
                "sagemaker-runtime",
                region_name=self.region,
                config=Config(retries={"max_attempts": 4, "mode": "adaptive"}),
            )
        return self._client

    def _invoke_sync(
        self,
        prompt: str,
        criteria_keys: List[str],
        evaluate_readability: bool,
        evaluate_in_scope: bool,
    ) -> Dict[str, Any]:
        schema_fields: Dict[str, Any] = {
            "selected_choice": f"one of {criteria_keys}",
            "confidence": "float 0..1",
            "probabilities": {k: "float 0..1" for k in criteria_keys},
            "reasoning": "brief string",
        }
        if evaluate_readability:
            schema_fields["is_readable"] = "float 0..1"
        if evaluate_in_scope:
            schema_fields["in_scope"] = "float 0..1"

        req_body = {
            "model": self.model_name,
            "temperature": 0.0,
            "max_tokens": self.max_tokens,
            "response_format": {"type": "json_object"},
            "messages": [
                {
                    "role": "system",
                    "content": (
                        "Return ONLY valid JSON matching this schema: "
                        f"{json.dumps(schema_fields)}"
                    ),
                },
                {"role": "user", "content": prompt},
            ],
        }
        client = self._get_client()
        response = client.invoke_endpoint(
            EndpointName=self.endpoint_name,
            ContentType="application/json",
            Accept="application/json",
            Body=json.dumps(req_body).encode("utf-8"),
        )
        raw_body = response["Body"].read()
        if isinstance(raw_body, bytes):
            raw_body = raw_body.decode("utf-8")
        data = json.loads(raw_body)
        if "choices" in data:
            content = data["choices"][0]["message"]["content"]
            return json.loads(content) if isinstance(content, str) else dict(content)
        if isinstance(data, dict) and "selected_choice" in data:
            return data
        raise RuntimeError(f"Unexpected SageMaker runtime payload format: {data}")

    @retry(
        stop=stop_after_attempt(4),
        wait=wait_exponential(multiplier=1, min=1, max=16),
        retry=retry_if_exception_type((RuntimeError, OSError, TimeoutError)),
        reraise=True,
    )
    async def classify(
        self,
        *,
        document_state: str,
        instructions: str,
        criteria: Dict[str, str],
        evaluate_readability: bool = False,
        evaluate_in_scope: bool = False,
    ) -> ClassificationDecision:
        keys = list(criteria.keys())
        prompt = _build_classification_prompt(
            document_state, instructions, criteria, evaluate_readability, evaluate_in_scope
        )
        payload = await asyncio.to_thread(
            self._invoke_sync, prompt, keys, evaluate_readability, evaluate_in_scope
        )
        probs, choice, conf, runner_up, margin = _normalize_probabilities(
            payload.get("probabilities", {}),
            keys,
            str(payload.get("selected_choice", "")),
            float(payload.get("confidence", 0.0)),
        )
        return ClassificationDecision(
            selected_choice=choice,
            confidence=conf,
            probabilities=probs,
            runner_up=runner_up,
            margin=margin,
            is_readable=float(payload.get("is_readable", 1.0)),
            in_scope=float(payload.get("in_scope", 1.0)),
            reasoning=str(payload.get("reasoning", "")),
            model_used=f"sagemaker_runtime:{self.region}:{self.endpoint_name}",
        )


class AWSSageMakerVLLMClassifier:
    """In-VPC AWS SageMaker / EC2 vLLM open-weight model classifier (strict single-region).

    Implements the 'local model' cost/privacy pattern inside your pinned eu-west-2 or
    eu-west-1 AWS VPC using an OpenAI-compatible vLLM HTTP endpoint.
    """

    def __init__(
        self,
        *,
        endpoint_url: str,
        model_name: str,
        region: str = "eu-west-2",
        allowed_regions: Optional[List[str]] = None,
        api_key: Optional[str] = None,
        timeout_seconds: float = 30.0,
    ) -> None:
        self.allowed_regions = tuple(allowed_regions) if allowed_regions is not None else None
        self.region = validate_runtime_region_alignment(region, allowed_regions=self.allowed_regions)
        self.endpoint_url = validate_vpc_endpoint_url(
            endpoint_url, self.region, allowed_regions=self.allowed_regions
        ).rstrip("/")
        self.model_name = model_name
        self.api_key = api_key or os.getenv("VPC_VLLM_API_KEY", "in-vpc-no-auth")
        self.timeout_seconds = timeout_seconds

    @retry(
        stop=stop_after_attempt(4),
        wait=wait_exponential(multiplier=1, min=1, max=16),
        retry=retry_if_exception_type((RuntimeError, OSError, TimeoutError)),
        reraise=True,
    )
    async def classify(
        self,
        *,
        document_state: str,
        instructions: str,
        criteria: Dict[str, str],
        evaluate_readability: bool = False,
        evaluate_in_scope: bool = False,
    ) -> ClassificationDecision:
        import httpx

        keys = list(criteria.keys())
        prompt = _build_classification_prompt(
            document_state, instructions, criteria, evaluate_readability, evaluate_in_scope
        )
        schema_fields = {
            "selected_choice": f"one of {keys}",
            "confidence": "float 0..1",
            "probabilities": {k: "float 0..1" for k in keys},
            "reasoning": "brief string",
        }
        if evaluate_readability:
            schema_fields["is_readable"] = "float 0..1"
        if evaluate_in_scope:
            schema_fields["in_scope"] = "float 0..1"

        req_body = {
            "model": self.model_name,
            "temperature": 0.0,
            "max_tokens": 512,
            "response_format": {"type": "json_object"},
            "messages": [
                {
                    "role": "system",
                    "content": (
                        "Return ONLY valid JSON matching this schema: "
                        f"{json.dumps(schema_fields)}"
                    ),
                },
                {"role": "user", "content": prompt},
            ],
        }
        headers = {"Authorization": f"Bearer {self.api_key}", "Content-Type": "application/json"}
        url = (
            self.endpoint_url
            if self.endpoint_url.endswith("/chat/completions")
            else f"{self.endpoint_url}/v1/chat/completions"
        )

        async with httpx.AsyncClient(timeout=self.timeout_seconds) as client:
            resp = await client.post(url, json=req_body, headers=headers)
            if resp.status_code >= 500 or resp.status_code == 429:
                raise RuntimeError(f"Transient vLLM HTTP {resp.status_code}: {resp.text[:200]}")
            resp.raise_for_status()
            data = resp.json()

        content = data["choices"][0]["message"]["content"]
        payload = json.loads(content)
        probs, choice, conf, runner_up, margin = _normalize_probabilities(
            payload.get("probabilities", {}),
            keys,
            str(payload.get("selected_choice", "")),
            float(payload.get("confidence", 0.0)),
        )
        return ClassificationDecision(
            selected_choice=choice,
            confidence=conf,
            probabilities=probs,
            runner_up=runner_up,
            margin=margin,
            is_readable=float(payload.get("is_readable", 1.0)),
            in_scope=float(payload.get("in_scope", 1.0)),
            reasoning=str(payload.get("reasoning", "")),
            model_used=f"sagemaker_vllm:{self.region}:{self.model_name}",
        )


def resolve_pinned_region(
    catalog: Dict[str, Any],
    *,
    region_override: Optional[str] = None,
) -> str:
    """Resolve and strictly align the single pinned AWS region across catalog and runtime env."""
    loc = catalog.get("aws_locality", {})
    allowed_regions = loc.get("allowed_regions", ["eu-west-2", "eu-west-1"])
    region = region_override or loc.get("region") or os.getenv("AWS_REGION") or "eu-west-2"
    return validate_runtime_region_alignment(region, allowed_regions=allowed_regions)


def build_classifier_backend(
    catalog: Dict[str, Any],
    *,
    region_override: Optional[str] = None,
    backend_override: Optional[str] = None,
    model_id_override: Optional[str] = None,
    verify_model_locality: bool = False,
    bedrock_control_client: Any = None,
) -> ClassifierBackend:
    """Instantiate a strictly single-region UK/Ireland AWS classifier backend."""
    loc = catalog.get("aws_locality", {})
    allowed_regions = loc.get("allowed_regions", ["eu-west-2", "eu-west-1"])
    region = resolve_pinned_region(catalog, region_override=region_override)
    enforce_no_external_tracing(strict=True, region=region)
    backend = (
        backend_override or os.getenv("CLASSIFIER_BACKEND") or loc.get("backend", "bedrock")
    ).lower()

    if backend == "mock":
        return MockClassifier(region=region)

    if backend == "bedrock":
        model_id = (
            model_id_override or os.getenv("BEDROCK_MODEL_ID") or loc.get("bedrock_model_id", "")
        )
        clf = AWSBedrockClassifier(
            region=region,
            model_id=model_id,
            allowed_regions=allowed_regions,
            enable_prompt_caching=bool(loc.get("enable_prompt_caching", True)),
        )
        if verify_model_locality:
            verify_bedrock_model_in_region(
                clf.model_id,
                clf.region,
                client=bedrock_control_client,
                allowed_regions=allowed_regions,
            )
        return clf

    if backend == "sagemaker_runtime":
        endpoint_name = (
            os.getenv("SAGEMAKER_RUNTIME_ENDPOINT") or loc.get("sagemaker_runtime_endpoint", "")
        )
        model_name = (
            model_id_override
            or os.getenv("SAGEMAKER_VLLM_MODEL")
            or loc.get("sagemaker_vllm_model_name", "Qwen/Qwen2.5-7B-Instruct")
        )
        return AWSSageMakerRuntimeClassifier(
            endpoint_name=endpoint_name,
            region=region,
            allowed_regions=allowed_regions,
            model_name=model_name,
        )

    if backend in ("sagemaker_vllm", "vpc_vllm", "vllm"):
        endpoint = os.getenv("SAGEMAKER_VLLM_ENDPOINT") or loc.get("sagemaker_vllm_endpoint", "")
        model_name = (
            model_id_override
            or os.getenv("SAGEMAKER_VLLM_MODEL")
            or loc.get("sagemaker_vllm_model_name", "Qwen/Qwen2.5-7B-Instruct")
        )
        return AWSSageMakerVLLMClassifier(
            endpoint_url=endpoint,
            model_name=model_name,
            region=region,
            allowed_regions=allowed_regions,
        )

    raise ValueError(
        f"Unsupported AWS backend '{backend}'. Use 'bedrock', 'sagemaker_runtime', or "
        f"'sagemaker_vllm' (external SaaS backends are blocked for single-region locality)."
    )


# ==============================================================================
# SQLite Persistent Ledger & Deduplication Cache
# ==============================================================================
class StateStore:
    """Thread-safe SQLite WAL ledger for idempotency, SHA-256 dedup, and routing results."""

    def __init__(self, db_path: str) -> None:
        self.db_path = db_path
        self.init_db()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, timeout=30.0)
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA busy_timeout=15000;")
        return conn

    def init_db(self) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS processed_files (
                    idempotency_key TEXT PRIMARY KEY,
                    source_path TEXT NOT NULL,
                    file_name TEXT NOT NULL,
                    sha256 TEXT NOT NULL,
                    status TEXT NOT NULL,
                    processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS routing_results (
                    source_path TEXT PRIMARY KEY,
                    file_name TEXT NOT NULL,
                    sha256 TEXT,
                    idempotency_key TEXT,
                    file_size INTEGER DEFAULT 0,
                    format_ext TEXT,
                    mime_type TEXT,
                    triage_status TEXT,
                    ocr_engine TEXT,
                    is_duplicate INTEGER DEFAULT 0,
                    assigned_category TEXT,
                    computed_route TEXT,
                    target_path TEXT,
                    action_code TEXT,
                    confidence_score REAL DEFAULT 0.0,
                    runner_up_category TEXT,
                    runner_up_score REAL,
                    margin REAL,
                    readability_score REAL,
                    in_scope_score REAL,
                    level_1_choice TEXT,
                    level_1_conf REAL,
                    level_2_choice TEXT,
                    level_2_conf REAL,
                    level_3_choice TEXT,
                    level_3_conf REAL,
                    classification_source TEXT,
                    reasoning TEXT,
                    error_log TEXT,
                    processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
                """
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_routing_sha256 ON routing_results(sha256);"
            )
            conn.commit()

    def is_processed(self, idempotency_key: str) -> bool:
        with self._connect() as conn:
            cur = conn.execute(
                "SELECT 1 FROM processed_files WHERE idempotency_key = ?", (idempotency_key,)
            )
            return cur.fetchone() is not None

    def lookup_reusable_by_sha256(self, sha256: str) -> Optional[Dict[str, Any]]:
        """Return a prior completed classification for an exact content duplicate."""
        with self._connect() as conn:
            conn.row_factory = sqlite3.Row
            cur = conn.execute(
                """
                SELECT * FROM routing_results
                WHERE sha256 = ?
                  AND action_code IN ('AUTO_APPLY', 'REVIEW_AMBIGUOUS', 'NEW_CATEGORY_CANDIDATE')
                LIMIT 1
                """,
                (sha256,),
            )
            row = cur.fetchone()
            return dict(row) if row else None

    def save_result(self, state: "ClassifierState") -> None:
        route_str = "/".join(state.get("route_path", []))
        with self._connect() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO routing_results (
                    source_path, file_name, sha256, idempotency_key, file_size, format_ext,
                    mime_type, triage_status, ocr_engine, is_duplicate, assigned_category,
                    computed_route, target_path, action_code, confidence_score,
                    runner_up_category, runner_up_score, margin, readability_score,
                    in_scope_score, level_1_choice, level_1_conf, level_2_choice,
                    level_2_conf, level_3_choice, level_3_conf, classification_source,
                    reasoning, error_log
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    state["file_path"],
                    state["file_name"],
                    state.get("sha256"),
                    state.get("idempotency_key"),
                    state.get("file_size", 0),
                    state.get("format_ext"),
                    state.get("mime_type"),
                    state.get("triage_status"),
                    state.get("ocr_engine"),
                    1 if state.get("is_duplicate") else 0,
                    state.get("assigned_category"),
                    route_str,
                    state.get("target_path"),
                    state.get("action_code"),
                    state.get("confidence_score", 0.0),
                    state.get("runner_up_category"),
                    state.get("runner_up_score"),
                    state.get("margin"),
                    state.get("readability_score"),
                    state.get("in_scope_score"),
                    state.get("level_1_choice"),
                    state.get("level_1_conf"),
                    state.get("level_2_choice"),
                    state.get("level_2_conf"),
                    state.get("level_3_choice"),
                    state.get("level_3_conf"),
                    state.get("classification_source"),
                    state.get("reasoning"),
                    state.get("error_log"),
                ),
            )
            if state.get("idempotency_key"):
                conn.execute(
                    """
                    INSERT OR REPLACE INTO processed_files
                    (idempotency_key, source_path, file_name, sha256, status)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (
                        state["idempotency_key"],
                        state["file_path"],
                        state["file_name"],
                        state.get("sha256") or "",
                        state.get("action_code") or "PROCESSED",
                    ),
                )
            conn.commit()


# ==============================================================================
# LangGraph State & 3-Stage Hierarchical Workflow
# ==============================================================================
class ClassifierState(TypedDict, total=False):
    file_path: str
    file_name: str
    file_size: int
    format_ext: str
    mime_type: str
    sha256: Optional[str]
    idempotency_key: Optional[str]
    is_duplicate: bool
    skipped_already_processed: bool
    triage_status: str
    ocr_engine: Optional[str]
    title: str
    top_heading: str
    extracted_text: Optional[str]
    route_path: List[str]
    assigned_category: str
    target_path: str
    action_code: str
    confidence_score: float
    runner_up_category: Optional[str]
    runner_up_score: Optional[float]
    margin: Optional[float]
    readability_score: Optional[float]
    in_scope_score: Optional[float]
    level_1_choice: Optional[str]
    level_1_conf: Optional[float]
    level_2_choice: Optional[str]
    level_2_conf: Optional[float]
    level_3_choice: Optional[str]
    level_3_conf: Optional[float]
    classification_source: str
    reasoning: str
    error_log: Optional[str]


def _format_document_evidence(state: ClassifierState) -> str:
    return (
        f"File Name: {state.get('file_name', 'N/A')}\n"
        f"Format: {state.get('format_ext', 'N/A')}\n"
        f"Document Title: {state.get('title') or 'N/A'}\n"
        f"Top Heading: {state.get('top_heading') or 'N/A'}\n"
        f"Extracted Content Snippet:\n{state.get('extracted_text') or ''}"
    )


def _match_deterministic_rule(
    rules: List[Dict[str, Any]],
    title: str,
    top_heading: str,
    text: str,
) -> Optional[Dict[str, Any]]:
    haystack = f"{title}\n{top_heading}\n{text}"
    for rule in rules:
        patterns = rule.get("patterns", [])
        if patterns and any(re.search(pat, haystack, flags=re.DOTALL) for pat in patterns):
            return rule
    return None


def build_classification_graph(
    catalog: Dict[str, Any],
    *,
    classifier: ClassifierBackend,
    state_store: StateStore,
    ocr_hook: Optional[OCRHook] = None,
    dry_run: bool = False,
    dry_run_manifest_path: str = "dry_run_manifest.jsonl",
):
    """Compile the 3-stage LangGraph document classification workflow."""
    settings = catalog.get("settings", {})
    taxonomy = catalog["taxonomy"]
    rules = catalog.get("deterministic_rules", [])
    loc = catalog.get("aws_locality", {})

    min_file_bytes = int(settings.get("min_file_bytes", 128))
    extract_max_bytes = int(settings.get("extract_max_bytes", 5_242_880))
    min_text_chars = int(settings.get("min_text_chars", 20))
    max_text_chars = int(settings.get("max_text_chars", 12_000))
    pdf_max_pages = int(settings.get("pdf_max_pages_to_scan", 5))
    auto_apply_threshold = float(settings.get("auto_apply_threshold", 0.85))
    review_threshold = float(settings.get("review_threshold", 0.60))
    readability_threshold = float(settings.get("readability_threshold", 0.40))
    min_margin_threshold = float(settings.get("min_margin_threshold", 0.15))
    in_scope_threshold = float(settings.get("in_scope_threshold", 0.45))

    pinned_region = resolve_pinned_region(catalog)
    resolved_ocr_hook = ocr_hook or build_ocr_hook(
        loc.get("ocr_backend", "stub"),
        region=pinned_region,
        pinned_region=pinned_region,
        allowed_regions=loc.get("allowed_regions", ["eu-west-2", "eu-west-1"]),
    )
    manifest_lock = asyncio.Lock()

    # --- Node 1: Size Guardrail (Zero-Cost) ---
    async def check_size_node(state: ClassifierState) -> Dict[str, Any]:
        file_path = state["file_path"]
        ext = os.path.splitext(file_path)[1].lower()
        try:
            file_size = await asyncio.to_thread(os.path.getsize, file_path)
        except OSError as exc:
            return {
                "file_size": 0,
                "format_ext": ext,
                "triage_status": "corrupt",
                "assigned_category": "UNREADABLE",
                "route_path": ["_unreadable"],
                "target_path": resolve_target_path(taxonomy, ["_unreadable"]),
                "action_code": "UNREADABLE_SOURCE",
                "confidence_score": 0.0,
                "classification_source": "guardrail_io",
                "reasoning": f"Unable to stat file: {exc}",
                "error_log": str(exc),
            }

        if file_size < min_file_bytes:
            return {
                "file_size": file_size,
                "format_ext": ext,
                "triage_status": "under_min_bytes",
                "assigned_category": "UNREADABLE",
                "route_path": ["_unreadable"],
                "target_path": resolve_target_path(taxonomy, ["_unreadable"]),
                "action_code": "UNREADABLE_SOURCE",
                "confidence_score": 0.0,
                "classification_source": "guardrail_size",
                "reasoning": f"Zero-cost guardrail: file size ({file_size} B) < {min_file_bytes} B.",
                "error_log": f"under_min_bytes:{file_size}",
            }

        if file_size > extract_max_bytes:
            return {
                "file_size": file_size,
                "format_ext": ext,
                "triage_status": "oversized",
                "assigned_category": "UNREADABLE",
                "route_path": ["_unreadable"],
                "target_path": resolve_target_path(taxonomy, ["_unreadable"]),
                "action_code": "UNREADABLE_SOURCE",
                "confidence_score": 0.0,
                "classification_source": "guardrail_size",
                "reasoning": f"Zero-cost guardrail: file size ({file_size} B) > {extract_max_bytes} B safety cap.",
                "error_log": f"oversized:{file_size}",
            }

        return {"file_size": file_size, "format_ext": ext}

    # --- Node 2: Idempotency & SHA-256 Deduplication (Zero-Cost Reuse) ---
    async def check_idempotency_node(state: ClassifierState) -> Dict[str, Any]:
        file_path = state["file_path"]
        sha = await asyncio.to_thread(compute_sha256, file_path)
        idempotency_key = f"{file_path}:{sha}"

        if await asyncio.to_thread(state_store.is_processed, idempotency_key):
            return {
                "sha256": sha,
                "idempotency_key": idempotency_key,
                "skipped_already_processed": True,
            }

        prior = await asyncio.to_thread(state_store.lookup_reusable_by_sha256, sha)
        if prior:
            route = [seg for seg in (prior.get("computed_route") or "").split("/") if seg]
            return {
                "sha256": sha,
                "idempotency_key": idempotency_key,
                "is_duplicate": True,
                "triage_status": prior.get("triage_status") or "ok",
                "mime_type": prior.get("mime_type") or "",
                "assigned_category": prior.get("assigned_category") or "",
                "route_path": route,
                "target_path": prior.get("target_path") or resolve_target_path(taxonomy, route),
                "action_code": prior.get("action_code") or "REVIEW_AMBIGUOUS",
                "confidence_score": float(prior.get("confidence_score") or 0.0),
                "runner_up_category": prior.get("runner_up_category"),
                "runner_up_score": prior.get("runner_up_score"),
                "margin": prior.get("margin"),
                "readability_score": prior.get("readability_score"),
                "in_scope_score": prior.get("in_scope_score"),
                "level_1_choice": prior.get("level_1_choice"),
                "level_1_conf": prior.get("level_1_conf"),
                "level_2_choice": prior.get("level_2_choice"),
                "level_2_conf": prior.get("level_2_conf"),
                "level_3_choice": prior.get("level_3_choice"),
                "level_3_conf": prior.get("level_3_conf"),
                "classification_source": "dedup_sha256_cache",
                "reasoning": f"Byte-exact duplicate of '{prior['source_path']}' (SHA-256 reused at zero model cost).",
                "error_log": None,
            }

        return {
            "sha256": sha,
            "idempotency_key": idempotency_key,
            "is_duplicate": False,
            "skipped_already_processed": False,
        }

    # --- Node 3: Multi-Format Extraction, Triage & OCR Hook ---
    async def extract_and_triage_node(state: ClassifierState) -> Dict[str, Any]:
        sig = await asyncio.to_thread(
            extract_document_signature,
            state["file_path"],
            min_file_bytes=min_file_bytes,
            max_bytes=extract_max_bytes,
            min_text_chars=min_text_chars,
            max_text_chars=max_text_chars,
            pdf_max_pages=pdf_max_pages,
            ocr_hook=resolved_ocr_hook,
        )

        if sig["is_corrupt_or_empty"]:
            triage = sig["triage_status"]
            target = (
                "N/A - QUEUED FOR UK/IRELAND OCR"
                if triage == "scanned_needs_ocr"
                else "N/A - MANUAL REPAIR OR DECRYPTION REQUIRED"
            )
            return {
                "mime_type": sig["mime_type"],
                "triage_status": triage,
                "ocr_engine": sig["ocr_engine"],
                "assigned_category": "UNREADABLE",
                "route_path": ["_unreadable"],
                "target_path": target,
                "action_code": "UNREADABLE_SOURCE",
                "confidence_score": 0.0,
                "classification_source": f"guardrail_{triage}",
                "reasoning": sig["error_log"] or f"Zero-cost triage stopped file ({triage}).",
                "error_log": sig["error_log"],
            }

        return {
            "mime_type": sig["mime_type"],
            "triage_status": sig["triage_status"],
            "ocr_engine": sig["ocr_engine"],
            "title": sig["title"],
            "top_heading": sig["top_heading"],
            "extracted_text": sig["text_snippet"],
        }

    # --- Node 4: Stage-0 Deterministic Fast-Path Rules ---
    async def stage0_rules_node(state: ClassifierState) -> Dict[str, Any]:
        matched = _match_deterministic_rule(
            rules,
            state.get("title", ""),
            state.get("top_heading", ""),
            state.get("extracted_text") or "",
        )
        if not matched:
            return {}

        route = list(matched["route"])
        return {
            "route_path": route,
            "assigned_category": "/".join(route),
            "target_path": resolve_target_path(taxonomy, route),
            "action_code": "AUTO_APPLY",
            "confidence_score": 1.0,
            "margin": 1.0,
            "readability_score": 1.0,
            "in_scope_score": 1.0,
            "level_1_choice": route[0] if len(route) > 0 else None,
            "level_1_conf": 1.0 if len(route) > 0 else None,
            "level_2_choice": route[1] if len(route) > 1 else None,
            "level_2_conf": 1.0 if len(route) > 1 else None,
            "level_3_choice": route[2] if len(route) > 2 else None,
            "level_3_conf": 1.0 if len(route) > 2 else None,
            "classification_source": f"stage0_rule:{matched.get('name', 'unnamed')}",
            "reasoning": f"Matched deterministic Stage-0 template rule '{matched.get('name')}'.",
            "error_log": None,
        }

    # --- Node 5: Level 1 Classification (+ Readability & Open-Set OOD Gate) ---
    async def classify_level_1_node(state: ClassifierState) -> Dict[str, Any]:
        criteria = _extract_criteria(taxonomy)
        decision = await classifier.classify(
            document_state=_format_document_evidence(state),
            instructions="Classify this document into the single best top-level enterprise domain.",
            criteria=criteria,
            evaluate_readability=True,
            evaluate_in_scope=True,
        )

        # Readability gate (enforces Action Code spec: UNREADABLE_SOURCE has score = 0.00)
        if decision.is_readable < readability_threshold:
            return {
                "route_path": ["_unreadable"],
                "assigned_category": "UNREADABLE",
                "target_path": "N/A - UNREADABLE CONTENT",
                "action_code": "UNREADABLE_SOURCE",
                "confidence_score": 0.0,
                "readability_score": round(decision.is_readable, 4),
                "in_scope_score": round(decision.in_scope, 4),
                "classification_source": decision.model_used,
                "reasoning": (
                    f"Low readability score ({decision.is_readable:.2f} < {readability_threshold}); "
                    f"likely garbled OCR or noise. {decision.reasoning}"
                ).strip(),
            }

        # Open-set / Out-of-Distribution gate
        if decision.in_scope < in_scope_threshold or decision.confidence < review_threshold:
            return {
                "route_path": ["_new_category_candidate"],
                "assigned_category": "NEW_CATEGORY_CANDIDATE",
                "target_path": "/archive/unclassified_review/",
                "action_code": "NEW_CATEGORY_CANDIDATE",
                "confidence_score": round(decision.confidence, 4),
                "runner_up_category": decision.runner_up,
                "runner_up_score": decision.probabilities.get(decision.runner_up)
                if decision.runner_up
                else None,
                "margin": decision.margin,
                "readability_score": round(decision.is_readable, 4),
                "in_scope_score": round(decision.in_scope, 4),
                "level_1_choice": decision.selected_choice,
                "level_1_conf": round(decision.confidence, 4),
                "classification_source": decision.model_used,
                "reasoning": (
                    f"Out-of-taxonomy or low L1 confidence (choice={decision.selected_choice}, "
                    f"conf={decision.confidence:.4f}, in_scope={decision.in_scope:.2f}). "
                    f"{decision.reasoning}"
                ).strip(),
            }

        runner_up_score = (
            decision.probabilities.get(decision.runner_up) if decision.runner_up else None
        )
        ambiguous = (
            decision.confidence < auto_apply_threshold or decision.margin < min_margin_threshold
        )

        if ambiguous:
            route = ["_manual_review"]
            return {
                "route_path": route,
                "assigned_category": decision.selected_choice,
                "target_path": resolve_target_path(taxonomy, [decision.selected_choice, "_manual_review"]),
                "action_code": "REVIEW_AMBIGUOUS",
                "confidence_score": round(decision.confidence, 4),
                "runner_up_category": decision.runner_up,
                "runner_up_score": runner_up_score,
                "margin": decision.margin,
                "readability_score": round(decision.is_readable, 4),
                "in_scope_score": round(decision.in_scope, 4),
                "level_1_choice": decision.selected_choice,
                "level_1_conf": round(decision.confidence, 4),
                "classification_source": decision.model_used,
                "reasoning": (
                    f"Ambiguous L1 match '{decision.selected_choice}' (conf={decision.confidence:.4f}, "
                    f"runner_up={decision.runner_up}, margin={decision.margin:.4f}). {decision.reasoning}"
                ).strip(),
            }

        route = [decision.selected_choice]
        has_children = bool(taxonomy.get(decision.selected_choice, {}).get("children"))
        update: Dict[str, Any] = {
            "route_path": route,
            "assigned_category": decision.selected_choice,
            "target_path": resolve_target_path(taxonomy, route),
            "confidence_score": round(decision.confidence, 4),
            "runner_up_category": decision.runner_up,
            "runner_up_score": runner_up_score,
            "margin": decision.margin,
            "readability_score": round(decision.is_readable, 4),
            "in_scope_score": round(decision.in_scope, 4),
            "level_1_choice": decision.selected_choice,
            "level_1_conf": round(decision.confidence, 4),
            "classification_source": decision.model_used,
            "reasoning": decision.reasoning,
        }
        if not has_children:
            update["action_code"] = "AUTO_APPLY"
        return update

    # --- Node 6: Level 2 Classification ---
    async def classify_level_2_node(state: ClassifierState) -> Dict[str, Any]:
        l1 = state["level_1_choice"]
        assert l1 is not None
        l2_nodes = taxonomy[l1]["children"]
        criteria = _extract_criteria(l2_nodes)
        decision = await classifier.classify(
            document_state=_format_document_evidence(state),
            instructions=f"Select the single best sub-category under '{l1}'.",
            criteria=criteria,
        )

        runner_up_score = (
            decision.probabilities.get(decision.runner_up) if decision.runner_up else None
        )
        joint_conf = round(min(float(state.get("level_1_conf") or 1.0), decision.confidence), 4)
        ambiguous = (
            decision.confidence < auto_apply_threshold or decision.margin < min_margin_threshold
        )

        if ambiguous:
            route = [l1, "_manual_review"]
            return {
                "route_path": route,
                "assigned_category": f"{l1}/{decision.selected_choice}",
                "target_path": resolve_target_path(taxonomy, route),
                "action_code": "REVIEW_AMBIGUOUS",
                "confidence_score": joint_conf,
                "runner_up_category": f"{l1}/{decision.runner_up}" if decision.runner_up else None,
                "runner_up_score": runner_up_score,
                "margin": decision.margin,
                "level_2_choice": decision.selected_choice,
                "level_2_conf": round(decision.confidence, 4),
                "reasoning": (
                    f"Halted at L2 under {l1}: candidate '{decision.selected_choice}' "
                    f"(conf={decision.confidence:.4f}, margin={decision.margin:.4f}). {decision.reasoning}"
                ).strip(),
            }

        route = [l1, decision.selected_choice]
        has_children = bool(l2_nodes.get(decision.selected_choice, {}).get("children"))
        update: Dict[str, Any] = {
            "route_path": route,
            "assigned_category": "/".join(route),
            "target_path": resolve_target_path(taxonomy, route),
            "confidence_score": joint_conf,
            "runner_up_category": f"{l1}/{decision.runner_up}" if decision.runner_up else None,
            "runner_up_score": runner_up_score,
            "margin": decision.margin,
            "level_2_choice": decision.selected_choice,
            "level_2_conf": round(decision.confidence, 4),
            "reasoning": decision.reasoning,
        }
        if not has_children:
            update["action_code"] = "AUTO_APPLY"
        return update

    # --- Node 7: Level 3 Leaf Classification ---
    async def classify_level_3_node(state: ClassifierState) -> Dict[str, Any]:
        l1 = state["level_1_choice"]
        l2 = state["level_2_choice"]
        assert l1 is not None and l2 is not None
        l3_nodes = taxonomy[l1]["children"][l2]["children"]
        criteria = _extract_criteria(l3_nodes)
        decision = await classifier.classify(
            document_state=_format_document_evidence(state),
            instructions=f"Select the single best leaf folder under '{l1}/{l2}'.",
            criteria=criteria,
        )

        runner_up_score = (
            decision.probabilities.get(decision.runner_up) if decision.runner_up else None
        )
        joint_conf = round(
            min(
                float(state.get("level_1_conf") or 1.0),
                float(state.get("level_2_conf") or 1.0),
                decision.confidence,
            ),
            4,
        )
        ambiguous = (
            decision.confidence < auto_apply_threshold or decision.margin < min_margin_threshold
        )

        if ambiguous:
            route = [l1, l2, "_manual_review"]
            return {
                "route_path": route,
                "assigned_category": f"{l1}/{l2}/{decision.selected_choice}",
                "target_path": resolve_target_path(taxonomy, route),
                "action_code": "REVIEW_AMBIGUOUS",
                "confidence_score": joint_conf,
                "runner_up_category": f"{l1}/{l2}/{decision.runner_up}" if decision.runner_up else None,
                "runner_up_score": runner_up_score,
                "margin": decision.margin,
                "level_3_choice": decision.selected_choice,
                "level_3_conf": round(decision.confidence, 4),
                "reasoning": (
                    f"Halted at L3 under {l1}/{l2}: candidate '{decision.selected_choice}' "
                    f"(conf={decision.confidence:.4f}, margin={decision.margin:.4f}). {decision.reasoning}"
                ).strip(),
            }

        route = [l1, l2, decision.selected_choice]
        return {
            "route_path": route,
            "assigned_category": "/".join(route),
            "target_path": resolve_target_path(taxonomy, route),
            "action_code": "AUTO_APPLY",
            "confidence_score": joint_conf,
            "runner_up_category": f"{l1}/{l2}/{decision.runner_up}" if decision.runner_up else None,
            "runner_up_score": runner_up_score,
            "margin": decision.margin,
            "level_3_choice": decision.selected_choice,
            "level_3_conf": round(decision.confidence, 4),
            "reasoning": (
                f"Matched '{'/'.join(route)}' with joint confidence {joint_conf:.4f}. "
                f"{decision.reasoning}"
            ).strip(),
        }

    # --- Node 8: Read-Only Result Persistence (Production & Dry-Run) ---
    async def record_results_node(state: ClassifierState) -> Dict[str, Any]:
        await asyncio.to_thread(state_store.save_result, state)

        if dry_run:
            entry = {
                "file_name": state["file_name"],
                "source_path": state["file_path"],
                "idempotency_key": state.get("idempotency_key"),
                "computed_route": "/".join(state.get("route_path", [])),
                "target_path": state.get("target_path"),
                "action_code": state.get("action_code"),
                "confidence_score": state.get("confidence_score", 0.0),
                "triage_status": state.get("triage_status"),
                "dry_run": True,
            }
            async with manifest_lock:
                await asyncio.to_thread(_append_jsonl_line, dry_run_manifest_path, entry)
        return {}

    # --- Conditional Routers ---
    def route_after_size(state: ClassifierState) -> str:
        if state.get("action_code") == "UNREADABLE_SOURCE":
            return "record_results"
        return "check_idempotency"

    def route_after_idempotency(state: ClassifierState) -> str:
        if state.get("skipped_already_processed"):
            return "end"
        if state.get("is_duplicate"):
            return "record_results"
        return "extract_and_triage"

    def route_after_extraction(state: ClassifierState) -> str:
        if state.get("action_code") == "UNREADABLE_SOURCE" or not state.get("extracted_text"):
            return "record_results"
        return "stage0_rules"

    def route_after_stage0(state: ClassifierState) -> str:
        if state.get("action_code") == "AUTO_APPLY":
            return "record_results"
        return "classify_level_1"

    def route_after_level_1(state: ClassifierState) -> str:
        if state.get("action_code") in ("UNREADABLE_SOURCE", "NEW_CATEGORY_CANDIDATE", "REVIEW_AMBIGUOUS", "AUTO_APPLY"):
            return "record_results"
        l1 = state.get("level_1_choice")
        if l1 and taxonomy.get(l1, {}).get("children"):
            return "classify_level_2"
        return "record_results"

    def route_after_level_2(state: ClassifierState) -> str:
        if state.get("action_code") in ("REVIEW_AMBIGUOUS", "AUTO_APPLY"):
            return "record_results"
        l1 = state.get("level_1_choice")
        l2 = state.get("level_2_choice")
        if l1 and l2 and taxonomy.get(l1, {}).get("children", {}).get(l2, {}).get("children"):
            return "classify_level_3"
        return "record_results"

    builder = StateGraph(ClassifierState)
    builder.add_node("check_size", check_size_node)
    builder.add_node("check_idempotency", check_idempotency_node)
    builder.add_node("extract_and_triage", extract_and_triage_node)
    builder.add_node("stage0_rules", stage0_rules_node)
    builder.add_node("classify_level_1", classify_level_1_node)
    builder.add_node("classify_level_2", classify_level_2_node)
    builder.add_node("classify_level_3", classify_level_3_node)
    builder.add_node("record_results", record_results_node)

    builder.set_entry_point("check_size")
    builder.add_conditional_edges(
        "check_size", route_after_size, {"record_results": "record_results", "check_idempotency": "check_idempotency"}
    )
    builder.add_conditional_edges(
        "check_idempotency",
        route_after_idempotency,
        {"end": END, "record_results": "record_results", "extract_and_triage": "extract_and_triage"},
    )
    builder.add_conditional_edges(
        "extract_and_triage",
        route_after_extraction,
        {"record_results": "record_results", "stage0_rules": "stage0_rules"},
    )
    builder.add_conditional_edges(
        "stage0_rules",
        route_after_stage0,
        {"record_results": "record_results", "classify_level_1": "classify_level_1"},
    )
    builder.add_conditional_edges(
        "classify_level_1",
        route_after_level_1,
        {"record_results": "record_results", "classify_level_2": "classify_level_2"},
    )
    builder.add_conditional_edges(
        "classify_level_2",
        route_after_level_2,
        {"record_results": "record_results", "classify_level_3": "classify_level_3"},
    )
    builder.add_edge("classify_level_3", "record_results")
    builder.add_edge("record_results", END)

    return builder.compile()


def _append_jsonl_line(path: str, payload: Dict[str, Any]) -> None:
    with open(path, "a", encoding="utf-8") as f:
        f.write(json.dumps(payload, ensure_ascii=False) + "\n")
