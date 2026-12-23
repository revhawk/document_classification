"""Strict Single-Region UK/Ireland Classification Backends (Bedrock, SageMaker, Mock)."""

from __future__ import annotations

import asyncio
import json
import math
import os
import re
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Protocol

from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential

from document_classification.core.locality import (
    DataLocalityError,
    enforce_no_external_tracing,
    validate_aws_region,
    validate_bedrock_model_id,
    validate_runtime_region_alignment,
    validate_vpc_endpoint_url,
    verify_bedrock_model_in_region,
)
from document_classification.ingestion.entity_extractor import extract_deterministic_entities


@dataclass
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

    async def classify_batch(
        self,
        *,
        documents: List[tuple[str, str]],
        instructions: str,
        criteria: Dict[str, str],
        evaluate_readability: bool = False,
        evaluate_in_scope: bool = False,
    ) -> Dict[str, ClassificationDecision]:
        """Pack multiple short documents into ONE single-region Bedrock Converse call (5-8x lower RPM)."""
        if not documents:
            return {}
        if len(documents) == 1:
            did, state = documents[0]
            return {
                did: await self.classify(
                    document_state=state,
                    instructions=instructions,
                    criteria=criteria,
                    evaluate_readability=evaluate_readability,
                    evaluate_in_scope=evaluate_in_scope,
                )
            }

        keys = list(criteria.keys())
        criteria_lines = "\n".join(f"- {k}: {v}" for k, v in criteria.items())
        system_text = (
            "You are a deterministic enterprise document classification engine operating strictly "
            "within UK/Ireland AWS data boundaries. Classify EVERY document in the batch independently "
            "using the provided tool.\n\n"
            f"Instructions:\n{instructions}\n\n"
            f"Allowed Categories:\n{criteria_lines}"
        )
        doc_blocks = "\n\n".join(
            f"=== DOCUMENT doc_id={did} ===\n{state}" for did, state in documents
        )
        user_text = (
            f"Classify all {len(documents)} documents below and return one entry per doc_id "
            f"using the classify_document_batch tool:\n\n{doc_blocks}"
        )

        item_props: Dict[str, Any] = {
            "doc_id": {"type": "string"},
            "selected_choice": {"type": "string", "enum": keys},
            "confidence": {"type": "number", "minimum": 0.0, "maximum": 1.0},
            "probabilities": {
                "type": "object",
                "properties": {k: {"type": "number", "minimum": 0.0, "maximum": 1.0} for k in keys},
            },
            "reasoning": {"type": "string"},
            "extracted_entities": {"type": "object"},
        }
        req_fields = ["doc_id", "selected_choice", "confidence", "reasoning"]
        if evaluate_readability:
            item_props["is_readable"] = {"type": "number", "minimum": 0.0, "maximum": 1.0}
            req_fields.append("is_readable")
        if evaluate_in_scope:
            item_props["in_scope"] = {"type": "number", "minimum": 0.0, "maximum": 1.0}
            req_fields.append("in_scope")

        tool_config = {
            "tools": [
                {
                    "toolSpec": {
                        "name": "classify_document_batch",
                        "description": "Return calibrated classifications and entities for every doc_id in the batch.",
                        "inputSchema": {
                            "json": {
                                "type": "object",
                                "properties": {
                                    "results": {
                                        "type": "array",
                                        "items": {
                                            "type": "object",
                                            "properties": item_props,
                                            "required": req_fields,
                                        },
                                    }
                                },
                                "required": ["results"],
                            }
                        },
                    }
                }
            ],
            "toolChoice": {"tool": {"name": "classify_document_batch"}},
        }
        system_blocks: List[Dict[str, Any]] = [{"text": system_text}]
        if self.enable_prompt_caching:
            system_blocks.append({"cachePoint": {"type": "default"}})

        def _invoke_batch_sync() -> tuple[Dict[str, Any], Dict[str, int]]:
            client = self._get_client()
            max_batch_tokens = min(4096, max(self.max_tokens * len(documents), 1024))
            try:
                response = client.converse(
                    modelId=self.model_id,
                    system=system_blocks,
                    messages=[{"role": "user", "content": [{"text": user_text}]}],
                    inferenceConfig={"temperature": 0.0, "maxTokens": max_batch_tokens},
                    toolConfig=tool_config,
                )
            except Exception as exc:
                if self.enable_prompt_caching and "cache" in str(exc).lower():
                    response = client.converse(
                        modelId=self.model_id,
                        system=[system_blocks[0]],
                        messages=[{"role": "user", "content": [{"text": user_text}]}],
                        inferenceConfig={"temperature": 0.0, "maxTokens": max_batch_tokens},
                        toolConfig=tool_config,
                    )
                else:
                    raise

            usage_raw = response.get("usage", {})
            u = {
                "input_tokens": int(usage_raw.get("inputTokens", 0)),
                "output_tokens": int(usage_raw.get("outputTokens", 0)),
                "cache_read_tokens": int(usage_raw.get("cacheReadInputTokens", 0)),
            }
            blocks = response.get("output", {}).get("message", {}).get("content", [])
            for block in blocks:
                if "toolUse" in block and block["toolUse"].get("name") == "classify_document_batch":
                    return dict(block["toolUse"].get("input", {})), u
            raise RuntimeError(f"Bedrock did not return classify_document_batch tool output: {response}")

        payload, usage = await asyncio.to_thread(_invoke_batch_sync)
        raw_results = payload.get("results") or []
        n = max(1, len(documents))
        out: Dict[str, ClassificationDecision] = {}
        valid_ids = {did for did, _ in documents}
        for entry in raw_results:
            if not isinstance(entry, dict):
                continue
            did = str(entry.get("doc_id") or "")
            if did not in valid_ids:
                continue
            raw_probs = entry.get("probabilities")
            probs, choice, conf, runner_up, margin = _normalize_probabilities(
                raw_probs if isinstance(raw_probs, dict) else {},
                keys,
                str(entry.get("selected_choice") or ""),
                float(entry.get("confidence") or 0.0),
            )
            raw_entities = entry.get("extracted_entities")
            entities = (
                {str(k): str(v) for k, v in raw_entities.items() if v is not None and str(v).strip()}
                if isinstance(raw_entities, dict)
                else {}
            )
            out[did] = ClassificationDecision(
                selected_choice=choice,
                confidence=conf,
                probabilities=probs,
                runner_up=runner_up,
                margin=margin,
                is_readable=float(entry.get("is_readable", 1.0)),
                in_scope=float(entry.get("in_scope", 1.0)),
                reasoning=str(entry.get("reasoning", "")),
                model_used=f"bedrock:{self.region}:{self.model_id}:microbatch",
                extracted_entities=entities,
                input_tokens=usage["input_tokens"] // n,
                output_tokens=usage["output_tokens"] // n,
                cache_read_tokens=usage["cache_read_tokens"] // n,
            )
        return out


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

    async def classify_batch(
        self,
        *,
        documents: List[tuple[str, str]],
        instructions: str,
        criteria: Dict[str, str],
        evaluate_readability: bool = False,
        evaluate_in_scope: bool = False,
    ) -> Dict[str, ClassificationDecision]:
        out: Dict[str, ClassificationDecision] = {}
        for did, state in documents:
            dec = await self.classify(
                document_state=state,
                instructions=instructions,
                criteria=criteria,
                evaluate_readability=evaluate_readability,
                evaluate_in_scope=evaluate_in_scope,
            )
            dec.model_used = f"mock:{self.region}:microbatch"
            out[did] = dec
        return out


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


