"""Strict Single-Region AWS UK / Ireland Data Locality Guardrails.

Enforces that all inference, OCR, and tracing calls remain strictly inside a
SINGLE pinned AWS region, chosen from:
  - eu-west-2 (London, UK)
  - eu-west-1 (Dublin, Ireland)

Prevents accidental data egress via:
  - Disallowed AWS regions (e.g., us-east-1, eu-central-1)
  - Cross-region drift between eu-west-2 and eu-west-1 once pinned
  - Bedrock cross-region inference profiles (eu.*, global.*, us.*, apac.*, jp.*, au.*)
    and inference-profile ARNs (:inference-profile/, :application-inference-profile/)
    with ZERO escape hatch
  - Bedrock models that lack native single-region ON_DEMAND inference
  - Environment variable drift (AWS_REGION / AWS_DEFAULT_REGION / AWS_ENDPOINT_URL*)
  - External third-party SaaS model APIs (OpenAI, TypeSafe SaaS, Anthropic direct)
  - External SaaS tracing endpoints (public LangSmith cloud)
"""

from __future__ import annotations

import ipaddress
import os
import re
import warnings
from typing import Any, Dict, Iterable, Optional
from urllib.parse import urlparse

ALLOWED_AWS_REGIONS: frozenset[str] = frozenset({"eu-west-2", "eu-west-1"})

# Bedrock inference profile prefixes that route across multiple regions.
# Even `eu.` routes to Frankfurt/Paris/Stockholm/Milan/Spain/Zurich, leaving UK/Ireland!
CROSS_REGION_PREFIXES: tuple[str, ...] = (
    "global.",
    "eu.",
    "us.",
    "apac.",
    "jp.",
    "au.",
    "us-gov.",
)

# ARN resource markers that route via Bedrock inference profiles or prompt routers.
BLOCKED_BEDROCK_ARN_MARKERS: tuple[str, ...] = (
    ":inference-profile/",
    ":application-inference-profile/",
    ":default-prompt-router/",
    ":prompt-router/",
)

BLOCKED_EXTERNAL_SAAS_HOSTS: frozenset[str] = frozenset(
    {
        "api.openai.com",
        "api.anthropic.com",
        "api.typesafe.ai",
        "api.cohere.ai",
        "generativelanguage.googleapis.com",
        "api.smith.langchain.com",
        "eu.api.smith.langchain.com",
    }
)

# Matches AWS region tokens appearing as dot-delimited hostname labels.
_AWS_REGION_LABEL_RE = re.compile(
    r"(?:^|\.)((?:us|eu|ap|ca|sa|me|af|il|mx|cn)(?:-gov|-iso(?:-b)?)?-[a-z]+-\d)(?=\.|$)"
)

_AWS_ENDPOINT_ENV_VARS: tuple[str, ...] = (
    "AWS_ENDPOINT_URL",
    "AWS_ENDPOINT_URL_BEDROCK",
    "AWS_ENDPOINT_URL_BEDROCK_RUNTIME",
    "AWS_ENDPOINT_URL_SAGEMAKER_RUNTIME",
    "AWS_ENDPOINT_URL_TEXTRACT",
)

_UNAVAILABLE_LIFECYCLE_STATUSES: frozenset[str] = frozenset(
    {"EOL", "DEPRECATED", "INACTIVE", "UNAVAILABLE"}
)


class DataLocalityError(ValueError):
    """Raised when a configuration would send document data outside the pinned AWS region."""


def _is_blocked_saas_host(host: str) -> bool:
    normalized = host.lower().rstrip(".")
    return any(
        normalized == blocked or normalized.endswith(f".{blocked}")
        for blocked in BLOCKED_EXTERNAL_SAAS_HOSTS
    )


def validate_aws_region(
    region: str,
    allowed_regions: Optional[Iterable[str]] = None,
) -> str:
    """Validate that an AWS region is strictly within the UK/Ireland allowlist."""
    if allowed_regions is not None:
        allowed = frozenset((r or "").strip().lower() for r in allowed_regions if (r or "").strip())
        if not allowed:
            raise DataLocalityError(
                f"Catalog allowed_regions must not be empty. Permitted regions: {sorted(ALLOWED_AWS_REGIONS)}."
            )
    else:
        allowed = ALLOWED_AWS_REGIONS

    if not allowed.issubset(ALLOWED_AWS_REGIONS):
        disallowed_cfg = sorted(allowed - ALLOWED_AWS_REGIONS)
        raise DataLocalityError(
            f"Catalog allowed_regions contains non-UK/Ireland regions: {disallowed_cfg}. "
            f"Only {sorted(ALLOWED_AWS_REGIONS)} are permitted."
        )

    normalized = (region or "").strip().lower()
    if normalized not in allowed:
        raise DataLocalityError(
            f"AWS region '{region}' violates UK/Ireland data locality. "
            f"Allowed regions: {sorted(allowed)}."
        )
    return normalized


def validate_vpc_endpoint_url(
    endpoint_url: str,
    region: str,
    *,
    allowed_regions: Optional[Iterable[str]] = None,
) -> str:
    """Validate that an endpoint URL is strictly pinned to the single AWS region or in-VPC.

    Rejects:
      - External third-party SaaS hosts
      - Public / link-local / multicast IP addresses
      - AWS endpoints belonging to ANY region other than the exact pinned `region`
        (e.g., an `eu-west-1` endpoint raises DataLocalityError when pinned to `eu-west-2`)
      - Regionless AWS endpoints (e.g., `*.vpce.amazonaws.com` without `.<region>.`, `*.ec2.internal`)
    """
    validated_region = validate_aws_region(region, allowed_regions=allowed_regions)
    cleaned = (endpoint_url or "").strip()
    if not cleaned:
        raise DataLocalityError("Self-hosted endpoint URL must not be empty.")

    parsed = urlparse(cleaned)
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        raise DataLocalityError(f"Invalid endpoint URL: '{cleaned}'.")

    host = parsed.hostname.lower().rstrip(".")
    if _is_blocked_saas_host(host):
        raise DataLocalityError(
            f"Endpoint host '{host}' is a blocked external SaaS API and violates "
            f"strict single-region AWS locality ({validated_region})."
        )

    # Allow loopback / RFC1918 private VPC IPs (exclude link-local IMDS 169.254.0.0/16)
    try:
        ip = ipaddress.ip_address(host)
        if (
            (ip.is_private or ip.is_loopback)
            and not ip.is_link_local
            and not ip.is_multicast
            and not ip.is_unspecified
        ):
            return cleaned
        raise DataLocalityError(
            f"IP endpoint '{host}' is not an allowed private VPC or loopback address; "
            f"use a private VPC address or regional AWS endpoint in {validated_region}."
        )
    except ValueError:
        pass

    # Legacy us-east-1 EC2 internal DNS suffix
    if host.endswith(".ec2.internal"):
        raise DataLocalityError(
            f"Endpoint host '{host}' uses legacy us-east-1 '.ec2.internal' DNS, "
            f"which violates strict single-region pinning to '{validated_region}'."
        )

    # Reject any hostname containing an AWS region label that differs from the pinned region
    for match in _AWS_REGION_LABEL_RE.finditer(host):
        found_region = match.group(1)
        if found_region != validated_region:
            raise DataLocalityError(
                f"Endpoint host '{host}' targets AWS region '{found_region}', "
                f"which violates strict single-region pinning to '{validated_region}'."
            )

    # AWS public or PrivateLink endpoints MUST explicitly match the exact pinned region
    if host.endswith(".amazonaws.com"):
        if host.endswith(f".{validated_region}.amazonaws.com") or host.endswith(
            f".{validated_region}.vpce.amazonaws.com"
        ):
            return cleaned
        raise DataLocalityError(
            f"AWS endpoint '{host}' is not pinned to single region '{validated_region}'. "
            f"Use '*.{validated_region}.amazonaws.com' or '*.{validated_region}.vpce.amazonaws.com'."
        )

    # Allow localhost and private internal DNS suffixes (already verified free of foreign region labels)
    allowed_internal_suffixes = (
        f".{validated_region}.compute.internal",
        ".internal",
        ".local",
        ".svc.cluster.local",
    )
    if host == "localhost" or host.endswith(allowed_internal_suffixes):
        return cleaned

    raise DataLocalityError(
        f"Endpoint host '{host}' is not recognized as an in-VPC or {validated_region} AWS endpoint. "
        f"Use a private VPC hostname (*.internal, *.local, *.svc.cluster.local, private IP) or "
        f"regional *.{validated_region}.amazonaws.com / *.{validated_region}.vpce.amazonaws.com endpoint."
    )


def validate_runtime_region_alignment(
    pinned_region: str,
    *,
    allowed_regions: Optional[Iterable[str]] = None,
) -> str:
    """Verify runtime AWS env vars align with `pinned_region` so boto3 cannot silently drift.

    Checks `AWS_REGION` and `AWS_DEFAULT_REGION` (when set) for exact equality with
    `pinned_region`, and validates any configured `AWS_ENDPOINT_URL*` env vars against
    `pinned_region`.
    """
    pinned = validate_aws_region(pinned_region, allowed_regions=allowed_regions)

    for env_var in ("AWS_REGION", "AWS_DEFAULT_REGION"):
        raw_val = os.getenv(env_var)
        if raw_val is not None and raw_val.strip() != "":
            env_region = raw_val.strip().lower()
            if env_region != pinned:
                raise DataLocalityError(
                    f"Environment variable {env_var}='{raw_val}' mismatches pinned AWS region "
                    f"'{pinned}'. Strict single-region locality forbids cross-region runtime drift; "
                    f"unset {env_var} or set it to '{pinned}'."
                )

    for endpoint_var in _AWS_ENDPOINT_ENV_VARS:
        raw_endpoint = os.getenv(endpoint_var)
        if raw_endpoint is not None and raw_endpoint.strip() != "":
            validate_vpc_endpoint_url(raw_endpoint, pinned, allowed_regions=allowed_regions)

    return pinned


def validate_bedrock_model_id(
    model_id: str,
    region: Optional[str] = None,
    *,
    allowed_regions: Optional[Iterable[str]] = None,
) -> str:
    """Unconditionally enforce single-region Bedrock foundation model identifiers.

    Blocks with zero escape hatch:
      - Cross-region inference prefixes (eu.*, global.*, us.*, apac.*, jp.*, au.*, us-gov.*)
      - Bedrock inference-profile / application-inference-profile / prompt-router ARNs
      - ARNs targeting any non-aws partition, non-bedrock service, disallowed region,
        or region other than the pinned `region` (when supplied).
    """
    pinned_region = (
        validate_aws_region(region, allowed_regions=allowed_regions)
        if region is not None
        else None
    )

    cleaned = (model_id or "").strip()
    if not cleaned:
        raise DataLocalityError("Bedrock model_id must not be empty.")

    lower = cleaned.lower()

    for prefix in CROSS_REGION_PREFIXES:
        if lower.startswith(prefix):
            raise DataLocalityError(
                f"Bedrock model_id '{cleaned}' uses cross-region inference profile prefix "
                f"'{prefix}', which is unconditionally forbidden under strict single-region "
                f"AWS locality. Use a native single-region ON_DEMAND foundation model ID in "
                f"{pinned_region or sorted(ALLOWED_AWS_REGIONS)} or an in-VPC SageMaker model."
            )

    for marker in BLOCKED_BEDROCK_ARN_MARKERS:
        if marker in lower:
            raise DataLocalityError(
                f"Bedrock model_id '{cleaned}' references an inference profile or prompt router "
                f"('{marker}'), which is unconditionally forbidden under strict single-region "
                f"AWS locality."
            )

    if lower.startswith("arn:"):
        parts = lower.split(":", 5)
        if len(parts) < 6:
            raise DataLocalityError(f"Malformed Bedrock ARN '{cleaned}'.")
        partition, service, arn_region, _account, resource = (
            parts[1],
            parts[2],
            parts[3],
            parts[4],
            parts[5],
        )
        if partition != "aws" or service != "bedrock":
            raise DataLocalityError(
                f"Bedrock ARN '{cleaned}' must belong to partition 'aws' and service 'bedrock'."
            )
        if not arn_region:
            raise DataLocalityError(
                f"Bedrock ARN '{cleaned}' has an empty region segment and cannot guarantee "
                f"strict single-region locality."
            )
        validated_arn_region = validate_aws_region(arn_region, allowed_regions=allowed_regions)
        if pinned_region is not None and validated_arn_region != pinned_region:
            raise DataLocalityError(
                f"Bedrock ARN '{cleaned}' targets region '{validated_arn_region}', which "
                f"violates strict single-region pinning to '{pinned_region}'."
            )
        if resource.startswith(
            (
                "inference-profile/",
                "application-inference-profile/",
                "default-prompt-router/",
                "prompt-router/",
            )
        ):
            raise DataLocalityError(
                f"Bedrock ARN '{cleaned}' references an inference profile or prompt router, "
                f"which is unconditionally forbidden."
            )
        if "/" in resource:
            model_segment = resource.split("/", 1)[1]
            for prefix in CROSS_REGION_PREFIXES:
                if model_segment.startswith(prefix):
                    raise DataLocalityError(
                        f"Bedrock ARN '{cleaned}' contains cross-region prefix '{prefix}', "
                        f"which is unconditionally forbidden."
                    )

    return cleaned


def verify_bedrock_model_in_region(
    model_id: str,
    region: str,
    client: Any = None,
    *,
    allowed_regions: Optional[Iterable[str]] = None,
) -> Dict[str, Any]:
    """Verify via Bedrock control-plane that `model_id` supports native ON_DEMAND in `region`.

    Rejects cross-region prefixes/ARNs, unavailable models, and models that only support
    `INFERENCE_PROFILE` (requiring cross-region routing). Accepts an optional mockable
    `client` implementing `get_foundation_model` and/or `list_foundation_models` for unit tests.
    """
    validated_region = validate_runtime_region_alignment(region, allowed_regions=allowed_regions)
    cleaned_model_id = validate_bedrock_model_id(
        model_id,
        region=validated_region,
        allowed_regions=allowed_regions,
    )

    if client is None:
        try:
            import boto3
        except ImportError as exc:
            raise RuntimeError(
                "boto3 is required for verify_bedrock_model_in_region. Install with: pip install boto3"
            ) from exc
        client = boto3.client("bedrock", region_name=validated_region)
    else:
        meta = getattr(client, "meta", None)
        client_region = getattr(meta, "region_name", None)
        if isinstance(client_region, str) and client_region.strip():
            if client_region.strip().lower() != validated_region:
                raise DataLocalityError(
                    f"Provided Bedrock control-plane client is configured for region "
                    f"'{client_region}', which mismatches pinned region '{validated_region}'."
                )

    details: Optional[Dict[str, Any]] = None
    get_fn = getattr(client, "get_foundation_model", None)
    list_fn = getattr(client, "list_foundation_models", None)

    if callable(get_fn):
        try:
            resp = get_fn(modelIdentifier=cleaned_model_id)
        except Exception as exc:
            raise DataLocalityError(
                f"Bedrock model '{cleaned_model_id}' could not be verified in '{validated_region}' "
                f"via get_foundation_model: {exc}"
            ) from exc
        if isinstance(resp, dict) and isinstance(resp.get("modelDetails"), dict):
            details = resp["modelDetails"]

    if details is None and callable(list_fn):
        try:
            try:
                resp = list_fn(byInferenceType="ON_DEMAND")
            except TypeError:
                resp = list_fn()
        except Exception as exc:
            raise DataLocalityError(
                f"Failed to query Bedrock foundation models in '{validated_region}' "
                f"via list_foundation_models: {exc}"
            ) from exc

        summaries = resp.get("modelSummaries", []) if isinstance(resp, dict) else []
        for summary in summaries:
            if not isinstance(summary, dict):
                continue
            if summary.get("modelId") == cleaned_model_id or summary.get("modelArn") == cleaned_model_id:
                details = summary
                break

    if details is None:
        raise DataLocalityError(
            f"Bedrock model '{cleaned_model_id}' was not found as a native single-region "
            f"ON_DEMAND foundation model in '{validated_region}'."
        )

    model_arn = details.get("modelArn")
    if isinstance(model_arn, str) and model_arn.strip():
        validate_bedrock_model_id(
            model_arn,
            region=validated_region,
            allowed_regions=allowed_regions,
        )

    raw_types = details.get("inferenceTypesSupported") or []
    inference_types = [str(t).strip().upper() for t in raw_types if str(t).strip()]
    if "ON_DEMAND" not in inference_types:
        raise DataLocalityError(
            f"Bedrock model '{cleaned_model_id}' in '{validated_region}' does not support "
            f"native single-region ON_DEMAND inference (supported: {inference_types or ['NONE']}). "
            f"INFERENCE_PROFILE-only models are forbidden under strict single-region locality."
        )

    lifecycle = details.get("modelLifecycle")
    lifecycle_status = (
        str(lifecycle.get("status", "ACTIVE")).strip().upper()
        if isinstance(lifecycle, dict)
        else "ACTIVE"
    )
    if lifecycle_status in _UNAVAILABLE_LIFECYCLE_STATUSES:
        raise DataLocalityError(
            f"Bedrock model '{cleaned_model_id}' in '{validated_region}' has lifecycle status "
            f"'{lifecycle_status}' and cannot be used."
        )

    return {
        "region": validated_region,
        "model_id": str(details.get("modelId") or cleaned_model_id),
        "model_arn": model_arn,
        "inference_types_supported": inference_types,
        "lifecycle_status": lifecycle_status,
        "verified_on_demand": True,
    }


def enforce_no_external_tracing(strict: bool = True, region: Optional[str] = None) -> None:
    """Guard against LangSmith/LangChain tracing leaking document text outside the pinned region."""
    tracing_enabled = (
        os.getenv("LANGSMITH_TRACING", "").lower() == "true"
        or os.getenv("LANGCHAIN_TRACING_V2", "").lower() == "true"
    )
    if not tracing_enabled:
        return

    endpoint = (
        os.getenv("LANGSMITH_ENDPOINT")
        or os.getenv("LANGCHAIN_ENDPOINT")
        or "https://api.smith.langchain.com"
    )
    host = (urlparse(endpoint).hostname or "").lower()
    if _is_blocked_saas_host(host):
        msg = (
            f"External LangSmith tracing is enabled against '{host}', which would export "
            f"document snippets outside UK/Ireland AWS. Unset LANGSMITH_TRACING/LANGCHAIN_TRACING_V2 "
            f"or point LANGSMITH_ENDPOINT to a self-hosted in-VPC instance."
        )
        if strict:
            raise DataLocalityError(msg)
        warnings.warn(msg, UserWarning, stacklevel=2)
        return

    if region is not None:
        try:
            validate_vpc_endpoint_url(endpoint, region)
        except DataLocalityError as exc:
            if strict:
                raise
            warnings.warn(str(exc), UserWarning, stacklevel=2)
