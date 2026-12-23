"""Core guardrails and UK/Ireland single-region locality enforcement."""

from document_classification.core.locality import (
    ALLOWED_AWS_REGIONS,
    BLOCKED_BEDROCK_ARN_MARKERS,
    BLOCKED_EXTERNAL_SAAS_HOSTS,
    CROSS_REGION_PREFIXES,
    DataLocalityError,
    enforce_no_external_tracing,
    validate_aws_region,
    validate_bedrock_model_id,
    validate_runtime_region_alignment,
    validate_vpc_endpoint_url,
    verify_bedrock_model_in_region,
)

__all__ = [
    "ALLOWED_AWS_REGIONS",
    "BLOCKED_BEDROCK_ARN_MARKERS",
    "BLOCKED_EXTERNAL_SAAS_HOSTS",
    "CROSS_REGION_PREFIXES",
    "DataLocalityError",
    "enforce_no_external_tracing",
    "validate_aws_region",
    "validate_bedrock_model_id",
    "validate_runtime_region_alignment",
    "validate_vpc_endpoint_url",
    "verify_bedrock_model_in_region",
]
