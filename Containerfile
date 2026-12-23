# syntax=docker/dockerfile:1
# ==============================================================================
# Multi-Stage Containerfile for UK/Ireland AWS Document Classification Pipeline
# Compatible with both Podman (`podman build -t doc-classifier .`)
# and Docker (`docker build -f Containerfile -t doc-classifier .`).
#
# Follows the ephemeral local container pattern from AWS_chatbot_experiment,
# upgraded with multi-stage wheel isolation, non-root execution (UID 10001),
# minimal runtime OS surface, and strict eu-west-2 / eu-west-1 defaults.
# See SECURE_DOCKER_BUILD_GUIDE.md for digest pinning, hash-locked deps,
# read-only rootfs runtime flags, and CI supply-chain scanning.
# ==============================================================================

# --- Stage 1: Dependency Builder ---
FROM docker.io/library/python:3.12-slim AS builder

ENV PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /build

RUN python -m venv /opt/venv
ENV PATH="/opt/venv/bin:${PATH}"

COPY requirements.txt .
RUN pip install --upgrade pip && \
    pip install -r requirements.txt && \
    rm -rf /opt/venv/lib/python*/site-packages/pip* /opt/venv/bin/pip*

# --- Stage 2: Minimal Non-Root Runtime ---
FROM docker.io/library/python:3.12-slim AS runtime

ENV PATH="/opt/venv/bin:${PATH}" \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    AWS_REGION=eu-west-2 \
    AWS_DEFAULT_REGION=eu-west-2 \
    AWS_EC2_METADATA_DISABLED=true \
    LANGSMITH_TRACING=false \
    LANGCHAIN_TRACING_V2=false

# Install ONLY runtime shared libraries (libmagic1 for MIME detection + CA certs)
# and strip unused pip/ensurepip from runtime stage (shrinks attack surface & removes
# pip's vendored setuptools@70.3.0 / CVE-2025-47273).
RUN apt-get update && \
    apt-get install -y --no-install-recommends libmagic1 ca-certificates && \
    rm -rf /var/lib/apt/lists/* \
           /usr/local/lib/python3.12/site-packages/pip* \
           /usr/local/lib/python3.12/ensurepip \
           /usr/local/bin/pip* && \
    groupadd --gid 10001 appgroup && \
    useradd --uid 10001 --gid 10001 --create-home --shell /bin/bash appuser

WORKDIR /work

COPY --from=builder /opt/venv /opt/venv
COPY --chown=10001:10001 \
    locality.py \
    ocr_hooks.py \
    extractor.py \
    classifier_chain.py \
    run_remediation_batch.py \
    validate_pipeline.py \
    routing.catalog.yaml \
    pytest.ini \
    /work/
COPY --chown=10001:10001 tests/ /work/tests/

RUN mkdir -p /data/input /data/output && \
    chown -R 10001:10001 /work /data

USER 10001:10001

# Default command runs offline zero-cost unit & locality verification tests.
# Override to `bash`, `--preflight-only`, `--verify-model-locality`, or `--dry-run`.
CMD ["pytest", "-v"]
