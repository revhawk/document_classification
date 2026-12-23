# syntax=docker/dockerfile:1
# ==============================================================================
# Multi-Stage uv Containerfile for UK/Ireland AWS Document Classification Pipeline
# Compatible with both Podman (`./build.sh build`) and Docker (`docker build -f Containerfile`).
#
# Security & speed features:
#   - Stage 1 uses Astral `uv` (pinned 0.14.0) with `uv sync --frozen` against
#     hash-verified `uv.lock` (5-15x faster than pip, deterministic, seed-free venv).
#   - Stage 2 copies ONLY `/opt/venv` + `libmagic1` + app files (no `uv`, `pip`,
#     `ensurepip`, or compilers in runtime -> zero pip/setuptools CVE surface).
#   - Non-root execution (UID 10001), pre-compiled bytecode, strict eu-west-2 defaults.
# ==============================================================================

# --- Stage 1: Dependency Builder (uv + frozen lockfile) ---
FROM docker.io/library/python:3.12-slim AS builder

COPY --from=ghcr.io/astral-sh/uv:0.14.0 /uv /usr/local/bin/uv

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_NO_CACHE=1 \
    UV_PROJECT_ENVIRONMENT=/opt/venv

WORKDIR /build

COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-install-project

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
# and strip unused system pip/ensurepip from runtime (removes pip's vendored
# setuptools@70.3.0 / CVE-2025-47273 and eliminates runtime package installers).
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
COPY --chown=10001:10001 pyproject.toml routing.catalog.yaml pytest.ini /work/
COPY --chown=10001:10001 document_classification/ /work/document_classification/
COPY --chown=10001:10001 lambdas/ /work/lambdas/
COPY --chown=10001:10001 step_functions/ /work/step_functions/
COPY --chown=10001:10001 infra/terraform/ /work/infra/terraform/
COPY --chown=10001:10001 tests/ /work/tests/

RUN mkdir -p /data/input /data/output && \
    chown -R 10001:10001 /work /data

USER 10001:10001

# Default command runs offline zero-cost unit & locality verification tests.
# Override via `./build.sh preflight`, `verify-aws`, `dry-run`, or `shell`.
CMD ["pytest", "-v"]
