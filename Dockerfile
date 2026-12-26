# syntax=docker/dockerfile:1

FROM ghcr.io/astral-sh/uv:python3.12-bookworm-slim AS builder

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy

WORKDIR /app

# Install locked runtime dependencies first for better layer caching
COPY pyproject.toml uv.lock README.md ./
RUN uv sync --frozen --no-dev --no-install-project

# Copy source and install mini-marmaray
COPY LICENSE ./
COPY mini_marmaray ./mini_marmaray
RUN uv sync --frozen --no-dev --no-editable


FROM python:3.12-slim-bookworm AS runtime

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 \
    PATH="/app/.venv/bin:${PATH}" \
    SPARK_LOCAL_IP=127.0.0.1

# Install OpenJDK 17 (headless) required by PySpark
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && rm -rf /var/lib/apt/lists/*

# Create a non-root user
RUN useradd --create-home --shell /bin/bash marmaray

WORKDIR /app

COPY --from=builder --chown=marmaray:marmaray /app/.venv /app/.venv
COPY --chown=marmaray:marmaray examples ./examples

USER marmaray

CMD ["python", "examples/distributed_pipeline_example.py", "--work-dir", "/tmp/marmaray-example"]