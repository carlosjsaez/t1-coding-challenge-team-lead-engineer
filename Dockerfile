# Multi-stage Dockerfile for Airflow with testing and type checking using uv
# Stage 1: Build and test
FROM apache/airflow:2.10.4-python3.11 AS builder

USER root

# Install system dependencies including uv
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
    gcc \
    g++ \
    curl \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# Install uv
COPY --from=ghcr.io/astral-sh/uv:latest /uv /usr/local/bin/uv

# Copy pyproject.toml first for better caching
COPY --chown=airflow:root pyproject.toml /opt/airflow/pyproject.toml
COPY --chown=airflow:root uv.lock /opt/airflow/uv.lock

WORKDIR /opt/airflow

# Install Python dependencies using uv sync as root for system packages
USER root
RUN uv sync --frozen --all-extras

USER airflow

# Copy project files
COPY --chown=airflow:root utils /opt/airflow/utils
COPY --chown=airflow:root dags /opt/airflow/dags
COPY --chown=airflow:root tests /opt/airflow/tests

# Run mypy type checking using uv run
RUN echo "Running mypy type checking..." && \
    uv run mypy --explicit-package-bases utils/ dags/ || \
    (echo "Type checking failed! Fix the errors before deployment." && exit 1)

# Run automated tests using uv run
RUN echo "Running automated tests..." && \
    uv run pytest tests/ -v --tb=short --disable-warnings || \
    (echo "Tests failed! Fix the errors before deployment." && exit 1)

# Stage 2: Final production image
FROM apache/airflow:2.10.4-python3.11

USER root

# Install uv in production image
COPY --from=ghcr.io/astral-sh/uv:latest /uv /usr/local/bin/uv

# Create necessary directories
RUN mkdir -p /opt/airflow/processed_data /opt/airflow/output && \
    chown -R airflow:root /opt/airflow/processed_data /opt/airflow/output

USER airflow

# Copy pyproject.toml and uv.lock for installing runtime dependencies
COPY --chown=airflow:root pyproject.toml /opt/airflow/pyproject.toml
COPY --chown=airflow:root uv.lock /opt/airflow/uv.lock

WORKDIR /opt/airflow

# Install only runtime dependencies (no dev dependencies)
RUN uv sync --frozen --no-dev

# Copy verified application code
COPY --from=builder --chown=airflow:root /opt/airflow/utils /opt/airflow/utils
COPY --from=builder --chown=airflow:root /opt/airflow/dags /opt/airflow/dags

# Set Python path
ENV PYTHONPATH=/opt/airflow:$PYTHONPATH

WORKDIR /opt/airflow

# Health check
HEALTHCHECK --interval=30s --timeout=10s --start-period=5s --retries=3 \
    CMD airflow jobs check --job-type SchedulerJob --hostname "$${HOSTNAME}" || exit 1
