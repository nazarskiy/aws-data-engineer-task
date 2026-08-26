# Build stage: resolve the locked environment with uv.
FROM ghcr.io/astral-sh/uv:python3.12-bookworm-slim AS builder
WORKDIR /build
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-install-project
COPY src ./src
RUN uv sync --frozen --no-dev --no-editable

# Runtime image:
#   docker build -t nyc-taxi-etl .
#   docker run --rm -v "$PWD/data:/home/etl/data" nyc-taxi-etl run --year 2025 --month 1
FROM python:3.12-slim
RUN useradd --create-home etl
USER etl
WORKDIR /home/etl
COPY --from=builder --chown=etl /build/.venv .venv
ENV PATH="/home/etl/.venv/bin:$PATH"
ENTRYPOINT ["python", "-m", "app"]