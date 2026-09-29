FROM ghcr.io/astral-sh/uv:0.11.32 AS uv

FROM python:3.13-slim AS builder
COPY --from=uv /uv /usr/local/bin/uv
WORKDIR /app
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-install-project
COPY src ./src
COPY migrations ./migrations
RUN uv sync --frozen --no-dev --no-editable

FROM python:3.13-slim AS runtime-base
RUN groupadd --system historian && useradd --system --gid historian --home /app historian
RUN install -d -o historian -g historian /data/archive-tmp /data/exports
WORKDIR /app
COPY --from=builder --chown=historian:historian /app/.venv /app/.venv
ENV PATH="/app/.venv/bin:$PATH" PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
USER historian

FROM runtime-base AS e2e-runtime
COPY --chown=historian:historian tests/e2e /app/tests/e2e
CMD ["uvicorn", "tests.e2e.app:create_app", "--factory", "--host", "0.0.0.0", "--port", "8000", "--workers", "1"]

FROM runtime-base AS runtime
CMD ["uvicorn", "historian.app:create_app", "--factory", "--host", "0.0.0.0", "--port", "8000", "--workers", "1"]
