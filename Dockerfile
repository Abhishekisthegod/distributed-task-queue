# Multi-stage Dockerfile for Distributed Task Queue (API, Worker, Scheduler)
FROM python:3.12-slim AS builder

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

# Install wheel build dependencies
COPY pyproject.toml README.md ./
COPY src ./src

RUN pip install --prefix=/install ".[dev]"

FROM python:3.12-slim AS runtime

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src

WORKDIR /app

# Non-root user for container security
RUN groupadd --system dtq && useradd --system --gid dtq --home-dir /app --shell /usr/sbin/nologin dtq

COPY --from=builder /install /usr/local
COPY --chown=dtq:dtq pyproject.toml alembic.ini README.md ./
COPY --chown=dtq:dtq src ./src
COPY --chown=dtq:dtq migrations ./migrations

USER dtq

EXPOSE 8000

CMD ["uvicorn", "dtq.api.main:app", "--host", "0.0.0.0", "--port", "8000"]
