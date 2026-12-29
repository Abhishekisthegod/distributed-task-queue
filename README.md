# Distributed Task Queue

A portfolio-quality distributed task queue built with **Python 3.12+**, **FastAPI**, **Redis**, **PostgreSQL**, **SQLAlchemy 2.0 (async)**, **Alembic**, and **Docker Compose**.

## Architectural Summary

- **PostgreSQL** serves as the durable source of truth (`tasks`, `task_attempts`, `dead_letter_tasks`, `workers`, `task_events`).
- **Redis** acts as the low-latency execution broker (priority queues, delayed retries, in-flight leases, heartbeats, leader election, pub/sub live events).
- **At-least-once delivery** with API-level `idempotency_key` deduplication and **lease fencing tokens** (`lease_token`) to prevent stale workers from overwriting task state.
- **Graceful shutdown**: Unfinished tasks at shutdown timeout are re-queued without consuming a retry attempt.
- **Optional `X-API-Key` authentication**: Disabled by default in development (`AUTH_ENABLED=false`).
- **Lightweight dashboard**: FastAPI + Jinja2 + HTMX + Chart.js + SSE (Phase 6), plus optional Prometheus + Grafana Docker Compose profile.

## Quickstart (Docker Compose)

```bash
cp .env.example .env
docker compose up --build -d --scale worker=3 --scale scheduler=1
docker compose ps
curl http://localhost:8000/healthz
curl http://localhost:8000/readyz
```

### Scaling & Inspection

```bash
# Scale workers or schedulers safely (PostgreSQL row locking prevents duplicates)
docker compose up -d --scale worker=3 --scale scheduler=2
docker compose logs -f worker scheduler

# Gracefully stop background services without touching DB/Redis volumes
docker compose stop worker scheduler

# Idempotent namespace-scoped Redis reconstruction from authoritative PostgreSQL
docker compose exec scheduler python -m dtq.scheduler.reconstruct --key-prefix dtq --batch-size 200
```

## Dead Letter Queue & Replay Policy

- Unknown exceptions are **not** retried by default (only `RetryableTaskError`, `TimeoutError`, and class names listed in `RETRYABLE_EXCEPTION_TYPES`).
- Exhausted or non-retryable tasks transition atomically to `DEAD_LETTER` and insert/reopen a unique `dead_letter_tasks` record.
- Endpoints:
  - `GET /api/v1/dead-letter-tasks` (paginated, filterable by `status`, `failure_reason`, `task_type`, `priority`)
  - `GET /api/v1/dead-letter-tasks/{task_id}` (includes ordered `attempts` and `events`)
  - `POST /api/v1/dead-letter-tasks/{task_id}/replay` (optional `{resolved_by, notes}`)
- **Replay resets `tasks.retry_count` to `0`** for a fresh retry budget while preserving `current_attempt`, `fencing_token`, and all historical `task_attempts` and `task_events`.

## Implementation Phases

- **Phase 1:** Foundation & Infrastructure (scaffold, Docker Compose, config, enums/exceptions, structured JSON logging, SQLAlchemy 2.0 models, Alembic `0001`, FastAPI app, optional `X-API-Key`, `/healthz` & `/readyz`).
- **Phase 2:** Core Task Management REST API (`POST/GET /api/v1/tasks`, cancellation, SHA-256 idempotency, migration `0002`).
- **Phase 3:** Redis Broker & Durable Dispatch (6 atomic Lua scripts, WFQ 5:2:1, two-transaction outbox, migration `0003`).
- **Phase 4:** Worker Runtime & Task Registry (concurrent async/sync execution, fenced PostgreSQL leases, graceful preemption, stuck-thread SIGKILL handling, migration `0004`).
- **Phase 5:** Reliability, Retries, Scheduling & Failure Recovery (exponential backoff with jitter, unknown-error non-retryable default, DLQ + replay APIs, `schedule_retry.lua`/`reap_inflight.lua`/`promote_task.lua`, multi-instance `scheduler` service with scheduler/reaper/outbox/health-monitor loops, namespace-scoped Redis reconstruction CLI, migration `0005`).
- **Phase 6 (Current):** Monitoring Dashboard, Real-Time Observability & Metrics (FastAPI + Jinja2 + HTMX + Chart.js + SSE, separate Argon2id browser auth with Redis sessions & CSRF, Admin/Viewer RBAC, dark & light themes, centralized Prometheus `/metrics`, optional Prometheus + Grafana Docker Compose profile).

## Phase 6: Operator Dashboard, SSE & Observability

### Dashboard Login & RBAC

Browser authentication is **separate** from the REST API `X-API-Key` header:

- Passwords are verified with **Argon2id** (no hardcoded default passwords).
- Sessions are opaque server-side tokens stored in **Redis** keyed by SHA-256 digest (`<prefix>:dashboard:session:<sha256>`) with `HttpOnly`, `SameSite=lax`, and `Secure` (auto-enabled in `staging`/`production`).
- All browser mutations require a valid CSRF token (`dashboard_csrf_enabled=true`).
- Failed logins are rate-limited in Redis across API replicas (`DASHBOARD_LOGIN_RATE_LIMIT` / `DASHBOARD_LOGIN_RATE_WINDOW_SECONDS`).
- Roles: **Admin** (submit/cancel/replay/discard + read) and **Viewer** (read-only across all views).
- Configure bootstrap accounts in `.env`:

```env
DASHBOARD_BOOTSTRAP_ADMIN_USERNAME=admin
DASHBOARD_BOOTSTRAP_ADMIN_PASSWORD=<strong-password>
# Optional read-only viewer account
DASHBOARD_VIEWER_USERNAME=viewer
DASHBOARD_VIEWER_PASSWORD=<strong-password>
```

Open `http://localhost:8000/dashboard` after starting Compose. Both **Dark** and **Light** themes persist in `localStorage` with pre-paint initialization (`theme-init.js`) and strict CSP (`script-src 'self'`). Frontend libraries (`htmx@2.0.4`, `chart.js@4.4.8`) are vendored locally under `src/dtq/static/vendor/` with no external CDN dependency.

### Real-Time SSE Architecture

`GET /api/v1/events/stream` polls PostgreSQL `task_events` using `SafeEventCursor`:

- Tracks `high_id`, records numeric gaps from in-flight concurrent transactions in a TTL-bounded `pending_gaps` map, and performs PK lookups on gap IDs so late-committed lower `BIGSERIAL` IDs are never silently dropped.
- Deduplicates events with a bounded `seen_ids` ring and performs an overlapping catch-up window on `Last-Event-ID` reconnects.
- Emits `resync`, `snapshot`, `scheduler.heartbeat`, `system.health_changed`, and `task.*` events with keepalive comments, bounded connection count (`SSE_MAX_CONNECTIONS`), and immediate shutdown termination.

### Metrics & Optional Prometheus + Grafana Profile

`GET /metrics` exposes **centralized API + TTL-cached PostgreSQL/Redis fleet snapshots** (not per-process worker/scheduler in-memory histograms) with strict low-cardinality labels. In `staging`/`production`, `METRICS_AUTH_REQUIRED` defaults to `true` (accepting `METRICS_API_KEY` via `Authorization: Bearer`, `X-Metrics-Token`, `X-API-Key`, or an Admin dashboard session).

```bash
# Optional monitoring stack bound to 127.0.0.1 (requires GRAFANA_ADMIN_PASSWORD)
GRAFANA_ADMIN_PASSWORD=<strong-password> docker compose --profile observability up -d
# Prometheus: http://127.0.0.1:9090
# Grafana:    http://127.0.0.1:3000
```

Provisioned Grafana dashboards:
1. Distributed Task Queue Overview
2. Worker and Scheduler Health
3. Queue Throughput and Latency
4. Failure, Retry and DLQ Monitoring

## Local Development

```bash
pip install -e ".[dev]"
alembic upgrade head
pytest -v
ruff check src tests
mypy src
```
