"""FastAPI application factory and lifespan lifecycle management."""

from __future__ import annotations

import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from fastapi import FastAPI, Request
from fastapi.responses import RedirectResponse
from fastapi.staticfiles import StaticFiles

from dtq import __version__
from dtq.api.routers import dead_letter, events, health, metrics, tasks, workers
from dtq.broker.client import RedisManager
from dtq.broker.heartbeat import RedisHeartbeatStore
from dtq.broker.queue import RedisTaskQueue, TaskQueueProtocol
from dtq.config import Settings, get_settings
from dtq.dashboard import router as dashboard_router
from dtq.dashboard.auth import DashboardAuthService
from dtq.dashboard.permissions import RedirectToLoginError
from dtq.dashboard.sessions import RedisSessionStore
from dtq.dashboard.sse import SSEConnectionLimiter
from dtq.db.session import DatabaseManager
from dtq.observability.logging import configure_logging
from dtq.observability.metrics import DTQMetricsRegistry
from dtq.observability.middleware import OptionalAPIKeyMiddleware, RequestContextMiddleware
from dtq.services.metrics_service import MetricsService

logger = logging.getLogger(__name__)
_STATIC_DIR = Path(__file__).resolve().parent.parent / "static"


def create_app(
    settings: Settings | None = None,
    *,
    db_manager: DatabaseManager | None = None,
    redis_manager: RedisManager | None = None,
    task_queue: TaskQueueProtocol | None = None,
    session_store: Any | None = None,
    heartbeat_store: RedisHeartbeatStore | None = None,
    dashboard_auth: DashboardAuthService | None = None,
) -> FastAPI:
    """Construct and configure the FastAPI application instance.

    Optional manager overrides allow isolated integration testing without
    monkeypatching global state.
    """
    cfg = settings or get_settings()
    configure_logging(level=cfg.log_level, log_format=cfg.log_format)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        app.state.settings = cfg
        owns_db = db_manager is None
        owns_redis = redis_manager is None

        app.state.db = db_manager if db_manager is not None else DatabaseManager(cfg)
        app.state.redis = redis_manager if redis_manager is not None else RedisManager(cfg)
        redis_client = getattr(app.state.redis, "client", None)

        if task_queue is not None:
            app.state.queue = task_queue
        elif owns_redis and redis_client is not None:
            app.state.queue = RedisTaskQueue(
                redis_client,
                key_prefix=cfg.redis_key_prefix,
                terminal_state_ttl_seconds=cfg.redis_terminal_state_ttl_seconds,
                notify_max_length=cfg.redis_notify_max_length,
            )
        else:
            app.state.queue = None

        app.state.heartbeat_store = (
            heartbeat_store
            if heartbeat_store is not None
            else (
                RedisHeartbeatStore(redis_client, key_prefix=cfg.redis_key_prefix)
                if redis_client is not None
                else None
            )
        )
        app.state.session_store = (
            session_store
            if session_store is not None
            else RedisSessionStore(
                redis_client,
                key_prefix=cfg.redis_key_prefix,
                session_ttl_seconds=cfg.dashboard_session_ttl,
                rate_limit_max_attempts=cfg.dashboard_login_rate_limit,
                rate_limit_window_seconds=cfg.dashboard_login_rate_window_seconds,
            )
        )
        app.state.dashboard_auth = (
            dashboard_auth
            if dashboard_auth is not None
            else DashboardAuthService.from_settings(cfg)
        )
        metrics_registry = DTQMetricsRegistry()
        app.state.metrics_registry = metrics_registry
        app.state.metrics_service = MetricsService(
            db=app.state.db,
            queue=app.state.queue,
            heartbeat_store=app.state.heartbeat_store,
            registry=metrics_registry,
            cache_ttl_seconds=cfg.metrics_cache_ttl_seconds,
            worker_stale_after_seconds=cfg.worker_health_stale_after_seconds,
        )
        app.state.sse_limiter = SSEConnectionLimiter(max_connections=cfg.sse_max_connections)

        logger.info(
            "Starting Distributed Task Queue API",
            extra={
                "env": cfg.app_env,
                "version": __version__,
                "auth_enabled": cfg.auth_enabled,
                "dashboard_enabled": cfg.dashboard_enabled,
                "metrics_enabled": cfg.metrics_enabled,
            },
        )
        try:
            yield
        finally:
            logger.info("Shutting down Distributed Task Queue API")
            app.state.sse_limiter.signal_shutdown()
            if owns_redis:
                await app.state.redis.close()
            if owns_db:
                await app.state.db.close()

    app = FastAPI(
        title="Distributed Task Queue API",
        version=__version__,
        description=(
            "REST API, operator monitoring dashboard, SSE event stream, and Prometheus "
            "metrics for the Distributed Task Queue."
        ),
        lifespan=lifespan,
    )

    @app.exception_handler(RedirectToLoginError)
    async def _handle_redirect_login(
        _request: Request,
        exc: RedirectToLoginError,
    ) -> RedirectResponse:
        return RedirectResponse(url=f"/dashboard/login?next={exc.next_url}", status_code=303)

    # Note: Starlette executes middleware in LIFO order.
    # Register auth first so RequestContextMiddleware runs outermost and
    # populates request_id, metrics, and security headers for all responses.
    app.add_middleware(
        OptionalAPIKeyMiddleware,
        enabled=cfg.auth_enabled,
        api_key=cfg.api_key.get_secret_value(),
    )
    app.add_middleware(RequestContextMiddleware)

    if _STATIC_DIR.exists():
        app.mount("/static", StaticFiles(directory=str(_STATIC_DIR)), name="static")

    app.include_router(health.router)
    app.include_router(tasks.router)
    app.include_router(dead_letter.router)
    app.include_router(workers.router)
    app.include_router(metrics.router)
    app.include_router(events.router)
    if cfg.dashboard_enabled:
        app.include_router(dashboard_router.router)

    return app


app = create_app()
