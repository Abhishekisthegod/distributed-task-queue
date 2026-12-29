"""FastAPI application factory and lifespan lifecycle management."""

from __future__ import annotations

import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from dtq import __version__
from dtq.api.routers import dead_letter, health, tasks
from dtq.broker.client import RedisManager
from dtq.broker.queue import RedisTaskQueue, TaskQueueProtocol
from dtq.config import Settings, get_settings
from dtq.db.session import DatabaseManager
from dtq.observability.logging import configure_logging
from dtq.observability.middleware import OptionalAPIKeyMiddleware, RequestContextMiddleware

logger = logging.getLogger(__name__)


def create_app(
    settings: Settings | None = None,
    *,
    db_manager: DatabaseManager | None = None,
    redis_manager: RedisManager | None = None,
    task_queue: TaskQueueProtocol | None = None,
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

        if task_queue is not None:
            app.state.queue = task_queue
        elif owns_redis:
            app.state.queue = RedisTaskQueue(
                app.state.redis.client,
                key_prefix=cfg.redis_key_prefix,
                terminal_state_ttl_seconds=cfg.redis_terminal_state_ttl_seconds,
                notify_max_length=cfg.redis_notify_max_length,
            )
        else:
            app.state.queue = None

        logger.info(
            "Starting Distributed Task Queue API",
            extra={
                "env": cfg.app_env,
                "version": __version__,
                "auth_enabled": cfg.auth_enabled,
            },
        )
        try:
            yield
        finally:
            logger.info("Shutting down Distributed Task Queue API")
            if owns_redis:
                await app.state.redis.close()
            if owns_db:
                await app.state.db.close()

    app = FastAPI(
        title="Distributed Task Queue API",
        version=__version__,
        description=(
            "REST API for submitting, tracking, retrying, and monitoring "
            "asynchronous background tasks."
        ),
        lifespan=lifespan,
    )

    # Note: Starlette executes middleware in LIFO order.
    # Register auth first so RequestContextMiddleware runs outermost and
    # populates request_id before auth rejects unauthorized requests.
    app.add_middleware(
        OptionalAPIKeyMiddleware,
        enabled=cfg.auth_enabled,
        api_key=cfg.api_key.get_secret_value(),
    )
    app.add_middleware(RequestContextMiddleware)

    app.include_router(health.router)
    app.include_router(tasks.router)
    app.include_router(dead_letter.router)

    return app


app = create_app()
