"""FastAPI dependency injection helpers."""

from __future__ import annotations

from collections.abc import AsyncIterator

from fastapi import Depends, Request
from sqlalchemy.ext.asyncio import AsyncSession

from dtq.broker.client import RedisManager
from dtq.broker.heartbeat import RedisHeartbeatStore
from dtq.broker.queue import TaskQueueProtocol
from dtq.config import Settings
from dtq.db.session import DatabaseManager
from dtq.services.dlq_service import DeadLetterService
from dtq.services.metrics_service import MetricsService
from dtq.services.task_service import TaskService
from dtq.services.worker_service import WorkerService


def get_app_settings(request: Request) -> Settings:
    """Return Settings attached during FastAPI lifespan startup."""
    settings: Settings = request.app.state.settings
    return settings


def get_db_manager(request: Request) -> DatabaseManager:
    """Return DatabaseManager attached to app state."""
    db: DatabaseManager = request.app.state.db
    return db


def get_redis_manager(request: Request) -> RedisManager:
    """Return RedisManager attached to app state."""
    redis: RedisManager = request.app.state.redis
    return redis


def get_task_queue(request: Request) -> TaskQueueProtocol | None:
    """Return TaskQueueProtocol attached during FastAPI lifespan startup."""
    queue: TaskQueueProtocol | None = getattr(request.app.state, "queue", None)
    return queue


async def get_db_session(request: Request) -> AsyncIterator[AsyncSession]:
    """Yield an async SQLAlchemy session per request."""
    db: DatabaseManager = request.app.state.db
    async with db.session_factory() as session:
        yield session


def get_task_service(
    session: AsyncSession = Depends(get_db_session),
    settings: Settings = Depends(get_app_settings),
    queue: TaskQueueProtocol | None = Depends(get_task_queue),
) -> TaskService:
    """Provide a request-scoped TaskService instance."""
    return TaskService(session=session, settings=settings, queue=queue)


def get_heartbeat_store(request: Request) -> RedisHeartbeatStore | None:
    """Return RedisHeartbeatStore attached during lifespan startup."""
    store: RedisHeartbeatStore | None = getattr(request.app.state, "heartbeat_store", None)
    return store


def get_metrics_service(request: Request) -> MetricsService:
    """Return MetricsService attached during lifespan startup."""
    svc: MetricsService = request.app.state.metrics_service
    return svc


def get_worker_service(
    session: AsyncSession = Depends(get_db_session),
    heartbeat_store: RedisHeartbeatStore | None = Depends(get_heartbeat_store),
) -> WorkerService:
    """Provide a request-scoped WorkerService instance."""
    return WorkerService(session=session, heartbeat_store=heartbeat_store)


def get_dlq_service(
    session: AsyncSession = Depends(get_db_session),
    queue: TaskQueueProtocol | None = Depends(get_task_queue),
) -> DeadLetterService:
    """Provide a request-scoped DeadLetterService instance."""
    return DeadLetterService(session=session, queue=queue)
