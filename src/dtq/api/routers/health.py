"""Liveness (/healthz) and readiness (/readyz) probe endpoints."""

from __future__ import annotations

from typing import Literal

from fastapi import APIRouter, Depends, Response, status
from pydantic import BaseModel

from dtq.api.deps import get_app_settings, get_db_manager, get_redis_manager
from dtq.broker.client import RedisManager
from dtq.config import Settings
from dtq.db.session import DatabaseManager

router = APIRouter(tags=["health"])


class ComponentStatus(BaseModel):
    """Health status of a single external dependency."""

    ok: bool
    error: str | None = None


class LivenessResponse(BaseModel):
    """Response schema for /healthz."""

    status: Literal["ok"]
    service: str
    environment: str


class ReadinessResponse(BaseModel):
    """Response schema for /readyz."""

    status: Literal["ready", "not_ready"]
    checks: dict[str, ComponentStatus]


@router.get("/healthz", response_model=LivenessResponse)
async def liveness(settings: Settings = Depends(get_app_settings)) -> LivenessResponse:
    """Return 200 OK as long as the API event loop is responsive."""
    return LivenessResponse(
        status="ok",
        service=settings.app_name,
        environment=settings.app_env,
    )


@router.get(
    "/readyz",
    response_model=ReadinessResponse,
    responses={status.HTTP_503_SERVICE_UNAVAILABLE: {"model": ReadinessResponse}},
)
async def readiness(
    response: Response,
    db: DatabaseManager = Depends(get_db_manager),
    redis: RedisManager = Depends(get_redis_manager),
) -> ReadinessResponse:
    """Verify PostgreSQL and Redis reachability; return 503 if either is down."""
    db_ok, db_error = await db.ping()
    redis_ok, redis_error = await redis.ping()

    checks = {
        "postgres": ComponentStatus(ok=db_ok, error=db_error),
        "redis": ComponentStatus(ok=redis_ok, error=redis_error),
    }
    all_ready = db_ok and redis_ok
    if not all_ready:
        response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE

    return ReadinessResponse(
        status="ready" if all_ready else "not_ready",
        checks=checks,
    )
