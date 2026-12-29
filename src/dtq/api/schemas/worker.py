"""Pydantic v2 response schemas for Worker Monitoring APIs."""

from __future__ import annotations

from datetime import UTC, datetime

from pydantic import BaseModel

from dtq.api.schemas.task import TaskResponse
from dtq.services.worker_service import WorkerSnapshot


def _ensure_utc(value: datetime) -> datetime:
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


def _ensure_utc_opt(value: datetime | None) -> datetime | None:
    return _ensure_utc(value) if value is not None else None


class SchedulerHeartbeatResponse(BaseModel):
    """Live scheduler liveness metadata read from Redis."""

    scheduler_id: str
    last_heartbeat_at: str
    ttl_seconds: int


class WorkerResponse(BaseModel):
    """Public worker status summary (no secrets or uncollected metrics)."""

    id: str
    hostname: str
    pid: int
    status: str
    display_status: str
    max_concurrency: int
    active_tasks_count: int
    queues: list[str]
    tasks_succeeded: int
    tasks_failed: int
    last_heartbeat_at: datetime
    pg_heartbeat_age_seconds: float
    redis_heartbeat_present: bool | None
    redis_heartbeat_age_seconds: float | None
    uptime_seconds: float | None
    started_at: datetime
    stopped_at: datetime | None
    version: str | None

    @classmethod
    def from_snapshot(cls, snap: WorkerSnapshot) -> WorkerResponse:
        w = snap.worker
        return cls(
            id=w.id,
            hostname=w.hostname,
            pid=w.pid,
            status=w.status,
            display_status=snap.display_status,
            max_concurrency=w.max_concurrency,
            active_tasks_count=w.active_tasks_count,
            queues=list(w.queues),
            tasks_succeeded=w.tasks_succeeded,
            tasks_failed=w.tasks_failed,
            last_heartbeat_at=_ensure_utc(w.last_heartbeat_at),
            pg_heartbeat_age_seconds=snap.pg_heartbeat_age_seconds,
            redis_heartbeat_present=snap.redis_heartbeat_present,
            redis_heartbeat_age_seconds=snap.redis_heartbeat_age_seconds,
            uptime_seconds=snap.uptime_seconds,
            started_at=_ensure_utc(w.started_at),
            stopped_at=_ensure_utc_opt(w.stopped_at),
            version=w.version,
        )


class WorkerListResponse(BaseModel):
    """Paginated worker list paired with broker availability and schedulers."""

    items: list[WorkerResponse]
    total: int
    limit: int
    offset: int
    has_more: bool
    broker_available: bool
    schedulers: list[SchedulerHeartbeatResponse]


class WorkerDetailResponse(WorkerResponse):
    """Detailed worker record with currently assigned RUNNING tasks."""

    active_tasks: list[TaskResponse]
    broker_available: bool
