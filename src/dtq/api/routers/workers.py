"""REST API routes for Worker Fleet Monitoring (/api/v1/workers)."""

from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, Query, status

from dtq.api.deps import get_worker_service
from dtq.api.schemas.task import TaskResponse
from dtq.api.schemas.worker import (
    SchedulerHeartbeatResponse,
    WorkerDetailResponse,
    WorkerListResponse,
    WorkerResponse,
)
from dtq.domain.enums import WorkerStatus
from dtq.services.worker_service import WorkerService

router = APIRouter(prefix="/api/v1/workers", tags=["workers"])


@router.get("", response_model=WorkerListResponse)
async def list_workers(
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    worker_status: WorkerStatus | None = Query(default=None, alias="status"),
    service: WorkerService = Depends(get_worker_service),
) -> WorkerListResponse:
    """List workers combining PostgreSQL state with live Redis heartbeats."""
    result = await service.list_workers(limit=limit, offset=offset, status=worker_status)
    return WorkerListResponse(
        items=[WorkerResponse.from_snapshot(item) for item in result.items],
        total=result.total,
        limit=result.limit,
        offset=result.offset,
        has_more=result.has_more,
        broker_available=result.broker_available,
        schedulers=[
            SchedulerHeartbeatResponse(
                scheduler_id=s["scheduler_id"],
                last_heartbeat_at=s["last_heartbeat_at"],
                ttl_seconds=int(s.get("ttl_seconds", "0")),
            )
            for s in result.schedulers
        ],
    )


@router.get(
    "/{worker_id}",
    response_model=WorkerDetailResponse,
    responses={status.HTTP_404_NOT_FOUND: {"description": "Worker not found."}},
)
async def get_worker(
    worker_id: str,
    service: WorkerService = Depends(get_worker_service),
) -> WorkerDetailResponse:
    """Retrieve a worker snapshot and its currently assigned RUNNING tasks."""
    detail = await service.get_worker(worker_id)
    if detail is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Worker '{worker_id}' was not found.",
        )
    base = WorkerResponse.from_snapshot(detail.snapshot)
    return WorkerDetailResponse(
        **base.model_dump(),
        active_tasks=[TaskResponse.from_orm_task(t) for t in detail.active_tasks],
        broker_available=detail.broker_available,
    )
