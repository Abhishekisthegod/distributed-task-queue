"""REST API routes for Dead Letter Queue inspection and replay."""

from __future__ import annotations

import uuid

from fastapi import APIRouter, Depends, HTTPException, Query, status

from dtq.api.deps import get_dlq_service
from dtq.api.schemas.dead_letter import (
    DLQDetailResponse,
    DLQDiscardRequest,
    DLQEntryResponse,
    DLQListResponse,
    DLQReplayRequest,
)
from dtq.api.schemas.task import SortOrder
from dtq.domain.enums import DLQStatus, FailureReason, TaskPriority
from dtq.domain.exceptions import (
    DLQDiscardConflictError,
    DLQNotFoundError,
    DLQReplayConflictError,
)
from dtq.services.dlq_service import DeadLetterService

router = APIRouter(prefix="/api/v1/dead-letter-tasks", tags=["dead-letter-queue"])


@router.get("", response_model=DLQListResponse)
async def list_dead_letter_tasks(
    limit: int = Query(default=20, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
    dlq_status: DLQStatus | None = Query(default=None, alias="status"),
    failure_reason: FailureReason | None = Query(default=None),
    task_type: str | None = Query(default=None, min_length=1, max_length=128),
    priority: TaskPriority | None = Query(default=None),
    order: SortOrder = Query(default=SortOrder.DESC),
    service: DeadLetterService = Depends(get_dlq_service),
) -> DLQListResponse:
    """List dead-lettered tasks with SQL pagination and filtering."""
    result = await service.list_entries(
        limit=limit,
        offset=offset,
        dlq_status=dlq_status,
        failure_reason=failure_reason,
        task_type=task_type,
        priority=priority,
        order=order,
    )
    return DLQListResponse(
        items=[DLQEntryResponse.from_orm_entry(item) for item in result.items],
        total=result.total,
        limit=result.limit,
        offset=result.offset,
        has_more=result.has_more,
    )


@router.get(
    "/{task_id}",
    response_model=DLQDetailResponse,
    responses={status.HTTP_404_NOT_FOUND: {"description": "Dead-letter entry not found."}},
)
async def get_dead_letter_task(
    task_id: uuid.UUID,
    service: DeadLetterService = Depends(get_dlq_service),
) -> DLQDetailResponse:
    """Retrieve a dead-letter entry with full attempt and event history."""
    try:
        detail = await service.get_entry(task_id)
    except DLQNotFoundError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=str(exc),
        ) from exc

    return DLQDetailResponse.from_bundle(
        entry=detail.entry,
        task=detail.task,
        attempts=detail.attempts,
        events=detail.events,
    )


@router.post(
    "/{task_id}/replay",
    response_model=DLQDetailResponse,
    responses={
        status.HTTP_404_NOT_FOUND: {"description": "Dead-letter entry not found."},
        status.HTTP_409_CONFLICT: {
            "description": "Dead-letter entry cannot be replayed in its current state.",
        },
    },
)
async def replay_dead_letter_task(
    task_id: uuid.UUID,
    body: DLQReplayRequest | None = None,
    service: DeadLetterService = Depends(get_dlq_service),
) -> DLQDetailResponse:
    """Explicitly replay an UNRESOLVED dead-letter task while preserving history."""
    resolved_by = body.resolved_by if body is not None else None
    notes = body.notes if body is not None else None
    try:
        detail = await service.replay_task(
            task_id,
            resolved_by=resolved_by,
            notes=notes,
        )
    except DLQNotFoundError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=str(exc),
        ) from exc
    except DLQReplayConflictError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=str(exc),
        ) from exc

    return DLQDetailResponse.from_bundle(
        entry=detail.entry,
        task=detail.task,
        attempts=detail.attempts,
        events=detail.events,
    )


@router.post(
    "/{task_id}/discard",
    response_model=DLQDetailResponse,
    responses={
        status.HTTP_404_NOT_FOUND: {"description": "Dead-letter entry not found."},
        status.HTTP_409_CONFLICT: {
            "description": "Dead-letter entry cannot be discarded in its current state.",
        },
    },
)
async def discard_dead_letter_task(
    task_id: uuid.UUID,
    body: DLQDiscardRequest | None = None,
    service: DeadLetterService = Depends(get_dlq_service),
) -> DLQDetailResponse:
    """Explicitly discard an UNRESOLVED dead-letter task atomically."""
    resolved_by = body.resolved_by if body is not None else None
    notes = body.notes if body is not None else None
    try:
        detail = await service.discard_task(
            task_id,
            resolved_by=resolved_by,
            notes=notes,
        )
    except DLQNotFoundError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=str(exc),
        ) from exc
    except DLQDiscardConflictError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=str(exc),
        ) from exc

    return DLQDetailResponse.from_bundle(
        entry=detail.entry,
        task=detail.task,
        attempts=detail.attempts,
        events=detail.events,
    )
