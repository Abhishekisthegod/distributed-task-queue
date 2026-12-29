"""REST API routes for core task management (/api/v1/tasks)."""

from __future__ import annotations

import uuid

from fastapi import APIRouter, Depends, HTTPException, Query, Response, status
from fastapi.responses import JSONResponse

from dtq.api.deps import get_task_service
from dtq.api.schemas.task import (
    SortOrder,
    TaskCancelRequest,
    TaskCreateRequest,
    TaskDetailResponse,
    TaskListResponse,
    TaskResponse,
)
from dtq.domain.enums import TaskPriority, TaskStatus
from dtq.domain.exceptions import (
    IdempotencyConflictError,
    TaskCancellationConflictError,
    TaskNotFoundError,
)
from dtq.observability.logging import request_id_var
from dtq.services.task_service import TaskService

router = APIRouter(prefix="/api/v1/tasks", tags=["tasks"])


@router.post(
    "",
    response_model=TaskResponse,
    status_code=status.HTTP_202_ACCEPTED,
    responses={
        status.HTTP_200_OK: {
            "model": TaskResponse,
            "description": "Idempotent replay returning existing task.",
        },
        status.HTTP_409_CONFLICT: {
            "description": "Idempotency key already used with different request content.",
        },
    },
)
async def create_task(
    body: TaskCreateRequest,
    response: Response,
    service: TaskService = Depends(get_task_service),
) -> TaskResponse | JSONResponse:
    """Submit a new background task durably to PostgreSQL."""
    try:
        submission = await service.create_task(body)
    except IdempotencyConflictError as exc:
        return JSONResponse(
            status_code=status.HTTP_409_CONFLICT,
            content={
                "detail": str(exc),
                "existing_task_id": str(exc.existing_task_id),
                "request_id": request_id_var.get(),
            },
        )

    if submission.replayed:
        response.status_code = status.HTTP_200_OK
        response.headers["X-Idempotent-Replay"] = "true"
    else:
        response.status_code = status.HTTP_202_ACCEPTED

    return TaskResponse.from_orm_task(submission.task)


@router.get(
    "",
    response_model=TaskListResponse,
)
async def list_tasks(
    limit: int = Query(default=20, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
    task_status: TaskStatus | None = Query(default=None, alias="status"),
    priority: TaskPriority | None = Query(default=None),
    task_type: str | None = Query(default=None, min_length=1, max_length=128),
    order: SortOrder = Query(default=SortOrder.DESC),
    service: TaskService = Depends(get_task_service),
) -> TaskListResponse:
    """List tasks with SQL-level pagination, filtering, and deterministic ordering."""
    result = await service.list_tasks(
        limit=limit,
        offset=offset,
        status=task_status,
        priority=priority,
        task_type=task_type,
        order=order,
    )
    return TaskListResponse(
        items=[TaskResponse.from_orm_task(item) for item in result.items],
        total=result.total,
        limit=result.limit,
        offset=result.offset,
        has_more=result.has_more,
    )


@router.get(
    "/{task_id}",
    response_model=TaskDetailResponse,
    responses={status.HTTP_404_NOT_FOUND: {"description": "Task not found."}},
)
async def get_task(
    task_id: uuid.UUID,
    service: TaskService = Depends(get_task_service),
) -> TaskDetailResponse:
    """Retrieve a single task along with its ordered audit event timeline."""
    try:
        detail = await service.get_task(task_id)
    except TaskNotFoundError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=str(exc),
        ) from exc

    return TaskDetailResponse.from_orm_task_and_events(detail.task, detail.events)


@router.post(
    "/{task_id}/cancel",
    response_model=TaskDetailResponse,
    responses={
        status.HTTP_404_NOT_FOUND: {"description": "Task not found."},
        status.HTTP_409_CONFLICT: {
            "description": "Task cannot be cancelled directly in its current state.",
        },
    },
)
async def cancel_task(
    task_id: uuid.UUID,
    body: TaskCancelRequest | None = None,
    service: TaskService = Depends(get_task_service),
) -> TaskDetailResponse:
    """Cancel a task when its status permits lease-safe direct cancellation."""
    reason = body.reason if body is not None else None
    try:
        detail = await service.cancel_task(task_id, reason=reason)
    except TaskNotFoundError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=str(exc),
        ) from exc
    except TaskCancellationConflictError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=str(exc),
        ) from exc

    return TaskDetailResponse.from_orm_task_and_events(detail.task, detail.events)
