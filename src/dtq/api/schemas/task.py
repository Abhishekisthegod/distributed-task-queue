"""Pydantic v2 request and response schemas for Task Management APIs."""

from __future__ import annotations

import json
import re
import uuid
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator

from dtq.db.models import Task, TaskEvent
from dtq.domain.enums import TaskEventType, TaskPriority, TaskStatus

MAX_PAYLOAD_BYTES = 64 * 1024  # 64 KiB serialized UTF-8 limit
TASK_TYPE_PATTERN = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9._:-]*$")


class SortOrder(StrEnum):
    """Sort ordering for task list queries."""

    ASC = "asc"
    DESC = "desc"


class TaskCreateRequest(BaseModel):
    """Input schema for POST /api/v1/tasks."""

    model_config = ConfigDict(extra="forbid")

    task_type: str = Field(min_length=1, max_length=128)
    payload: dict[str, Any] = Field(default_factory=dict)
    priority: TaskPriority = TaskPriority.MEDIUM
    scheduled_at: datetime | None = None
    idempotency_key: str | None = Field(default=None, min_length=1, max_length=255)
    max_retries: int | None = Field(default=None, ge=0, le=20)
    base_backoff_seconds: float | None = Field(default=None, gt=0, allow_inf_nan=False)
    timeout_seconds: int | None = Field(default=None, ge=1)

    @field_validator("task_type")
    @classmethod
    def validate_task_type(cls, value: str) -> str:
        stripped = value.strip()
        if not stripped or not TASK_TYPE_PATTERN.match(stripped):
            raise ValueError(
                "task_type must start with an alphanumeric character and contain only "
                "alphanumeric characters, '.', '_', ':', or '-'."
            )
        return stripped

    @field_validator("payload")
    @classmethod
    def validate_payload_json(cls, value: dict[str, Any]) -> dict[str, Any]:
        try:
            encoded = json.dumps(value, allow_nan=False, ensure_ascii=False).encode("utf-8")
        except (TypeError, ValueError) as exc:
            raise ValueError(f"payload must contain only valid finite JSON values: {exc}") from exc
        if len(encoded) > MAX_PAYLOAD_BYTES:
            raise ValueError(
                f"payload serialized size ({len(encoded)} bytes) exceeds "
                f"limit of {MAX_PAYLOAD_BYTES} bytes."
            )
        return value

    @field_validator("scheduled_at")
    @classmethod
    def validate_scheduled_at_tz_aware(cls, value: datetime | None) -> datetime | None:
        if value is None:
            return None
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("scheduled_at must be a timezone-aware ISO-8601 timestamp.")
        # Past timezone-aware timestamps are accepted and normalized to UTC
        # (treated as immediately eligible for execution).
        return value.astimezone(UTC)

    @field_validator("idempotency_key")
    @classmethod
    def validate_idempotency_key(cls, value: str | None) -> str | None:
        if value is None:
            return None
        stripped = value.strip()
        if not stripped:
            raise ValueError("idempotency_key must not be blank or whitespace only.")
        return stripped


class TaskCancelRequest(BaseModel):
    """Optional input body for POST /api/v1/tasks/{task_id}/cancel."""

    model_config = ConfigDict(extra="forbid")

    reason: str | None = Field(default=None, max_length=500)

    @field_validator("reason")
    @classmethod
    def normalize_reason(cls, value: str | None) -> str | None:
        if value is None:
            return None
        stripped = value.strip()
        return stripped or None


class TaskEventResponse(BaseModel):
    """Public representation of a task audit event."""

    model_config = ConfigDict(from_attributes=True)

    id: int
    event_type: TaskEventType
    worker_id: str | None
    metadata: dict[str, Any] | None
    created_at: datetime

    @classmethod
    def from_orm_event(cls, event: TaskEvent) -> TaskEventResponse:
        return cls(
            id=event.id,
            event_type=TaskEventType(event.event_type),
            worker_id=event.worker_id,
            metadata=event.metadata_,
            created_at=_ensure_utc(event.created_at),
        )


class TaskResponse(BaseModel):
    """Public representation of a task (excludes internal lease_token and request_hash)."""

    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    task_type: str
    payload: dict[str, Any]
    priority: TaskPriority
    status: TaskStatus
    idempotency_key: str | None
    max_retries: int
    retry_count: int
    current_attempt: int
    base_backoff_seconds: float
    timeout_seconds: int
    scheduled_at: datetime | None
    next_run_at: datetime | None
    enqueued_at: datetime | None
    started_at: datetime | None
    completed_at: datetime | None
    assigned_worker_id: str | None
    result: dict[str, Any] | None
    error_type: str | None
    error_message: str | None
    correlation_id: str | None
    created_at: datetime
    updated_at: datetime

    @classmethod
    def from_orm_task(cls, task: Task) -> TaskResponse:
        return cls(
            id=task.id,
            task_type=task.task_type,
            payload=task.payload,
            priority=TaskPriority(task.priority),
            status=TaskStatus(task.status),
            idempotency_key=task.idempotency_key,
            max_retries=task.max_retries,
            retry_count=task.retry_count,
            current_attempt=task.current_attempt,
            base_backoff_seconds=task.base_backoff_seconds,
            timeout_seconds=task.timeout_seconds,
            scheduled_at=_ensure_utc_opt(task.scheduled_at),
            next_run_at=_ensure_utc_opt(task.next_run_at),
            enqueued_at=_ensure_utc_opt(task.enqueued_at),
            started_at=_ensure_utc_opt(task.started_at),
            completed_at=_ensure_utc_opt(task.completed_at),
            assigned_worker_id=task.assigned_worker_id,
            result=task.result,
            error_type=task.error_type,
            error_message=task.error_message,
            correlation_id=task.correlation_id,
            created_at=_ensure_utc(task.created_at),
            updated_at=_ensure_utc(task.updated_at),
        )


class TaskDetailResponse(TaskResponse):
    """Detailed task representation including ordered audit event history."""

    events: list[TaskEventResponse]

    @classmethod
    def from_orm_task_and_events(
        cls,
        task: Task,
        events: list[TaskEvent],
    ) -> TaskDetailResponse:
        base = TaskResponse.from_orm_task(task)
        return cls(
            **base.model_dump(),
            events=[TaskEventResponse.from_orm_event(event) for event in events],
        )


class TaskListResponse(BaseModel):
    """Paginated list of tasks with query metadata."""

    items: list[TaskResponse]
    total: int
    limit: int
    offset: int
    has_more: bool


def _ensure_utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def _ensure_utc_opt(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    return _ensure_utc(value)
