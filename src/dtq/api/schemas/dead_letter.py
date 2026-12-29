"""Pydantic v2 request and response schemas for Dead Letter Queue APIs."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator

from dtq.api.schemas.task import TaskEventResponse, TaskResponse
from dtq.db.models import DeadLetterTask, Task, TaskAttempt, TaskEvent
from dtq.domain.enums import AttemptStatus, DLQStatus, FailureReason, TaskPriority


def _ensure_utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def _ensure_utc_opt(value: datetime | None) -> datetime | None:
    return _ensure_utc(value) if value is not None else None


class DLQReplayRequest(BaseModel):
    """Optional input body for POST /api/v1/dead-letter-tasks/{task_id}/replay."""

    model_config = ConfigDict(extra="forbid")

    resolved_by: str | None = Field(default=None, max_length=128)
    notes: str | None = Field(default=None, max_length=1000)

    @field_validator("resolved_by", "notes")
    @classmethod
    def normalize_blank(cls, value: str | None) -> str | None:
        if value is None:
            return None
        stripped = value.strip()
        return stripped or None


class DLQDiscardRequest(BaseModel):
    """Optional input body for POST /api/v1/dead-letter-tasks/{task_id}/discard."""

    model_config = ConfigDict(extra="forbid")

    resolved_by: str | None = Field(default=None, max_length=128)
    notes: str | None = Field(default=None, max_length=1000)

    @field_validator("resolved_by", "notes")
    @classmethod
    def normalize_blank(cls, value: str | None) -> str | None:
        if value is None:
            return None
        stripped = value.strip()
        return stripped or None


class DLQAttemptResponse(BaseModel):
    """Public attempt history record (excludes internal lease_token)."""

    model_config = ConfigDict(from_attributes=True)

    attempt_number: int
    worker_id: str | None
    status: AttemptStatus
    started_at: datetime
    finished_at: datetime | None
    duration_ms: int | None
    error_type: str | None
    error_message: str | None
    is_retryable: bool | None

    @classmethod
    def from_orm_attempt(cls, attempt: TaskAttempt) -> DLQAttemptResponse:
        return cls(
            attempt_number=attempt.attempt_number,
            worker_id=attempt.worker_id,
            status=AttemptStatus(attempt.status),
            started_at=_ensure_utc(attempt.started_at),
            finished_at=_ensure_utc_opt(attempt.finished_at),
            duration_ms=attempt.duration_ms,
            error_type=attempt.error_type,
            error_message=attempt.error_message,
            is_retryable=attempt.is_retryable,
        )


class DLQEntryResponse(BaseModel):
    """Public summary of a dead-letter entry."""

    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    task_id: uuid.UUID
    task_type: str
    priority: TaskPriority
    payload: dict[str, Any]
    failure_reason: FailureReason
    last_error_type: str | None
    last_error_message: str | None
    last_error_traceback: str | None
    total_attempts: int
    replay_count: int
    dlq_status: DLQStatus
    failed_at: datetime
    resolved_at: datetime | None
    resolved_by: str | None
    notes: str | None

    @classmethod
    def from_orm_entry(cls, entry: DeadLetterTask) -> DLQEntryResponse:
        return cls(
            id=entry.id,
            task_id=entry.task_id,
            task_type=entry.task_type,
            priority=TaskPriority(entry.priority),
            payload=entry.payload,
            failure_reason=FailureReason(entry.failure_reason),
            last_error_type=entry.last_error_type,
            last_error_message=entry.last_error_message,
            last_error_traceback=entry.last_error_traceback,
            total_attempts=entry.total_attempts,
            replay_count=entry.replay_count,
            dlq_status=DLQStatus(entry.dlq_status),
            failed_at=_ensure_utc(entry.failed_at),
            resolved_at=_ensure_utc_opt(entry.resolved_at),
            resolved_by=entry.resolved_by,
            notes=entry.notes,
        )


class DLQDetailResponse(DLQEntryResponse):
    """Detailed DLQ entry including task summary, attempt history, and events."""

    task: TaskResponse
    attempts: list[DLQAttemptResponse]
    events: list[TaskEventResponse]

    @classmethod
    def from_bundle(
        cls,
        *,
        entry: DeadLetterTask,
        task: Task,
        attempts: list[TaskAttempt],
        events: list[TaskEvent],
    ) -> DLQDetailResponse:
        base = DLQEntryResponse.from_orm_entry(entry)
        return cls(
            **base.model_dump(),
            task=TaskResponse.from_orm_task(task),
            attempts=[DLQAttemptResponse.from_orm_attempt(a) for a in attempts],
            events=[TaskEventResponse.from_orm_event(e) for e in events],
        )


class DLQListResponse(BaseModel):
    """Paginated list of dead-letter entries."""

    items: list[DLQEntryResponse]
    total: int
    limit: int
    offset: int
    has_more: bool
