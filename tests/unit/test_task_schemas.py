"""Unit tests for Task Management Pydantic v2 request schemas."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta, timezone

import pytest
from pydantic import ValidationError

from dtq.api.schemas.task import MAX_PAYLOAD_BYTES, TaskCreateRequest
from dtq.domain.enums import TaskPriority


def test_valid_task_create_request_defaults() -> None:
    req = TaskCreateRequest(task_type="  email.send  ")
    assert req.task_type == "email.send"
    assert req.payload == {}
    assert req.priority is TaskPriority.MEDIUM
    assert req.scheduled_at is None
    assert req.idempotency_key is None


def test_past_scheduled_at_is_accepted_and_normalized_to_utc() -> None:
    ist = timezone(timedelta(hours=5, minutes=30))
    past_ist = datetime(2020, 1, 1, 5, 30, 0, tzinfo=ist)
    req = TaskCreateRequest(task_type="email.send", scheduled_at=past_ist)
    assert req.scheduled_at == datetime(2020, 1, 1, 0, 0, 0, tzinfo=UTC)
    assert req.scheduled_at is not None
    assert req.scheduled_at.tzinfo is UTC


def test_naive_scheduled_at_rejected() -> None:
    with pytest.raises(ValidationError, match="timezone-aware"):
        TaskCreateRequest(
            task_type="email.send",
            scheduled_at=datetime(2026, 12, 29, 10, 0, 0),
        )


def test_invalid_priority_rejected() -> None:
    with pytest.raises(ValidationError):
        TaskCreateRequest(task_type="email.send", priority="URGENT")  # type: ignore[arg-type]


def test_invalid_task_type_rejected() -> None:
    with pytest.raises(ValidationError):
        TaskCreateRequest(task_type="invalid task with spaces!")
    with pytest.raises(ValidationError):
        TaskCreateRequest(task_type="   ")


def test_blank_idempotency_key_rejected() -> None:
    with pytest.raises(ValidationError, match="blank"):
        TaskCreateRequest(task_type="email.send", idempotency_key="   ")


def test_non_finite_and_oversized_payload_rejected() -> None:
    with pytest.raises(ValidationError, match="finite JSON"):
        TaskCreateRequest(task_type="email.send", payload={"x": float("nan")})

    with pytest.raises(ValidationError, match="exceeds"):
        TaskCreateRequest(task_type="email.send", payload={"blob": "a" * MAX_PAYLOAD_BYTES})
