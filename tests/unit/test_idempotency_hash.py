"""Unit tests for canonical SHA-256 idempotency fingerprinting."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta, timezone

import pytest

from dtq.domain.enums import TaskPriority
from dtq.domain.idempotency import compute_task_request_hash


def test_hash_ignores_payload_key_order() -> None:
    h1 = compute_task_request_hash(
        task_type="email.send",
        payload={"a": 1, "b": {"y": 2, "x": 3}},
        priority=TaskPriority.HIGH,
        scheduled_at=None,
        max_retries=3,
        base_backoff_seconds=2.0,
        timeout_seconds=300,
    )
    h2 = compute_task_request_hash(
        task_type="email.send",
        payload={"b": {"x": 3, "y": 2}, "a": 1},
        priority=TaskPriority.HIGH,
        scheduled_at=None,
        max_retries=3,
        base_backoff_seconds=2.0,
        timeout_seconds=300,
    )
    assert h1 == h2
    assert len(h1) == 64


def test_hash_normalizes_equivalent_timezone_offsets() -> None:
    utc_dt = datetime(2026, 12, 29, 10, 0, 0, tzinfo=UTC)
    ist_dt = utc_dt.astimezone(timezone(timedelta(hours=5, minutes=30)))

    h_utc = compute_task_request_hash(
        task_type="report.build",
        payload={"id": 1},
        priority=TaskPriority.MEDIUM,
        scheduled_at=utc_dt,
        max_retries=3,
        base_backoff_seconds=2.0,
        timeout_seconds=300,
    )
    h_ist = compute_task_request_hash(
        task_type="report.build",
        payload={"id": 1},
        priority=TaskPriority.MEDIUM,
        scheduled_at=ist_dt,
        max_retries=3,
        base_backoff_seconds=2.0,
        timeout_seconds=300,
    )
    assert h_utc == h_ist


@pytest.mark.parametrize(
    "override",
    [
        {"task_type": "other.task"},
        {"payload": {"id": 2}},
        {"priority": TaskPriority.LOW},
        {"scheduled_at": datetime(2026, 12, 30, 10, 0, 0, tzinfo=UTC)},
        {"max_retries": 5},
        {"base_backoff_seconds": 4.0},
        {"timeout_seconds": 60},
    ],
)
def test_hash_changes_when_any_request_field_differs(override: dict[str, object]) -> None:
    base_kwargs: dict[str, object] = {
        "task_type": "report.build",
        "payload": {"id": 1},
        "priority": TaskPriority.MEDIUM,
        "scheduled_at": None,
        "max_retries": 3,
        "base_backoff_seconds": 2.0,
        "timeout_seconds": 300,
    }
    h_base = compute_task_request_hash(**base_kwargs)  # type: ignore[arg-type]
    h_mod = compute_task_request_hash(**{**base_kwargs, **override})  # type: ignore[arg-type]
    assert h_base != h_mod


def test_hash_rejects_naive_scheduled_at() -> None:
    with pytest.raises(ValueError, match="timezone-aware"):
        compute_task_request_hash(
            task_type="report.build",
            payload={},
            priority=TaskPriority.MEDIUM,
            scheduled_at=datetime(2026, 12, 29, 10, 0, 0),
            max_retries=3,
            base_backoff_seconds=2.0,
            timeout_seconds=300,
        )
