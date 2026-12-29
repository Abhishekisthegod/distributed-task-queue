"""Unit tests for TaskRegistry and TaskExecutionContext."""

from __future__ import annotations

import logging
import uuid
from typing import Any

import pytest

from dtq.domain.exceptions import NonRetryableTaskError, TaskPreemptedError
from dtq.tasks.context import TaskExecutionContext
from dtq.tasks.registry import TaskRegistry, UnknownTaskTypeError


def _make_context() -> TaskExecutionContext:
    return TaskExecutionContext(
        task_id=uuid.uuid4(),
        task_type="demo.test",
        attempt_number=1,
        worker_id="worker-1",
        fencing_token=1,
        timeout_seconds=30,
        correlation_id="req-1",
        logger=logging.getLogger("dtq.test"),
    )


def test_register_async_and_sync_handlers() -> None:
    registry = TaskRegistry()

    @registry.task(name="email.send", default_timeout_seconds=15, description="Send email")
    async def send_email(payload: dict[str, Any], ctx: TaskExecutionContext) -> dict[str, Any]:
        return {"sent": True}

    @registry.task(name="report.generate")
    def generate_report(payload: dict[str, Any], ctx: TaskExecutionContext) -> dict[str, Any]:
        return {"ok": True}

    email_def = registry.get("email.send")
    assert email_def.is_async is True
    assert email_def.default_timeout_seconds == 15
    assert email_def.description == "Send email"
    assert email_def.handler is send_email

    report_def = registry.get("report.generate")
    assert report_def.is_async is False
    assert report_def.default_timeout_seconds is None
    assert report_def.handler is generate_report

    assert [d.name for d in registry.list_registered()] == ["email.send", "report.generate"]


def test_duplicate_and_invalid_names_rejected() -> None:
    registry = TaskRegistry()

    def noop(payload: dict[str, Any], ctx: TaskExecutionContext) -> dict[str, Any]:
        return {}

    registry.register("valid.task-1", noop)
    with pytest.raises(ValueError, match="already registered"):
        registry.register("valid.task-1", noop)

    for bad_name in ("", "   ", "bad name!", ".leading-dot", "a" * 129):
        with pytest.raises(ValueError, match="Invalid task_type"):
            registry.register(bad_name, noop)

    with pytest.raises(ValueError, match="default_timeout_seconds"):
        registry.register("bad.timeout", noop, default_timeout_seconds=0)

    with pytest.raises(ValueError, match="default_timeout_seconds"):
        registry.register("bool.timeout", noop, default_timeout_seconds=True)


def test_unknown_task_type_is_non_retryable() -> None:
    registry = TaskRegistry()
    with pytest.raises(UnknownTaskTypeError) as exc_info:
        registry.get("missing.handler")
    assert isinstance(exc_info.value, NonRetryableTaskError)


def test_execution_context_cooperative_cancellation() -> None:
    ctx = _make_context()
    assert ctx.is_cancelled is False
    ctx.raise_if_cancelled()

    ctx.cancel_event.set()
    assert ctx.is_cancelled is True
    with pytest.raises(TaskPreemptedError, match="shutting down"):
        ctx.raise_if_cancelled("shutting down")
