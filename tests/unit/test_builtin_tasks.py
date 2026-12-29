"""Unit tests for built-in deterministic task handlers (no external network calls)."""

from __future__ import annotations

import logging
import uuid

import pytest

from dtq.domain.exceptions import (
    NonRetryableTaskError,
    RetryableTaskError,
    TaskPreemptedError,
)
from dtq.tasks.builtin import load_builtin_tasks
from dtq.tasks.context import TaskExecutionContext


def _ctx(task_type: str, *, timeout_seconds: int = 5) -> TaskExecutionContext:
    return TaskExecutionContext(
        task_id=uuid.uuid4(),
        task_type=task_type,
        attempt_number=1,
        worker_id="worker-test",
        fencing_token=1,
        timeout_seconds=timeout_seconds,
        correlation_id="corr-1",
        logger=logging.getLogger("dtq.test"),
    )


def test_load_builtin_tasks_registers_all_handlers() -> None:
    registry = load_builtin_tasks()
    names = [d.name for d in registry.list_registered()]
    assert names == [
        "demo.non_retryable_fail",
        "demo.retryable_fail",
        "demo.sleep",
        "demo.sync_sleep",
        "demo.timeout",
        "email.send",
        "report.generate",
        "webhook.deliver",
    ]
    assert registry.get("report.generate").is_async is False
    assert registry.get("demo.sync_sleep").is_async is False
    assert registry.get("email.send").is_async is True
    assert registry.get("webhook.deliver").is_async is True


async def test_email_send_success_validation_and_retryable_failure() -> None:
    registry = load_builtin_tasks()
    handler = registry.get("email.send").handler
    ctx = _ctx("email.send")

    res = await handler({"to": "user@example.com", "subject": "Hi"}, ctx)
    assert res["delivered"] is True
    assert res["to"] == "user@example.com"
    assert res["task_id"] == str(ctx.task_id)

    with pytest.raises(NonRetryableTaskError):
        await handler({"to": "not-an-email"}, ctx)

    with pytest.raises(RetryableTaskError):
        await handler({"to": "user@example.com", "fail_retryable": True}, ctx)


async def test_webhook_deliver_status_code_classification() -> None:
    registry = load_builtin_tasks()
    handler = registry.get("webhook.deliver").handler
    ctx = _ctx("webhook.deliver")

    ok = await handler({"url": "https://example.invalid/hook", "simulated_status_code": 200}, ctx)
    assert ok["delivered"] is True

    with pytest.raises(NonRetryableTaskError):
        await handler({"url": "ftp://invalid"}, ctx)

    with pytest.raises(NonRetryableTaskError):
        await handler({"url": "https://example.invalid/hook", "simulated_status_code": 400}, ctx)

    with pytest.raises(RetryableTaskError):
        await handler({"url": "https://example.invalid/hook", "simulated_status_code": 503}, ctx)


def test_report_generate_and_sync_sleep_cooperative_cancellation() -> None:
    registry = load_builtin_tasks()
    report_handler = registry.get("report.generate").handler
    ctx = _ctx("report.generate")

    done = report_handler({"report_name": "q4", "rows": 42, "duration_seconds": 0.01}, ctx)
    assert done["report_name"] == "q4"
    assert done["rows_processed"] == 42

    with pytest.raises(NonRetryableTaskError):
        report_handler({"report_name": "  "}, ctx)

    ctx_cancel = _ctx("demo.sync_sleep")
    ctx_cancel.cancel_event.set()
    sync_sleep_handler = registry.get("demo.sync_sleep").handler
    with pytest.raises(TaskPreemptedError):
        sync_sleep_handler({"seconds": 5.0, "cooperative": True}, ctx_cancel)

    # Non-cooperative mode intentionally ignores cancel_event.
    ctx_noncoop = _ctx("demo.sync_sleep")
    ctx_noncoop.cancel_event.set()
    out = sync_sleep_handler({"seconds": 0.01, "cooperative": False}, ctx_noncoop)
    assert out["cooperative"] is False


async def test_demo_failure_and_sleep_handlers() -> None:
    registry = load_builtin_tasks()
    with pytest.raises(RetryableTaskError):
        await registry.get("demo.retryable_fail").handler({}, _ctx("demo.retryable_fail"))
    with pytest.raises(NonRetryableTaskError):
        await registry.get("demo.non_retryable_fail").handler({}, _ctx("demo.non_retryable_fail"))
    res = await registry.get("demo.sleep").handler({"seconds": 0.01}, _ctx("demo.sleep"))
    assert res["slept_seconds"] == 0.01
