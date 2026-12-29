"""Deterministic fixture tasks for retry, failure, timeout, and shutdown testing."""

from __future__ import annotations

import asyncio
import time
from typing import Any

from dtq.domain.exceptions import NonRetryableTaskError, RetryableTaskError
from dtq.tasks.context import TaskExecutionContext
from dtq.tasks.registry import TaskRegistry

_CHECKPOINT_INTERVAL_SECONDS = 0.05


async def retryable_fail(payload: dict[str, Any], ctx: TaskExecutionContext) -> dict[str, Any]:
    message = str(payload.get("message", "Simulated retryable failure."))
    raise RetryableTaskError(message)


async def non_retryable_fail(payload: dict[str, Any], ctx: TaskExecutionContext) -> dict[str, Any]:
    message = str(payload.get("message", "Simulated non-retryable failure."))
    raise NonRetryableTaskError(message)


async def async_sleep(payload: dict[str, Any], ctx: TaskExecutionContext) -> dict[str, Any]:
    seconds = float(payload.get("seconds", 1.0))
    if seconds < 0:
        raise NonRetryableTaskError("demo.sleep 'seconds' must be >= 0.")
    await asyncio.sleep(seconds)
    return {"slept_seconds": seconds, "task_id": str(ctx.task_id)}


async def demo_timeout(payload: dict[str, Any], ctx: TaskExecutionContext) -> dict[str, Any]:
    seconds = float(payload.get("seconds", ctx.timeout_seconds + 5.0))
    if seconds < 0:
        raise NonRetryableTaskError("demo.timeout 'seconds' must be >= 0.")
    await asyncio.sleep(seconds)
    return {"slept_seconds": seconds, "task_id": str(ctx.task_id)}


def sync_sleep(payload: dict[str, Any], ctx: TaskExecutionContext) -> dict[str, Any]:
    """Blocking sync sleep supporting cooperative and non-cooperative test modes."""
    seconds = float(payload.get("seconds", 1.0))
    if seconds < 0:
        raise NonRetryableTaskError("demo.sync_sleep 'seconds' must be >= 0.")

    cooperative = bool(payload.get("cooperative", True))
    if not cooperative:
        # Deliberately ignores ctx.cancel_event to test stuck-thread fault handling.
        time.sleep(seconds)
        return {"slept_seconds": seconds, "cooperative": False, "task_id": str(ctx.task_id)}

    deadline = time.monotonic() + seconds
    while True:
        ctx.raise_if_cancelled("demo.sync_sleep cancelled cooperatively.")
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        time.sleep(min(_CHECKPOINT_INTERVAL_SECONDS, remaining))

    return {"slept_seconds": seconds, "cooperative": True, "task_id": str(ctx.task_id)}


def register(registry: TaskRegistry) -> None:
    registry.register("demo.retryable_fail", retryable_fail, description="Always raises retryable.")
    registry.register(
        "demo.non_retryable_fail",
        non_retryable_fail,
        description="Always raises non-retryable.",
    )
    registry.register("demo.sleep", async_sleep, description="Cooperative async sleep fixture.")
    registry.register(
        "demo.timeout",
        demo_timeout,
        description="Async sleep exceeding timeout fixture.",
    )
    registry.register(
        "demo.sync_sleep",
        sync_sleep,
        description="Blocking sync sleep fixture (cooperative or non-cooperative).",
    )
