"""Simulated async webhook delivery task (no external HTTP calls)."""

from __future__ import annotations

import asyncio
from typing import Any

from dtq.domain.exceptions import NonRetryableTaskError, RetryableTaskError
from dtq.tasks.context import TaskExecutionContext
from dtq.tasks.registry import TaskRegistry


async def deliver_webhook(payload: dict[str, Any], ctx: TaskExecutionContext) -> dict[str, Any]:
    """Simulate webhook delivery with deterministic status-code error classification."""
    url = payload.get("url")
    if not isinstance(url, str) or not (url.startswith("http://") or url.startswith("https://")):
        raise NonRetryableTaskError("webhook.deliver requires an http:// or https:// 'url'.")

    delay_seconds = float(payload.get("delay_seconds", 0.0))
    if delay_seconds < 0:
        raise NonRetryableTaskError("webhook.deliver 'delay_seconds' must be >= 0.")

    if delay_seconds > 0:
        await asyncio.sleep(delay_seconds)

    status_code = int(payload.get("simulated_status_code", 200))
    if 400 <= status_code < 500:
        raise NonRetryableTaskError(f"Simulated permanent webhook HTTP {status_code} for '{url}'.")
    if status_code >= 500:
        raise RetryableTaskError(f"Simulated transient webhook HTTP {status_code} for '{url}'.")

    return {
        "delivered": True,
        "url": url,
        "status_code": status_code,
        "task_id": str(ctx.task_id),
    }


def register(registry: TaskRegistry) -> None:
    registry.register(
        "webhook.deliver",
        deliver_webhook,
        default_timeout_seconds=60,
        description="Simulated async webhook delivery (no external HTTP calls).",
    )
