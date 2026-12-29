"""Simulated async email delivery task (no external SMTP calls)."""

from __future__ import annotations

import asyncio
from typing import Any

from dtq.domain.exceptions import NonRetryableTaskError, RetryableTaskError
from dtq.tasks.context import TaskExecutionContext
from dtq.tasks.registry import TaskRegistry


async def send_email(payload: dict[str, Any], ctx: TaskExecutionContext) -> dict[str, Any]:
    """Simulate sending an email deterministically with optional delay/error flags."""
    recipient = payload.get("to")
    if not isinstance(recipient, str) or not recipient.strip() or "@" not in recipient:
        raise NonRetryableTaskError("email.send requires a valid 'to' email address.")

    delay_seconds = float(payload.get("delay_seconds", 0.0))
    if delay_seconds < 0:
        raise NonRetryableTaskError("email.send 'delay_seconds' must be >= 0.")

    if delay_seconds > 0:
        await asyncio.sleep(delay_seconds)

    if payload.get("fail_retryable") is True:
        raise RetryableTaskError(f"Simulated transient SMTP error for '{recipient}'.")

    return {
        "delivered": True,
        "to": recipient.strip(),
        "subject": str(payload.get("subject", "")),
        "task_id": str(ctx.task_id),
    }


def register(registry: TaskRegistry) -> None:
    registry.register(
        "email.send",
        send_email,
        default_timeout_seconds=60,
        description="Simulated async email delivery (no network calls).",
    )
