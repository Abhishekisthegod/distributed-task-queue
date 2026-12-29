"""Simulated blocking synchronous report generation task (cooperative cancellation)."""

from __future__ import annotations

import time
from typing import Any

from dtq.domain.exceptions import NonRetryableTaskError
from dtq.tasks.context import TaskExecutionContext
from dtq.tasks.registry import TaskRegistry

_CHECKPOINT_INTERVAL_SECONDS = 0.05


def generate_report(payload: dict[str, Any], ctx: TaskExecutionContext) -> dict[str, Any]:
    """Simulate CPU/blocking report generation in a thread with cooperative checkpoints."""
    report_name = payload.get("report_name")
    if not isinstance(report_name, str) or not report_name.strip():
        raise NonRetryableTaskError("report.generate requires a non-empty 'report_name'.")

    duration_seconds = float(payload.get("duration_seconds", 0.0))
    if duration_seconds < 0:
        raise NonRetryableTaskError("report.generate 'duration_seconds' must be >= 0.")

    rows = int(payload.get("rows", 100))
    if rows < 0:
        raise NonRetryableTaskError("report.generate 'rows' must be >= 0.")

    deadline = time.monotonic() + duration_seconds
    while True:
        ctx.raise_if_cancelled("report.generate cancelled cooperatively.")
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        time.sleep(min(_CHECKPOINT_INTERVAL_SECONDS, remaining))

    return {
        "report_name": report_name.strip(),
        "rows_processed": rows,
        "task_id": str(ctx.task_id),
    }


def register(registry: TaskRegistry) -> None:
    registry.register(
        "report.generate",
        generate_report,
        default_timeout_seconds=120,
        description="Simulated blocking sync report generator (cooperative cancel_event).",
    )
