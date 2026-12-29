"""Simulated, deterministic built-in task handlers (no external network calls)."""

from __future__ import annotations

from dtq.tasks.builtin import email_tasks, failing_tasks, report_tasks, webhook_tasks
from dtq.tasks.registry import TaskRegistry


def load_builtin_tasks(registry: TaskRegistry | None = None) -> TaskRegistry:
    """Register all built-in demonstration and test-fixture task handlers."""
    target = registry if registry is not None else TaskRegistry()
    email_tasks.register(target)
    report_tasks.register(target)
    webhook_tasks.register(target)
    failing_tasks.register(target)
    return target
