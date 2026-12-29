"""Execution context passed to registered task handlers."""

from __future__ import annotations

import logging
import threading
import uuid
from dataclasses import dataclass, field

from dtq.domain.exceptions import TaskPreemptedError


@dataclass(frozen=True)
class TaskExecutionContext:
    """Immutable metadata and cooperative cancellation hook for a running task attempt.

    Synchronous handlers running in a worker thread pool must check
    ``cancel_event`` (or call ``raise_if_cancelled()``) at safe checkpoints
    because cancelling the awaiting asyncio task cannot terminate an OS thread.
    """

    task_id: uuid.UUID
    task_type: str
    attempt_number: int
    worker_id: str
    fencing_token: int
    timeout_seconds: int
    correlation_id: str | None
    logger: logging.Logger
    cancel_event: threading.Event = field(default_factory=threading.Event)

    @property
    def is_cancelled(self) -> bool:
        return self.cancel_event.is_set()

    def raise_if_cancelled(self, message: str = "Task cancelled cooperatively.") -> None:
        """Raise TaskPreemptedError when cooperative cancellation has been requested."""
        if self.cancel_event.is_set():
            raise TaskPreemptedError(message)
