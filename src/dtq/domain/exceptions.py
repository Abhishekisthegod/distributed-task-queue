"""Domain exception hierarchy for explicit failure classification."""

from __future__ import annotations

import uuid

from dtq.domain.enums import TaskStatus


class DTQError(Exception):
    """Base error for all Distributed Task Queue errors."""


class RetryableTaskError(DTQError):
    """Transient failure that should be retried with exponential backoff."""


class NonRetryableTaskError(DTQError):
    """Permanent failure that should bypass retries and go straight to the DLQ."""


class TaskCancelledError(DTQError):
    """Raised when a running task is cancelled cooperatively."""


class TaskPreemptedError(DTQError):
    """Raised when a task is interrupted by graceful worker shutdown."""


class StaleLeaseError(DTQError):
    """Raised when a worker attempts to mutate a task with an outdated lease_token."""


class TaskNotFoundError(DTQError):
    """Raised when a requested task ID does not exist."""

    def __init__(self, task_id: uuid.UUID) -> None:
        self.task_id = task_id
        super().__init__(f"Task '{task_id}' was not found.")


class IdempotencyConflictError(DTQError):
    """Raised when an idempotency key is reused with different request content."""

    def __init__(self, idempotency_key: str, existing_task_id: uuid.UUID) -> None:
        self.idempotency_key = idempotency_key
        self.existing_task_id = existing_task_id
        super().__init__(
            f"Idempotency key '{idempotency_key}' was already used with different request content."
        )


class InvalidTaskTransitionError(DTQError):
    """Raised when a requested task status transition violates the state machine."""

    def __init__(self, current_status: TaskStatus, target_status: TaskStatus) -> None:
        self.current_status = current_status
        self.target_status = target_status
        super().__init__(
            f"Invalid task status transition: '{current_status.value}' -> '{target_status.value}'."
        )


class TaskCancellationConflictError(DTQError):
    """Raised when a task cannot be cancelled directly in its current state."""

    def __init__(
        self,
        task_id: uuid.UUID,
        current_status: TaskStatus,
        reason: str,
    ) -> None:
        self.task_id = task_id
        self.current_status = current_status
        self.reason = reason
        super().__init__(reason)


class DLQNotFoundError(DTQError):
    """Raised when a requested dead-letter task entry does not exist."""

    def __init__(self, task_id: uuid.UUID) -> None:
        self.task_id = task_id
        super().__init__(f"Dead-letter entry for task '{task_id}' was not found.")


class DLQReplayConflictError(DTQError):
    """Raised when a dead-letter task cannot be replayed in its current state."""

    def __init__(self, task_id: uuid.UUID, reason: str) -> None:
        self.task_id = task_id
        self.reason = reason
        super().__init__(reason)


class DLQDiscardConflictError(DTQError):
    """Raised when a dead-letter task cannot be discarded in its current state."""

    def __init__(self, task_id: uuid.UUID, reason: str) -> None:
        self.task_id = task_id
        self.reason = reason
        super().__init__(reason)
