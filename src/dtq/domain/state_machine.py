"""Task lifecycle state machine and legal transition guards."""

from __future__ import annotations

from dtq.domain.enums import TaskStatus
from dtq.domain.exceptions import InvalidTaskTransitionError

ALLOWED_TRANSITIONS: dict[TaskStatus, frozenset[TaskStatus]] = {
    TaskStatus.PENDING: frozenset(
        {
            TaskStatus.QUEUED,
            # Permitted strictly for fenced worker lease acquisition when TX 2
            # mark_enqueued lagged behind Redis enqueue.
            TaskStatus.RUNNING,
            TaskStatus.CANCELLED,
        }
    ),
    TaskStatus.QUEUED: frozenset({TaskStatus.RUNNING, TaskStatus.CANCELLED}),
    TaskStatus.RUNNING: frozenset(
        {
            TaskStatus.SUCCEEDED,
            TaskStatus.RETRYING,
            TaskStatus.QUEUED,       # Graceful shutdown preemption (no retry consumed)
            TaskStatus.DEAD_LETTER,
            TaskStatus.CANCELLED,    # Requires matching lease_token (worker-side, Phase 3+)
        }
    ),
    TaskStatus.RETRYING: frozenset({TaskStatus.QUEUED, TaskStatus.CANCELLED}),
    TaskStatus.DEAD_LETTER: frozenset({TaskStatus.QUEUED}),  # Operator DLQ replay
    TaskStatus.SUCCEEDED: frozenset(),
    TaskStatus.CANCELLED: frozenset(),
}

# Statuses that can be cancelled directly by the API without holding a worker lease.
# RUNNING tasks hold an active lease and require worker-side cooperative cancellation.
DIRECT_CANCELLABLE_STATUSES: frozenset[TaskStatus] = frozenset(
    {
        TaskStatus.PENDING,
        TaskStatus.QUEUED,
        TaskStatus.RETRYING,
    }
)

TERMINAL_STATUSES: frozenset[TaskStatus] = frozenset(
    {
        TaskStatus.SUCCEEDED,
        TaskStatus.CANCELLED,
    }
)


def can_transition(current: TaskStatus, target: TaskStatus) -> bool:
    """Return True if transitioning from current to target is permitted."""
    return target in ALLOWED_TRANSITIONS.get(current, frozenset())


def assert_transition(current: TaskStatus, target: TaskStatus) -> None:
    """Raise InvalidTaskTransitionError if transition is not permitted."""
    if not can_transition(current, target):
        raise InvalidTaskTransitionError(current, target)
