"""Domain enumerations shared across ORM models, broker, and API schemas."""

from enum import StrEnum


class TaskPriority(StrEnum):
    """Supported execution priority levels."""

    HIGH = "HIGH"
    MEDIUM = "MEDIUM"
    LOW = "LOW"


class TaskStatus(StrEnum):
    """Lifecycle states of a task in PostgreSQL."""

    PENDING = "PENDING"          # Committed to DB, not yet enqueued to Redis
    QUEUED = "QUEUED"            # Present in Redis priority queue awaiting claim
    RUNNING = "RUNNING"          # Claimed by a worker with an active lease_token
    RETRYING = "RETRYING"        # Waiting in delayed queue for next attempt
    SUCCEEDED = "SUCCEEDED"      # Terminal success state
    DEAD_LETTER = "DEAD_LETTER"  # Permanently failed; escalated to DLQ
    CANCELLED = "CANCELLED"      # Cancelled by operator/client


class AttemptStatus(StrEnum):
    """Outcome state of a single task execution attempt."""

    RUNNING = "RUNNING"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    TIMED_OUT = "TIMED_OUT"
    LEASE_EXPIRED = "LEASE_EXPIRED"
    PREEMPTED = "PREEMPTED"      # Graceful shutdown re-queue (no retry consumed)
    CANCELLED = "CANCELLED"


class WorkerStatus(StrEnum):
    """Operational state of a worker process."""

    STARTING = "STARTING"
    ACTIVE = "ACTIVE"
    DRAINING = "DRAINING"
    STOPPED = "STOPPED"
    UNHEALTHY = "UNHEALTHY"


class DLQStatus(StrEnum):
    """Operator triage state for dead-lettered tasks."""

    UNRESOLVED = "UNRESOLVED"
    REPLAYED = "REPLAYED"
    DISCARDED = "DISCARDED"


class FailureReason(StrEnum):
    """Categorized root cause for DLQ escalation."""

    MAX_RETRIES_EXCEEDED = "MAX_RETRIES_EXCEEDED"
    NON_RETRYABLE_ERROR = "NON_RETRYABLE_ERROR"
    POISON_PILL = "POISON_PILL"
    TIMEOUT_EXHAUSTED = "TIMEOUT_EXHAUSTED"


class TaskEventType(StrEnum):
    """Audit event types recorded in task_events."""

    CREATED = "CREATED"
    ENQUEUED = "ENQUEUED"
    CLAIMED = "CLAIMED"
    STARTED = "STARTED"
    RETRY_SCHEDULED = "RETRY_SCHEDULED"
    PREEMPTED = "PREEMPTED"
    LEASE_EXPIRED = "LEASE_EXPIRED"
    STALE_WRITE_REJECTED = "STALE_WRITE_REJECTED"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    MOVED_TO_DLQ = "MOVED_TO_DLQ"
    REPLAYED = "REPLAYED"
    DISCARDED = "DISCARDED"
    CANCELLED = "CANCELLED"
