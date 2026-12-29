"""Centralized Redis keyspace builders prefixed by Settings.redis_key_prefix."""

from __future__ import annotations

import uuid
from dataclasses import dataclass

from dtq.domain.enums import TaskPriority


@dataclass(frozen=True)
class RedisKeys:
    """Single source of truth for all Redis keys used by the broker.

    All priority queues and ZSets store plain ``task_id`` UUID strings so
    membership checks (``ZSCORE`` / ``LPOS``) and cancellations (``ZREM`` /
    ``LREM``) are exact and compact.
    """

    prefix: str = "dtq"

    def __post_init__(self) -> None:
        normalized = self.prefix.strip().rstrip(":")
        if not normalized:
            raise ValueError("Redis key prefix must not be empty.")
        object.__setattr__(self, "prefix", normalized)

    @property
    def queue_high(self) -> str:
        return f"{self.prefix}:queue:high"

    @property
    def queue_medium(self) -> str:
        return f"{self.prefix}:queue:medium"

    @property
    def queue_low(self) -> str:
        return f"{self.prefix}:queue:low"

    def queue_for_priority(self, priority: TaskPriority) -> str:
        """Return FIFO list key for the given task priority."""
        match priority:
            case TaskPriority.HIGH:
                return self.queue_high
            case TaskPriority.MEDIUM:
                return self.queue_medium
            case TaskPriority.LOW:
                return self.queue_low

    @property
    def queue_delayed(self) -> str:
        return f"{self.prefix}:queue:delayed"

    @property
    def queue_inflight(self) -> str:
        return f"{self.prefix}:queue:inflight"

    @property
    def wfq_cursor(self) -> str:
        return f"{self.prefix}:wfq:cursor"

    @property
    def queue_notify(self) -> str:
        return f"{self.prefix}:queue:notify"

    @property
    def task_state_prefix(self) -> str:
        return f"{self.prefix}:task:state:"

    @property
    def inflight_meta_prefix(self) -> str:
        return f"{self.prefix}:inflight:meta:"

    def task_state(self, task_id: uuid.UUID | str) -> str:
        return f"{self.task_state_prefix}{task_id}"

    def inflight_meta(self, task_id: uuid.UUID | str) -> str:
        return f"{self.inflight_meta_prefix}{task_id}"

    @property
    def worker_heartbeat_prefix(self) -> str:
        return f"{self.prefix}:worker:hb:"

    def worker_heartbeat(self, worker_id: str) -> str:
        return f"{self.worker_heartbeat_prefix}{worker_id}"

    @property
    def workers_active(self) -> str:
        return f"{self.prefix}:workers:active"

    @property
    def scheduler_heartbeat_prefix(self) -> str:
        return f"{self.prefix}:scheduler:hb:"

    def scheduler_heartbeat(self, scheduler_id: str) -> str:
        return f"{self.scheduler_heartbeat_prefix}{scheduler_id}"

    def dashboard_session(self, token_digest: str) -> str:
        return f"{self.prefix}:dashboard:session:{token_digest}"

    def dashboard_login_rate_limit(self, key_digest: str) -> str:
        return f"{self.prefix}:dashboard:rl:{key_digest}"
