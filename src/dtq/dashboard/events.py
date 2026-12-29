"""Event mapping and sanitization for real-time SSE streams and activity feeds."""

from __future__ import annotations

from datetime import UTC
from typing import Any

from dtq.db.models import TaskEvent
from dtq.domain.enums import TaskEventType

_SENSITIVE_KEY_FRAGMENTS = ("password", "secret", "token", "api_key", "apikey", "cookie", "auth")

_EVENT_CATEGORY_MAP: dict[str, str] = {
    TaskEventType.CREATED.value: "task.created",
    TaskEventType.ENQUEUED.value: "task.enqueued",
    TaskEventType.CLAIMED.value: "task.claimed",
    TaskEventType.STARTED.value: "task.started",
    TaskEventType.RETRY_SCHEDULED.value: "task.retrying",
    TaskEventType.PREEMPTED.value: "task.preempted",
    TaskEventType.LEASE_EXPIRED.value: "task.lease_expired",
    TaskEventType.STALE_WRITE_REJECTED.value: "task.stale_write_rejected",
    TaskEventType.SUCCEEDED.value: "task.succeeded",
    TaskEventType.FAILED.value: "task.failed",
    TaskEventType.MOVED_TO_DLQ.value: "task.dead_lettered",
    TaskEventType.REPLAYED.value: "task.replayed",
    TaskEventType.DISCARDED.value: "task.discarded",
    TaskEventType.CANCELLED.value: "task.cancelled",
}


def map_event_category(event_type: str) -> str:
    """Map persisted TaskEventType to dot-delimited SSE category."""
    return _EVENT_CATEGORY_MAP.get(event_type, f"task.{event_type.lower()}")


def sanitize_mapping(value: Any, *, _depth: int = 0) -> Any:
    """Recursively redact sensitive keys so tokens/secrets never leave the server."""
    if _depth > 6:
        return "[truncated]"
    if isinstance(value, dict):
        sanitized: dict[str, Any] = {}
        for k, v in value.items():
            key_str = str(k)
            lowered = key_str.lower()
            if any(frag in lowered for frag in _SENSITIVE_KEY_FRAGMENTS):
                sanitized[key_str] = "[redacted]"
            else:
                sanitized[key_str] = sanitize_mapping(v, _depth=_depth + 1)
        return sanitized
    if isinstance(value, list):
        return [sanitize_mapping(item, _depth=_depth + 1) for item in value[:100]]
    return value


def serialize_task_event(event: TaskEvent) -> dict[str, Any]:
    """Convert a TaskEvent ORM row into a safe JSON-serializable SSE payload."""
    ts = event.created_at
    ts = ts.replace(tzinfo=UTC) if ts.tzinfo is None else ts.astimezone(UTC)
    return {
        "id": event.id,
        "category": map_event_category(event.event_type),
        "event_type": event.event_type,
        "task_id": str(event.task_id),
        "worker_id": event.worker_id,
        "metadata": sanitize_mapping(event.metadata_) if event.metadata_ else {},
        "created_at": ts.isoformat(),
    }
