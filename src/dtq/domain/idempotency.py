"""Canonical request fingerprinting for idempotent task submission."""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime
from typing import Any

from dtq.domain.enums import TaskPriority


def normalize_utc(value: datetime | None) -> datetime | None:
    """Normalize a timezone-aware datetime to UTC."""
    if value is None:
        return None
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("Timestamp must be timezone-aware.")
    return value.astimezone(UTC)


def compute_task_request_hash(
    *,
    task_type: str,
    payload: dict[str, Any],
    priority: TaskPriority,
    scheduled_at: datetime | None,
    max_retries: int,
    base_backoff_seconds: float,
    timeout_seconds: int,
) -> str:
    """Compute a deterministic SHA-256 hex digest for task submission content.

    Key ordering inside ``payload`` and equivalent timezone offsets in
    ``scheduled_at`` produce identical fingerprints.
    """
    normalized_scheduled_at = normalize_utc(scheduled_at)
    canonical = {
        "task_type": task_type,
        "payload": payload,
        "priority": priority.value,
        "scheduled_at": (
            normalized_scheduled_at.isoformat() if normalized_scheduled_at is not None else None
        ),
        "max_retries": max_retries,
        "base_backoff_seconds": float(base_backoff_seconds),
        "timeout_seconds": timeout_seconds,
    }
    encoded = json.dumps(
        canonical,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
        ensure_ascii=False,
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()
