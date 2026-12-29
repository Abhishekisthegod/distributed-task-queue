"""PostgreSQL-backed historical analytics service (no full-table loads)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from sqlalchemy.ext.asyncio import AsyncSession

from dtq.db.repositories.attempt_repo import TaskAttemptRepository
from dtq.db.repositories.event_repo import TaskEventRepository
from dtq.db.repositories.task_repo import TaskRepository
from dtq.domain.enums import AttemptStatus, TaskEventType

_PRESET_WINDOWS: dict[str, tuple[timedelta, int]] = {
    "15m": (timedelta(minutes=15), 60),
    "1h": (timedelta(hours=1), 300),
    "24h": (timedelta(hours=24), 3600),
    "7d": (timedelta(days=7), 21600),
}


@dataclass(frozen=True)
class TimeBucketPoint:
    """Single aggregated chart datapoint."""

    bucket_start: str
    created: int
    succeeded: int
    dead_letter: int


@dataclass(frozen=True)
class AnalyticsSnapshot:
    """Historical analytics report for a chosen time range."""

    range_key: str
    since: datetime
    until: datetime
    bucket_seconds: int
    total_attempts: int
    succeeded_attempts: int
    failed_attempts: int
    timed_out_attempts: int
    throughput_per_minute: float
    p50_duration_ms: float | None
    p95_duration_ms: float | None
    p99_duration_ms: float | None
    avg_queue_wait_ms: float | None
    failure_rate_pct: float
    retry_rate_pct: float
    dlq_rate_pct: float
    retries_scheduled: int
    dlq_escalations: int
    buckets: list[TimeBucketPoint]


def resolve_analytics_window(
    *,
    range_key: str,
    custom_start: datetime | None = None,
    custom_end: datetime | None = None,
) -> tuple[str, datetime, datetime, int]:
    """Validate and resolve preset or custom UTC analytics range and bucket size."""
    now = datetime.now(UTC)
    if range_key == "custom" and custom_start is not None and custom_end is not None:
        since = (
            custom_start.replace(tzinfo=UTC)
            if custom_start.tzinfo is None
            else custom_start.astimezone(UTC)
        )
        until = (
            custom_end.replace(tzinfo=UTC)
            if custom_end.tzinfo is None
            else custom_end.astimezone(UTC)
        )
        if until <= since:
            raise ValueError("Custom end time must be after start time.")
        span = (until - since).total_seconds()
        if span > 90 * 86400:
            raise ValueError("Custom date range cannot exceed 90 days.")
        bucket = max(60, int(span // 24))
        return "custom", since, until, bucket

    delta, bucket = _PRESET_WINDOWS.get(range_key, _PRESET_WINDOWS["1h"])
    resolved_key = range_key if range_key in _PRESET_WINDOWS else "1h"
    return resolved_key, now - delta, now, bucket


class AnalyticsService:
    """Computes bounded SQL historical metrics separately from live Redis snapshots."""

    def __init__(self, session: AsyncSession) -> None:
        self._task_repo = TaskRepository(session)
        self._attempt_repo = TaskAttemptRepository(session)
        self._event_repo = TaskEventRepository(session)

    async def get_analytics(
        self,
        *,
        range_key: str = "1h",
        custom_start: datetime | None = None,
        custom_end: datetime | None = None,
    ) -> AnalyticsSnapshot:
        resolved_key, since, until, bucket_seconds = resolve_analytics_window(
            range_key=range_key,
            custom_start=custom_start,
            custom_end=custom_end,
        )

        attempt_counts = await self._attempt_repo.count_by_status_since(since=since, until=until)
        p50, p95, p99 = await self._attempt_repo.duration_percentiles_ms(since=since, until=until)
        event_counts = await self._event_repo.count_by_type_since(since=since, until=until)
        avg_wait = await self._task_repo.average_queue_wait_ms(since=since, until=until)
        raw_buckets = await self._task_repo.count_outcomes_in_buckets(
            since=since, until=until, bucket_seconds=bucket_seconds
        )

        total_attempts = sum(attempt_counts.values())
        succ = attempt_counts.get(AttemptStatus.SUCCEEDED.value, 0)
        failed = attempt_counts.get(AttemptStatus.FAILED.value, 0)
        timed_out = attempt_counts.get(AttemptStatus.TIMED_OUT.value, 0)
        retries = event_counts.get(TaskEventType.RETRY_SCHEDULED.value, 0)
        dlq_moved = event_counts.get(TaskEventType.MOVED_TO_DLQ.value, 0)

        window_minutes = max(1.0 / 60.0, (until - since).total_seconds() / 60.0)
        throughput = round(succ / window_minutes, 2)

        def _pct(num: int, denom: int) -> float:
            return round((num / denom) * 100.0, 2) if denom > 0 else 0.0

        buckets = [
            TimeBucketPoint(
                bucket_start=b_start.isoformat(),
                created=created,
                succeeded=b_succ,
                dead_letter=b_dlq,
            )
            for b_start, created, b_succ, b_dlq in raw_buckets
        ]

        return AnalyticsSnapshot(
            range_key=resolved_key,
            since=since,
            until=until,
            bucket_seconds=bucket_seconds,
            total_attempts=total_attempts,
            succeeded_attempts=succ,
            failed_attempts=failed,
            timed_out_attempts=timed_out,
            throughput_per_minute=throughput,
            p50_duration_ms=p50,
            p95_duration_ms=p95,
            p99_duration_ms=p99,
            avg_queue_wait_ms=avg_wait,
            failure_rate_pct=_pct(failed + timed_out, total_attempts),
            retry_rate_pct=_pct(retries, total_attempts),
            dlq_rate_pct=_pct(dlq_moved, max(1, succ + dlq_moved)) if (succ + dlq_moved) else 0.0,
            retries_scheduled=retries,
            dlq_escalations=dlq_moved,
            buckets=buckets,
        )
