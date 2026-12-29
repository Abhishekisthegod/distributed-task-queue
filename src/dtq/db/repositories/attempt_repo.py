"""Repository for fenced task execution attempt history (caller owns transactions)."""

from __future__ import annotations

import uuid
from datetime import datetime

from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from dtq.db.models import TaskAttempt, utc_now
from dtq.domain.enums import AttemptStatus


class TaskAttemptRepository:
    """Data-access methods for task_attempts; never commits transactions."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def create_running(
        self,
        *,
        task_id: uuid.UUID,
        attempt_number: int,
        worker_id: str,
        lease_token: uuid.UUID,
        fencing_token: int,
        started_at: datetime | None = None,
    ) -> TaskAttempt:
        """Stage a RUNNING attempt row inside the caller's active transaction."""
        attempt = TaskAttempt(
            task_id=task_id,
            attempt_number=attempt_number,
            worker_id=worker_id,
            lease_token=lease_token,
            fencing_token=fencing_token,
            status=AttemptStatus.RUNNING.value,
            started_at=started_at or utc_now(),
        )
        self._session.add(attempt)
        await self._session.flush()
        return attempt

    async def finalize_attempt(
        self,
        *,
        task_id: uuid.UUID,
        attempt_number: int,
        lease_token: uuid.UUID,
        fencing_token: int,
        status: AttemptStatus,
        finished_at: datetime | None = None,
        duration_ms: int | None = None,
        error_type: str | None = None,
        error_message: str | None = None,
        error_traceback: str | None = None,
        is_retryable: bool | None = None,
    ) -> bool:
        """Conditionally finalize a RUNNING attempt matching exact ownership and fencing.

        Returns True iff exactly one RUNNING attempt matched all predicates.
        Never overwrites an already-finalized or superseded attempt.
        """
        if status is AttemptStatus.RUNNING:
            raise ValueError("Cannot finalize an attempt to RUNNING status.")

        stmt = (
            update(TaskAttempt)
            .where(
                TaskAttempt.task_id == task_id,
                TaskAttempt.attempt_number == attempt_number,
                TaskAttempt.lease_token == lease_token,
                TaskAttempt.fencing_token == fencing_token,
                TaskAttempt.status == AttemptStatus.RUNNING.value,
            )
            .values(
                status=status.value,
                finished_at=finished_at or utc_now(),
                duration_ms=duration_ms,
                error_type=error_type,
                error_message=error_message,
                error_traceback=error_traceback,
                is_retryable=is_retryable,
            )
            .returning(TaskAttempt.id)
        )
        result = await self._session.execute(stmt)
        return result.scalar_one_or_none() is not None

    async def list_by_task_id(self, task_id: uuid.UUID) -> list[TaskAttempt]:
        """Return all attempts for a task ordered by ascending attempt_number."""
        stmt = (
            select(TaskAttempt)
            .where(TaskAttempt.task_id == task_id)
            .order_by(TaskAttempt.attempt_number.asc())
        )
        return list((await self._session.execute(stmt)).scalars().all())

    async def duration_percentiles_ms(
        self,
        *,
        since: datetime,
        until: datetime | None = None,
        sample_limit: int = 2000,
    ) -> tuple[float | None, float | None, float | None]:
        """Return (p50, p95, p99) attempt durations in ms within [since, until].

        Uses native PostgreSQL ``percentile_cont`` when available; falls back
        to a bounded sample computation on SQLite for unit tests.
        """
        dialect = self._session.get_bind().dialect.name
        if dialect == "postgresql":
            stmt = select(
                func.percentile_cont(0.50).within_group(TaskAttempt.duration_ms),
                func.percentile_cont(0.95).within_group(TaskAttempt.duration_ms),
                func.percentile_cont(0.99).within_group(TaskAttempt.duration_ms),
            ).where(
                TaskAttempt.duration_ms.is_not(None),
                TaskAttempt.started_at >= since,
            )
            if until is not None:
                stmt = stmt.where(TaskAttempt.started_at <= until)
            row = (await self._session.execute(stmt)).one()
            return (
                round(float(row[0]), 2) if row[0] is not None else None,
                round(float(row[1]), 2) if row[1] is not None else None,
                round(float(row[2]), 2) if row[2] is not None else None,
            )

        sample_stmt = select(TaskAttempt.duration_ms).where(
            TaskAttempt.duration_ms.is_not(None),
            TaskAttempt.started_at >= since,
        )
        if until is not None:
            sample_stmt = sample_stmt.where(TaskAttempt.started_at <= until)
        sample_stmt = sample_stmt.order_by(TaskAttempt.duration_ms.asc()).limit(sample_limit)
        values = [
            int(v)
            for v in (await self._session.execute(sample_stmt)).scalars().all()
            if v is not None
        ]
        if not values:
            return None, None, None

        def _pct(p: float) -> float:
            idx = max(0, min(len(values) - 1, round(p * (len(values) - 1))))
            return float(values[idx])

        return _pct(0.50), _pct(0.95), _pct(0.99)

    async def count_by_status_since(
        self,
        *,
        since: datetime,
        until: datetime | None = None,
    ) -> dict[str, int]:
        """Return attempt counts grouped by status within [since, until]."""
        stmt = select(TaskAttempt.status, func.count()).where(TaskAttempt.started_at >= since)
        if until is not None:
            stmt = stmt.where(TaskAttempt.started_at <= until)
        stmt = stmt.group_by(TaskAttempt.status)
        rows = (await self._session.execute(stmt)).all()
        return {str(st): int(cnt) for st, cnt in rows}

    async def count_failed_tasks_since(
        self,
        *,
        since: datetime,
        until: datetime | None = None,
    ) -> int:
        """Return distinct task count with FAILED or TIMED_OUT attempts in [since, until]."""
        stmt = select(func.count(func.distinct(TaskAttempt.task_id))).where(
            TaskAttempt.status.in_([AttemptStatus.FAILED.value, AttemptStatus.TIMED_OUT.value]),
            TaskAttempt.started_at >= since,
        )
        if until is not None:
            stmt = stmt.where(TaskAttempt.started_at <= until)
        return int((await self._session.execute(stmt)).scalar_one())
