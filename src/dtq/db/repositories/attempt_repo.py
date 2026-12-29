"""Repository for fenced task execution attempt history (caller owns transactions)."""

from __future__ import annotations

import uuid
from datetime import datetime

from sqlalchemy import select, update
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
