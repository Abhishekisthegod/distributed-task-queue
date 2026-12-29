"""Repository for durable Dead Letter Queue entries (caller owns transactions)."""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any

from sqlalchemy import ColumnElement, func, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import AsyncSession

from dtq.api.schemas.task import SortOrder
from dtq.db.models import DeadLetterTask, utc_now
from dtq.domain.enums import DLQStatus, FailureReason, TaskPriority


class DeadLetterRepository:
    """Data-access methods for dead_letter_tasks; never commits transactions."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def upsert_unresolved(
        self,
        *,
        task_id: uuid.UUID,
        task_type: str,
        priority: TaskPriority,
        payload: dict[str, Any],
        failure_reason: FailureReason,
        last_error_type: str | None,
        last_error_message: str | None,
        last_error_traceback: str | None,
        total_attempts: int,
        failed_at: datetime | None = None,
    ) -> DeadLetterTask:
        """Insert a DLQ record or reopen a previously REPLAYED record.

        Guarantees zero duplicate rows under concurrent failure handling via the
        unique constraint on ``task_id``. Never overwrites an already-UNRESOLVED
        or DISCARDED record.
        """
        timestamp = failed_at or utc_now()
        values: dict[str, Any] = {
            "id": uuid.uuid4(),
            "task_id": task_id,
            "task_type": task_type,
            "priority": priority.value,
            "payload": payload,
            "failure_reason": failure_reason.value,
            "last_error_type": last_error_type,
            "last_error_message": last_error_message,
            "last_error_traceback": last_error_traceback,
            "total_attempts": total_attempts,
            "replay_count": 0,
            "dlq_status": DLQStatus.UNRESOLVED.value,
            "failed_at": timestamp,
            "resolved_at": None,
            "resolved_by": None,
            "notes": None,
        }
        reopen_set: dict[str, Any] = {
            "priority": priority.value,
            "failure_reason": failure_reason.value,
            "last_error_type": last_error_type,
            "last_error_message": last_error_message,
            "last_error_traceback": last_error_traceback,
            "total_attempts": total_attempts,
            "dlq_status": DLQStatus.UNRESOLVED.value,
            "failed_at": timestamp,
            "resolved_at": None,
            "resolved_by": None,
        }

        dialect = self._session.get_bind().dialect.name
        if dialect == "postgresql":
            pg_stmt = (
                pg_insert(DeadLetterTask)
                .values(**values)
                .on_conflict_do_update(
                    index_elements=[DeadLetterTask.task_id],
                    set_=reopen_set,
                    where=(DeadLetterTask.dlq_status == DLQStatus.REPLAYED.value),
                )
            )
            await self._session.execute(pg_stmt)
        elif dialect == "sqlite":
            sq_stmt = (
                sqlite_insert(DeadLetterTask)
                .values(**values)
                .on_conflict_do_update(
                    index_elements=[DeadLetterTask.task_id],
                    set_=reopen_set,
                    where=(DeadLetterTask.dlq_status == DLQStatus.REPLAYED.value),
                )
            )
            await self._session.execute(sq_stmt)
        else:
            raise NotImplementedError(f"Unsupported SQL dialect for DLQ upsert: {dialect}")

        row = await self.get_by_task_id(task_id, populate_existing=True)
        if row is None:
            raise RuntimeError(f"Failed to load dead_letter_tasks row for task '{task_id}'.")
        return row

    async def get_by_task_id(
        self,
        task_id: uuid.UUID,
        *,
        for_update: bool = False,
        populate_existing: bool = False,
    ) -> DeadLetterTask | None:
        stmt = select(DeadLetterTask).where(DeadLetterTask.task_id == task_id)
        if for_update:
            stmt = stmt.with_for_update()
        if populate_existing:
            stmt = stmt.execution_options(populate_existing=True)
        return (await self._session.execute(stmt)).scalar_one_or_none()

    async def list_entries(
        self,
        *,
        limit: int,
        offset: int,
        dlq_status: DLQStatus | None = None,
        failure_reason: FailureReason | None = None,
        task_type: str | None = None,
        priority: TaskPriority | None = None,
        order: SortOrder = SortOrder.DESC,
    ) -> tuple[list[DeadLetterTask], int]:
        predicates: list[ColumnElement[bool]] = []
        if dlq_status is not None:
            predicates.append(DeadLetterTask.dlq_status == dlq_status.value)
        if failure_reason is not None:
            predicates.append(DeadLetterTask.failure_reason == failure_reason.value)
        if task_type is not None:
            predicates.append(DeadLetterTask.task_type == task_type)
        if priority is not None:
            predicates.append(DeadLetterTask.priority == priority.value)

        count_stmt = select(func.count()).select_from(DeadLetterTask)
        items_stmt = select(DeadLetterTask)
        if predicates:
            count_stmt = count_stmt.where(*predicates)
            items_stmt = items_stmt.where(*predicates)

        order_clauses = (
            (DeadLetterTask.failed_at.asc(), DeadLetterTask.id.asc())
            if order is SortOrder.ASC
            else (DeadLetterTask.failed_at.desc(), DeadLetterTask.id.desc())
        )
        items_stmt = items_stmt.order_by(*order_clauses).limit(limit).offset(offset)

        total = int((await self._session.execute(count_stmt)).scalar_one())
        items = list((await self._session.execute(items_stmt)).scalars().all())
        return items, total

    async def mark_replayed_if_unresolved(
        self,
        task_id: uuid.UUID,
        *,
        resolved_by: str | None = None,
        notes: str | None = None,
        now: datetime | None = None,
    ) -> DeadLetterTask | None:
        """Atomically transition an UNRESOLVED DLQ entry to REPLAYED."""
        timestamp = now or utc_now()
        stmt = (
            update(DeadLetterTask)
            .where(
                DeadLetterTask.task_id == task_id,
                DeadLetterTask.dlq_status == DLQStatus.UNRESOLVED.value,
            )
            .values(
                dlq_status=DLQStatus.REPLAYED.value,
                replay_count=DeadLetterTask.replay_count + 1,
                resolved_at=timestamp,
                resolved_by=resolved_by,
                notes=notes if notes is not None else DeadLetterTask.notes,
            )
            .returning(DeadLetterTask)
            .execution_options(populate_existing=True, synchronize_session="fetch")
        )
        return (await self._session.execute(stmt)).scalar_one_or_none()

    async def mark_discarded_if_unresolved(
        self,
        task_id: uuid.UUID,
        *,
        resolved_by: str | None = None,
        notes: str | None = None,
        now: datetime | None = None,
    ) -> DeadLetterTask | None:
        """Atomically transition an UNRESOLVED DLQ entry to DISCARDED."""
        timestamp = now or utc_now()
        stmt = (
            update(DeadLetterTask)
            .where(
                DeadLetterTask.task_id == task_id,
                DeadLetterTask.dlq_status == DLQStatus.UNRESOLVED.value,
            )
            .values(
                dlq_status=DLQStatus.DISCARDED.value,
                resolved_at=timestamp,
                resolved_by=resolved_by,
                notes=notes if notes is not None else DeadLetterTask.notes,
            )
            .returning(DeadLetterTask)
            .execution_options(populate_existing=True, synchronize_session="fetch")
        )
        return (await self._session.execute(stmt)).scalar_one_or_none()

    async def count_by_status(self) -> dict[str, int]:
        """Return DLQ entry counts grouped by dlq_status."""
        stmt = select(DeadLetterTask.dlq_status, func.count()).group_by(DeadLetterTask.dlq_status)
        rows = (await self._session.execute(stmt)).all()
        return {str(st): int(cnt) for st, cnt in rows}
