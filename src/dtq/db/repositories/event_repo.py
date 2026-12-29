"""Repository for append-only task audit events."""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from datetime import datetime
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from dtq.db.models import TaskEvent, utc_now
from dtq.domain.enums import TaskEventType


class TaskEventRepository:
    """Data-access methods for the task_events table."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def append(
        self,
        *,
        task_id: uuid.UUID,
        event_type: TaskEventType,
        worker_id: str | None = None,
        metadata: dict[str, Any] | None = None,
        created_at: datetime | None = None,
    ) -> TaskEvent:
        """Stage a new TaskEvent inside the caller's active transaction."""
        event = TaskEvent(
            task_id=task_id,
            event_type=event_type.value,
            worker_id=worker_id,
            metadata_=metadata,
            created_at=created_at or utc_now(),
        )
        self._session.add(event)
        await self._session.flush()
        return event

    async def list_by_task_id(self, task_id: uuid.UUID) -> list[TaskEvent]:
        """Return all audit events for a task ordered chronologically."""
        stmt = (
            select(TaskEvent)
            .where(TaskEvent.task_id == task_id)
            .order_by(TaskEvent.created_at.asc(), TaskEvent.id.asc())
        )
        result = await self._session.execute(stmt)
        return list(result.scalars().all())

    async def get_latest_id(self) -> int:
        """Return the current maximum task_events.id (0 if table is empty)."""
        stmt = select(func.coalesce(func.max(TaskEvent.id), 0))
        return int((await self._session.execute(stmt)).scalar_one())

    async def list_after_id(self, *, after_id: int, limit: int) -> list[TaskEvent]:
        """Fetch up to limit events with id > after_id ordered by ascending id."""
        stmt = (
            select(TaskEvent)
            .where(TaskEvent.id > after_id)
            .order_by(TaskEvent.id.asc())
            .limit(limit)
        )
        return list((await self._session.execute(stmt)).scalars().all())

    async def list_by_ids(self, event_ids: Sequence[int]) -> list[TaskEvent]:
        """Fetch late-committed events matching explicit PK gap IDs."""
        if not event_ids:
            return []
        stmt = select(TaskEvent).where(TaskEvent.id.in_(event_ids)).order_by(TaskEvent.id.asc())
        return list((await self._session.execute(stmt)).scalars().all())

    async def list_in_window(
        self,
        *,
        min_id: int,
        max_id: int,
        created_since: datetime,
        limit: int,
    ) -> list[TaskEvent]:
        """Fetch recent overlapping events in [min_id, max_id] for reconnect catch-up."""
        stmt = (
            select(TaskEvent)
            .where(
                TaskEvent.id >= min_id,
                TaskEvent.id <= max_id,
                TaskEvent.created_at >= created_since,
            )
            .order_by(TaskEvent.id.asc())
            .limit(limit)
        )
        return list((await self._session.execute(stmt)).scalars().all())

    async def list_recent(
        self,
        *,
        limit: int = 25,
        event_types: Sequence[TaskEventType] | None = None,
    ) -> list[TaskEvent]:
        """Return the most recent task audit events ordered newest-first."""
        stmt = select(TaskEvent)
        if event_types:
            stmt = stmt.where(TaskEvent.event_type.in_([e.value for e in event_types]))
        stmt = stmt.order_by(TaskEvent.created_at.desc(), TaskEvent.id.desc()).limit(limit)
        return list((await self._session.execute(stmt)).scalars().all())

    async def count_by_type_since(
        self,
        *,
        since: datetime,
        until: datetime | None = None,
    ) -> dict[str, int]:
        """Aggregate event counts by type within [since, until]."""
        stmt = select(TaskEvent.event_type, func.count()).where(TaskEvent.created_at >= since)
        if until is not None:
            stmt = stmt.where(TaskEvent.created_at <= until)
        stmt = stmt.group_by(TaskEvent.event_type)
        rows = (await self._session.execute(stmt)).all()
        return {str(et): int(cnt) for et, cnt in rows}
