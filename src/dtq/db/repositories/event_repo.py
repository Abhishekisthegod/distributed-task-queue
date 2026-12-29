"""Repository for append-only task audit events."""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any

from sqlalchemy import select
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
