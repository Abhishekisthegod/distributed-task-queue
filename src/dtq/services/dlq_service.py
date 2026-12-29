"""Business logic for querying and replaying Dead Letter Queue entries."""

from __future__ import annotations

import logging
import uuid
from dataclasses import dataclass
from typing import Any

from redis.exceptions import RedisError
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from dtq.api.schemas.task import SortOrder
from dtq.broker.queue import TaskQueueProtocol
from dtq.db.models import DeadLetterTask, Task, TaskAttempt, TaskEvent, utc_now
from dtq.db.repositories.attempt_repo import TaskAttemptRepository
from dtq.db.repositories.dlq_repo import DeadLetterRepository
from dtq.db.repositories.event_repo import TaskEventRepository
from dtq.db.repositories.task_repo import TaskRepository
from dtq.domain.enums import DLQStatus, FailureReason, TaskEventType, TaskPriority, TaskStatus
from dtq.domain.exceptions import (
    DLQDiscardConflictError,
    DLQNotFoundError,
    DLQReplayConflictError,
)
from dtq.observability.logging import task_id_var

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class DLQListResult:
    """Paginated DLQ query result."""

    items: list[DeadLetterTask]
    total: int
    limit: int
    offset: int

    @property
    def has_more(self) -> bool:
        return self.offset + len(self.items) < self.total


@dataclass(frozen=True)
class DLQDetailResult:
    """DLQ record paired with its parent task, attempts, and events."""

    entry: DeadLetterTask
    task: Task
    attempts: list[TaskAttempt]
    events: list[TaskEvent]


class DeadLetterService:
    """Coordinates DLQ inspection and safe concurrent replay."""

    def __init__(
        self,
        session: AsyncSession,
        *,
        queue: TaskQueueProtocol | None = None,
        dlq_repo: DeadLetterRepository | None = None,
        task_repo: TaskRepository | None = None,
        attempt_repo: TaskAttemptRepository | None = None,
        event_repo: TaskEventRepository | None = None,
    ) -> None:
        self._session = session
        self._queue = queue
        self._dlq_repo = dlq_repo or DeadLetterRepository(session)
        self._task_repo = task_repo or TaskRepository(session)
        self._attempt_repo = attempt_repo or TaskAttemptRepository(session)
        self._event_repo = event_repo or TaskEventRepository(session)

    async def list_entries(
        self,
        *,
        limit: int = 20,
        offset: int = 0,
        dlq_status: DLQStatus | None = None,
        failure_reason: FailureReason | None = None,
        task_type: str | None = None,
        priority: TaskPriority | None = None,
        order: SortOrder = SortOrder.DESC,
    ) -> DLQListResult:
        items, total = await self._dlq_repo.list_entries(
            limit=limit,
            offset=offset,
            dlq_status=dlq_status,
            failure_reason=failure_reason,
            task_type=task_type,
            priority=priority,
            order=order,
        )
        return DLQListResult(items=items, total=total, limit=limit, offset=offset)

    async def get_entry(self, task_id: uuid.UUID) -> DLQDetailResult:
        entry = await self._dlq_repo.get_by_task_id(task_id)
        if entry is None:
            raise DLQNotFoundError(task_id)
        task = await self._task_repo.get_by_id(task_id)
        if task is None:
            raise DLQNotFoundError(task_id)
        attempts = await self._attempt_repo.list_by_task_id(task_id)
        events = await self._event_repo.list_by_task_id(task_id)
        return DLQDetailResult(entry=entry, task=task, attempts=attempts, events=events)

    async def replay_task(
        self,
        task_id: uuid.UUID,
        *,
        resolved_by: str | None = None,
        notes: str | None = None,
    ) -> DLQDetailResult:
        """Atomically replay an UNRESOLVED dead-letter task and dispatch to Redis.

        Replay policy (documented decision):
            - Resets ``tasks.retry_count`` to ``0`` so an operator-replayed task
              receives a fresh retry budget after resolving the root cause.
            - Preserves ``tasks.current_attempt``, ``tasks.fencing_token``, and
              ALL historical ``task_attempts`` and ``task_events`` rows.
            - Leaves ``tasks.enqueued_at = NULL`` until Redis publication is
              acknowledged so the outbox reconciler recovers any post-commit crash.
            - Conditional updates + row locking prevent duplicate concurrent replay.
        """
        now = utc_now()
        token = task_id_var.set(str(task_id))
        try:
            async with self._session.begin():
                entry = await self._dlq_repo.get_by_task_id(
                    task_id, for_update=True, populate_existing=True
                )
                if entry is None:
                    raise DLQNotFoundError(task_id)
                if entry.dlq_status != DLQStatus.UNRESOLVED.value:
                    raise DLQReplayConflictError(
                        task_id,
                        f"Dead-letter task '{task_id}' cannot be replayed from status "
                        f"'{entry.dlq_status}'.",
                    )

                task = await self._task_repo.get_by_id(
                    task_id, for_update=True, populate_existing=True
                )
                if task is None:
                    raise DLQNotFoundError(task_id)
                if task.status != TaskStatus.DEAD_LETTER.value or task.lease_token is not None:
                    raise DLQReplayConflictError(
                        task_id,
                        f"Task '{task_id}' is in status '{task.status}' and cannot be replayed.",
                    )

                replayed_entry = await self._dlq_repo.mark_replayed_if_unresolved(
                    task_id,
                    resolved_by=resolved_by,
                    notes=notes,
                    now=now,
                )
                if replayed_entry is None:
                    raise DLQReplayConflictError(
                        task_id,
                        f"Dead-letter task '{task_id}' was already replayed or discarded.",
                    )

                replayed_task = await self._task_repo.replay_dead_letter_task(task_id, now=now)
                if replayed_task is None:
                    raise DLQReplayConflictError(
                        task_id,
                        f"Task '{task_id}' could not transition from DEAD_LETTER to QUEUED.",
                    )

                meta: dict[str, Any] = {
                    "replay_count": replayed_entry.replay_count,
                    "previous_attempts": replayed_task.current_attempt,
                    "fencing_token": replayed_task.fencing_token,
                }
                if resolved_by is not None:
                    meta["resolved_by"] = resolved_by
                if notes is not None:
                    meta["notes"] = notes

                await self._event_repo.append(
                    task_id=task_id,
                    event_type=TaskEventType.REPLAYED,
                    metadata=meta,
                    created_at=now,
                )

            # Detach TX 1 snapshots before best-effort Redis dispatch + TX 2.
            if replayed_task in self._session:
                self._session.expunge(replayed_task)
            if replayed_entry in self._session:
                self._session.expunge(replayed_entry)

            if self._queue is not None:
                await self._dispatch_replay_after_commit(replayed_task)

            async with self._session.begin():
                refreshed_entry = await self._dlq_repo.get_by_task_id(
                    task_id, populate_existing=True
                )
                refreshed_task = await self._task_repo.get_by_id(task_id, populate_existing=True)
                attempts = await self._attempt_repo.list_by_task_id(task_id)
                events = await self._event_repo.list_by_task_id(task_id)

            logger.info(
                "Dead-letter task replayed",
                extra={
                    "replay_count": replayed_entry.replay_count,
                    "resolved_by": resolved_by,
                },
            )
            return DLQDetailResult(
                entry=refreshed_entry or replayed_entry,
                task=refreshed_task or replayed_task,
                attempts=attempts,
                events=events,
            )
        finally:
            task_id_var.reset(token)

    async def _dispatch_replay_after_commit(self, task: Task) -> None:
        assert self._queue is not None
        dispatch_time = utc_now()
        priority = TaskPriority(task.priority)
        try:
            res = await self._queue.promote_task(
                task.id,
                priority,
                min_fencing_token=task.fencing_token,
                allow_from_terminal=True,
            )
        except (RedisError, OSError, TimeoutError) as exc:
            logger.warning(
                "Redis enqueue after DLQ replay failed; outbox reconciler will republish",
                extra={"error": str(exc)},
            )
            return

        if res.state == "inflight":
            logger.warning("Replay promotion encountered existing inflight lease; skipping ack")
            return

        try:
            async with self._session.begin():
                updated = await self._task_repo.mark_queued_enqueued(
                    task.id,
                    enqueued_at=dispatch_time,
                )
                if updated:
                    await self._event_repo.append(
                        task_id=task.id,
                        event_type=TaskEventType.ENQUEUED,
                        metadata={
                            "queue": priority.value.lower(),
                            "replay": True,
                            "delayed": False,
                            "redis_state": res.state,
                        },
                        created_at=dispatch_time,
                    )
        except (SQLAlchemyError, OSError) as exc:
            logger.warning(
                "Redis replay enqueue succeeded but PG enqueued_at update failed; "
                "outbox reconciler will converge safely",
                extra={"error": str(exc)},
            )

    async def discard_task(
        self,
        task_id: uuid.UUID,
        *,
        resolved_by: str | None = None,
        notes: str | None = None,
    ) -> DLQDetailResult:
        """Atomically transition an UNRESOLVED DLQ entry to DISCARDED.

        Uses row locking + conditional update so concurrent replay vs. discard
        requests never race or overwrite each other.
        """
        now = utc_now()
        token = task_id_var.set(str(task_id))
        try:
            async with self._session.begin():
                entry = await self._dlq_repo.get_by_task_id(
                    task_id, for_update=True, populate_existing=True
                )
                if entry is None:
                    raise DLQNotFoundError(task_id)
                if entry.dlq_status != DLQStatus.UNRESOLVED.value:
                    raise DLQDiscardConflictError(
                        task_id,
                        f"Dead-letter task '{task_id}' cannot be discarded from status "
                        f"'{entry.dlq_status}'.",
                    )

                task = await self._task_repo.get_by_id(
                    task_id, for_update=True, populate_existing=True
                )
                if task is None:
                    raise DLQNotFoundError(task_id)
                if task.status != TaskStatus.DEAD_LETTER.value or task.lease_token is not None:
                    raise DLQDiscardConflictError(
                        task_id,
                        f"Task '{task_id}' is in status '{task.status}' and cannot be discarded.",
                    )

                discarded = await self._dlq_repo.mark_discarded_if_unresolved(
                    task_id,
                    resolved_by=resolved_by,
                    notes=notes,
                    now=now,
                )
                if discarded is None:
                    raise DLQDiscardConflictError(
                        task_id,
                        f"Dead-letter task '{task_id}' was already replayed or discarded.",
                    )

                meta: dict[str, Any] = {
                    "previous_status": DLQStatus.UNRESOLVED.value,
                    "new_status": DLQStatus.DISCARDED.value,
                }
                if resolved_by is not None:
                    meta["resolved_by"] = resolved_by
                if notes is not None:
                    meta["notes"] = notes

                await self._event_repo.append(
                    task_id=task_id,
                    event_type=TaskEventType.DISCARDED,
                    metadata=meta,
                    created_at=now,
                )
                attempts = await self._attempt_repo.list_by_task_id(task_id)
                events = await self._event_repo.list_by_task_id(task_id)

            logger.info(
                "Dead-letter task discarded",
                extra={"resolved_by": resolved_by},
            )
            return DLQDetailResult(
                entry=discarded,
                task=task,
                attempts=attempts,
                events=events,
            )
        finally:
            task_id_var.reset(token)
