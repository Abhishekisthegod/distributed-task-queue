"""Repository for durable task persistence, listing, and lease-safe state updates."""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from datetime import datetime
from typing import Any

from sqlalchemy import ColumnElement, and_, func, insert, or_, select, text, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import AsyncSession

from dtq.api.schemas.task import SortOrder
from dtq.db.models import Task, utc_now
from dtq.domain.enums import TaskPriority, TaskStatus
from dtq.domain.state_machine import DIRECT_CANCELLABLE_STATUSES


class TaskRepository:
    """Data-access methods for the tasks table; never commits transactions."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def insert_if_absent(
        self,
        *,
        task_id: uuid.UUID,
        task_type: str,
        payload: dict[str, Any],
        priority: TaskPriority,
        max_retries: int,
        base_backoff_seconds: float,
        timeout_seconds: int,
        scheduled_at: datetime | None,
        next_run_at: datetime | None,
        idempotency_key: str | None,
        request_hash: str,
        correlation_id: str | None,
        now: datetime | None = None,
    ) -> Task | None:
        """Atomically insert a new PENDING task.

        When ``idempotency_key`` is set, targets the partial unique index
        ``uq_tasks_idempotency_key`` with ``ON CONFLICT DO NOTHING`` so
        concurrent duplicate submissions never race or abort the transaction.

        Returns the inserted Task, or ``None`` if an active conflict occurred.
        """
        timestamp = now or utc_now()
        values: dict[str, Any] = {
            "id": task_id,
            "task_type": task_type,
            "payload": payload,
            "priority": priority.value,
            "status": TaskStatus.PENDING.value,
            "idempotency_key": idempotency_key,
            "request_hash": request_hash,
            "max_retries": max_retries,
            "retry_count": 0,
            "current_attempt": 0,
            "base_backoff_seconds": base_backoff_seconds,
            "timeout_seconds": timeout_seconds,
            "scheduled_at": scheduled_at,
            "next_run_at": next_run_at,
            "enqueued_at": None,
            "correlation_id": correlation_id,
            "created_at": timestamp,
            "updated_at": timestamp,
        }

        if idempotency_key is None:
            stmt = insert(Task).values(**values).returning(Task)
            result = await self._session.execute(stmt)
            return result.scalar_one()

        dialect = self._session.get_bind().dialect.name
        conflict_where = text("idempotency_key IS NOT NULL")

        if dialect == "postgresql":
            pg_stmt = (
                pg_insert(Task)
                .values(**values)
                .on_conflict_do_nothing(
                    index_elements=[Task.idempotency_key],
                    index_where=conflict_where,
                )
                .returning(Task)
            )
            result = await self._session.execute(pg_stmt)
            return result.scalar_one_or_none()

        if dialect == "sqlite":
            sq_stmt = (
                sqlite_insert(Task)
                .values(**values)
                .on_conflict_do_nothing(
                    index_elements=[Task.idempotency_key],
                    index_where=conflict_where,
                )
                .returning(Task)
            )
            result = await self._session.execute(sq_stmt)
            return result.scalar_one_or_none()

        raise NotImplementedError(f"Unsupported SQL dialect for idempotent insert: {dialect}")

    async def get_by_id(
        self,
        task_id: uuid.UUID,
        *,
        for_update: bool = False,
        populate_existing: bool = False,
    ) -> Task | None:
        """Fetch a task by primary key."""
        stmt = select(Task).where(Task.id == task_id)
        if for_update:
            stmt = stmt.with_for_update()
        if populate_existing:
            stmt = stmt.execution_options(populate_existing=True)
        result = await self._session.execute(stmt)
        return result.scalar_one_or_none()

    async def get_by_ids(self, task_ids: Sequence[uuid.UUID]) -> dict[uuid.UUID, Task]:
        """Fetch a bounded batch of tasks by primary key in one query."""
        if not task_ids:
            return {}
        stmt = select(Task).where(Task.id.in_(task_ids))
        rows = (await self._session.execute(stmt)).scalars().all()
        return {row.id: row for row in rows}

    async def get_by_idempotency_key(self, idempotency_key: str) -> Task | None:
        """Fetch a task by its non-null idempotency key."""
        stmt = select(Task).where(Task.idempotency_key == idempotency_key)
        result = await self._session.execute(stmt)
        return result.scalar_one_or_none()

    async def list_tasks(
        self,
        *,
        limit: int,
        offset: int,
        status: TaskStatus | None = None,
        priority: TaskPriority | None = None,
        task_type: str | None = None,
        order: SortOrder = SortOrder.DESC,
    ) -> tuple[list[Task], int]:
        """Return paginated tasks and total matching count using SQL filtering."""
        predicates: list[ColumnElement[bool]] = []
        if status is not None:
            predicates.append(Task.status == status.value)
        if priority is not None:
            predicates.append(Task.priority == priority.value)
        if task_type is not None:
            predicates.append(Task.task_type == task_type)

        count_stmt = select(func.count()).select_from(Task)
        items_stmt = select(Task)

        if predicates:
            count_stmt = count_stmt.where(*predicates)
            items_stmt = items_stmt.where(*predicates)

        order_clauses = (
            (Task.created_at.asc(), Task.id.asc())
            if order is SortOrder.ASC
            else (Task.created_at.desc(), Task.id.desc())
        )
        items_stmt = items_stmt.order_by(*order_clauses).limit(limit).offset(offset)

        total = int((await self._session.execute(count_stmt)).scalar_one())
        items = list((await self._session.execute(items_stmt)).scalars().all())
        return items, total

    async def mark_enqueued(
        self,
        task_id: uuid.UUID,
        *,
        enqueued_at: datetime | None = None,
    ) -> bool:
        """Atomically transition a PENDING task with enqueued_at IS NULL to QUEUED."""
        timestamp = enqueued_at or utc_now()
        stmt = (
            update(Task)
            .where(
                Task.id == task_id,
                Task.status == TaskStatus.PENDING.value,
                Task.enqueued_at.is_(None),
            )
            .values(
                status=TaskStatus.QUEUED.value,
                enqueued_at=timestamp,
                updated_at=timestamp,
            )
            .returning(Task.id)
        )
        result = await self._session.execute(stmt)
        return result.scalar_one_or_none() is not None

    async def mark_queued_enqueued(
        self,
        task_id: uuid.UUID,
        *,
        enqueued_at: datetime | None = None,
    ) -> bool:
        """Conditionally stamp enqueued_at on a replayed QUEUED task."""
        timestamp = enqueued_at or utc_now()
        stmt = (
            update(Task)
            .where(
                Task.id == task_id,
                Task.status == TaskStatus.QUEUED.value,
                Task.enqueued_at.is_(None),
            )
            .values(enqueued_at=timestamp, updated_at=timestamp)
            .returning(Task.id)
        )
        return (await self._session.execute(stmt)).scalar_one_or_none() is not None

    async def cancel_if_directly_cancellable(
        self,
        task_id: uuid.UUID,
        *,
        now: datetime | None = None,
    ) -> Task | None:
        """Atomically cancel a task only when no worker lease is held."""
        timestamp = now or utc_now()
        cancellable_values = [s.value for s in DIRECT_CANCELLABLE_STATUSES]

        stmt = (
            update(Task)
            .where(
                Task.id == task_id,
                Task.status.in_(cancellable_values),
                Task.lease_token.is_(None),
            )
            .values(
                status=TaskStatus.CANCELLED.value,
                completed_at=timestamp,
                updated_at=timestamp,
            )
            .returning(Task)
            .execution_options(populate_existing=True)
        )
        result = await self._session.execute(stmt)
        return result.scalar_one_or_none()

    async def acquire_lease(
        self,
        task_id: uuid.UUID,
        *,
        worker_id: str,
        lease_token: uuid.UUID,
        fencing_token: int,
        lease_expires_at: datetime,
        now: datetime | None = None,
    ) -> Task | None:
        """Conditionally acquire an authoritative RUNNING lease in PostgreSQL."""
        timestamp = now or utc_now()
        stmt = (
            update(Task)
            .where(
                Task.id == task_id,
                Task.status.in_([TaskStatus.PENDING.value, TaskStatus.QUEUED.value]),
                Task.fencing_token < fencing_token,
            )
            .values(
                status=TaskStatus.RUNNING.value,
                enqueued_at=func.coalesce(Task.enqueued_at, timestamp),
                assigned_worker_id=worker_id,
                lease_token=lease_token,
                fencing_token=fencing_token,
                lease_expires_at=lease_expires_at,
                current_attempt=Task.current_attempt + 1,
                started_at=func.coalesce(Task.started_at, timestamp),
                updated_at=timestamp,
            )
            .returning(Task)
            .execution_options(populate_existing=True)
        )
        result = await self._session.execute(stmt)
        return result.scalar_one_or_none()

    async def extend_lease_fenced(
        self,
        task_id: uuid.UUID,
        *,
        lease_token: uuid.UUID,
        fencing_token: int,
        lease_expires_at: datetime,
        now: datetime | None = None,
    ) -> bool:
        """Extend an unexpired RUNNING lease matching exact ownership and fencing."""
        timestamp = now or utc_now()
        stmt = (
            update(Task)
            .where(
                Task.id == task_id,
                Task.status == TaskStatus.RUNNING.value,
                Task.lease_token == lease_token,
                Task.fencing_token == fencing_token,
                Task.lease_expires_at.is_not(None),
                Task.lease_expires_at > timestamp,
            )
            .values(
                lease_expires_at=lease_expires_at,
                updated_at=timestamp,
            )
            .returning(Task.id)
            .execution_options(synchronize_session="fetch")
        )
        return (await self._session.execute(stmt)).scalar_one_or_none() is not None

    async def complete_task_fenced(
        self,
        task_id: uuid.UUID,
        *,
        lease_token: uuid.UUID,
        fencing_token: int,
        result_payload: dict[str, Any] | None,
        completed_at: datetime | None = None,
    ) -> bool:
        """Transition a RUNNING task to SUCCEEDED if ownership and fencing match."""
        timestamp = completed_at or utc_now()
        stmt = (
            update(Task)
            .where(
                Task.id == task_id,
                Task.status == TaskStatus.RUNNING.value,
                Task.lease_token == lease_token,
                Task.fencing_token == fencing_token,
            )
            .values(
                status=TaskStatus.SUCCEEDED.value,
                result=result_payload,
                error_type=None,
                error_message=None,
                completed_at=timestamp,
                assigned_worker_id=None,
                lease_token=None,
                lease_expires_at=None,
                updated_at=timestamp,
            )
            .returning(Task.id)
            .execution_options(synchronize_session="fetch")
        )
        return (await self._session.execute(stmt)).scalar_one_or_none() is not None

    async def fail_task_fenced(
        self,
        task_id: uuid.UUID,
        *,
        lease_token: uuid.UUID,
        fencing_token: int,
        target_status: TaskStatus,
        error_type: str,
        error_message: str,
        now: datetime | None = None,
    ) -> bool:
        """Transition a RUNNING task to RETRYING or DEAD_LETTER under exact fencing."""
        if target_status not in {TaskStatus.RETRYING, TaskStatus.DEAD_LETTER}:
            raise ValueError(
                f"fail_task_fenced target_status must be RETRYING or DEAD_LETTER, "
                f"got {target_status.value}."
            )
        timestamp = now or utc_now()
        values: dict[str, Any] = {
            "status": target_status.value,
            "error_type": error_type,
            "error_message": error_message,
            "assigned_worker_id": None,
            "lease_token": None,
            "lease_expires_at": None,
            "updated_at": timestamp,
        }
        if target_status is TaskStatus.RETRYING:
            values["next_run_at"] = None
        else:
            values["completed_at"] = timestamp

        stmt = (
            update(Task)
            .where(
                Task.id == task_id,
                Task.status == TaskStatus.RUNNING.value,
                Task.lease_token == lease_token,
                Task.fencing_token == fencing_token,
            )
            .values(**values)
            .returning(Task.id)
            .execution_options(synchronize_session="fetch")
        )
        return (await self._session.execute(stmt)).scalar_one_or_none() is not None

    async def schedule_retry_fenced(
        self,
        task_id: uuid.UUID,
        *,
        lease_token: uuid.UUID,
        fencing_token: int,
        next_run_at: datetime,
        error_type: str,
        error_message: str,
        now: datetime | None = None,
    ) -> bool:
        """Transition a RUNNING task to RETRYING with incremented retry_count and backoff."""
        timestamp = now or utc_now()
        stmt = (
            update(Task)
            .where(
                Task.id == task_id,
                Task.status == TaskStatus.RUNNING.value,
                Task.lease_token == lease_token,
                Task.fencing_token == fencing_token,
            )
            .values(
                status=TaskStatus.RETRYING.value,
                retry_count=Task.retry_count + 1,
                next_run_at=next_run_at,
                enqueued_at=None,
                error_type=error_type,
                error_message=error_message,
                assigned_worker_id=None,
                lease_token=None,
                lease_expires_at=None,
                updated_at=timestamp,
            )
            .returning(Task.id)
            .execution_options(synchronize_session="fetch")
        )
        return (await self._session.execute(stmt)).scalar_one_or_none() is not None

    async def dead_letter_task_fenced(
        self,
        task_id: uuid.UUID,
        *,
        lease_token: uuid.UUID,
        fencing_token: int,
        error_type: str,
        error_message: str,
        completed_at: datetime | None = None,
    ) -> bool:
        """Transition a RUNNING task to DEAD_LETTER under exact fencing."""
        return await self.fail_task_fenced(
            task_id,
            lease_token=lease_token,
            fencing_token=fencing_token,
            target_status=TaskStatus.DEAD_LETTER,
            error_type=error_type,
            error_message=error_message,
            now=completed_at,
        )

    async def preempt_task_fenced(
        self,
        task_id: uuid.UUID,
        *,
        lease_token: uuid.UUID,
        fencing_token: int,
        now: datetime | None = None,
    ) -> bool:
        """Return a RUNNING task to QUEUED on graceful shutdown without retrying."""
        timestamp = now or utc_now()
        stmt = (
            update(Task)
            .where(
                Task.id == task_id,
                Task.status == TaskStatus.RUNNING.value,
                Task.lease_token == lease_token,
                Task.fencing_token == fencing_token,
            )
            .values(
                status=TaskStatus.QUEUED.value,
                assigned_worker_id=None,
                lease_token=None,
                lease_expires_at=None,
                updated_at=timestamp,
            )
            .returning(Task.id)
            .execution_options(synchronize_session="fetch")
        )
        return (await self._session.execute(stmt)).scalar_one_or_none() is not None

    async def replay_dead_letter_task(
        self,
        task_id: uuid.UUID,
        *,
        now: datetime | None = None,
    ) -> Task | None:
        """Transition a DEAD_LETTER task back to QUEUED for explicit replay.

        Resets ``retry_count`` to 0 for a fresh retry budget while preserving
        ``current_attempt``, ``fencing_token``, and historical attempts/events.
        Leaves ``enqueued_at=NULL`` until Redis handoff completes so the outbox
        reconciler recovers any post-commit crash.
        """
        timestamp = now or utc_now()
        stmt = (
            update(Task)
            .where(
                Task.id == task_id,
                Task.status == TaskStatus.DEAD_LETTER.value,
                Task.lease_token.is_(None),
            )
            .values(
                status=TaskStatus.QUEUED.value,
                retry_count=0,
                next_run_at=None,
                enqueued_at=None,
                completed_at=None,
                assigned_worker_id=None,
                lease_token=None,
                lease_expires_at=None,
                result=None,
                error_type=None,
                error_message=None,
                updated_at=timestamp,
            )
            .returning(Task)
            .execution_options(populate_existing=True, synchronize_session="fetch")
        )
        return (await self._session.execute(stmt)).scalar_one_or_none()

    async def claim_due_scheduled_tasks(
        self,
        *,
        now: datetime,
        limit: int,
    ) -> list[Task]:
        """Lock a bounded batch of QUEUED future-scheduled tasks whose run time arrived."""
        stmt = (
            select(Task)
            .where(
                Task.status == TaskStatus.QUEUED.value,
                Task.next_run_at.is_not(None),
                Task.next_run_at <= now,
            )
            .order_by(Task.next_run_at.asc(), Task.id.asc())
            .limit(limit)
            .with_for_update(skip_locked=True)
        )
        return list((await self._session.execute(stmt)).scalars().all())

    async def claim_due_retry_tasks(
        self,
        *,
        now: datetime,
        limit: int,
    ) -> list[Task]:
        """Lock a bounded batch of RETRYING tasks ready to enter Redis priority queues."""
        stmt = (
            select(Task)
            .where(
                Task.status == TaskStatus.RETRYING.value,
                or_(Task.next_run_at.is_(None), Task.next_run_at <= now),
            )
            .order_by(Task.next_run_at.asc().nulls_first(), Task.id.asc())
            .limit(limit)
            .with_for_update(skip_locked=True)
        )
        return list((await self._session.execute(stmt)).scalars().all())

    async def claim_expired_running_leases(
        self,
        *,
        now: datetime,
        limit: int,
    ) -> list[Task]:
        """Lock a bounded batch of RUNNING tasks with expired authoritative PG leases."""
        stmt = (
            select(Task)
            .where(
                Task.status == TaskStatus.RUNNING.value,
                Task.lease_expires_at.is_not(None),
                Task.lease_expires_at <= now,
            )
            .order_by(Task.lease_expires_at.asc(), Task.id.asc())
            .limit(limit)
            .with_for_update(skip_locked=True)
        )
        return list((await self._session.execute(stmt)).scalars().all())

    async def claim_pending_outbox(self, *, limit: int) -> list[Task]:
        """Lock a bounded batch of PENDING tasks awaiting initial Redis dispatch."""
        stmt = (
            select(Task)
            .where(
                Task.status == TaskStatus.PENDING.value,
                Task.enqueued_at.is_(None),
            )
            .order_by(Task.created_at.asc(), Task.id.asc())
            .limit(limit)
            .with_for_update(skip_locked=True)
        )
        return list((await self._session.execute(stmt)).scalars().all())

    async def claim_replayed_outbox(self, *, limit: int) -> list[Task]:
        """Lock a bounded batch of replayed QUEUED tasks awaiting Redis handoff."""
        stmt = (
            select(Task)
            .where(
                Task.status == TaskStatus.QUEUED.value,
                Task.enqueued_at.is_(None),
                Task.next_run_at.is_(None),
            )
            .order_by(Task.updated_at.asc(), Task.id.asc())
            .limit(limit)
            .with_for_update(skip_locked=True)
        )
        return list((await self._session.execute(stmt)).scalars().all())

    async def mark_due_task_promoted(
        self,
        task_id: uuid.UUID,
        *,
        expected_status: TaskStatus,
        enqueued_at: datetime | None = None,
    ) -> bool:
        """Mark a promoted scheduled or retry task as QUEUED with next_run_at cleared."""
        timestamp = enqueued_at or utc_now()
        stmt = (
            update(Task)
            .where(
                Task.id == task_id,
                Task.status == expected_status.value,
            )
            .values(
                status=TaskStatus.QUEUED.value,
                next_run_at=None,
                enqueued_at=timestamp,
                updated_at=timestamp,
            )
            .returning(Task.id)
            .execution_options(synchronize_session="fetch")
        )
        return (await self._session.execute(stmt)).scalar_one_or_none() is not None

    async def transition_retry_to_queued_pending_dispatch(
        self,
        task_id: uuid.UUID,
        *,
        now: datetime | None = None,
    ) -> bool:
        """TX 1 for due retry promotion: RETRYING -> QUEUED with enqueued_at=NULL.

        Commits before publishing to Redis so workers immediately see QUEUED in
        PostgreSQL ``acquire_lease``. If Redis publication fails, the outbox
        reconciler recovers the durable ``QUEUED (enqueued_at IS NULL)`` row.
        """
        timestamp = now or utc_now()
        stmt = (
            update(Task)
            .where(
                Task.id == task_id,
                Task.status == TaskStatus.RETRYING.value,
            )
            .values(
                status=TaskStatus.QUEUED.value,
                next_run_at=None,
                enqueued_at=None,
                updated_at=timestamp,
            )
            .returning(Task.id)
            .execution_options(synchronize_session="fetch")
        )
        return (await self._session.execute(stmt)).scalar_one_or_none() is not None

    async def clear_due_next_run(
        self,
        task_id: uuid.UUID,
        *,
        expected_status: TaskStatus,
        now: datetime | None = None,
    ) -> bool:
        """Clear next_run_at without resurrecting a task that holds a terminal tombstone."""
        timestamp = now or utc_now()
        stmt = (
            update(Task)
            .where(
                Task.id == task_id,
                Task.status == expected_status.value,
            )
            .values(next_run_at=None, updated_at=timestamp)
            .returning(Task.id)
            .execution_options(synchronize_session="fetch")
        )
        return (await self._session.execute(stmt)).scalar_one_or_none() is not None

    async def list_reconstructable_batch(
        self,
        *,
        limit: int,
        after_created_at: datetime | None = None,
        after_id: uuid.UUID | None = None,
    ) -> list[Task]:
        """Return a deterministic keyset-paginated batch of broker-eligible tasks."""
        stmt = select(Task).where(
            Task.status.in_(
                [
                    TaskStatus.PENDING.value,
                    TaskStatus.QUEUED.value,
                    TaskStatus.RETRYING.value,
                ]
            )
        )
        if after_created_at is not None and after_id is not None:
            stmt = stmt.where(
                or_(
                    Task.created_at > after_created_at,
                    and_(Task.created_at == after_created_at, Task.id > after_id),
                )
            )
        stmt = stmt.order_by(Task.created_at.asc(), Task.id.asc()).limit(limit)
        return list((await self._session.execute(stmt)).scalars().all())
