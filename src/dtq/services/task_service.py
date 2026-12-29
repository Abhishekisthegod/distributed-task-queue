"""Business logic for core task lifecycle management."""

from __future__ import annotations

import hmac
import logging
import uuid
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from redis.exceptions import RedisError
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from dtq.api.schemas.task import SortOrder, TaskCreateRequest
from dtq.broker.queue import TaskQueueProtocol
from dtq.config import Settings
from dtq.db.models import Task, TaskEvent, utc_now
from dtq.db.repositories.event_repo import TaskEventRepository
from dtq.db.repositories.task_repo import TaskRepository
from dtq.domain.enums import TaskEventType, TaskPriority, TaskStatus
from dtq.domain.exceptions import (
    IdempotencyConflictError,
    TaskCancellationConflictError,
    TaskNotFoundError,
)
from dtq.domain.idempotency import compute_task_request_hash
from dtq.observability.logging import request_id_var, task_id_var

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class TaskSubmissionResult:
    """Result returned from submitting a task."""

    task: Task
    replayed: bool


@dataclass(frozen=True)
class TaskDetailResult:
    """Task record paired with its ordered audit events."""

    task: Task
    events: list[TaskEvent]


@dataclass(frozen=True)
class TaskListResult:
    """Paginated task query result."""

    items: list[Task]
    total: int
    limit: int
    offset: int

    @property
    def has_more(self) -> bool:
        return self.offset + len(self.items) < self.total


class TaskService:
    """Coordinates explicit DB transactions, idempotency, and audit events."""

    def __init__(
        self,
        session: AsyncSession,
        settings: Settings,
        *,
        task_repo: TaskRepository | None = None,
        event_repo: TaskEventRepository | None = None,
        queue: TaskQueueProtocol | None = None,
    ) -> None:
        self._session = session
        self._settings = settings
        self._task_repo = task_repo or TaskRepository(session)
        self._event_repo = event_repo or TaskEventRepository(session)
        self._queue = queue

    async def create_task(self, request: TaskCreateRequest) -> TaskSubmissionResult:
        """Persist a new task and its CREATED event atomically.

        Uses atomic ``INSERT ... ON CONFLICT DO NOTHING`` on the partial unique
        index ``uq_tasks_idempotency_key``. Duplicate requests with matching
        canonical SHA-256 fingerprints return the existing task with
        ``replayed=True``. Mismatched payloads raise ``IdempotencyConflictError``.
        """
        max_retries = (
            request.max_retries
            if request.max_retries is not None
            else self._settings.default_max_retries
        )
        base_backoff_seconds = (
            request.base_backoff_seconds
            if request.base_backoff_seconds is not None
            else self._settings.default_base_backoff_seconds
        )
        timeout_seconds = (
            request.timeout_seconds
            if request.timeout_seconds is not None
            else self._settings.default_task_timeout_seconds
        )

        request_hash = compute_task_request_hash(
            task_type=request.task_type,
            payload=request.payload,
            priority=request.priority,
            scheduled_at=request.scheduled_at,
            max_retries=max_retries,
            base_backoff_seconds=base_backoff_seconds,
            timeout_seconds=timeout_seconds,
        )
        correlation_id = request_id_var.get()
        candidate_id = uuid.uuid4()
        now = utc_now()

        async with self._session.begin():
            inserted = await self._task_repo.insert_if_absent(
                task_id=candidate_id,
                task_type=request.task_type,
                payload=request.payload,
                priority=request.priority,
                max_retries=max_retries,
                base_backoff_seconds=base_backoff_seconds,
                timeout_seconds=timeout_seconds,
                scheduled_at=request.scheduled_at,
                next_run_at=request.scheduled_at,
                idempotency_key=request.idempotency_key,
                request_hash=request_hash,
                correlation_id=correlation_id,
                now=now,
            )

            if inserted is not None:
                event_meta: dict[str, Any] = {
                    "task_type": inserted.task_type,
                    "priority": inserted.priority,
                    "scheduled_at": (
                        request.scheduled_at.isoformat()
                        if request.scheduled_at is not None
                        else None
                    ),
                }
                await self._event_repo.append(
                    task_id=inserted.id,
                    event_type=TaskEventType.CREATED,
                    metadata=event_meta,
                    created_at=now,
                )
                task = inserted
                replayed = False
            else:
                if request.idempotency_key is None:
                    raise RuntimeError("Conflict occurred without an idempotency_key.")
                existing = await self._task_repo.get_by_idempotency_key(request.idempotency_key)
                if existing is None:
                    raise RuntimeError(
                        f"Idempotency conflict reported for '{request.idempotency_key}' "
                        "but existing task could not be loaded."
                    )
                existing_hash = existing.request_hash or self._compute_legacy_hash(existing)
                if not hmac.compare_digest(existing_hash, request_hash):
                    raise IdempotencyConflictError(request.idempotency_key, existing.id)
                task = existing
                replayed = True

        token = task_id_var.set(str(task.id))
        try:
            # TX 1 is already committed. Idempotent replays never publish again.
            if not replayed and self._queue is not None:
                task = await self._dispatch_after_commit(task, request)

            logger.info(
                "Task submission processed",
                extra={
                    "task_type": task.task_type,
                    "priority": task.priority,
                    "status": task.status,
                    "replayed": replayed,
                },
            )
        finally:
            task_id_var.reset(token)

        return TaskSubmissionResult(task=task, replayed=replayed)

    async def _dispatch_after_commit(
        self,
        task: Task,
        request: TaskCreateRequest,
    ) -> Task:
        """Publish to Redis outside any DB tx, then mark QUEUED in TX 2."""
        assert self._queue is not None
        dispatch_time = utc_now()
        priority = TaskPriority(task.priority)
        scheduled_at = request.scheduled_at
        is_delayed = scheduled_at is not None and scheduled_at > dispatch_time

        try:
            if is_delayed:
                assert scheduled_at is not None
                enqueue_res = await self._queue.enqueue_delayed(
                    task.id,
                    priority,
                    scheduled_at,
                    min_fencing_token=task.fencing_token,
                )
                queue_name = "delayed"
            else:
                enqueue_res = await self._queue.enqueue(
                    task.id,
                    priority,
                    min_fencing_token=task.fencing_token,
                )
                queue_name = priority.value.lower()
        except (RedisError, OSError, TimeoutError) as exc:
            logger.warning(
                "Redis enqueue failed; task remains durable in PostgreSQL as PENDING",
                extra={"error": str(exc), "delayed": is_delayed},
            )
            return task

        if enqueue_res.state == "terminal":
            logger.info(
                "Redis enqueue skipped because task holds a terminal tombstone",
                extra={"inserted": enqueue_res.inserted, "state": enqueue_res.state},
            )
            async with self._session.begin():
                current = await self._task_repo.get_by_id(task.id, populate_existing=True)
            return current if current is not None else task

        # Detach the committed TX 1 snapshot before TX 2 begins so a TX 2 rollback
        # cannot expire its attributes and trigger MissingGreenlet on response read.
        if task in self._session:
            self._session.expunge(task)

        # TX 2: conditionally transition PENDING -> QUEUED and record ENQUEUED event.
        needs_cleanup = False
        refreshed: Task | None = None
        try:
            async with self._session.begin():
                updated = await self._task_repo.mark_enqueued(
                    task.id,
                    enqueued_at=dispatch_time,
                )
                if updated:
                    if not is_delayed and scheduled_at is not None:
                        await self._task_repo.clear_due_next_run(
                            task.id,
                            expected_status=TaskStatus.QUEUED,
                            now=dispatch_time,
                        )
                    event_meta: dict[str, Any] = {
                        "queue": queue_name,
                        "delayed": is_delayed,
                    }
                    if is_delayed and scheduled_at is not None:
                        event_meta["scheduled_at"] = scheduled_at.isoformat()
                    await self._event_repo.append(
                        task_id=task.id,
                        event_type=TaskEventType.ENQUEUED,
                        metadata=event_meta,
                        created_at=dispatch_time,
                    )
                refreshed = await self._task_repo.get_by_id(
                    task.id,
                    populate_existing=True,
                )
                if not updated and refreshed is not None:
                    needs_cleanup = refreshed.status == TaskStatus.CANCELLED.value
        except (SQLAlchemyError, OSError) as exc:
            logger.warning(
                "Redis enqueue succeeded but PostgreSQL mark_enqueued failed; "
                "task remains PENDING with CREATED event intact",
                extra={"error": str(exc), "delayed": is_delayed},
            )
            return task

        if needs_cleanup:
            await self._safe_remove_queued(task.id)

        return refreshed if refreshed is not None else task

    async def _safe_remove_queued(self, task_id: uuid.UUID) -> None:
        """Best-effort Redis cleanup that never fails callers or removes inflight leases."""
        if self._queue is None:
            return
        try:
            result = await self._queue.remove_queued(task_id)
            if not result.removed and result.reason == "inflight":
                logger.info(
                    "Skipped Redis cancellation cleanup because task is inflight",
                    extra={"reason": result.reason},
                )
        except (RedisError, OSError, TimeoutError) as exc:
            logger.warning(
                "Best-effort Redis cancellation cleanup failed",
                extra={"error": str(exc)},
            )

    async def get_task(self, task_id: uuid.UUID) -> TaskDetailResult:
        """Retrieve a task and its ordered event history."""
        task = await self._task_repo.get_by_id(task_id)
        if task is None:
            raise TaskNotFoundError(task_id)
        events = await self._event_repo.list_by_task_id(task_id)
        return TaskDetailResult(task=task, events=events)

    async def list_tasks(
        self,
        *,
        limit: int = 20,
        offset: int = 0,
        status: TaskStatus | None = None,
        priority: TaskPriority | None = None,
        task_type: str | None = None,
        task_id: uuid.UUID | None = None,
        created_after: datetime | None = None,
        created_before: datetime | None = None,
        sort_by: str = "created_at",
        order: SortOrder = SortOrder.DESC,
    ) -> TaskListResult:
        """List tasks with SQL-level pagination and filtering."""
        items, total = await self._task_repo.list_tasks(
            limit=limit,
            offset=offset,
            status=status,
            priority=priority,
            task_type=task_type,
            task_id=task_id,
            created_after=created_after,
            created_before=created_before,
            sort_by=sort_by,
            order=order,
        )
        return TaskListResult(items=items, total=total, limit=limit, offset=offset)

    async def cancel_task(
        self,
        task_id: uuid.UUID,
        *,
        reason: str | None = None,
    ) -> TaskDetailResult:
        """Cancel a task directly if its state permits lease-safe cancellation.

        The conditional UPDATE and CANCELLED event insertion commit atomically.
        """
        now = utc_now()
        token = task_id_var.set(str(task_id))
        try:
            async with self._session.begin():
                # Lock the row on PostgreSQL so previous_status metadata is exact
                # and concurrent cancellations serialize cleanly. The conditional
                # UPDATE remains the authoritative guard on all dialects.
                existing_before = await self._task_repo.get_by_id(
                    task_id,
                    for_update=True,
                    populate_existing=True,
                )
                if existing_before is None:
                    raise TaskNotFoundError(task_id)
                previous_status = existing_before.status

                cancelled = await self._task_repo.cancel_if_directly_cancellable(
                    task_id,
                    now=now,
                )
                if cancelled is None:
                    current = await self._task_repo.get_by_id(
                        task_id,
                        populate_existing=True,
                    )
                    if current is None:
                        raise TaskNotFoundError(task_id)
                    raise self._build_cancellation_conflict(current)

                event_meta: dict[str, Any] = {"previous_status": previous_status}
                if reason is not None:
                    event_meta["reason"] = reason

                await self._event_repo.append(
                    task_id=cancelled.id,
                    event_type=TaskEventType.CANCELLED,
                    metadata=event_meta,
                    created_at=now,
                )
                events = await self._event_repo.list_by_task_id(cancelled.id)

            logger.info(
                "Task cancelled",
                extra={"previous_status": previous_status, "reason": reason},
            )
            if self._queue is not None and previous_status == TaskStatus.QUEUED.value:
                await self._safe_remove_queued(task_id)
            return TaskDetailResult(task=cancelled, events=events)
        finally:
            task_id_var.reset(token)

    @staticmethod
    def _compute_legacy_hash(task: Task) -> str:
        """Fallback canonical hash for pre-Phase-2 rows with request_hash=NULL."""
        return compute_task_request_hash(
            task_type=task.task_type,
            payload=task.payload,
            priority=TaskPriority(task.priority),
            scheduled_at=task.scheduled_at,
            max_retries=task.max_retries,
            base_backoff_seconds=task.base_backoff_seconds,
            timeout_seconds=task.timeout_seconds,
        )

    @staticmethod
    def _build_cancellation_conflict(task: Task) -> TaskCancellationConflictError:
        current_status = TaskStatus(task.status)
        if current_status is TaskStatus.RUNNING:
            message = (
                f"Task '{task.id}' is currently RUNNING with an active lease and "
                "cannot be cancelled directly in Phase 2."
            )
        elif task.lease_token is not None:
            message = f"Task '{task.id}' holds an active lease and cannot be cancelled directly."
        else:
            message = f"Task '{task.id}' cannot be cancelled from status '{current_status.value}'."
        return TaskCancellationConflictError(task.id, current_status, message)
