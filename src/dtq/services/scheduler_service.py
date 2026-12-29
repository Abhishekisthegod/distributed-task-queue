"""Safe multi-instance scheduler promoting due future tasks and delayed retries."""

from __future__ import annotations

import logging
import uuid
from dataclasses import dataclass

from redis.exceptions import RedisError
from sqlalchemy.exc import SQLAlchemyError

from dtq.broker.queue import TaskQueueProtocol
from dtq.config import Settings
from dtq.db.models import utc_now
from dtq.db.repositories.event_repo import TaskEventRepository
from dtq.db.repositories.task_repo import TaskRepository
from dtq.db.session import DatabaseManager
from dtq.domain.enums import TaskEventType, TaskPriority, TaskStatus
from dtq.observability.logging import task_id_var

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class _ClaimedRetry:
    task_id: uuid.UUID
    priority: TaskPriority
    fencing_token: int
    retry_count: int


@dataclass(frozen=True)
class SchedulerTickResult:
    """Counters from a single scheduler promotion pass."""

    scheduled_promoted: int = 0
    retries_promoted: int = 0
    skipped_terminal: int = 0
    redis_errors: int = 0


class SchedulerService:
    """Promotes due delayed tasks and delayed retries using FOR UPDATE SKIP LOCKED.

    Retry promotion uses a strict two-transaction PostgreSQL-first handoff:
        TX 1 commits ``RETRYING -> QUEUED`` (``next_run_at=NULL``,
        ``enqueued_at=NULL``) so workers claiming immediately from Redis never
        observe a stale ``RETRYING`` row in ``acquire_lease``.
        Redis promotes the task idempotently (``allow_from_terminal=True``).
        TX 2 stamps ``enqueued_at`` and records the ``ENQUEUED`` event.
        If Redis fails between TX 1 and TX 2, ``OutboxReconcilerService``
        recovers the durable ``QUEUED (enqueued_at IS NULL)`` row safely.
    """

    def __init__(
        self,
        *,
        db: DatabaseManager,
        queue: TaskQueueProtocol,
        settings: Settings,
        service_id: str = "scheduler",
    ) -> None:
        self._db = db
        self._queue = queue
        self._settings = settings
        self._service_id = service_id

    async def run_once(self) -> SchedulerTickResult:
        """Promote one bounded batch of due scheduled tasks and due retries."""
        now = utc_now()
        batch_size = self._settings.scheduler_batch_size
        sched_count = 0
        retry_count = 0
        skipped_terminal = 0
        redis_errors = 0

        # 1. Promote due future-scheduled tasks (already status='QUEUED' in PG).
        #    allow_from_terminal=False prevents resurrecting cancelled/terminal tasks.
        async with self._db.session_factory() as session, session.begin():
            task_repo = TaskRepository(session)
            event_repo = TaskEventRepository(session)
            due_scheduled = await task_repo.claim_due_scheduled_tasks(now=now, limit=batch_size)
            for task in due_scheduled:
                token = task_id_var.set(str(task.id))
                try:
                    priority = TaskPriority(task.priority)
                    try:
                        res = await self._queue.promote_task(
                            task.id,
                            priority,
                            min_fencing_token=task.fencing_token,
                            allow_from_terminal=False,
                        )
                    except (RedisError, OSError, TimeoutError) as exc:
                        redis_errors += 1
                        logger.warning(
                            "Scheduler failed to promote delayed task to Redis; will retry",
                            extra={"service_id": self._service_id, "error": str(exc)},
                        )
                        continue

                    if res.state == "terminal":
                        await task_repo.clear_due_next_run(
                            task.id, expected_status=TaskStatus.QUEUED, now=now
                        )
                        skipped_terminal += 1
                        continue

                    updated = await task_repo.mark_due_task_promoted(
                        task.id,
                        expected_status=TaskStatus.QUEUED,
                        enqueued_at=now,
                    )
                    if updated:
                        await event_repo.append(
                            task_id=task.id,
                            event_type=TaskEventType.ENQUEUED,
                            metadata={
                                "queue": priority.value.lower(),
                                "promoted": True,
                                "delayed": False,
                                "scheduler_id": self._service_id,
                                "redis_state": res.state,
                            },
                            created_at=now,
                        )
                        sched_count += 1
                        logger.info(
                            "Scheduled task promoted",
                            extra={
                                "service_id": self._service_id,
                                "priority": priority.value,
                                "redis_state": res.state,
                            },
                        )
                finally:
                    task_id_var.reset(token)

        # 2. Two-transaction promotion for due retries (status='RETRYING' -> 'QUEUED').
        claimed_retries: list[_ClaimedRetry] = []
        async with self._db.session_factory() as session, session.begin():
            task_repo = TaskRepository(session)
            due_retries = await task_repo.claim_due_retry_tasks(now=now, limit=batch_size)
            for task in due_retries:
                priority = TaskPriority(task.priority)
                fencing = task.fencing_token
                retries = task.retry_count
                task_id = task.id
                updated = await task_repo.transition_retry_to_queued_pending_dispatch(
                    task_id,
                    now=now,
                )
                if updated:
                    claimed_retries.append(
                        _ClaimedRetry(
                            task_id=task_id,
                            priority=priority,
                            fencing_token=fencing,
                            retry_count=retries,
                        )
                    )

        for item in claimed_retries:
            token = task_id_var.set(str(item.task_id))
            try:
                try:
                    res = await self._queue.promote_task(
                        item.task_id,
                        item.priority,
                        min_fencing_token=item.fencing_token,
                        allow_from_terminal=True,
                    )
                except (RedisError, OSError, TimeoutError) as exc:
                    redis_errors += 1
                    logger.warning(
                        "Scheduler committed retry as QUEUED (enqueued_at=NULL) but Redis "
                        "promotion failed; outbox reconciler will republish",
                        extra={"service_id": self._service_id, "error": str(exc)},
                    )
                    continue

                if res.state == "inflight":
                    continue

                try:
                    async with self._db.session_factory() as session, session.begin():
                        updated = await TaskRepository(session).mark_queued_enqueued(
                            item.task_id,
                            enqueued_at=utc_now(),
                        )
                        if updated:
                            await TaskEventRepository(session).append(
                                task_id=item.task_id,
                                event_type=TaskEventType.ENQUEUED,
                                metadata={
                                    "queue": item.priority.value.lower(),
                                    "retry_promotion": True,
                                    "retry_count": item.retry_count,
                                    "delayed": False,
                                    "scheduler_id": self._service_id,
                                    "redis_state": res.state,
                                },
                                created_at=utc_now(),
                            )
                            retry_count += 1
                            logger.info(
                                "Retry promoted",
                                extra={
                                    "service_id": self._service_id,
                                    "priority": item.priority.value,
                                    "retry_count": item.retry_count,
                                    "redis_state": res.state,
                                },
                            )
                except (SQLAlchemyError, OSError) as exc:
                    logger.warning(
                        "Redis retry promotion succeeded but PG enqueued_at update failed; "
                        "outbox reconciler will converge safely",
                        extra={"service_id": self._service_id, "error": str(exc)},
                    )
            finally:
                task_id_var.reset(token)

        return SchedulerTickResult(
            scheduled_promoted=sched_count,
            retries_promoted=retry_count,
            skipped_terminal=skipped_terminal,
            redis_errors=redis_errors,
        )
