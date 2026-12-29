"""Outbox reconciler republishing committed PostgreSQL tasks missing from Redis."""

from __future__ import annotations

import logging
from dataclasses import dataclass

from redis.exceptions import RedisError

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
class OutboxTickResult:
    """Counters from a single outbox reconciliation pass."""

    pending_republished: int = 0
    replayed_republished: int = 0
    skipped_terminal: int = 0
    redis_errors: int = 0


class OutboxReconcilerService:
    """Republishes PENDING and replayed QUEUED tasks whose enqueued_at is NULL."""

    def __init__(
        self,
        *,
        db: DatabaseManager,
        queue: TaskQueueProtocol,
        settings: Settings,
        service_id: str = "outbox-reconciler",
    ) -> None:
        self._db = db
        self._queue = queue
        self._settings = settings
        self._service_id = service_id

    async def run_once(self) -> OutboxTickResult:
        """Process one bounded batch of pending and replayed outbox entries."""
        now = utc_now()
        batch_size = self._settings.outbox_batch_size
        pending_count = 0
        replayed_count = 0
        skipped_terminal = 0
        redis_errors = 0

        # 1. Initial PENDING outbox tasks (failed Redis publish or crashed before mark_enqueued).
        async with self._db.session_factory() as session, session.begin():
            task_repo = TaskRepository(session)
            event_repo = TaskEventRepository(session)
            pending_tasks = await task_repo.claim_pending_outbox(limit=batch_size)
            for task in pending_tasks:
                token = task_id_var.set(str(task.id))
                try:
                    priority = TaskPriority(task.priority)
                    had_next_run = task.next_run_at is not None
                    is_delayed = task.next_run_at is not None and task.next_run_at > now
                    try:
                        if is_delayed:
                            assert task.next_run_at is not None
                            res = await self._queue.enqueue_delayed(
                                task.id,
                                priority,
                                task.next_run_at,
                                min_fencing_token=task.fencing_token,
                            )
                            queue_name = "delayed"
                        else:
                            res = await self._queue.enqueue(
                                task.id,
                                priority,
                                min_fencing_token=task.fencing_token,
                            )
                            queue_name = priority.value.lower()
                    except (RedisError, OSError, TimeoutError) as exc:
                        redis_errors += 1
                        logger.warning(
                            "Outbox reconciler failed to publish PENDING task; will retry",
                            extra={"service_id": self._service_id, "error": str(exc)},
                        )
                        continue

                    if res.state == "terminal":
                        skipped_terminal += 1
                        logger.warning(
                            "Outbox task holds terminal tombstone in Redis; skipping resurrection",
                            extra={"service_id": self._service_id},
                        )
                        continue

                    updated = await task_repo.mark_enqueued(task.id, enqueued_at=now)
                    if updated:
                        if not is_delayed and had_next_run:
                            await task_repo.clear_due_next_run(
                                task.id,
                                expected_status=TaskStatus.QUEUED,
                                now=now,
                            )
                        await event_repo.append(
                            task_id=task.id,
                            event_type=TaskEventType.ENQUEUED,
                            metadata={
                                "queue": queue_name,
                                "delayed": is_delayed,
                                "outbox_reconciled": True,
                                "service_id": self._service_id,
                                "redis_inserted": res.inserted,
                                "redis_state": res.state,
                            },
                            created_at=now,
                        )
                        pending_count += 1
                        logger.info(
                            "Outbox task republished",
                            extra={
                                "service_id": self._service_id,
                                "queue": queue_name,
                                "redis_inserted": res.inserted,
                            },
                        )
                finally:
                    task_id_var.reset(token)

        # 2. Replayed QUEUED and retry-promoted QUEUED tasks whose Redis handoff is pending.
        async with self._db.session_factory() as session, session.begin():
            task_repo = TaskRepository(session)
            event_repo = TaskEventRepository(session)
            replayed_tasks = await task_repo.claim_replayed_outbox(limit=batch_size)
            for task in replayed_tasks:
                token = task_id_var.set(str(task.id))
                try:
                    priority = TaskPriority(task.priority)
                    retry_count = task.retry_count
                    is_retry_promotion = retry_count > 0
                    try:
                        res_p = await self._queue.promote_task(
                            task.id,
                            priority,
                            min_fencing_token=task.fencing_token,
                            allow_from_terminal=True,
                        )
                    except (RedisError, OSError, TimeoutError) as exc:
                        redis_errors += 1
                        logger.warning(
                            "Outbox reconciler failed to republish replayed task; will retry",
                            extra={"service_id": self._service_id, "error": str(exc)},
                        )
                        continue

                    if res_p.state == "inflight":
                        continue

                    updated = await task_repo.mark_queued_enqueued(task.id, enqueued_at=now)
                    if updated:
                        event_meta: dict[str, object] = {
                            "queue": priority.value.lower(),
                            "delayed": False,
                            "outbox_reconciled": True,
                            "service_id": self._service_id,
                            "redis_state": res_p.state,
                        }
                        if is_retry_promotion:
                            event_meta["retry_promotion"] = True
                            event_meta["retry_count"] = retry_count
                        else:
                            event_meta["replay"] = True
                        await event_repo.append(
                            task_id=task.id,
                            event_type=TaskEventType.ENQUEUED,
                            metadata=event_meta,
                            created_at=now,
                        )
                        replayed_count += 1
                        log_extra: dict[str, object] = {
                            "service_id": self._service_id,
                            "redis_state": res_p.state,
                        }
                        if is_retry_promotion:
                            log_extra["retry_promotion"] = True
                            log_extra["retry_count"] = retry_count
                        else:
                            log_extra["replay"] = True
                        logger.info("Outbox task republished", extra=log_extra)
                finally:
                    task_id_var.reset(token)

        return OutboxTickResult(
            pending_republished=pending_count,
            replayed_republished=replayed_count,
            skipped_terminal=skipped_terminal,
            redis_errors=redis_errors,
        )
