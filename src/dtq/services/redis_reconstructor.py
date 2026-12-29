"""Idempotent namespace-scoped Redis broker reconstruction from PostgreSQL."""

from __future__ import annotations

import logging
import uuid
from dataclasses import dataclass
from datetime import datetime

from redis.exceptions import RedisError

from dtq.broker.queue import TaskQueueProtocol
from dtq.db.models import utc_now
from dtq.db.repositories.task_repo import TaskRepository
from dtq.db.session import DatabaseManager
from dtq.domain.enums import TaskPriority, TaskStatus

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class ReconstructionReport:
    """Summary counters and resume cursor returned by RedisReconstructorService."""

    scanned: int
    enqueued_immediate: int
    enqueued_delayed: int
    already_present: int
    skipped_inflight: int
    skipped_terminal: int
    errors: int
    last_created_at: datetime | None
    last_task_id: uuid.UUID | None


class RedisReconstructorService:
    """Rebuilds broker state in an isolated Redis prefix from authoritative PostgreSQL.

    Safety guarantees:
        - Never calls FLUSHDB / FLUSHALL and never deletes unrelated keys.
        - Never overwrites active inflight leases belonging to live workers.
        - Preserves task priority, future scheduled/retry run times, and
          monotonic fencing_token seeds from PostgreSQL.
        - Processes bounded keyset-paginated batches so partial runs can resume.
        - Completely idempotent when executed multiple times.
    """

    def __init__(
        self,
        *,
        db: DatabaseManager,
        queue: TaskQueueProtocol,
        batch_size: int = 200,
    ) -> None:
        self._db = db
        self._queue = queue
        self._batch_size = batch_size

    async def reconstruct(
        self,
        *,
        after_created_at: datetime | None = None,
        after_id: uuid.UUID | None = None,
        max_batches: int | None = None,
    ) -> ReconstructionReport:
        now = utc_now()
        scanned = 0
        enqueued_immediate = 0
        enqueued_delayed = 0
        already_present = 0
        skipped_inflight = 0
        skipped_terminal = 0
        errors = 0
        cursor_ts = after_created_at
        cursor_id = after_id
        batches = 0

        logger.info(
            "Redis reconstruction started",
            extra={"batch_size": self._batch_size},
        )

        while True:
            if max_batches is not None and batches >= max_batches:
                break
            async with self._db.session_factory() as session:
                batch = await TaskRepository(session).list_reconstructable_batch(
                    limit=self._batch_size,
                    after_created_at=cursor_ts,
                    after_id=cursor_id,
                )
            if not batch:
                break
            batches += 1

            for task in batch:
                scanned += 1
                cursor_ts = task.created_at
                cursor_id = task.id
                priority = TaskPriority(task.priority)
                status = TaskStatus(task.status)
                is_future = task.next_run_at is not None and task.next_run_at > now

                try:
                    if is_future:
                        assert task.next_run_at is not None
                        res_enq = await self._queue.enqueue_delayed(
                            task.id,
                            priority,
                            task.next_run_at,
                            min_fencing_token=task.fencing_token,
                        )
                        if res_enq.inserted:
                            enqueued_delayed += 1
                        elif res_enq.state == "inflight":
                            skipped_inflight += 1
                        elif res_enq.state == "terminal":
                            skipped_terminal += 1
                        else:
                            already_present += 1
                    else:
                        allow_terminal = status is TaskStatus.RETRYING or (
                            status is TaskStatus.QUEUED and task.enqueued_at is None
                        )
                        res_prom = await self._queue.promote_task(
                            task.id,
                            priority,
                            min_fencing_token=task.fencing_token,
                            allow_from_terminal=allow_terminal,
                        )
                        if res_prom.promoted:
                            enqueued_immediate += 1
                        elif res_prom.state == "inflight":
                            skipped_inflight += 1
                        elif res_prom.state == "terminal":
                            skipped_terminal += 1
                        else:
                            already_present += 1
                except (RedisError, OSError, TimeoutError) as exc:
                    errors += 1
                    logger.error(
                        "Redis reconstruction error for task",
                        extra={"task_id": str(task.id), "error": str(exc)},
                    )

        report = ReconstructionReport(
            scanned=scanned,
            enqueued_immediate=enqueued_immediate,
            enqueued_delayed=enqueued_delayed,
            already_present=already_present,
            skipped_inflight=skipped_inflight,
            skipped_terminal=skipped_terminal,
            errors=errors,
            last_created_at=cursor_ts,
            last_task_id=cursor_id,
        )
        logger.info(
            "Redis reconstruction completed",
            extra={
                "scanned": report.scanned,
                "enqueued_immediate": report.enqueued_immediate,
                "enqueued_delayed": report.enqueued_delayed,
                "already_present": report.already_present,
                "skipped_inflight": report.skipped_inflight,
                "skipped_terminal": report.skipped_terminal,
                "errors": report.errors,
            },
        )
        return report
