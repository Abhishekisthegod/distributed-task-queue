"""Expired lease reaper recovering abandoned RUNNING tasks safely."""

from __future__ import annotations

import logging
import uuid
from dataclasses import dataclass
from datetime import datetime

from redis.exceptions import RedisError

from dtq.broker.queue import TaskQueueProtocol
from dtq.config import Settings
from dtq.db.models import utc_now
from dtq.db.repositories.attempt_repo import TaskAttemptRepository
from dtq.db.repositories.dlq_repo import DeadLetterRepository
from dtq.db.repositories.event_repo import TaskEventRepository
from dtq.db.repositories.task_repo import TaskRepository
from dtq.db.session import DatabaseManager
from dtq.domain.enums import (
    AttemptStatus,
    FailureReason,
    TaskEventType,
    TaskPriority,
    TaskStatus,
)
from dtq.domain.retry import compute_next_run_at
from dtq.observability.logging import task_id_var

logger = logging.getLogger(__name__)

# Terminal PostgreSQL task states eligible for orphaned Redis inflight cleanup.
# Includes "FAILED" defensively alongside current TaskStatus terminal values.
_TERMINAL_ORPHAN_STATUSES: frozenset[str] = frozenset(
    {
        TaskStatus.SUCCEEDED.value,
        TaskStatus.DEAD_LETTER.value,
        TaskStatus.CANCELLED.value,
        "FAILED",
    }
)


@dataclass(frozen=True)
class _RecoveredLease:
    task_id: uuid.UUID
    priority: TaskPriority
    expected_lease_token: uuid.UUID
    expected_fencing_token: int
    target: str  # "delayed" | "terminal"
    next_run_at: datetime | None


@dataclass(frozen=True)
class ReaperTickResult:
    """Counters from a single expired-lease recovery and orphan-cleanup pass."""

    recovered_for_retry: int = 0
    dead_lettered: int = 0
    orphans_cleaned: int = 0
    redis_errors: int = 0


class LeaseReaperService:
    """Recovers RUNNING tasks whose authoritative PostgreSQL lease has expired."""

    def __init__(
        self,
        *,
        db: DatabaseManager,
        queue: TaskQueueProtocol,
        settings: Settings,
        service_id: str = "lease-reaper",
    ) -> None:
        self._db = db
        self._queue = queue
        self._settings = settings
        self._service_id = service_id
        self._orphan_offset = 0

    async def run_once(self) -> ReaperTickResult:
        """Identify, recover in PG (FOR UPDATE SKIP LOCKED), and clean up expired Redis leases."""
        now = utc_now()
        recovered: list[_RecoveredLease] = []
        retry_count = 0
        dlq_count = 0

        async with self._db.session_factory() as session, session.begin():
            task_repo = TaskRepository(session)
            attempt_repo = TaskAttemptRepository(session)
            event_repo = TaskEventRepository(session)
            dlq_repo = DeadLetterRepository(session)

            expired_tasks = await task_repo.claim_expired_running_leases(
                now=now,
                limit=self._settings.reaper_batch_size,
            )

            for task in expired_tasks:
                # Re-verify lease fields inside the lock.
                if (
                    task.lease_token is None
                    or task.lease_expires_at is None
                    or task.lease_expires_at > now
                ):
                    continue

                old_lease = task.lease_token
                old_fencing = task.fencing_token
                old_worker = task.assigned_worker_id
                attempt_number = task.current_attempt
                prev_retry_count = task.retry_count
                max_retries = task.max_retries
                base_backoff = task.base_backoff_seconds
                task_type = task.task_type
                task_payload = dict(task.payload)
                priority = TaskPriority(task.priority)
                expired_at_iso = task.lease_expires_at.isoformat()

                token = task_id_var.set(str(task.id))
                try:
                    can_retry = prev_retry_count < max_retries
                    await attempt_repo.finalize_attempt(
                        task_id=task.id,
                        attempt_number=attempt_number,
                        lease_token=old_lease,
                        fencing_token=old_fencing,
                        status=AttemptStatus.LEASE_EXPIRED,
                        finished_at=now,
                        error_type="LeaseExpired",
                        error_message=(
                            f"Worker lease expired at {expired_at_iso} and was recovered "
                            f"by {self._service_id}."
                        ),
                        is_retryable=can_retry,
                    )
                    await event_repo.append(
                        task_id=task.id,
                        event_type=TaskEventType.LEASE_EXPIRED,
                        worker_id=old_worker,
                        metadata={
                            "service_id": self._service_id,
                            "attempt": attempt_number,
                            "fencing_token": old_fencing,
                            "lease_expired_at": expired_at_iso,
                        },
                        created_at=now,
                    )
                    logger.warning(
                        "Lease expired",
                        extra={
                            "service_id": self._service_id,
                            "previous_worker_id": old_worker,
                            "attempt": attempt_number,
                            "fencing_token": old_fencing,
                        },
                    )

                    if can_retry:
                        effective_base = min(
                            base_backoff,
                            self._settings.default_max_backoff_seconds,
                        )
                        next_run_at, delay = compute_next_run_at(
                            now,
                            base_delay_seconds=effective_base,
                            retry_count=prev_retry_count,
                            max_delay_seconds=self._settings.default_max_backoff_seconds,
                            jitter_ratio=self._settings.retry_jitter_ratio,
                        )
                        updated = await task_repo.schedule_retry_fenced(
                            task.id,
                            lease_token=old_lease,
                            fencing_token=old_fencing,
                            next_run_at=next_run_at,
                            error_type="LeaseExpired",
                            error_message="Worker lease expired before completion.",
                            now=now,
                        )
                        if not updated:
                            continue
                        new_retry_count = prev_retry_count + 1
                        await event_repo.append(
                            task_id=task.id,
                            event_type=TaskEventType.RETRY_SCHEDULED,
                            metadata={
                                "service_id": self._service_id,
                                "reason": "lease_expired",
                                "retry_count": new_retry_count,
                                "max_retries": max_retries,
                                "delay_seconds": round(delay, 3),
                                "next_run_at": next_run_at.isoformat(),
                            },
                            created_at=now,
                        )
                        recovered.append(
                            _RecoveredLease(
                                task_id=task.id,
                                priority=priority,
                                expected_lease_token=old_lease,
                                expected_fencing_token=old_fencing,
                                target="delayed",
                                next_run_at=next_run_at,
                            )
                        )
                        retry_count += 1
                        logger.info(
                            "Lease recovered for retry",
                            extra={
                                "service_id": self._service_id,
                                "previous_worker_id": old_worker,
                                "fencing_token": old_fencing,
                                "next_run_at": next_run_at.isoformat(),
                            },
                        )
                    else:
                        err_msg = f"Task exhausted max retries ({max_retries}) after lease expiry."
                        updated = await task_repo.dead_letter_task_fenced(
                            task.id,
                            lease_token=old_lease,
                            fencing_token=old_fencing,
                            error_type="LeaseExpired",
                            error_message=err_msg,
                            completed_at=now,
                        )
                        if not updated:
                            continue
                        await dlq_repo.upsert_unresolved(
                            task_id=task.id,
                            task_type=task_type,
                            priority=priority,
                            payload=task_payload,
                            failure_reason=FailureReason.MAX_RETRIES_EXCEEDED,
                            last_error_type="LeaseExpired",
                            last_error_message=err_msg,
                            last_error_traceback=None,
                            total_attempts=attempt_number,
                            failed_at=now,
                        )
                        await event_repo.append(
                            task_id=task.id,
                            event_type=TaskEventType.MOVED_TO_DLQ,
                            metadata={
                                "service_id": self._service_id,
                                "failure_reason": FailureReason.MAX_RETRIES_EXCEEDED.value,
                                "total_attempts": attempt_number,
                                "fencing_token": old_fencing,
                            },
                            created_at=now,
                        )
                        recovered.append(
                            _RecoveredLease(
                                task_id=task.id,
                                priority=priority,
                                expected_lease_token=old_lease,
                                expected_fencing_token=old_fencing,
                                target="terminal",
                                next_run_at=None,
                            )
                        )
                        dlq_count += 1
                        logger.warning(
                            "Task exhausted and dead-lettered after lease expiry",
                            extra={
                                "service_id": self._service_id,
                                "total_attempts": attempt_number,
                                "fencing_token": old_fencing,
                            },
                        )
                finally:
                    task_id_var.reset(token)

        # Post-commit Redis cleanup guarded strictly by (expected_lease_token, expected_fencing).
        redis_errors = 0
        for rec in recovered:
            try:
                res = await self._queue.reap_inflight(
                    rec.task_id,
                    rec.priority,
                    expected_lease_token=rec.expected_lease_token,
                    expected_fencing_token=rec.expected_fencing_token,
                    target=rec.target,
                    run_at=rec.next_run_at,
                )
                if not res.reaped:
                    logger.warning(
                        "Redis lease reap skipped after PG recovery (PG remains authoritative)",
                        extra={
                            "service_id": self._service_id,
                            "task_id": str(rec.task_id),
                            "reason": res.reason,
                            "fencing_token": rec.expected_fencing_token,
                        },
                    )
            except (RedisError, OSError, TimeoutError) as exc:
                redis_errors += 1
                logger.warning(
                    "Redis cleanup failed after PG lease recovery; scheduler will recover",
                    extra={
                        "service_id": self._service_id,
                        "task_id": str(rec.task_id),
                        "error": str(exc),
                    },
                )

        orphans_cleaned, orphan_redis_errors = await self._cleanup_orphaned_inflight()
        redis_errors += orphan_redis_errors

        return ReaperTickResult(
            recovered_for_retry=retry_count,
            dead_lettered=dlq_count,
            orphans_cleaned=orphans_cleaned,
            redis_errors=redis_errors,
        )

    async def _cleanup_orphaned_inflight(self) -> tuple[int, int]:
        """Safely remove expired Redis inflight entries whose PG task is terminal.

        PostgreSQL remains authoritative: RUNNING tasks, non-terminal states,
        missing PG rows, unexpected non-null PG leases, corrupt Redis metadata,
        and entries whose Redis fencing token exceeds PostgreSQL all fail closed.
        """
        batch_size = self._settings.reaper_batch_size
        try:
            candidates = await self._queue.list_expired_inflight(
                limit=batch_size,
                offset=self._orphan_offset,
            )
        except (RedisError, OSError, TimeoutError) as exc:
            logger.warning(
                "Failed to list expired Redis inflight entries for orphan cleanup",
                extra={"service_id": self._service_id, "error": str(exc)},
            )
            return 0, 1

        if not candidates:
            self._orphan_offset = 0
            return 0, 0

        async with self._db.session_factory() as session:
            tasks_by_id = await TaskRepository(session).get_by_ids([c.task_id for c in candidates])

        cleaned = 0
        redis_errors = 0
        for candidate in candidates:
            if candidate.lease_token is None or candidate.fencing_token is None:
                logger.warning(
                    "Orphan cleanup skipped entry with missing or corrupt inflight metadata",
                    extra={
                        "service_id": self._service_id,
                        "task_id": str(candidate.task_id),
                        "worker_id": candidate.worker_id,
                    },
                )
                continue

            task = tasks_by_id.get(candidate.task_id)
            if task is None:
                logger.warning(
                    "Orphan cleanup skipped entry missing from PostgreSQL",
                    extra={
                        "service_id": self._service_id,
                        "task_id": str(candidate.task_id),
                        "fencing_token": candidate.fencing_token,
                    },
                )
                continue

            # Never disturb a task that is still RUNNING or non-terminal in PG.
            if task.status == TaskStatus.RUNNING.value:
                continue
            if task.status not in _TERMINAL_ORPHAN_STATUSES:
                continue

            if task.lease_token is not None:
                logger.warning(
                    "Orphan cleanup skipped terminal task that still holds a PG lease",
                    extra={
                        "service_id": self._service_id,
                        "task_id": str(candidate.task_id),
                        "pg_status": task.status,
                    },
                )
                continue

            if candidate.fencing_token > task.fencing_token:
                logger.warning(
                    "Orphan cleanup skipped entry whose Redis fencing exceeds PostgreSQL",
                    extra={
                        "service_id": self._service_id,
                        "task_id": str(candidate.task_id),
                        "redis_fencing_token": candidate.fencing_token,
                        "pg_fencing_token": task.fencing_token,
                    },
                )
                continue

            try:
                res = await self._queue.cleanup_orphan_inflight(
                    candidate.task_id,
                    expected_lease_token=candidate.lease_token,
                    expected_fencing_token=candidate.fencing_token,
                    authoritative_fencing_token=task.fencing_token,
                )
            except (RedisError, OSError, TimeoutError) as exc:
                redis_errors += 1
                logger.warning(
                    "Redis cleanup failed for orphaned inflight entry; will retry",
                    extra={
                        "service_id": self._service_id,
                        "task_id": str(candidate.task_id),
                        "error": str(exc),
                    },
                )
                continue

            if res.reaped:
                cleaned += 1
                logger.info(
                    "Orphaned Redis inflight entry cleaned",
                    extra={
                        "service_id": self._service_id,
                        "task_id": str(candidate.task_id),
                        "pg_status": task.status,
                        "previous_worker_id": candidate.worker_id,
                        "fencing_token": candidate.fencing_token,
                        "authoritative_fencing_token": task.fencing_token,
                    },
                )
            elif res.reason != "not_inflight":
                logger.warning(
                    "Skipped orphaned Redis inflight cleanup",
                    extra={
                        "service_id": self._service_id,
                        "task_id": str(candidate.task_id),
                        "reason": res.reason,
                        "fencing_token": candidate.fencing_token,
                    },
                )

        if len(candidates) < batch_size:
            self._orphan_offset = 0
        else:
            # Advance past uncleaned rows (e.g., RUNNING tasks) to prevent HOL blocking.
            self._orphan_offset += max(0, len(candidates) - cleaned)

        return cleaned, redis_errors
