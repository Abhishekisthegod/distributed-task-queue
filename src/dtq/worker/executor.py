"""Fenced task executor with safe sync-thread isolation and PG-first finalization."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import threading
import time
import traceback
import uuid
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Literal

from redis.exceptions import RedisError
from sqlalchemy.exc import IntegrityError, SQLAlchemyError

from dtq.broker.queue import TaskQueueProtocol
from dtq.config import Settings
from dtq.db.models import utc_now
from dtq.db.repositories.attempt_repo import TaskAttemptRepository
from dtq.db.repositories.dlq_repo import DeadLetterRepository
from dtq.db.repositories.event_repo import TaskEventRepository
from dtq.db.repositories.task_repo import TaskRepository
from dtq.db.repositories.worker_repo import WorkerRepository
from dtq.db.session import DatabaseManager
from dtq.domain.enums import (
    AttemptStatus,
    FailureReason,
    TaskEventType,
    TaskPriority,
    TaskStatus,
)
from dtq.domain.exceptions import (
    NonRetryableTaskError,
    RetryableTaskError,
    TaskPreemptedError,
)
from dtq.domain.retry import compute_next_run_at
from dtq.observability.logging import (
    attempt_var,
    request_id_var,
    task_id_var,
    worker_id_var,
)
from dtq.tasks.context import TaskExecutionContext
from dtq.tasks.registry import TaskDefinition, UnknownTaskTypeError

logger = logging.getLogger(__name__)

MAX_TRACEBACK_CHARS = 8192
_TRUNCATION_PREFIX = "...[truncated]...\n"


def truncate_traceback(tb_text: str | None, *, limit: int = MAX_TRACEBACK_CHARS) -> str | None:
    """Truncate tracebacks preserving the trailing exception message and root frame."""
    if tb_text is None or len(tb_text) <= limit:
        return tb_text
    keep = max(0, limit - len(_TRUNCATION_PREFIX))
    return f"{_TRUNCATION_PREFIX}{tb_text[-keep:]}" if keep > 0 else tb_text[-limit:]


@dataclass(frozen=True)
class _SyncOutcome:
    """Thread-captured handler result stored before signalling thread_done."""

    ok: bool
    value: Any = None
    exc: BaseException | None = None
    tb_text: str | None = None


@dataclass(frozen=True)
class FailureClassification:
    """Structured mapping of an execution failure to Phase 5 DB/DLQ states."""

    attempt_status: AttemptStatus
    target_task_status: TaskStatus
    is_retryable: bool | None
    error_type: str
    error_message: str
    error_traceback: str | None
    failure_reason: FailureReason | None = None


def classify_exception(
    exc: BaseException,
    *,
    tb_text: str | None = None,
    retryable_exception_types: frozenset[str] = frozenset(),
) -> FailureClassification:
    """Classify a handler exception.

    Phase 5 policy: unknown exceptions are NOT retried by default unless they
    subclass ``RetryableTaskError`` / ``TimeoutError`` or match a class name
    explicitly configured in ``RETRYABLE_EXCEPTION_TYPES``.
    """
    error_type = type(exc).__name__
    error_message = str(exc) or error_type

    if isinstance(exc, TaskPreemptedError):
        return FailureClassification(
            attempt_status=AttemptStatus.PREEMPTED,
            target_task_status=TaskStatus.QUEUED,
            is_retryable=None,
            error_type=error_type,
            error_message=error_message,
            error_traceback=None,
            failure_reason=None,
        )

    if isinstance(exc, UnknownTaskTypeError):
        return FailureClassification(
            attempt_status=AttemptStatus.FAILED,
            target_task_status=TaskStatus.DEAD_LETTER,
            is_retryable=False,
            error_type=error_type,
            error_message=error_message,
            error_traceback=truncate_traceback(tb_text),
            failure_reason=FailureReason.POISON_PILL,
        )

    if isinstance(exc, NonRetryableTaskError):
        return FailureClassification(
            attempt_status=AttemptStatus.FAILED,
            target_task_status=TaskStatus.DEAD_LETTER,
            is_retryable=False,
            error_type=error_type,
            error_message=error_message,
            error_traceback=truncate_traceback(tb_text),
            failure_reason=FailureReason.NON_RETRYABLE_ERROR,
        )

    if isinstance(exc, TimeoutError):
        return FailureClassification(
            attempt_status=AttemptStatus.TIMED_OUT,
            target_task_status=TaskStatus.RETRYING,
            is_retryable=True,
            error_type=error_type,
            error_message=error_message,
            error_traceback=truncate_traceback(tb_text),
            failure_reason=FailureReason.TIMEOUT_EXHAUSTED,
        )

    if isinstance(exc, RetryableTaskError):
        return FailureClassification(
            attempt_status=AttemptStatus.FAILED,
            target_task_status=TaskStatus.RETRYING,
            is_retryable=True,
            error_type=error_type,
            error_message=error_message,
            error_traceback=truncate_traceback(tb_text),
            failure_reason=FailureReason.MAX_RETRIES_EXCEEDED,
        )

    if retryable_exception_types and any(
        cls.__name__ in retryable_exception_types for cls in type(exc).__mro__
    ):
        return FailureClassification(
            attempt_status=AttemptStatus.FAILED,
            target_task_status=TaskStatus.RETRYING,
            is_retryable=True,
            error_type=error_type,
            error_message=error_message,
            error_traceback=truncate_traceback(tb_text),
            failure_reason=FailureReason.MAX_RETRIES_EXCEEDED,
        )

    # Unknown exceptions are NOT retried by default in Phase 5.
    return FailureClassification(
        attempt_status=AttemptStatus.FAILED,
        target_task_status=TaskStatus.DEAD_LETTER,
        is_retryable=False,
        error_type=error_type,
        error_message=error_message,
        error_traceback=truncate_traceback(tb_text),
        failure_reason=FailureReason.NON_RETRYABLE_ERROR,
    )


@dataclass
class ActiveTaskHandle:
    """Tracks lease, monotonic renewal deadline, and thread exit for an active task."""

    task_id: uuid.UUID
    task_type: str
    priority: TaskPriority
    worker_id: str
    lease_token: uuid.UUID
    fencing_token: int
    attempt_number: int
    timeout_seconds: int
    correlation_id: str | None
    started_at: datetime
    started_monotonic: float
    last_confirmed_monotonic: float
    monotonic_deadline: float
    is_sync: bool = False
    cancel_event: threading.Event = field(default_factory=threading.Event)
    thread_done: asyncio.Event | None = None
    asyncio_task: asyncio.Task[None] | None = None
    cancel_reason: Literal["shutdown", "lease_lost", "timeout"] | None = None
    ownership_lost: bool = False
    stop_renewal: bool = False
    consecutive_renew_failures: int = 0
    stuck_thread: bool = False

    def mark_ownership_lost(self) -> None:
        """Stop all further renewals/writes and request immediate cancellation."""
        self.ownership_lost = True
        self.stop_renewal = True
        if self.cancel_reason is None:
            self.cancel_reason = "lease_lost"
        self.cancel_event.set()
        if self.asyncio_task is not None and not self.asyncio_task.done():
            self.asyncio_task.cancel()


class TaskExecutor:
    """Executes registered handlers safely with PG-first fenced finalization.

    Engineering note:
        Synchronous handlers execute inside a dedicated ThreadPoolExecutor
        because cancelling an asyncio task cannot terminate an OS thread.
        ``shutdown(wait=False, cancel_futures=True)`` only cancels unstarted
        queued futures and does NOT terminate running threads or guarantee
        prompt Python interpreter exit.
    """

    def __init__(
        self,
        *,
        worker_id: str,
        settings: Settings,
        db: DatabaseManager,
        queue: TaskQueueProtocol,
    ) -> None:
        self._worker_id = worker_id
        self._settings = settings
        self._db = db
        self._queue = queue
        self._thread_pool = ThreadPoolExecutor(
            max_workers=settings.worker_concurrency,
            thread_name_prefix=f"{worker_id}-sync",
        )

    def shutdown_thread_pool(self, *, stuck_count: int = 0) -> None:
        """Request non-blocking thread pool shutdown (does NOT kill running threads)."""
        if stuck_count > 0:
            logger.error(
                "Shutting down ThreadPoolExecutor with non-cooperative thread(s) still running; "
                "shutdown(wait=False, cancel_futures=True) does not terminate running threads "
                "or guarantee prompt interpreter exit. Process may wait until Docker SIGKILL.",
                extra={"stuck_thread_count": stuck_count},
            )
        self._thread_pool.shutdown(wait=False, cancel_futures=True)

    async def execute(
        self,
        handle: ActiveTaskHandle,
        definition: TaskDefinition,
        payload: dict[str, Any],
    ) -> None:
        """Execute a handler whose PostgreSQL lease is already committed."""
        handle.is_sync = not definition.is_async
        effective_timeout = (
            handle.timeout_seconds
            if handle.timeout_seconds > 0
            else (definition.default_timeout_seconds or self._settings.default_task_timeout_seconds)
        )
        t_task = task_id_var.set(str(handle.task_id))
        t_worker = worker_id_var.set(handle.worker_id)
        t_attempt = attempt_var.set(handle.attempt_number)
        t_req = request_id_var.set(handle.correlation_id)

        ctx = TaskExecutionContext(
            task_id=handle.task_id,
            task_type=handle.task_type,
            attempt_number=handle.attempt_number,
            worker_id=handle.worker_id,
            fencing_token=handle.fencing_token,
            timeout_seconds=effective_timeout,
            correlation_id=handle.correlation_id,
            logger=logger,
            cancel_event=handle.cancel_event,
        )

        try:
            if definition.is_async:
                await self._execute_async(handle, definition, payload, ctx, effective_timeout)
            else:
                await self._execute_sync(handle, definition, payload, ctx, effective_timeout)
        finally:
            task_id_var.reset(t_task)
            worker_id_var.reset(t_worker)
            attempt_var.reset(t_attempt)
            request_id_var.reset(t_req)

    async def finalize_unregistered_task(
        self,
        handle: ActiveTaskHandle,
        exc: UnknownTaskTypeError,
    ) -> None:
        """Fail an unregistered task_type as non-retryable DEAD_LETTER (PG first)."""
        classification = classify_exception(exc)
        await self.finalize_failed(handle, classification, duration_ms=0)

    async def _execute_async(
        self,
        handle: ActiveTaskHandle,
        definition: TaskDefinition,
        payload: dict[str, Any],
        ctx: TaskExecutionContext,
        effective_timeout: int,
    ) -> None:
        try:
            async with asyncio.timeout(effective_timeout):
                raw_result = await definition.handler(payload, ctx)
        except asyncio.CancelledError:
            if handle.ownership_lost or handle.cancel_reason == "lease_lost":
                logger.warning("Async task cancelled due to lost lease; skipping DB/Redis writes")
                return
            if handle.cancel_reason == "shutdown":
                await self.finalize_preempted(handle, self._elapsed_ms(handle))
                return
            raise
        except Exception as exc:
            if handle.ownership_lost:
                logger.warning("Async task raised after losing lease; skipping DB/Redis writes")
                return
            tb_text = traceback.format_exc()
            classification = classify_exception(
                exc,
                tb_text=tb_text,
                retryable_exception_types=self._settings.parsed_retryable_exception_types(),
            )
            if classification.attempt_status is AttemptStatus.PREEMPTED:
                await self.finalize_preempted(handle, self._elapsed_ms(handle))
            else:
                await self.finalize_failed(handle, classification, self._elapsed_ms(handle))
            return

        if handle.ownership_lost:
            logger.warning("Async task finished after losing lease; discarding result")
            return
        await self.finalize_succeeded(
            handle,
            self._normalize_result(raw_result),
            self._elapsed_ms(handle),
        )

    async def _execute_sync(
        self,
        handle: ActiveTaskHandle,
        definition: TaskDefinition,
        payload: dict[str, Any],
        ctx: TaskExecutionContext,
        effective_timeout: int,
    ) -> None:
        loop = asyncio.get_running_loop()
        thread_done = asyncio.Event()
        handle.thread_done = thread_done
        outcome_lock = threading.Lock()
        outcome_box: list[_SyncOutcome] = []

        def _thread_entry() -> None:
            try:
                value = definition.handler(payload, ctx)
            except BaseException as exc:
                tb_text = traceback.format_exc()
                with outcome_lock:
                    outcome_box.append(_SyncOutcome(ok=False, exc=exc, tb_text=tb_text))
            else:
                with outcome_lock:
                    outcome_box.append(_SyncOutcome(ok=True, value=value))
            finally:
                # Signal only AFTER storing the handler outcome so callers never
                # depend on the executor Future resolving before thread_done wakes.
                # Event loop may already be closed during forced shutdown teardown.
                with contextlib.suppress(RuntimeError):
                    loop.call_soon_threadsafe(thread_done.set)

        loop.run_in_executor(self._thread_pool, _thread_entry)

        try:
            async with asyncio.timeout(effective_timeout):
                await asyncio.shield(thread_done.wait())
        except TimeoutError:
            handle.cancel_reason = "timeout"
            handle.cancel_event.set()
            exited = await self._wait_for_thread_unwind(
                handle,
                thread_done,
                self._settings.sync_cancel_grace_seconds,
            )
            if not exited:
                await self._handle_stuck_sync_thread(
                    handle,
                    thread_done,
                    context_label="timeout",
                )
                return
            if handle.ownership_lost:
                return
            timeout_exc = TimeoutError(
                f"Synchronous task exceeded timeout of {effective_timeout}s."
            )
            classification = classify_exception(timeout_exc)
            await self.finalize_failed(handle, classification, self._elapsed_ms(handle))
            return
        except asyncio.CancelledError:
            handle.cancel_event.set()
            if handle.ownership_lost or handle.cancel_reason == "lease_lost":
                logger.warning("Sync task interrupted due to lost lease; holding slot until exit")
                await self._hold_slot_until_exit_or_shutdown(handle, thread_done)
                return

            if handle.cancel_reason == "shutdown":
                exited = await self._wait_for_thread_unwind(
                    handle,
                    thread_done,
                    self._settings.sync_cancel_grace_seconds,
                )
                if not exited:
                    handle.stuck_thread = True
                    handle.stop_renewal = True
                    handle.ownership_lost = True
                    logger.error(
                        "Synchronous handler still running after shutdown grace expired; "
                        "refusing to mark PREEMPTED, requeue, or ACK Redis. "
                        "PostgreSQL task remains RUNNING with lease intact; "
                        "process may remain alive until Docker stop_grace_period / SIGKILL.",
                        extra={
                            "task_id": str(handle.task_id),
                            "fencing_token": handle.fencing_token,
                            "attempt": handle.attempt_number,
                        },
                    )
                    return

                # Thread exited cleanly before shutdown deadline.
                if handle.ownership_lost:
                    return
                outcome = self._read_sync_outcome(outcome_lock, outcome_box)
                if not outcome.ok:
                    assert outcome.exc is not None
                    if not isinstance(outcome.exc, Exception):
                        raise outcome.exc from None
                    await self.finalize_preempted(handle, self._elapsed_ms(handle))
                    return
                await self.finalize_succeeded(
                    handle,
                    self._normalize_result(outcome.value),
                    self._elapsed_ms(handle),
                )
                return
            raise

        # Thread exited before timeout and without cancellation.
        if handle.ownership_lost:
            logger.warning("Sync task finished after losing lease; discarding result")
            return

        outcome = self._read_sync_outcome(outcome_lock, outcome_box)
        if not outcome.ok:
            assert outcome.exc is not None
            if not isinstance(outcome.exc, Exception):
                raise outcome.exc
            classification = classify_exception(
                outcome.exc,
                tb_text=outcome.tb_text,
                retryable_exception_types=self._settings.parsed_retryable_exception_types(),
            )
            if classification.attempt_status is AttemptStatus.PREEMPTED:
                await self.finalize_preempted(handle, self._elapsed_ms(handle))
            else:
                await self.finalize_failed(handle, classification, self._elapsed_ms(handle))
            return

        await self.finalize_succeeded(
            handle,
            self._normalize_result(outcome.value),
            self._elapsed_ms(handle),
        )

    @staticmethod
    def _read_sync_outcome(
        outcome_lock: threading.Lock,
        outcome_box: list[_SyncOutcome],
    ) -> _SyncOutcome:
        with outcome_lock:
            if not outcome_box:
                raise RuntimeError("Synchronous handler exited without recording an outcome.")
            return outcome_box[0]

    async def _wait_for_thread_unwind(
        self,
        handle: ActiveTaskHandle,
        thread_done: asyncio.Event,
        grace_seconds: float,
    ) -> bool:
        try:
            await asyncio.wait_for(asyncio.shield(thread_done.wait()), timeout=grace_seconds)
            return True
        except TimeoutError:
            return False
        except asyncio.CancelledError:
            if handle.cancel_reason == "shutdown":
                return thread_done.is_set()
            raise

    async def _handle_stuck_sync_thread(
        self,
        handle: ActiveTaskHandle,
        thread_done: asyncio.Event,
        *,
        context_label: str,
    ) -> None:
        handle.stuck_thread = True
        handle.stop_renewal = True
        handle.ownership_lost = True
        logger.error(
            "Synchronous handler did not exit after %s cancel grace; "
            "refusing to requeue, clear lease, or ACK Redis while thread is still running.",
            context_label,
            extra={
                "task_id": str(handle.task_id),
                "fencing_token": handle.fencing_token,
                "attempt": handle.attempt_number,
            },
        )
        # Hold the semaphore slot until the OS thread actually exits.
        await self._hold_slot_until_exit_or_shutdown(handle, thread_done)

    async def _hold_slot_until_exit_or_shutdown(
        self,
        handle: ActiveTaskHandle,
        thread_done: asyncio.Event,
    ) -> None:
        try:
            await thread_done.wait()
            handle.stuck_thread = False
            logger.info(
                "Previously unresponsive sync thread exited; releasing concurrency slot",
                extra={"task_id": str(handle.task_id)},
            )
        except asyncio.CancelledError:
            logger.error(
                "Worker shutdown interrupted wait for running sync thread; "
                "leaving task RUNNING with lease intact and stopping renewal.",
                extra={
                    "task_id": str(handle.task_id),
                    "fencing_token": handle.fencing_token,
                },
            )

    async def finalize_succeeded(
        self,
        handle: ActiveTaskHandle,
        result_payload: dict[str, Any] | None,
        duration_ms: int,
    ) -> bool:
        """Atomically commit SUCCEEDED in PostgreSQL FIRST, then ACK Redis."""
        if handle.ownership_lost:
            return False

        finished_at = utc_now()
        try:
            async with self._db.session_factory() as session, session.begin():
                task_updated = await TaskRepository(session).complete_task_fenced(
                    handle.task_id,
                    lease_token=handle.lease_token,
                    fencing_token=handle.fencing_token,
                    result_payload=result_payload,
                    completed_at=finished_at,
                )
                if not task_updated:
                    await session.rollback()
                    stale = True
                else:
                    attempt_updated = await TaskAttemptRepository(session).finalize_attempt(
                        task_id=handle.task_id,
                        attempt_number=handle.attempt_number,
                        lease_token=handle.lease_token,
                        fencing_token=handle.fencing_token,
                        status=AttemptStatus.SUCCEEDED,
                        finished_at=finished_at,
                        duration_ms=duration_ms,
                    )
                    if not attempt_updated:
                        raise RuntimeError(
                            f"Attempt finalization matched 0 rows for task {handle.task_id} "
                            f"attempt {handle.attempt_number}."
                        )
                    await TaskEventRepository(session).append(
                        task_id=handle.task_id,
                        event_type=TaskEventType.SUCCEEDED,
                        worker_id=handle.worker_id,
                        metadata={
                            "attempt": handle.attempt_number,
                            "fencing_token": handle.fencing_token,
                            "duration_ms": duration_ms,
                        },
                        created_at=finished_at,
                    )
                    await WorkerRepository(session).increment_succeeded(handle.worker_id)
                    stale = False
        except (SQLAlchemyError, OSError, RuntimeError) as exc:
            logger.error(
                "PostgreSQL SUCCEEDED finalization failed; refusing to ACK Redis",
                extra={"error": str(exc), "fencing_token": handle.fencing_token},
            )
            return False

        if stale:
            await self._record_stale_write_rejected(handle, attempted_outcome="SUCCEEDED")
            return False

        await self._safe_ack(handle)
        return True

    async def finalize_failed(
        self,
        handle: ActiveTaskHandle,
        classification: FailureClassification,
        duration_ms: int,
    ) -> bool:
        """Atomically commit retry scheduling OR DLQ escalation in PG, then update Redis."""
        if handle.ownership_lost:
            return False

        finished_at = utc_now()
        scheduled_next_run: datetime | None = None
        final_outcome = "DEAD_LETTER"
        stale = False

        try:
            async with self._db.session_factory() as session, session.begin():
                task_repo = TaskRepository(session)
                attempt_repo = TaskAttemptRepository(session)
                event_repo = TaskEventRepository(session)
                dlq_repo = DeadLetterRepository(session)
                worker_repo = WorkerRepository(session)

                current = await task_repo.get_by_id(
                    handle.task_id, for_update=True, populate_existing=True
                )
                if (
                    current is None
                    or current.status != TaskStatus.RUNNING.value
                    or current.lease_token != handle.lease_token
                    or current.fencing_token != handle.fencing_token
                ):
                    await session.rollback()
                    stale = True
                else:
                    prev_retry_count = current.retry_count
                    max_retries = current.max_retries
                    base_backoff = current.base_backoff_seconds
                    task_type = current.task_type
                    task_payload = dict(current.payload)
                    priority = TaskPriority(current.priority)

                    can_retry = (
                        classification.is_retryable is True and prev_retry_count < max_retries
                    )

                    if can_retry:
                        effective_base = min(
                            base_backoff,
                            self._settings.default_max_backoff_seconds,
                        )
                        next_run_at, delay = compute_next_run_at(
                            finished_at,
                            base_delay_seconds=effective_base,
                            retry_count=prev_retry_count,
                            max_delay_seconds=self._settings.default_max_backoff_seconds,
                            jitter_ratio=self._settings.retry_jitter_ratio,
                        )
                        task_updated = await task_repo.schedule_retry_fenced(
                            handle.task_id,
                            lease_token=handle.lease_token,
                            fencing_token=handle.fencing_token,
                            next_run_at=next_run_at,
                            error_type=classification.error_type,
                            error_message=classification.error_message,
                            now=finished_at,
                        )
                        final_outcome = TaskStatus.RETRYING.value
                        scheduled_next_run = next_run_at
                    else:
                        if classification.attempt_status is AttemptStatus.TIMED_OUT:
                            dlq_reason = FailureReason.TIMEOUT_EXHAUSTED
                        elif classification.failure_reason is not None:
                            dlq_reason = classification.failure_reason
                        else:
                            dlq_reason = FailureReason.NON_RETRYABLE_ERROR

                        task_updated = await task_repo.dead_letter_task_fenced(
                            handle.task_id,
                            lease_token=handle.lease_token,
                            fencing_token=handle.fencing_token,
                            error_type=classification.error_type,
                            error_message=classification.error_message,
                            completed_at=finished_at,
                        )
                        final_outcome = TaskStatus.DEAD_LETTER.value

                    if not task_updated:
                        await session.rollback()
                        stale = True
                    else:
                        attempt_updated = await attempt_repo.finalize_attempt(
                            task_id=handle.task_id,
                            attempt_number=handle.attempt_number,
                            lease_token=handle.lease_token,
                            fencing_token=handle.fencing_token,
                            status=classification.attempt_status,
                            finished_at=finished_at,
                            duration_ms=duration_ms,
                            error_type=classification.error_type,
                            error_message=classification.error_message,
                            error_traceback=classification.error_traceback,
                            is_retryable=classification.is_retryable,
                        )
                        if not attempt_updated:
                            raise RuntimeError(
                                f"Attempt finalization matched 0 rows for task {handle.task_id} "
                                f"attempt {handle.attempt_number}."
                            )
                        await event_repo.append(
                            task_id=handle.task_id,
                            event_type=TaskEventType.FAILED,
                            worker_id=handle.worker_id,
                            metadata={
                                "attempt": handle.attempt_number,
                                "fencing_token": handle.fencing_token,
                                "target_status": final_outcome,
                                "error_type": classification.error_type,
                                "is_retryable": classification.is_retryable,
                                "timed_out": (
                                    classification.attempt_status is AttemptStatus.TIMED_OUT
                                ),
                                "duration_ms": duration_ms,
                            },
                            created_at=finished_at,
                        )
                        if can_retry and scheduled_next_run is not None:
                            await event_repo.append(
                                task_id=handle.task_id,
                                event_type=TaskEventType.RETRY_SCHEDULED,
                                worker_id=handle.worker_id,
                                metadata={
                                    "retry_count": prev_retry_count + 1,
                                    "max_retries": max_retries,
                                    "delay_seconds": round(delay, 3),
                                    "next_run_at": scheduled_next_run.isoformat(),
                                    "fencing_token": handle.fencing_token,
                                },
                                created_at=finished_at,
                            )
                        else:
                            await dlq_repo.upsert_unresolved(
                                task_id=handle.task_id,
                                task_type=task_type,
                                priority=priority,
                                payload=task_payload,
                                failure_reason=dlq_reason,
                                last_error_type=classification.error_type,
                                last_error_message=classification.error_message,
                                last_error_traceback=classification.error_traceback,
                                total_attempts=handle.attempt_number,
                                failed_at=finished_at,
                            )
                            await event_repo.append(
                                task_id=handle.task_id,
                                event_type=TaskEventType.MOVED_TO_DLQ,
                                worker_id=handle.worker_id,
                                metadata={
                                    "failure_reason": dlq_reason.value,
                                    "total_attempts": handle.attempt_number,
                                    "retry_count": prev_retry_count,
                                    "max_retries": max_retries,
                                    "fencing_token": handle.fencing_token,
                                },
                                created_at=finished_at,
                            )
                        await worker_repo.increment_failed(handle.worker_id)
        except (SQLAlchemyError, OSError, RuntimeError) as exc:
            logger.error(
                "PostgreSQL failure finalization failed; refusing to mutate Redis",
                extra={"error": str(exc), "fencing_token": handle.fencing_token},
            )
            return False

        if stale:
            await self._record_stale_write_rejected(
                handle,
                attempted_outcome=classification.target_task_status.value,
            )
            return False

        if scheduled_next_run is not None:
            logger.info(
                "Retry scheduled",
                extra={
                    "fencing_token": handle.fencing_token,
                    "next_run_at": scheduled_next_run.isoformat(),
                },
            )
            await self._safe_schedule_retry(handle, scheduled_next_run)
        else:
            logger.warning(
                "Task dead-lettered",
                extra={
                    "fencing_token": handle.fencing_token,
                    "error_type": classification.error_type,
                },
            )
            await self._safe_ack(handle)
        return True

    async def _safe_schedule_retry(self, handle: ActiveTaskHandle, run_at: datetime) -> None:
        try:
            res = await self._queue.schedule_retry(
                handle.task_id,
                handle.priority,
                run_at,
                lease_token=handle.lease_token,
                fencing_token=handle.fencing_token,
            )
            if not res.ok:
                logger.warning(
                    "Redis schedule_retry rejected after PG commit; scheduler will promote on due",
                    extra={"reason": res.reason, "fencing_token": handle.fencing_token},
                )
        except (RedisError, OSError, TimeoutError) as exc:
            logger.warning(
                "Redis schedule_retry failed after PG commit; scheduler will promote on due",
                extra={"error": str(exc), "fencing_token": handle.fencing_token},
            )

    async def finalize_preempted(self, handle: ActiveTaskHandle, duration_ms: int) -> bool:
        """Atomically commit PREEMPTED/QUEUED in PostgreSQL FIRST, then requeue Redis."""
        if handle.ownership_lost:
            return False

        finished_at = utc_now()
        try:
            async with self._db.session_factory() as session, session.begin():
                task_updated = await TaskRepository(session).preempt_task_fenced(
                    handle.task_id,
                    lease_token=handle.lease_token,
                    fencing_token=handle.fencing_token,
                    now=finished_at,
                )
                if not task_updated:
                    await session.rollback()
                    stale = True
                else:
                    attempt_updated = await TaskAttemptRepository(session).finalize_attempt(
                        task_id=handle.task_id,
                        attempt_number=handle.attempt_number,
                        lease_token=handle.lease_token,
                        fencing_token=handle.fencing_token,
                        status=AttemptStatus.PREEMPTED,
                        finished_at=finished_at,
                        duration_ms=duration_ms,
                    )
                    if not attempt_updated:
                        raise RuntimeError(
                            f"Attempt preemption matched 0 rows for task {handle.task_id} "
                            f"attempt {handle.attempt_number}."
                        )
                    await TaskEventRepository(session).append(
                        task_id=handle.task_id,
                        event_type=TaskEventType.PREEMPTED,
                        worker_id=handle.worker_id,
                        metadata={
                            "attempt": handle.attempt_number,
                            "fencing_token": handle.fencing_token,
                            "duration_ms": duration_ms,
                        },
                        created_at=finished_at,
                    )
                    stale = False
        except (SQLAlchemyError, OSError, RuntimeError) as exc:
            logger.error(
                "PostgreSQL PREEMPTED finalization failed; refusing to requeue Redis",
                extra={"error": str(exc), "fencing_token": handle.fencing_token},
            )
            return False

        if stale:
            await self._record_stale_write_rejected(handle, attempted_outcome="PREEMPTED")
            return False

        try:
            rq = await self._queue.requeue(
                handle.task_id,
                handle.priority,
                lease_token=handle.lease_token,
                fencing_token=handle.fencing_token,
                front=True,
            )
            if not rq.ok:
                logger.warning(
                    "Redis requeue rejected after PostgreSQL PREEMPTED commit; "
                    "PostgreSQL remains authoritative (QUEUED)",
                    extra={"reason": rq.reason, "fencing_token": handle.fencing_token},
                )
        except (RedisError, OSError, TimeoutError) as exc:
            logger.warning(
                "Redis requeue failed after PostgreSQL PREEMPTED commit; "
                "PostgreSQL remains authoritative (QUEUED)",
                extra={"error": str(exc), "fencing_token": handle.fencing_token},
            )
        return True

    async def _safe_ack(self, handle: ActiveTaskHandle) -> None:
        try:
            ack_res = await self._queue.ack(
                handle.task_id,
                lease_token=handle.lease_token,
                fencing_token=handle.fencing_token,
            )
            if not ack_res.ok:
                logger.warning(
                    "Redis ACK rejected after PostgreSQL commit; PostgreSQL remains authoritative",
                    extra={"reason": ack_res.reason, "fencing_token": handle.fencing_token},
                )
        except (RedisError, OSError, TimeoutError) as exc:
            logger.warning(
                "Redis ACK failed after PostgreSQL commit; PostgreSQL remains authoritative",
                extra={"error": str(exc), "fencing_token": handle.fencing_token},
            )

    async def _record_stale_write_rejected(
        self,
        handle: ActiveTaskHandle,
        *,
        attempted_outcome: str,
    ) -> None:
        logger.error(
            "Stale worker write rejected by PostgreSQL fencing; no Redis mutation performed",
            extra={
                "attempted_outcome": attempted_outcome,
                "fencing_token": handle.fencing_token,
                "lease_token": str(handle.lease_token),
            },
        )
        try:
            async with self._db.session_factory() as session, session.begin():
                existing = await TaskRepository(session).get_by_id(handle.task_id)
                if existing is None:
                    return
                await TaskEventRepository(session).append(
                    task_id=handle.task_id,
                    event_type=TaskEventType.STALE_WRITE_REJECTED,
                    worker_id=handle.worker_id,
                    metadata={
                        "attempted_outcome": attempted_outcome,
                        "attempt": handle.attempt_number,
                        "fencing_token": handle.fencing_token,
                        "lease_token": str(handle.lease_token),
                    },
                )
        except (IntegrityError, SQLAlchemyError, OSError) as exc:
            logger.warning(
                "Failed to record STALE_WRITE_REJECTED diagnostic event",
                extra={"error": str(exc)},
            )

    @staticmethod
    def _elapsed_ms(handle: ActiveTaskHandle) -> int:
        return max(0, int((time.monotonic() - handle.started_monotonic) * 1000))

    @staticmethod
    def _normalize_result(raw_result: Any) -> dict[str, Any] | None:
        if raw_result is None or isinstance(raw_result, dict):
            return raw_result
        return {"value": raw_result}
