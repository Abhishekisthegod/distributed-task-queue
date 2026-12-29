"""Bounded concurrent worker runner enforcing fenced PostgreSQL lease acquisition."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import socket
import time
import uuid
from datetime import timedelta
from pathlib import Path

from redis.exceptions import RedisError
from sqlalchemy.exc import SQLAlchemyError

from dtq import __version__
from dtq.broker.heartbeat import RedisHeartbeatStore
from dtq.broker.queue import (
    ClaimedTask,
    InvalidClaimStateError,
    MissingTaskStateError,
    TaskQueueProtocol,
)
from dtq.config import Settings
from dtq.db.models import utc_now
from dtq.db.repositories.attempt_repo import TaskAttemptRepository
from dtq.db.repositories.event_repo import TaskEventRepository
from dtq.db.repositories.task_repo import TaskRepository
from dtq.db.repositories.worker_repo import WorkerRepository
from dtq.db.session import DatabaseManager
from dtq.domain.enums import TaskEventType, TaskStatus, WorkerStatus
from dtq.tasks.registry import TaskRegistry, UnknownTaskTypeError
from dtq.worker.executor import ActiveTaskHandle, TaskExecutor
from dtq.worker.heartbeat_loop import HeartbeatLoop

logger = logging.getLogger(__name__)


class WorkerRunner:
    """Coordinates registration, bounded claiming, execution, and graceful drain."""

    def __init__(
        self,
        *,
        worker_id: str,
        settings: Settings,
        db: DatabaseManager,
        queue: TaskQueueProtocol,
        heartbeat_store: RedisHeartbeatStore,
        registry: TaskRegistry,
        heartbeat_file: Path | None = None,
    ) -> None:
        self.worker_id = worker_id
        self._settings = settings
        self._queues = settings.parsed_worker_queues()
        self._db = db
        self._queue = queue
        self._heartbeat_store = heartbeat_store
        self._registry = registry
        self._heartbeat_file = heartbeat_file

        self._status = WorkerStatus.STARTING
        self._shutdown_event = asyncio.Event()
        self._claims_paused = False
        self._semaphore = asyncio.Semaphore(settings.worker_concurrency)
        self._active_handles: dict[uuid.UUID, ActiveTaskHandle] = {}
        self._running_tasks: set[asyncio.Task[None]] = set()
        self._executor = TaskExecutor(
            worker_id=worker_id,
            settings=settings,
            db=db,
            queue=queue,
        )
        self._heartbeat_loop = HeartbeatLoop(
            worker_id=worker_id,
            settings=settings,
            queues=self._queues,
            db=db,
            queue=queue,
            heartbeat_store=heartbeat_store,
            get_status=lambda: self._status,
            get_active_handles=lambda: list(self._active_handles.values()),
            set_claims_paused=self._set_claims_paused,
            heartbeat_file=heartbeat_file,
        )

    @property
    def status(self) -> WorkerStatus:
        return self._status

    @property
    def claims_paused(self) -> bool:
        return self._claims_paused

    @property
    def active_count(self) -> int:
        return len(self._active_handles)

    @property
    def has_stuck_threads(self) -> bool:
        return any(
            h.stuck_thread or (h.thread_done is not None and not h.thread_done.is_set())
            for h in self._active_handles.values()
        )

    def _set_claims_paused(self, paused: bool) -> None:
        if paused != self._claims_paused:
            logger.warning(
                "Worker claim pausing state changed",
                extra={"claims_paused": paused},
            )
        self._claims_paused = paused

    def request_shutdown(self) -> None:
        """Signal the worker to stop claiming new tasks and begin graceful drain."""
        self._shutdown_event.set()

    async def run(self) -> None:
        """Register worker, run claim loop until shutdown, and drain gracefully."""
        await self._register_and_activate()
        self._heartbeat_loop.start()
        try:
            await self._claim_loop()
        finally:
            await self._graceful_shutdown()

    async def _register_and_activate(self) -> None:
        hostname = socket.gethostname()
        pid = os.getpid()
        now = utc_now()
        async with self._db.session_factory() as session, session.begin():
            repo = WorkerRepository(session)
            await repo.register_worker(
                worker_id=self.worker_id,
                hostname=hostname,
                pid=pid,
                max_concurrency=self._settings.worker_concurrency,
                queues=[q.value for q in self._queues],
                version=__version__,
                now=now,
            )
            await repo.update_status_and_heartbeat(
                self.worker_id,
                status=WorkerStatus.ACTIVE,
                active_tasks_count=0,
                heartbeat_at=now,
            )
        self._status = WorkerStatus.ACTIVE
        await self._heartbeat_loop.publish_once()
        logger.info(
            "Worker registered and active",
            extra={
                "hostname": hostname,
                "pid": pid,
                "concurrency": self._settings.worker_concurrency,
                "queues": [q.value for q in self._queues],
            },
        )

    async def _claim_loop(self) -> None:
        while not self._shutdown_event.is_set():
            if self._claims_paused:
                await self._sleep_interruptible(
                    min(0.2, self._settings.worker_claim_error_backoff_seconds)
                )
                continue

            acquired_slot = await self._acquire_semaphore_interruptible()
            if not acquired_slot:
                break

            if self._shutdown_event.is_set() or self._claims_paused:
                self._semaphore.release()
                continue

            # Capture monotonic timestamp BEFORE Redis claim RPC (conservative anchor).
            claim_started_mono = time.monotonic()
            try:
                claimed = await self._queue.claim(
                    self.worker_id,
                    lease_ttl_seconds=self._settings.task_lease_ttl_seconds,
                    queues=self._queues,
                )
            except MissingTaskStateError as exc:
                self._semaphore.release()
                logger.error(
                    "Claim refused due to missing/corrupt Redis state hash; backing off",
                    extra={
                        "task_id": str(exc.task_id),
                        "priority": exc.priority.value,
                        "detail": exc.detail,
                    },
                )
                await self._sleep_interruptible(self._settings.worker_claim_error_backoff_seconds)
                continue
            except InvalidClaimStateError as exc:
                self._semaphore.release()
                logger.warning(
                    "Skipped duplicate queue entry with non-queued state",
                    extra={
                        "task_id": str(exc.task_id),
                        "priority": exc.priority.value,
                        "current_state": exc.current_state,
                    },
                )
                continue
            except (RedisError, OSError, TimeoutError) as exc:
                self._semaphore.release()
                logger.warning(
                    "Redis claim failed; backing off",
                    extra={"error": str(exc)},
                )
                await self._sleep_interruptible(self._settings.worker_claim_error_backoff_seconds)
                continue

            if claimed is None:
                self._semaphore.release()
                await self._wait_for_work_or_shutdown()
                continue

            task = asyncio.create_task(
                self._handle_claimed_task(claimed, claim_started_mono),
                name=f"{self.worker_id}-task-{claimed.task_id}",
            )
            self._running_tasks.add(task)
            task.add_done_callback(self._running_tasks.discard)

    async def _handle_claimed_task(
        self,
        claimed: ClaimedTask,
        claim_started_mono: float,
    ) -> None:
        release_semaphore = True
        handle: ActiveTaskHandle | None = None
        try:
            # STRICT EXECUTION GATE: PostgreSQL fenced lease acquisition MUST commit
            # before invoking ANY task handler.
            now = utc_now()
            lease_expires_at = now + timedelta(seconds=self._settings.task_lease_ttl_seconds)
            try:
                async with self._db.session_factory() as session, session.begin():
                    task_repo = TaskRepository(session)
                    acquired = await task_repo.acquire_lease(
                        claimed.task_id,
                        worker_id=self.worker_id,
                        lease_token=claimed.lease_token,
                        fencing_token=claimed.fencing_token,
                        lease_expires_at=lease_expires_at,
                        now=now,
                    )
                    if acquired is not None:
                        await TaskAttemptRepository(session).create_running(
                            task_id=acquired.id,
                            attempt_number=acquired.current_attempt,
                            worker_id=self.worker_id,
                            lease_token=claimed.lease_token,
                            fencing_token=claimed.fencing_token,
                            started_at=now,
                        )
                        event_repo = TaskEventRepository(session)
                        await event_repo.append(
                            task_id=acquired.id,
                            event_type=TaskEventType.CLAIMED,
                            worker_id=self.worker_id,
                            metadata={
                                "attempt": acquired.current_attempt,
                                "fencing_token": claimed.fencing_token,
                                "priority": claimed.priority.value,
                            },
                            created_at=now,
                        )
                        await event_repo.append(
                            task_id=acquired.id,
                            event_type=TaskEventType.STARTED,
                            worker_id=self.worker_id,
                            metadata={
                                "attempt": acquired.current_attempt,
                                "fencing_token": claimed.fencing_token,
                            },
                            created_at=now,
                        )
            except (SQLAlchemyError, OSError) as exc:
                logger.error(
                    "PostgreSQL acquire_lease failed; refusing to execute handler",
                    extra={
                        "task_id": str(claimed.task_id),
                        "fencing_token": claimed.fencing_token,
                        "error": str(exc),
                    },
                )
                await self._safe_requeue_unacquired(claimed)
                return

            if acquired is None:
                await self._cleanup_rejected_claim(claimed)
                return

            deadline = (
                claim_started_mono
                + self._settings.task_lease_ttl_seconds
                - self._settings.worker_lease_safety_margin_seconds
            )
            handle = ActiveTaskHandle(
                task_id=acquired.id,
                task_type=acquired.task_type,
                priority=claimed.priority,
                worker_id=self.worker_id,
                lease_token=claimed.lease_token,
                fencing_token=claimed.fencing_token,
                attempt_number=acquired.current_attempt,
                timeout_seconds=acquired.timeout_seconds,
                correlation_id=acquired.correlation_id,
                started_at=now,
                started_monotonic=time.monotonic(),
                last_confirmed_monotonic=claim_started_mono,
                monotonic_deadline=deadline,
                asyncio_task=asyncio.current_task(),
            )
            self._active_handles[acquired.id] = handle

            if self._shutdown_event.is_set():
                handle.cancel_reason = "shutdown"
                await self._executor.finalize_preempted(handle, 0)
                return

            try:
                definition = self._registry.get(acquired.task_type)
            except UnknownTaskTypeError as exc:
                await self._executor.finalize_unregistered_task(handle, exc)
                return

            await self._executor.execute(handle, definition, dict(acquired.payload))
        finally:
            if handle is not None:
                still_running = handle.stuck_thread or (
                    handle.thread_done is not None and not handle.thread_done.is_set()
                )
                if still_running:
                    # Keep handle tracked and semaphore occupied until OS thread exits.
                    release_semaphore = False
                else:
                    self._active_handles.pop(handle.task_id, None)
            if release_semaphore:
                self._semaphore.release()

    async def _cleanup_rejected_claim(self, claimed: ClaimedTask) -> None:
        """Drop stale Redis lease only when DB confirms terminal or newer fencing."""
        try:
            async with self._db.session_factory() as session:
                db_task = await TaskRepository(session).get_by_id(claimed.task_id)
        except (SQLAlchemyError, OSError) as exc:
            logger.warning(
                "Could not inspect DB task after 0-row acquire_lease; leaving Redis lease",
                extra={"task_id": str(claimed.task_id), "error": str(exc)},
            )
            return

        if db_task is None or db_task.status in {
            TaskStatus.CANCELLED.value,
            TaskStatus.SUCCEEDED.value,
            TaskStatus.DEAD_LETTER.value,
        }:
            should_ack = True
        else:
            should_ack = db_task.fencing_token >= claimed.fencing_token

        if should_ack:
            try:
                await self._queue.ack(
                    claimed.task_id,
                    lease_token=claimed.lease_token,
                    fencing_token=claimed.fencing_token,
                )
            except (RedisError, OSError, TimeoutError) as exc:
                logger.warning(
                    "Failed to drop stale Redis claim after rejected acquire_lease",
                    extra={"task_id": str(claimed.task_id), "error": str(exc)},
                )
        logger.warning(
            "Skipped handler execution because PostgreSQL acquire_lease returned 0 rows",
            extra={
                "task_id": str(claimed.task_id),
                "fencing_token": claimed.fencing_token,
                "db_status": db_task.status if db_task is not None else "MISSING",
            },
        )

    async def _safe_requeue_unacquired(self, claimed: ClaimedTask) -> None:
        try:
            await self._queue.requeue(
                claimed.task_id,
                claimed.priority,
                lease_token=claimed.lease_token,
                fencing_token=claimed.fencing_token,
                front=False,
            )
        except (RedisError, OSError, TimeoutError) as exc:
            logger.warning(
                "Best-effort Redis requeue failed after DB acquire_lease error",
                extra={"task_id": str(claimed.task_id), "error": str(exc)},
            )

    async def _graceful_shutdown(self) -> None:
        self._status = WorkerStatus.DRAINING
        logger.info(
            "Worker entering DRAINING state",
            extra={"active_tasks": len(self._running_tasks)},
        )
        await self._heartbeat_loop.publish_once()

        # 1. Wait up to worker_shutdown_grace_seconds for in-flight tasks to finish.
        if self._running_tasks:
            _, pending = await asyncio.wait(
                set(self._running_tasks),
                timeout=self._settings.worker_shutdown_grace_seconds,
            )
        else:
            pending = set()

        # 2. Cooperatively cancel / preempt remaining tasks after grace expires.
        if pending:
            for handle in list(self._active_handles.values()):
                if handle.cancel_reason is None:
                    handle.cancel_reason = "shutdown"
                handle.cancel_event.set()
                if handle.asyncio_task is not None and not handle.asyncio_task.done():
                    handle.asyncio_task.cancel()

            # Allow cooperative async tasks & cooperative sync threads to unwind and commit.
            unwind_timeout = self._settings.sync_cancel_grace_seconds + 2.0
            await asyncio.wait(pending, timeout=unwind_timeout)

        # 3. Inspect for non-cooperative stuck threads.
        stuck_handles = [
            h
            for h in self._active_handles.values()
            if h.stuck_thread or (h.thread_done is not None and not h.thread_done.is_set())
        ]
        await self._heartbeat_loop.stop()

        if stuck_handles:
            logger.error(
                "Worker shutdown completed with non-cooperative sync thread(s) still running; "
                "leaving task(s) RUNNING in PostgreSQL with lease intact and stopping renewal. "
                "Docker stop_grace_period / SIGKILL will terminate the process if needed.",
                extra={
                    "stuck_task_ids": [str(h.task_id) for h in stuck_handles],
                    "stuck_count": len(stuck_handles),
                },
            )
            self._executor.shutdown_thread_pool(stuck_count=len(stuck_handles))
            return

        # 4. Clean stop when no threads remain active.
        self._status = WorkerStatus.STOPPED
        try:
            async with self._db.session_factory() as session, session.begin():
                await WorkerRepository(session).mark_stopped(self.worker_id, stopped_at=utc_now())
        except (SQLAlchemyError, OSError) as exc:
            logger.warning("Failed to mark worker STOPPED in PostgreSQL", extra={"error": str(exc)})

        try:
            await self._heartbeat_store.remove_heartbeat(self.worker_id)
        except (RedisError, OSError, TimeoutError) as exc:
            logger.warning(
                "Failed to remove worker heartbeat from Redis",
                extra={"error": str(exc)},
            )

        if self._heartbeat_file is not None:
            with contextlib.suppress(OSError):
                self._heartbeat_file.unlink(missing_ok=True)

        self._executor.shutdown_thread_pool(stuck_count=0)
        logger.info("Worker stopped cleanly")

    async def _acquire_semaphore_interruptible(self) -> bool:
        sem_task = asyncio.create_task(self._semaphore.acquire())
        stop_task = asyncio.create_task(self._shutdown_event.wait())
        try:
            done, pending = await asyncio.wait(
                {sem_task, stop_task},
                return_when=asyncio.FIRST_COMPLETED,
            )
            for p in pending:
                p.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await p
            return bool(sem_task in done and not sem_task.cancelled())
        except BaseException:
            if not sem_task.done():
                sem_task.cancel()
            elif not sem_task.cancelled():
                self._semaphore.release()
            if not stop_task.done():
                stop_task.cancel()
            raise

    async def _wait_for_work_or_shutdown(self) -> None:
        notify_task = asyncio.create_task(
            self._queue.wait_for_notification(
                timeout_seconds=self._settings.worker_poll_timeout_seconds
            )
        )
        stop_task = asyncio.create_task(self._shutdown_event.wait())
        try:
            _, pending = await asyncio.wait(
                {notify_task, stop_task},
                return_when=asyncio.FIRST_COMPLETED,
            )
            for p in pending:
                p.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await p
            if notify_task.done() and not notify_task.cancelled():
                with contextlib.suppress(RedisError, OSError, TimeoutError):
                    notify_task.result()
        except asyncio.CancelledError:
            for t in (notify_task, stop_task):
                t.cancel()
            raise

    async def _sleep_interruptible(self, seconds: float) -> None:
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(self._shutdown_event.wait(), timeout=seconds)
