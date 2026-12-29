"""Independent worker heartbeat and lease renewal loops."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from collections.abc import Callable, Sequence
from datetime import timedelta
from pathlib import Path

from redis.exceptions import RedisError
from sqlalchemy.exc import SQLAlchemyError

from dtq.broker.heartbeat import RedisHeartbeatStore
from dtq.broker.queue import TaskQueueProtocol
from dtq.config import Settings
from dtq.db.models import utc_now
from dtq.db.repositories.task_repo import TaskRepository
from dtq.db.repositories.worker_repo import WorkerRepository
from dtq.db.session import DatabaseManager
from dtq.domain.enums import TaskPriority, WorkerStatus
from dtq.worker.executor import ActiveTaskHandle

logger = logging.getLogger(__name__)


class HeartbeatLoop:
    """Runs worker liveness heartbeats and lease renewals on separate loops.

    Engineering invariants:
        - Renewal deadline is anchored to ``time.monotonic()`` captured BEFORE
          sending the ``renew_lease`` RPC.
        - A Redis renewal timeout or connection error is treated as UNCERTAIN
          ownership and NEVER advances the monotonic deadline.
        - Claims pause while renewals are failing; ownership fails closed once
          consecutive failures hit the limit or the last confirmed deadline expires.
    """

    def __init__(
        self,
        *,
        worker_id: str,
        settings: Settings,
        queues: Sequence[TaskPriority],
        db: DatabaseManager,
        queue: TaskQueueProtocol,
        heartbeat_store: RedisHeartbeatStore,
        get_status: Callable[[], WorkerStatus],
        get_active_handles: Callable[[], list[ActiveTaskHandle]],
        set_claims_paused: Callable[[bool], None],
        heartbeat_file: Path | None = None,
    ) -> None:
        self._worker_id = worker_id
        self._settings = settings
        self._queues = tuple(queues)
        self._db = db
        self._queue = queue
        self._heartbeat_store = heartbeat_store
        self._get_status = get_status
        self._get_active_handles = get_active_handles
        self._set_claims_paused = set_claims_paused
        self._heartbeat_file = heartbeat_file

        self._stop_event = asyncio.Event()
        self._tasks: list[asyncio.Task[None]] = []
        self._renew_interval = min(
            settings.worker_heartbeat_interval_seconds,
            settings.task_lease_ttl_seconds / 3.0,
        )

    def start(self) -> None:
        """Start background worker-heartbeat and lease-renewal coroutines."""
        if self._tasks:
            return
        self._stop_event.clear()
        self._tasks = [
            asyncio.create_task(self._worker_heartbeat_loop(), name=f"{self._worker_id}-hb"),
            asyncio.create_task(self._lease_renewal_loop(), name=f"{self._worker_id}-renew"),
        ]

    async def stop(self) -> None:
        """Stop both background loops cleanly."""
        self._stop_event.set()
        for task in self._tasks:
            task.cancel()
        for task in self._tasks:
            with contextlib.suppress(asyncio.CancelledError):
                await task
        self._tasks.clear()

    async def publish_once(self) -> None:
        """Send a single worker heartbeat to Redis, PostgreSQL, and optional local file."""
        status = self._get_status()
        active_count = len(self._get_active_handles())

        try:
            await self._heartbeat_store.publish_heartbeat(
                self._worker_id,
                status=status,
                active_tasks_count=active_count,
                max_concurrency=self._settings.worker_concurrency,
                queues=self._queues,
                ttl_seconds=self._settings.worker_heartbeat_ttl_seconds,
            )
        except (RedisError, OSError, TimeoutError) as exc:
            logger.warning("Redis worker heartbeat failed", extra={"error": str(exc)})

        try:
            async with self._db.session_factory() as session, session.begin():
                await WorkerRepository(session).update_status_and_heartbeat(
                    self._worker_id,
                    status=status,
                    active_tasks_count=active_count,
                    heartbeat_at=utc_now(),
                )
        except (SQLAlchemyError, OSError) as exc:
            logger.warning("PostgreSQL worker heartbeat failed", extra={"error": str(exc)})

        if self._heartbeat_file is not None:
            with contextlib.suppress(OSError):
                self._heartbeat_file.write_text(f"{utc_now().isoformat()}\n", encoding="utf-8")

    async def renew_active_leases_once(self) -> None:
        """Attempt one renewal pass across all eligible active task handles."""
        handles = self._get_active_handles()
        any_uncertain = False

        for handle in handles:
            if handle.stop_renewal or handle.ownership_lost:
                continue

            now_mono = time.monotonic()
            if now_mono >= handle.monotonic_deadline:
                logger.error(
                    "Lease monotonic safety deadline reached before renewal; failing closed",
                    extra={
                        "task_id": str(handle.task_id),
                        "fencing_token": handle.fencing_token,
                    },
                )
                handle.mark_ownership_lost()
                continue

            attempt_started_mono = now_mono
            try:
                res = await self._queue.renew_lease(
                    handle.task_id,
                    lease_token=handle.lease_token,
                    fencing_token=handle.fencing_token,
                    lease_ttl_seconds=self._settings.task_lease_ttl_seconds,
                )
            except (RedisError, OSError, TimeoutError) as exc:
                # Timeout/error is UNCERTAIN ownership: NEVER advance deadline!
                any_uncertain = True
                handle.consecutive_renew_failures += 1
                remaining = handle.monotonic_deadline - time.monotonic()
                logger.warning(
                    "Lease renewal uncertain due to Redis error/timeout; deadline unchanged",
                    extra={
                        "task_id": str(handle.task_id),
                        "fencing_token": handle.fencing_token,
                        "consecutive_failures": handle.consecutive_renew_failures,
                        "remaining_safe_seconds": round(remaining, 3),
                        "error": str(exc),
                    },
                )
                if (
                    handle.consecutive_renew_failures
                    >= self._settings.worker_max_consecutive_renew_failures
                    or remaining <= 0
                ):
                    logger.error(
                        "Lease renewal failed closed (threshold or safety deadline reached)",
                        extra={
                            "task_id": str(handle.task_id),
                            "fencing_token": handle.fencing_token,
                            "consecutive_failures": handle.consecutive_renew_failures,
                        },
                    )
                    handle.mark_ownership_lost()
                continue

            if not res.ok:
                logger.error(
                    "Redis confirmed lease loss during renewal; cancelling local execution",
                    extra={
                        "task_id": str(handle.task_id),
                        "fencing_token": handle.fencing_token,
                        "reason": res.reason,
                    },
                )
                handle.mark_ownership_lost()
                continue

            # Positively confirmed renewal: anchor deadline to pre-RPC monotonic time.
            handle.consecutive_renew_failures = 0
            handle.last_confirmed_monotonic = attempt_started_mono
            handle.monotonic_deadline = (
                attempt_started_mono
                + self._settings.task_lease_ttl_seconds
                - self._settings.worker_lease_safety_margin_seconds
            )

            await self._extend_postgres_lease(handle)

        self._set_claims_paused(any_uncertain)

    async def _extend_postgres_lease(self, handle: ActiveTaskHandle) -> None:
        if handle.ownership_lost or handle.stop_renewal:
            return
        now = utc_now()
        new_expiry = now + timedelta(seconds=self._settings.task_lease_ttl_seconds)
        try:
            async with self._db.session_factory() as session, session.begin():
                updated = await TaskRepository(session).extend_lease_fenced(
                    handle.task_id,
                    lease_token=handle.lease_token,
                    fencing_token=handle.fencing_token,
                    lease_expires_at=new_expiry,
                    now=now,
                )
            if not updated:
                logger.warning(
                    "PostgreSQL lease extension matched 0 rows (expired or superseded)",
                    extra={
                        "task_id": str(handle.task_id),
                        "fencing_token": handle.fencing_token,
                    },
                )
                handle.mark_ownership_lost()
        except (SQLAlchemyError, OSError) as exc:
            logger.warning(
                "Best-effort PostgreSQL lease extension failed",
                extra={"task_id": str(handle.task_id), "error": str(exc)},
            )

    async def _worker_heartbeat_loop(self) -> None:
        while not self._stop_event.is_set():
            await self.publish_once()
            await self._sleep_interruptible(self._settings.worker_heartbeat_interval_seconds)

    async def _lease_renewal_loop(self) -> None:
        while not self._stop_event.is_set():
            await self._sleep_interruptible(self._renew_interval)
            if self._stop_event.is_set():
                break
            await self.renew_active_leases_once()

    async def _sleep_interruptible(self, seconds: float) -> None:
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(self._stop_event.wait(), timeout=seconds)
