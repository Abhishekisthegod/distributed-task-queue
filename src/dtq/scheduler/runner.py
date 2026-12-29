"""Lifecycle runner supervising scheduler, reaper, outbox, and worker-health loops."""

from __future__ import annotations

import asyncio
import contextlib
import logging
from pathlib import Path

from redis.asyncio import Redis
from redis.exceptions import RedisError

from dtq.broker.heartbeat import RedisHeartbeatStore
from dtq.broker.keys import RedisKeys
from dtq.broker.queue import TaskQueueProtocol
from dtq.config import Settings
from dtq.db.models import utc_now
from dtq.db.session import DatabaseManager
from dtq.services.lease_reaper import LeaseReaperService
from dtq.services.outbox_reconciler import OutboxReconcilerService
from dtq.services.scheduler_service import SchedulerService
from dtq.services.worker_health_monitor import WorkerHealthMonitorService

logger = logging.getLogger(__name__)


class SchedulerRunner:
    """Supervises all Phase 5 background reliability loops with clean shutdown.

    Safeguards:
        - Guards against duplicate startup within the same process.
        - Isolates loop exceptions so one transient failure never kills the
          other loops or crashes the service process.
        - Publishes a per-replica heartbeat file and Redis liveness key.
    """

    def __init__(
        self,
        *,
        service_id: str,
        settings: Settings,
        db: DatabaseManager,
        queue: TaskQueueProtocol,
        redis_client: Redis,
        heartbeat_store: RedisHeartbeatStore,
        heartbeat_file: Path | None = None,
    ) -> None:
        self.service_id = service_id
        self._settings = settings
        self._redis = redis_client
        self._keys = RedisKeys(prefix=settings.redis_key_prefix)
        self._heartbeat_file = heartbeat_file

        self._scheduler = SchedulerService(
            db=db,
            queue=queue,
            settings=settings,
            service_id=f"{service_id}:scheduler",
        )
        self._reaper = LeaseReaperService(
            db=db,
            queue=queue,
            settings=settings,
            service_id=f"{service_id}:reaper",
        )
        self._outbox = OutboxReconcilerService(
            db=db,
            queue=queue,
            settings=settings,
            service_id=f"{service_id}:outbox",
        )
        self._health_monitor = WorkerHealthMonitorService(
            db=db,
            heartbeat_store=heartbeat_store,
            settings=settings,
            service_id=f"{service_id}:health",
        )

        self._stop_event = asyncio.Event()
        self._started = False
        self._tasks: list[asyncio.Task[None]] = []

    def request_shutdown(self) -> None:
        """Signal all background loops to stop after their current iteration."""
        self._stop_event.set()

    async def run(self) -> None:
        """Start all loops once and run until shutdown is requested."""
        if self._started:
            raise RuntimeError("SchedulerRunner is already running in this process.")
        self._started = True
        self._stop_event.clear()

        logger.info("Scheduler service starting", extra={"service_id": self.service_id})
        await self._publish_heartbeat()

        self._tasks = [
            asyncio.create_task(
                self._loop(
                    "scheduler",
                    self._settings.scheduler_poll_interval_seconds,
                    self._scheduler.run_once,
                ),
                name=f"{self.service_id}-scheduler",
            ),
            asyncio.create_task(
                self._loop(
                    "lease_reaper",
                    self._settings.reaper_poll_interval_seconds,
                    self._reaper.run_once,
                ),
                name=f"{self.service_id}-reaper",
            ),
            asyncio.create_task(
                self._loop(
                    "outbox_reconciler",
                    self._settings.outbox_poll_interval_seconds,
                    self._outbox.run_once,
                ),
                name=f"{self.service_id}-outbox",
            ),
            asyncio.create_task(
                self._loop(
                    "worker_health_monitor",
                    self._settings.worker_health_poll_interval_seconds,
                    self._health_monitor.run_once,
                ),
                name=f"{self.service_id}-health",
            ),
            asyncio.create_task(
                self._heartbeat_loop(),
                name=f"{self.service_id}-hb",
            ),
        ]

        try:
            await self._stop_event.wait()
        finally:
            await self._shutdown()

    async def _loop(self, name: str, interval_seconds: float, fn: object) -> None:
        while not self._stop_event.is_set():
            try:
                await fn()  # type: ignore[operator]
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.exception(
                    "Background service loop iteration failed",
                    extra={
                        "service_id": self.service_id,
                        "loop": name,
                        "error": str(exc),
                    },
                )
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._stop_event.wait(), timeout=interval_seconds)

    async def _heartbeat_loop(self) -> None:
        interval = min(5.0, max(0.5, self._settings.scheduler_heartbeat_ttl_seconds / 3.0))
        while not self._stop_event.is_set():
            await self._publish_heartbeat()
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._stop_event.wait(), timeout=interval)

    async def _publish_heartbeat(self) -> None:
        now_iso = utc_now().isoformat()
        try:
            await self._redis.set(
                self._keys.scheduler_heartbeat(self.service_id),
                now_iso,
                ex=self._settings.scheduler_heartbeat_ttl_seconds,
            )
        except (RedisError, OSError, TimeoutError) as exc:
            logger.warning(
                "Scheduler Redis heartbeat failed",
                extra={"service_id": self.service_id, "error": str(exc)},
            )
        if self._heartbeat_file is not None:
            with contextlib.suppress(OSError):
                self._heartbeat_file.write_text(f"{now_iso}\n", encoding="utf-8")

    async def _shutdown(self) -> None:
        logger.info("Scheduler service stopping", extra={"service_id": self.service_id})
        for task in self._tasks:
            task.cancel()
        for task in self._tasks:
            with contextlib.suppress(asyncio.CancelledError):
                await task
        self._tasks.clear()

        with contextlib.suppress(RedisError, OSError, TimeoutError):
            await self._redis.delete(self._keys.scheduler_heartbeat(self.service_id))

        if self._heartbeat_file is not None:
            with contextlib.suppress(OSError):
                self._heartbeat_file.unlink(missing_ok=True)

        self._started = False
        logger.info("Scheduler service stopped cleanly", extra={"service_id": self.service_id})
