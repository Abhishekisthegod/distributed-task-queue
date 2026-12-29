"""Worker heartbeat health monitor marking stale workers UNHEALTHY safely."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import timedelta

from redis.exceptions import RedisError

from dtq.broker.heartbeat import RedisHeartbeatStore
from dtq.config import Settings
from dtq.db.models import utc_now
from dtq.db.repositories.worker_repo import WorkerRepository
from dtq.db.session import DatabaseManager

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class WorkerHealthTickResult:
    """Counters from a single worker-health monitor pass."""

    marked_unhealthy: int = 0
    skipped_redis_fresh: int = 0
    skipped_redis_error: int = 0


class WorkerHealthMonitorService:
    """Marks workers with stale heartbeats UNHEALTHY without touching task leases.

    Engineering invariant:
        An expired worker heartbeat is NOT proof that every task lease owned by
        that worker is safe to recover. Task recovery belongs exclusively to
        ``LeaseReaperService`` using authoritative PostgreSQL ``lease_expires_at``.
    """

    def __init__(
        self,
        *,
        db: DatabaseManager,
        heartbeat_store: RedisHeartbeatStore,
        settings: Settings,
        service_id: str = "worker-health-monitor",
    ) -> None:
        self._db = db
        self._heartbeat_store = heartbeat_store
        self._settings = settings
        self._service_id = service_id

    async def run_once(self) -> WorkerHealthTickResult:
        now = utc_now()
        stale_before = now - timedelta(seconds=self._settings.worker_health_stale_after_seconds)
        marked = 0
        skipped_redis_fresh = 0
        skipped_redis_error = 0

        async with self._db.session_factory() as session:
            candidates = await WorkerRepository(session).list_potentially_stale(
                stale_before=stale_before
            )

        for worker in candidates:
            # Cross-check Redis heartbeat so transient PG heartbeat delays do not flap workers.
            # If Redis itself is unreachable or times out, skip rather than treating the
            # unknown state as a confirmed missing heartbeat.
            try:
                redis_hb = await self._heartbeat_store.get_heartbeat(worker.id)
            except (RedisError, OSError, TimeoutError) as exc:
                skipped_redis_error += 1
                logger.warning(
                    "Could not cross-check Redis heartbeat during health scan; skipping worker",
                    extra={
                        "service_id": self._service_id,
                        "worker_id": worker.id,
                        "error": str(exc),
                    },
                )
                continue

            if redis_hb is not None:
                skipped_redis_fresh += 1
                continue

            async with self._db.session_factory() as session, session.begin():
                updated = await WorkerRepository(session).mark_unhealthy_if_stale(
                    worker.id,
                    stale_before=stale_before,
                )
            if updated:
                marked += 1
                logger.warning(
                    "Stale worker detected",
                    extra={
                        "service_id": self._service_id,
                        "worker_id": worker.id,
                        "previous_status": worker.status,
                        "last_heartbeat_at": worker.last_heartbeat_at.isoformat(),
                    },
                )

        return WorkerHealthTickResult(
            marked_unhealthy=marked,
            skipped_redis_fresh=skipped_redis_fresh,
            skipped_redis_error=skipped_redis_error,
        )
