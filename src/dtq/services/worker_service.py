"""Service merging PostgreSQL worker registry state with live Redis heartbeats."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import UTC, datetime

from redis.exceptions import RedisError
from sqlalchemy.ext.asyncio import AsyncSession

from dtq.broker.heartbeat import RedisHeartbeatStore
from dtq.db.models import Task, Worker
from dtq.db.repositories.task_repo import TaskRepository
from dtq.db.repositories.worker_repo import WorkerRepository
from dtq.domain.enums import WorkerStatus

logger = logging.getLogger(__name__)


def _as_utc(dt: datetime) -> datetime:
    return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)


@dataclass(frozen=True)
class WorkerSnapshot:
    """Authoritative worker view combining PG record and live Redis heartbeat."""

    worker: Worker
    display_status: str
    pg_heartbeat_age_seconds: float
    redis_heartbeat_present: bool | None
    redis_heartbeat_age_seconds: float | None
    uptime_seconds: float | None


@dataclass(frozen=True)
class WorkerListResult:
    """Paginated worker list paired with broker availability flag."""

    items: list[WorkerSnapshot]
    total: int
    limit: int
    offset: int
    broker_available: bool
    schedulers: list[dict[str, str]]

    @property
    def has_more(self) -> bool:
        return self.offset + len(self.items) < self.total


@dataclass(frozen=True)
class WorkerDetailResult:
    """Detailed worker snapshot with sanitized assigned RUNNING tasks."""

    snapshot: WorkerSnapshot
    active_tasks: list[Task]
    broker_available: bool


class WorkerService:
    """Read-only fleet inspection service; degrades safely when Redis is unavailable."""

    def __init__(
        self,
        session: AsyncSession,
        *,
        heartbeat_store: RedisHeartbeatStore | None = None,
        worker_repo: WorkerRepository | None = None,
        task_repo: TaskRepository | None = None,
    ) -> None:
        self._session = session
        self._heartbeat_store = heartbeat_store
        self._worker_repo = worker_repo or WorkerRepository(session)
        self._task_repo = task_repo or TaskRepository(session)

    async def list_workers(
        self,
        *,
        limit: int = 50,
        offset: int = 0,
        status: WorkerStatus | None = None,
    ) -> WorkerListResult:
        workers, total = await self._worker_repo.list_workers(
            limit=limit, offset=offset, status=status
        )
        hb_map, broker_available = await self._fetch_heartbeats([w.id for w in workers])
        schedulers = await self._fetch_schedulers() if broker_available else []
        now = datetime.now(UTC)

        snapshots = [
            self._build_snapshot(
                worker=w,
                hb=hb_map.get(w.id) if broker_available else None,
                broker_available=broker_available,
                now=now,
            )
            for w in workers
        ]
        return WorkerListResult(
            items=snapshots,
            total=total,
            limit=limit,
            offset=offset,
            broker_available=broker_available,
            schedulers=schedulers,
        )

    async def get_worker(self, worker_id: str) -> WorkerDetailResult | None:
        worker = await self._worker_repo.get_by_id(worker_id)
        if worker is None:
            return None
        hb_map, broker_available = await self._fetch_heartbeats([worker.id])
        active_tasks = await self._task_repo.list_running_by_worker(worker.id, limit=50)
        snapshot = self._build_snapshot(
            worker=worker,
            hb=hb_map.get(worker.id) if broker_available else None,
            broker_available=broker_available,
            now=datetime.now(UTC),
        )
        return WorkerDetailResult(
            snapshot=snapshot,
            active_tasks=active_tasks,
            broker_available=broker_available,
        )

    async def list_schedulers(self) -> tuple[list[dict[str, str]], bool]:
        if self._heartbeat_store is None:
            return [], False
        try:
            schedulers = await self._heartbeat_store.list_scheduler_heartbeats()
            return schedulers, True
        except (RedisError, OSError, TimeoutError) as exc:
            logger.warning(
                "Failed to list scheduler heartbeats from Redis", extra={"error": str(exc)}
            )
            return [], False

    async def _fetch_heartbeats(
        self, worker_ids: list[str]
    ) -> tuple[dict[str, dict[str, object] | None], bool]:
        if self._heartbeat_store is None:
            return {}, False
        try:
            data = await self._heartbeat_store.get_heartbeats(worker_ids)
            return data, True
        except (RedisError, OSError, TimeoutError) as exc:
            logger.warning("Failed to read worker heartbeats from Redis", extra={"error": str(exc)})
            return {}, False

    async def _fetch_schedulers(self) -> list[dict[str, str]]:
        schedulers, _ = await self.list_schedulers()
        return schedulers

    @staticmethod
    def _build_snapshot(
        *,
        worker: Worker,
        hb: dict[str, object] | None,
        broker_available: bool,
        now: datetime,
    ) -> WorkerSnapshot:
        pg_hb = _as_utc(worker.last_heartbeat_at)
        pg_age = max(0.0, (now - pg_hb).total_seconds())
        started = _as_utc(worker.started_at)
        uptime: float | None = None
        if worker.status not in {WorkerStatus.STOPPED.value, WorkerStatus.UNHEALTHY.value}:
            uptime = max(0.0, (now - started).total_seconds())

        redis_present: bool | None = None
        redis_age: float | None = None
        if broker_available:
            redis_present = hb is not None
            if hb is not None and hb.get("updated_at"):
                try:
                    hb_ts = _as_utc(datetime.fromisoformat(str(hb["updated_at"])))
                    redis_age = max(0.0, (now - hb_ts).total_seconds())
                except ValueError:
                    redis_age = None

        # Derive display status honestly from runtime state (never invent DRAINING/etc.).
        if worker.status == WorkerStatus.ACTIVE.value:
            display = "ACTIVE" if worker.active_tasks_count > 0 else "IDLE"
        else:
            display = worker.status

        return WorkerSnapshot(
            worker=worker,
            display_status=display,
            pg_heartbeat_age_seconds=round(pg_age, 1),
            redis_heartbeat_present=redis_present,
            redis_heartbeat_age_seconds=round(redis_age, 1) if redis_age is not None else None,
            uptime_seconds=round(uptime, 1) if uptime is not None else None,
        )
