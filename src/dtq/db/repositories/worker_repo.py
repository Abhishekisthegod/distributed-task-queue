"""Repository for worker registration, status, and counters (caller owns transactions)."""

from __future__ import annotations

from datetime import datetime

from sqlalchemy import func, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import AsyncSession

from dtq.db.models import Worker, utc_now
from dtq.domain.enums import WorkerStatus


class WorkerRepository:
    """Data-access methods for the workers table; never commits transactions."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def register_worker(
        self,
        *,
        worker_id: str,
        hostname: str,
        pid: int,
        max_concurrency: int,
        queues: list[str],
        version: str | None = None,
        now: datetime | None = None,
    ) -> Worker:
        """Upsert a worker row in STARTING status (preserving lifetime counters)."""
        timestamp = now or utc_now()
        values: dict[str, object] = {
            "id": worker_id,
            "hostname": hostname,
            "pid": pid,
            "status": WorkerStatus.STARTING.value,
            "max_concurrency": max_concurrency,
            "active_tasks_count": 0,
            "queues": queues,
            "tasks_succeeded": 0,
            "tasks_failed": 0,
            "last_heartbeat_at": timestamp,
            "started_at": timestamp,
            "stopped_at": None,
            "version": version,
        }
        update_values: dict[str, object] = {
            "hostname": hostname,
            "pid": pid,
            "status": WorkerStatus.STARTING.value,
            "max_concurrency": max_concurrency,
            "active_tasks_count": 0,
            "queues": queues,
            "last_heartbeat_at": timestamp,
            "started_at": timestamp,
            "stopped_at": None,
            "version": version,
        }

        dialect = self._session.get_bind().dialect.name
        if dialect == "postgresql":
            pg_stmt = (
                pg_insert(Worker)
                .values(**values)
                .on_conflict_do_update(index_elements=[Worker.id], set_=update_values)
                .returning(Worker)
                .execution_options(populate_existing=True)
            )
            return (await self._session.execute(pg_stmt)).scalar_one()

        if dialect == "sqlite":
            sq_stmt = (
                sqlite_insert(Worker)
                .values(**values)
                .on_conflict_do_update(index_elements=[Worker.id], set_=update_values)
                .returning(Worker)
                .execution_options(populate_existing=True)
            )
            return (await self._session.execute(sq_stmt)).scalar_one()

        raise NotImplementedError(f"Unsupported SQL dialect for worker upsert: {dialect}")

    async def update_status_and_heartbeat(
        self,
        worker_id: str,
        *,
        status: WorkerStatus,
        active_tasks_count: int,
        heartbeat_at: datetime | None = None,
    ) -> bool:
        """Update worker operational status, active task count, and heartbeat timestamp."""
        stmt = (
            update(Worker)
            .where(Worker.id == worker_id)
            .values(
                status=status.value,
                active_tasks_count=active_tasks_count,
                last_heartbeat_at=heartbeat_at or utc_now(),
            )
            .returning(Worker.id)
        )
        return (await self._session.execute(stmt)).scalar_one_or_none() is not None

    async def increment_succeeded(self, worker_id: str) -> bool:
        """Atomically increment tasks_succeeded inside the caller's transaction."""
        stmt = (
            update(Worker)
            .where(Worker.id == worker_id)
            .values(tasks_succeeded=Worker.tasks_succeeded + 1)
            .returning(Worker.id)
        )
        return (await self._session.execute(stmt)).scalar_one_or_none() is not None

    async def increment_failed(self, worker_id: str) -> bool:
        """Atomically increment tasks_failed inside the caller's transaction."""
        stmt = (
            update(Worker)
            .where(Worker.id == worker_id)
            .values(tasks_failed=Worker.tasks_failed + 1)
            .returning(Worker.id)
        )
        return (await self._session.execute(stmt)).scalar_one_or_none() is not None

    async def mark_stopped(
        self,
        worker_id: str,
        *,
        stopped_at: datetime | None = None,
    ) -> bool:
        """Mark worker STOPPED with zero active tasks inside the caller's transaction."""
        timestamp = stopped_at or utc_now()
        stmt = (
            update(Worker)
            .where(Worker.id == worker_id)
            .values(
                status=WorkerStatus.STOPPED.value,
                active_tasks_count=0,
                stopped_at=timestamp,
                last_heartbeat_at=timestamp,
            )
            .returning(Worker.id)
        )
        return (await self._session.execute(stmt)).scalar_one_or_none() is not None

    async def list_potentially_stale(
        self,
        *,
        stale_before: datetime,
        limit: int = 200,
    ) -> list[Worker]:
        """Return non-terminal workers whose last PG heartbeat predates stale_before."""
        stmt = (
            select(Worker)
            .where(
                Worker.status.in_(
                    [
                        WorkerStatus.STARTING.value,
                        WorkerStatus.ACTIVE.value,
                        WorkerStatus.DRAINING.value,
                    ]
                ),
                Worker.last_heartbeat_at < stale_before,
            )
            .order_by(Worker.last_heartbeat_at.asc(), Worker.id.asc())
            .limit(limit)
        )
        return list((await self._session.execute(stmt)).scalars().all())

    async def mark_unhealthy_if_stale(
        self,
        worker_id: str,
        *,
        stale_before: datetime,
    ) -> bool:
        """Conditionally mark a stale worker UNHEALTHY while preserving lifetime counters."""
        stmt = (
            update(Worker)
            .where(
                Worker.id == worker_id,
                Worker.status.in_(
                    [
                        WorkerStatus.STARTING.value,
                        WorkerStatus.ACTIVE.value,
                        WorkerStatus.DRAINING.value,
                    ]
                ),
                Worker.last_heartbeat_at < stale_before,
            )
            .values(
                status=WorkerStatus.UNHEALTHY.value,
                active_tasks_count=0,
            )
            .returning(Worker.id)
            .execution_options(synchronize_session="fetch")
        )
        return (await self._session.execute(stmt)).scalar_one_or_none() is not None

    async def get_by_id(self, worker_id: str) -> Worker | None:
        """Fetch a single worker record by ID."""
        stmt = select(Worker).where(Worker.id == worker_id)
        return (await self._session.execute(stmt)).scalar_one_or_none()

    async def list_workers(
        self,
        *,
        limit: int = 50,
        offset: int = 0,
        status: WorkerStatus | None = None,
    ) -> tuple[list[Worker], int]:
        """Return paginated worker records and total count."""
        count_stmt = select(func.count()).select_from(Worker)
        items_stmt = select(Worker)
        if status is not None:
            count_stmt = count_stmt.where(Worker.status == status.value)
            items_stmt = items_stmt.where(Worker.status == status.value)
        items_stmt = (
            items_stmt.order_by(Worker.last_heartbeat_at.desc(), Worker.id.asc())
            .limit(limit)
            .offset(offset)
        )
        total = int((await self._session.execute(count_stmt)).scalar_one())
        items = list((await self._session.execute(items_stmt)).scalars().all())
        return items, total

    async def list_non_stopped(self, *, limit: int = 500) -> list[Worker]:
        """Return non-STOPPED worker rows for live vs. historical health classification."""
        stmt = (
            select(Worker)
            .where(Worker.status != WorkerStatus.STOPPED.value)
            .order_by(Worker.last_heartbeat_at.desc(), Worker.id.asc())
            .limit(limit)
        )
        return list((await self._session.execute(stmt)).scalars().all())

    async def count_by_status(self) -> dict[str, int]:
        """Return worker counts grouped by persisted status."""
        stmt = select(Worker.status, func.count()).group_by(Worker.status)
        rows = (await self._session.execute(stmt)).all()
        return {str(status): int(cnt) for status, cnt in rows}

    async def aggregate_counters(self) -> tuple[int, int]:
        """Return aggregate (tasks_succeeded, tasks_failed) across all workers."""
        stmt = select(
            func.coalesce(func.sum(Worker.tasks_succeeded), 0),
            func.coalesce(func.sum(Worker.tasks_failed), 0),
        )
        row = (await self._session.execute(stmt)).one()
        return int(row[0]), int(row[1])
