"""Unit regression tests for MetricsService 1h failure and worker-health KPIs."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from redis.exceptions import ConnectionError as RedisConnectionError
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from dtq.broker.queue import QueueDepths
from dtq.db.models import Base, Task, TaskAttempt, Worker
from dtq.domain.enums import AttemptStatus, TaskPriority, TaskStatus, WorkerStatus
from dtq.observability.metrics import DTQMetricsRegistry
from dtq.services.metrics_service import MetricsService


class _FakeDB:
    def __init__(self, session_factory: async_sessionmaker[Any]) -> None:
        self.session_factory = session_factory


class _FakeQueue:
    def __init__(self, *, fail: bool = False) -> None:
        self.fail = fail

    async def get_queue_depths(self) -> QueueDepths:
        if self.fail:
            raise RedisConnectionError("redis down")
        return QueueDepths(high=0, medium=0, low=0, delayed=0, inflight=0)


class _FakeHeartbeatStore:
    def __init__(
        self,
        present_ids: set[str] | None = None,
        *,
        fail: bool = False,
    ) -> None:
        self._present = present_ids or set()
        self._fail = fail

    async def get_heartbeats(self, worker_ids: list[str]) -> dict[str, dict[str, object] | None]:
        if self._fail:
            raise RedisConnectionError("redis down")
        return {wid: ({"worker_id": wid} if wid in self._present else None) for wid in worker_ids}

    async def list_scheduler_heartbeats(self) -> list[dict[str, str]]:
        return []


@pytest.fixture
async def sqlite_db() -> Any:
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    try:
        yield _FakeDB(factory)
    finally:
        await engine.dispose()


async def _seed_kpis(db: Any, now: datetime) -> None:
    t_retried = uuid.uuid4()
    t_failed = uuid.uuid4()
    t_old = uuid.uuid4()

    async with db.session_factory() as session, session.begin():
        session.add_all(
            [
                Worker(
                    id="w-active-fresh",
                    hostname="h1",
                    pid=1,
                    status=WorkerStatus.ACTIVE.value,
                    max_concurrency=4,
                    active_tasks_count=0,
                    queues=["HIGH"],
                    tasks_succeeded=10,
                    tasks_failed=12,
                    last_heartbeat_at=now - timedelta(seconds=5),
                    started_at=now - timedelta(hours=2),
                ),
                Worker(
                    id="w-active-redis-saved",
                    hostname="h2",
                    pid=1,
                    status=WorkerStatus.ACTIVE.value,
                    max_concurrency=4,
                    active_tasks_count=0,
                    queues=["HIGH"],
                    tasks_succeeded=5,
                    tasks_failed=3,
                    last_heartbeat_at=now - timedelta(seconds=90),
                    started_at=now - timedelta(hours=2),
                ),
                Worker(
                    id="w-active-stale",
                    hostname="h3",
                    pid=1,
                    status=WorkerStatus.ACTIVE.value,
                    max_concurrency=4,
                    active_tasks_count=0,
                    queues=["HIGH"],
                    tasks_succeeded=0,
                    tasks_failed=0,
                    last_heartbeat_at=now - timedelta(seconds=120),
                    started_at=now - timedelta(hours=2),
                ),
                Worker(
                    id="w-unhealthy-recent",
                    hostname="h4",
                    pid=1,
                    status=WorkerStatus.UNHEALTHY.value,
                    max_concurrency=4,
                    active_tasks_count=0,
                    queues=["HIGH"],
                    tasks_succeeded=0,
                    tasks_failed=1,
                    last_heartbeat_at=now - timedelta(minutes=10),
                    started_at=now - timedelta(hours=2),
                ),
                Worker(
                    id="w-unhealthy-historical",
                    hostname="h5",
                    pid=1,
                    status=WorkerStatus.UNHEALTHY.value,
                    max_concurrency=4,
                    active_tasks_count=0,
                    queues=["HIGH"],
                    tasks_succeeded=20,
                    tasks_failed=4,
                    last_heartbeat_at=now - timedelta(hours=17),
                    started_at=now - timedelta(hours=20),
                ),
                Worker(
                    id="w-stopped",
                    hostname="h6",
                    pid=1,
                    status=WorkerStatus.STOPPED.value,
                    max_concurrency=4,
                    active_tasks_count=0,
                    queues=["HIGH"],
                    tasks_succeeded=8,
                    tasks_failed=0,
                    last_heartbeat_at=now - timedelta(hours=1),
                    started_at=now - timedelta(hours=3),
                    stopped_at=now - timedelta(hours=1),
                ),
                Task(
                    id=t_retried,
                    task_type="demo.retry",
                    payload={},
                    priority=TaskPriority.MEDIUM.value,
                    status=TaskStatus.SUCCEEDED.value,
                    max_retries=3,
                    current_attempt=3,
                    fencing_token=3,
                    base_backoff_seconds=1.0,
                    timeout_seconds=30,
                    created_at=now - timedelta(minutes=20),
                    updated_at=now - timedelta(minutes=10),
                ),
                Task(
                    id=t_failed,
                    task_type="demo.fail",
                    payload={},
                    priority=TaskPriority.MEDIUM.value,
                    status=TaskStatus.DEAD_LETTER.value,
                    max_retries=0,
                    current_attempt=1,
                    fencing_token=1,
                    base_backoff_seconds=1.0,
                    timeout_seconds=30,
                    created_at=now - timedelta(minutes=15),
                    updated_at=now - timedelta(minutes=14),
                ),
                Task(
                    id=t_old,
                    task_type="demo.old_fail",
                    payload={},
                    priority=TaskPriority.LOW.value,
                    status=TaskStatus.DEAD_LETTER.value,
                    max_retries=0,
                    current_attempt=1,
                    fencing_token=1,
                    base_backoff_seconds=1.0,
                    timeout_seconds=30,
                    created_at=now - timedelta(hours=3),
                    updated_at=now - timedelta(hours=3),
                ),
            ]
        )
        session.add_all(
            [
                # Retried task inside 1h: 2 failed attempts + 1 succeeded = 1 unique failed task.
                TaskAttempt(
                    task_id=t_retried,
                    attempt_number=1,
                    worker_id="w-active-fresh",
                    lease_token=uuid.uuid4(),
                    fencing_token=1,
                    status=AttemptStatus.FAILED.value,
                    started_at=now - timedelta(minutes=18),
                    finished_at=now - timedelta(minutes=17),
                    duration_ms=50,
                ),
                TaskAttempt(
                    task_id=t_retried,
                    attempt_number=2,
                    worker_id="w-active-fresh",
                    lease_token=uuid.uuid4(),
                    fencing_token=2,
                    status=AttemptStatus.TIMED_OUT.value,
                    started_at=now - timedelta(minutes=15),
                    finished_at=now - timedelta(minutes=14),
                    duration_ms=100,
                ),
                TaskAttempt(
                    task_id=t_retried,
                    attempt_number=3,
                    worker_id="w-active-fresh",
                    lease_token=uuid.uuid4(),
                    fencing_token=3,
                    status=AttemptStatus.SUCCEEDED.value,
                    started_at=now - timedelta(minutes=12),
                    finished_at=now - timedelta(minutes=11),
                    duration_ms=40,
                ),
                # Second failed task inside 1h.
                TaskAttempt(
                    task_id=t_failed,
                    attempt_number=1,
                    worker_id="w-active-fresh",
                    lease_token=uuid.uuid4(),
                    fencing_token=1,
                    status=AttemptStatus.FAILED.value,
                    started_at=now - timedelta(minutes=10),
                    finished_at=now - timedelta(minutes=9),
                    duration_ms=20,
                ),
                # Historical failure outside rolling 60m window (must NOT count in 1h KPI).
                TaskAttempt(
                    task_id=t_old,
                    attempt_number=1,
                    worker_id="w-unhealthy-historical",
                    lease_token=uuid.uuid4(),
                    fencing_token=1,
                    status=AttemptStatus.FAILED.value,
                    started_at=now - timedelta(hours=2),
                    finished_at=now - timedelta(hours=2),
                    duration_ms=30,
                ),
            ]
        )


async def test_failed_1h_uses_attempts_not_lifetime_counters_and_splits_workers(
    sqlite_db: Any,
) -> None:
    now = datetime.now(UTC)
    await _seed_kpis(sqlite_db, now)

    svc = MetricsService(
        db=sqlite_db,
        queue=_FakeQueue(),  # type: ignore[arg-type]
        heartbeat_store=_FakeHeartbeatStore(present_ids={"w-active-fresh", "w-active-redis-saved"}),  # type: ignore[arg-type]
        registry=DTQMetricsRegistry(),
        worker_stale_after_seconds=60.0,
        worker_retired_after_seconds=3600.0,
    )

    summary = await svc.get_summary(force_refresh=True)

    # Lifetime worker sum preserved (12 + 3 + 0 + 1 + 4 + 0 = 20), NOT shown as 1h failures.
    assert summary.workers_tasks_failed == 20
    # Rolling 1h counts: 3 failed/timed-out attempts across 2 distinct tasks (out of 4 attempts).
    assert summary.failed_attempts_1h == 3
    assert summary.failed_tasks_1h == 2
    assert summary.recent_failure_rate_1h_pct == 75.0

    # Worker classification:
    # - active: w-active-fresh (PG fresh) + w-active-redis-saved (Redis fresh) = 2
    # - unhealthy (current): w-active-stale (Redis confirmed missing) + w-unhealthy-recent = 2
    # - historical_unhealthy: w-unhealthy-historical (17h old) = 1
    # - stopped: excluded from unhealthy, preserved in workers_by_status["STOPPED"] = 1
    assert summary.active_workers == 2
    assert summary.unhealthy_workers == 2
    assert summary.historical_unhealthy_workers == 1
    assert summary.workers_by_status["STOPPED"] == 1
    assert summary.workers_by_status["UNHEALTHY"] == 2


async def test_stale_active_worker_not_falsely_unhealthy_when_redis_hb_fails(
    sqlite_db: Any,
) -> None:
    now = datetime.now(UTC)
    await _seed_kpis(sqlite_db, now)

    svc = MetricsService(
        db=sqlite_db,
        queue=_FakeQueue(),  # type: ignore[arg-type]
        heartbeat_store=_FakeHeartbeatStore(fail=True),  # type: ignore[arg-type]
        registry=DTQMetricsRegistry(),
        worker_stale_after_seconds=60.0,
        worker_retired_after_seconds=3600.0,
    )

    summary = await svc.get_summary(force_refresh=True)
    assert summary.active_workers == 1  # w-active-fresh (PG fresh)
    assert summary.unhealthy_workers == 1  # only w-unhealthy-recent (already UNHEALTHY & recent)
    assert summary.historical_unhealthy_workers == 1  # w-unhealthy-historical
