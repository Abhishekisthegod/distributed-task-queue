"""Unit regression tests for WorkerHealthMonitorService Redis cross-check safety."""

from __future__ import annotations

import asyncio
from datetime import timedelta
from typing import Any

import pytest
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import TimeoutError as RedisTimeoutError
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from dtq.config import Settings
from dtq.db.models import Base, utc_now
from dtq.db.repositories.worker_repo import WorkerRepository
from dtq.domain.enums import WorkerStatus
from dtq.scheduler.runner import SchedulerRunner
from dtq.services.worker_health_monitor import WorkerHealthMonitorService


class _FakeDB:
    def __init__(self, session_factory: async_sessionmaker[Any]) -> None:
        self.session_factory = session_factory


class _FakeHeartbeatStore:
    def __init__(self, result: dict[str, Any] | Exception | None) -> None:
        self._result = result

    async def get_heartbeat(self, _worker_id: str) -> dict[str, Any] | None:
        if isinstance(self._result, Exception):
            raise self._result
        return self._result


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


async def _seed_stale_active_worker(db: Any, worker_id: str = "worker-stale-1") -> None:
    stale_ts = utc_now() - timedelta(seconds=120)
    async with db.session_factory() as session, session.begin():
        repo = WorkerRepository(session)
        await repo.register_worker(
            worker_id=worker_id,
            hostname="host-1",
            pid=1,
            max_concurrency=4,
            queues=["HIGH", "MEDIUM", "LOW"],
            now=stale_ts,
        )
        await repo.update_status_and_heartbeat(
            worker_id,
            status=WorkerStatus.ACTIVE,
            active_tasks_count=0,
            heartbeat_at=stale_ts,
        )


@pytest.mark.parametrize(
    "redis_exc",
    [
        RedisTimeoutError("Timeout reading from redis:6379"),
        RedisConnectionError("Timeout connecting to server"),
        TimeoutError("timed out"),
    ],
)
async def test_health_monitor_skips_worker_when_redis_crosscheck_fails(
    sqlite_db: Any,
    redis_exc: Exception,
) -> None:
    await _seed_stale_active_worker(sqlite_db)
    cfg = Settings(
        _env_file=None,
        worker_heartbeat_ttl_seconds=30,
        worker_health_stale_after_seconds=60.0,
    )
    monitor = WorkerHealthMonitorService(
        db=sqlite_db,
        heartbeat_store=_FakeHeartbeatStore(redis_exc),  # type: ignore[arg-type]
        settings=cfg,
    )

    result = await monitor.run_once()
    assert result.marked_unhealthy == 0
    assert result.skipped_redis_fresh == 0
    assert result.skipped_redis_error == 1

    async with sqlite_db.session_factory() as session:
        worker = await WorkerRepository(session).get_by_id("worker-stale-1")
    assert worker is not None
    assert worker.status == WorkerStatus.ACTIVE.value


async def test_health_monitor_skips_worker_when_redis_heartbeat_present(sqlite_db: Any) -> None:
    await _seed_stale_active_worker(sqlite_db)
    cfg = Settings(
        _env_file=None,
        worker_heartbeat_ttl_seconds=30,
        worker_health_stale_after_seconds=60.0,
    )
    monitor = WorkerHealthMonitorService(
        db=sqlite_db,
        heartbeat_store=_FakeHeartbeatStore({"worker_id": "worker-stale-1"}),  # type: ignore[arg-type]
        settings=cfg,
    )

    result = await monitor.run_once()
    assert result.marked_unhealthy == 0
    assert result.skipped_redis_fresh == 1
    assert result.skipped_redis_error == 0

    async with sqlite_db.session_factory() as session:
        worker = await WorkerRepository(session).get_by_id("worker-stale-1")
    assert worker is not None
    assert worker.status == WorkerStatus.ACTIVE.value


async def test_health_monitor_marks_unhealthy_when_redis_confirms_missing(sqlite_db: Any) -> None:
    await _seed_stale_active_worker(sqlite_db)
    cfg = Settings(
        _env_file=None,
        worker_heartbeat_ttl_seconds=30,
        worker_health_stale_after_seconds=60.0,
    )
    monitor = WorkerHealthMonitorService(
        db=sqlite_db,
        heartbeat_store=_FakeHeartbeatStore(None),  # type: ignore[arg-type]
        settings=cfg,
    )

    result = await monitor.run_once()
    assert result.marked_unhealthy == 1
    assert result.skipped_redis_fresh == 0
    assert result.skipped_redis_error == 0

    async with sqlite_db.session_factory() as session:
        worker = await WorkerRepository(session).get_by_id("worker-stale-1")
    assert worker is not None
    assert worker.status == WorkerStatus.UNHEALTHY.value


async def test_scheduler_heartbeat_interval_preserved_at_30s_ttl(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    observed_timeouts: list[float] = []
    cfg = Settings(_env_file=None, scheduler_heartbeat_ttl_seconds=30)

    class _DummyRedis:
        async def set(self, *_args: Any, **_kwargs: Any) -> None:
            return None

    runner = SchedulerRunner(
        service_id="sched-test",
        settings=cfg,
        db=None,  # type: ignore[arg-type]
        queue=None,  # type: ignore[arg-type]
        redis_client=_DummyRedis(),  # type: ignore[arg-type]
        heartbeat_store=None,  # type: ignore[arg-type]
    )

    real_wait_for = asyncio.wait_for

    async def _fake_wait_for(aw: Any, timeout: float | None = None) -> Any:  # noqa: ASYNC109
        if timeout is not None:
            observed_timeouts.append(timeout)
        runner.request_shutdown()
        return await real_wait_for(aw, timeout=0.05)

    monkeypatch.setattr(asyncio, "wait_for", _fake_wait_for)
    await runner._heartbeat_loop()
    assert observed_timeouts == [5.0]
