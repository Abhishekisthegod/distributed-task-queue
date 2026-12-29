"""Live PostgreSQL 16 + Redis 7 integration and fault-injection tests for Checkpoint 3.

Runs inside the Linux Docker container against an ephemeral database migrated to head
(20261228_0004) and isolated per-test Redis key prefixes:
    TEST_POSTGRES_URL=postgresql+asyncpg://dtq:dtq_dev_password@postgres:5432/dtq_cp3_test
    TEST_REDIS_URL=redis://redis:6379/0
    pytest tests/integration/test_worker_execution.py -v
"""

from __future__ import annotations

import asyncio
import os
import threading
import time
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from redis.asyncio import Redis
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import TimeoutError as RedisTimeoutError
from sqlalchemy import delete, select
from sqlalchemy.exc import OperationalError

from dtq.broker.heartbeat import RedisHeartbeatStore
from dtq.broker.queue import EnqueueResult, LeaseMutationResult, RedisTaskQueue, RemoveResult
from dtq.config import Settings
from dtq.db.models import Task, TaskAttempt, TaskEvent, Worker
from dtq.db.repositories.attempt_repo import TaskAttemptRepository
from dtq.db.repositories.task_repo import TaskRepository
from dtq.db.repositories.worker_repo import WorkerRepository
from dtq.db.session import DatabaseManager
from dtq.domain.enums import AttemptStatus, TaskEventType, TaskPriority, TaskStatus, WorkerStatus
from dtq.tasks.builtin import load_builtin_tasks
from dtq.tasks.context import TaskExecutionContext
from dtq.tasks.registry import TaskRegistry
from dtq.worker.executor import ActiveTaskHandle, TaskExecutor
from dtq.worker.heartbeat_loop import HeartbeatLoop
from dtq.worker.runner import WorkerRunner

POSTGRES_URL = os.getenv("TEST_POSTGRES_URL")
REDIS_URL = os.getenv("TEST_REDIS_URL")

pytestmark = pytest.mark.skipif(
    not POSTGRES_URL or not REDIS_URL,
    reason="TEST_POSTGRES_URL and TEST_REDIS_URL must be set for live worker runtime tests.",
)


def _settings(**overrides: Any) -> Settings:
    assert POSTGRES_URL is not None and REDIS_URL is not None
    defaults: dict[str, Any] = {
        "app_env": "test",
        "database_url": POSTGRES_URL,
        "redis_url": REDIS_URL,
        "db_pool_size": 15,
        "db_max_overflow": 10,
        "auth_enabled": False,
        "worker_concurrency": 4,
        "worker_poll_timeout_seconds": 1,
        "worker_claim_error_backoff_seconds": 0.1,
        "worker_heartbeat_interval_seconds": 0.25,
        "worker_heartbeat_ttl_seconds": 5,
        "task_lease_ttl_seconds": 5,
        "worker_lease_safety_margin_seconds": 1.0,
        "worker_max_consecutive_renew_failures": 3,
        "sync_cancel_grace_seconds": 0.4,
        "worker_shutdown_grace_seconds": 1.0,
    }
    defaults.update(overrides)
    return Settings(**defaults)


@pytest.fixture
async def env() -> AsyncIterator[
    tuple[DatabaseManager, Redis, RedisTaskQueue, RedisHeartbeatStore, str]
]:
    assert POSTGRES_URL is not None and REDIS_URL is not None
    base_settings = _settings()
    db = DatabaseManager(base_settings)
    redis: Redis = Redis.from_url(REDIS_URL, decode_responses=True)
    prefix = f"dtq_wtest_{uuid.uuid4().hex[:12]}"
    queue = RedisTaskQueue(redis, key_prefix=prefix, terminal_state_ttl_seconds=120)
    hb = RedisHeartbeatStore(redis, key_prefix=prefix)
    try:
        yield db, redis, queue, hb, prefix
    finally:
        cursor = 0
        while True:
            cursor, keys = await redis.scan(cursor=cursor, match=f"{prefix}:*", count=200)
            if keys:
                await redis.delete(*keys)
            if cursor == 0:
                break
        await redis.aclose()
        await db.close()


async def _seed_and_enqueue(
    db: DatabaseManager,
    queue: RedisTaskQueue,
    *,
    task_type: str,
    payload: dict[str, Any] | None = None,
    priority: TaskPriority = TaskPriority.HIGH,
    status: TaskStatus = TaskStatus.QUEUED,
    timeout_seconds: int = 30,
    fencing_token: int = 0,
    enqueue: bool = True,
) -> uuid.UUID:
    now = datetime.now(UTC)
    async with db.session_factory() as session, session.begin():
        task = Task(
            task_type=task_type,
            payload=payload or {},
            priority=priority.value,
            status=status.value,
            timeout_seconds=timeout_seconds,
            fencing_token=fencing_token,
            enqueued_at=now if status is TaskStatus.QUEUED else None,
        )
        session.add(task)
        await session.flush()
        task_id = task.id
        session.add(
            TaskEvent(
                task_id=task_id,
                event_type=TaskEventType.CREATED.value,
                metadata_={"task_type": task_type},
            )
        )
        if status is TaskStatus.QUEUED:
            session.add(
                TaskEvent(
                    task_id=task_id,
                    event_type=TaskEventType.ENQUEUED.value,
                    metadata_={"queue": priority.value.lower(), "delayed": False},
                )
            )
    if enqueue:
        await queue.enqueue(task_id, priority, min_fencing_token=fencing_token)
    return task_id


async def _wait_for_status(
    db: DatabaseManager,
    task_id: uuid.UUID,
    expected: set[str],
    *,
    max_wait_seconds: float = 5.0,
) -> Task:
    deadline = time.monotonic() + max_wait_seconds
    while time.monotonic() < deadline:
        async with db.session_factory() as session:
            t = await session.get(Task, task_id)
            if t is not None and t.status in expected:
                return t
        await asyncio.sleep(0.05)
    async with db.session_factory() as session:
        t = await session.get(Task, task_id)
        raise AssertionError(
            f"Task {task_id} did not reach {expected}; last={t.status if t else None}"
        )


async def _cleanup(db: DatabaseManager, task_ids: list[uuid.UUID], worker_ids: list[str]) -> None:
    async with db.session_factory() as session, session.begin():
        if task_ids:
            await session.execute(delete(Task).where(Task.id.in_(task_ids)))
        if worker_ids:
            await session.execute(delete(Worker).where(Worker.id.in_(worker_ids)))


async def _register_worker_row(db: DatabaseManager, worker_id: str) -> None:
    async with db.session_factory() as session, session.begin():
        await WorkerRepository(session).register_worker(
            worker_id=worker_id,
            hostname="test-host",
            pid=1,
            max_concurrency=4,
            queues=["HIGH", "MEDIUM", "LOW"],
        )


async def test_async_happy_path_and_blocking_sync_heartbeat(
    env: tuple[DatabaseManager, Redis, RedisTaskQueue, RedisHeartbeatStore, str],
) -> None:
    db, redis, queue, hb, prefix = env
    wid = f"w-happy-{uuid.uuid4().hex[:6]}"
    cfg = _settings(redis_key_prefix=prefix)
    runner = WorkerRunner(
        worker_id=wid,
        settings=cfg,
        db=db,
        queue=queue,
        heartbeat_store=hb,
        registry=load_builtin_tasks(),
    )
    t_async = await _seed_and_enqueue(
        db,
        queue,
        task_type="email.send",
        payload={"to": "dev@example.com", "subject": "hello"},
    )
    t_sync = await _seed_and_enqueue(
        db,
        queue,
        task_type="report.generate",
        payload={"report_name": "monthly", "duration_seconds": 0.6, "rows": 10},
    )
    run_task = asyncio.create_task(runner.run())
    try:
        done_async = await _wait_for_status(db, t_async, {"SUCCEEDED"})
        assert done_async.result is not None and done_async.result["delivered"] is True
        assert done_async.fencing_token == 1
        assert done_async.lease_token is None

        # Verify heartbeat updated while sync task was blocking in thread pool.
        await asyncio.sleep(0.35)
        hb_data = await hb.get_heartbeat(wid)
        assert hb_data is not None and hb_data["status"] == "ACTIVE"

        done_sync = await _wait_for_status(db, t_sync, {"SUCCEEDED"})
        assert done_sync.result is not None and done_sync.result["rows_processed"] == 10

        async with db.session_factory() as session:
            events = (
                (
                    await session.execute(
                        select(TaskEvent)
                        .where(TaskEvent.task_id == t_async)
                        .order_by(TaskEvent.id.asc())
                    )
                )
                .scalars()
                .all()
            )
            assert [e.event_type for e in events] == [
                "CREATED",
                "ENQUEUED",
                "CLAIMED",
                "STARTED",
                "SUCCEEDED",
            ]
            attempts = (
                (await session.execute(select(TaskAttempt).where(TaskAttempt.task_id == t_async)))
                .scalars()
                .all()
            )
            assert len(attempts) == 1
            assert attempts[0].fencing_token == 1
            assert attempts[0].status == AttemptStatus.SUCCEEDED.value
            worker = await session.get(Worker, wid)
            assert worker is not None and worker.tasks_succeeded == 2
        assert await redis.hget(queue.keys.task_state(t_async), "state") == "terminal"
    finally:
        runner.request_shutdown()
        await asyncio.wait_for(run_task, timeout=5.0)
        await _cleanup(db, [t_async, t_sync], [wid])


async def test_strict_lease_gate_rejects_cancelled_stale_and_allows_pending(
    env: tuple[DatabaseManager, Redis, RedisTaskQueue, RedisHeartbeatStore, str],
) -> None:
    db, _, queue, hb, prefix = env
    wid = f"w-gate-{uuid.uuid4().hex[:6]}"
    called: list[str] = []

    registry = TaskRegistry()

    @registry.task(name="gate.check")
    async def gate_check(payload: dict[str, Any], ctx: TaskExecutionContext) -> dict[str, Any]:
        called.append(payload["label"])
        return {"label": payload["label"]}

    t_cancelled = await _seed_and_enqueue(
        db,
        queue,
        task_type="gate.check",
        payload={"label": "cancelled"},
        status=TaskStatus.CANCELLED,
    )
    t_stale = await _seed_and_enqueue(
        db,
        queue,
        task_type="gate.check",
        payload={"label": "stale"},
        fencing_token=0,
    )
    # Bump DB fencing_token to 5 while Redis still holds seed 0 -> claim emits 1 <= 5!
    async with db.session_factory() as session, session.begin():
        stale_row = await session.get(Task, t_stale)
        assert stale_row is not None
        stale_row.fencing_token = 5

    t_pending = await _seed_and_enqueue(
        db,
        queue,
        task_type="gate.check",
        payload={"label": "pending"},
        status=TaskStatus.PENDING,
    )

    runner = WorkerRunner(
        worker_id=wid,
        settings=_settings(redis_key_prefix=prefix),
        db=db,
        queue=queue,
        heartbeat_store=hb,
        registry=registry,
    )
    run_task = asyncio.create_task(runner.run())
    try:
        done_pending = await _wait_for_status(db, t_pending, {"SUCCEEDED"})
        assert done_pending.enqueued_at is not None
        await asyncio.sleep(0.3)

        assert called == ["pending"]
        async with db.session_factory() as session:
            c_row = await session.get(Task, t_cancelled)
            s_row = await session.get(Task, t_stale)
            assert c_row is not None and c_row.status == TaskStatus.CANCELLED.value
            assert s_row is not None and s_row.status == TaskStatus.QUEUED.value
            assert s_row.fencing_token == 5
        assert (await queue.get_queue_depths()).inflight == 0
    finally:
        runner.request_shutdown()
        await asyncio.wait_for(run_task, timeout=5.0)
        await _cleanup(db, [t_cancelled, t_stale, t_pending], [wid])


async def test_acquire_lease_db_error_skips_execution_and_requeues(
    env: tuple[DatabaseManager, Redis, RedisTaskQueue, RedisHeartbeatStore, str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db, _, queue, hb, prefix = env
    wid = f"w-acerr-{uuid.uuid4().hex[:6]}"
    called = 0
    registry = TaskRegistry()

    @registry.task(name="gate.err")
    async def gate_err(payload: dict[str, Any], ctx: TaskExecutionContext) -> dict[str, Any]:
        nonlocal called
        called += 1
        return {}

    task_id = await _seed_and_enqueue(db, queue, task_type="gate.err")
    runner = WorkerRunner(
        worker_id=wid,
        settings=_settings(redis_key_prefix=prefix),
        db=db,
        queue=queue,
        heartbeat_store=hb,
        registry=registry,
    )
    await _register_worker_row(db, wid)
    claimed = await queue.claim(wid, lease_ttl_seconds=10)
    assert claimed is not None

    async def _boom(self: Any, *args: Any, **kwargs: Any) -> Any:
        raise OperationalError("UPDATE tasks", {}, Exception("db down"))

    monkeypatch.setattr(TaskRepository, "acquire_lease", _boom)
    try:
        await runner._handle_claimed_task(claimed, time.monotonic())
        assert called == 0
        assert (await queue.get_queue_depths()).high == 1
        assert (await queue.get_queue_depths()).inflight == 0
    finally:
        runner._executor.shutdown_thread_pool()
        await _cleanup(db, [task_id], [wid])


async def test_stale_fencing_zero_row_finalization_and_stale_redis_ack(
    env: tuple[DatabaseManager, Redis, RedisTaskQueue, RedisHeartbeatStore, str],
) -> None:
    db, _, queue, _, prefix = env
    w1, w2 = f"w-stale-1-{uuid.uuid4().hex[:6]}", f"w-stale-2-{uuid.uuid4().hex[:6]}"
    task_id = await _seed_and_enqueue(db, queue, task_type="email.send", payload={"to": "a@b.com"})

    try:
        await _register_worker_row(db, w1)
        await _register_worker_row(db, w2)

        # Worker 1 acquires generation 1 in Redis and PostgreSQL.
        c1 = await queue.claim(w1, lease_ttl_seconds=10)
        assert c1 is not None and c1.fencing_token == 1
        now = datetime.now(UTC)
        async with db.session_factory() as session, session.begin():
            t = await TaskRepository(session).acquire_lease(
                task_id,
                worker_id=w1,
                lease_token=c1.lease_token,
                fencing_token=1,
                lease_expires_at=now + timedelta(seconds=10),
                now=now,
            )
            assert t is not None
            await TaskAttemptRepository(session).create_running(
                task_id=task_id,
                attempt_number=1,
                worker_id=w1,
                lease_token=c1.lease_token,
                fencing_token=1,
                started_at=now,
            )

        # Simulate Worker 2 taking generation 2 in BOTH Redis and PostgreSQL.
        l2 = uuid.uuid4()
        async with db.session_factory() as session, session.begin():
            row = await session.get(Task, task_id)
            assert row is not None
            row.assigned_worker_id = w2
            row.lease_token = l2
            row.fencing_token = 2
            row.current_attempt = 2
            await TaskAttemptRepository(session).create_running(
                task_id=task_id,
                attempt_number=2,
                worker_id=w2,
                lease_token=l2,
                fencing_token=2,
                started_at=now,
            )

        assert (
            await queue.requeue(
                task_id,
                TaskPriority.HIGH,
                lease_token=c1.lease_token,
                fencing_token=1,
            )
        ).ok is True
        c2 = await queue.claim(w2, lease_ttl_seconds=10, lease_token=l2)
        assert c2 is not None and c2.fencing_token == 2

        # Worker 1 attempts stale finalization -> 0 rows, zero partial mutations!
        executor = TaskExecutor(
            worker_id=w1,
            settings=_settings(redis_key_prefix=prefix),
            db=db,
            queue=queue,
        )
        handle1 = ActiveTaskHandle(
            task_id=task_id,
            task_type="email.send",
            priority=TaskPriority.HIGH,
            worker_id=w1,
            lease_token=c1.lease_token,
            fencing_token=1,
            attempt_number=1,
            timeout_seconds=30,
            correlation_id=None,
            started_at=now,
            started_monotonic=time.monotonic(),
            last_confirmed_monotonic=time.monotonic(),
            monotonic_deadline=time.monotonic() + 10,
        )
        try:
            ok = await executor.finalize_succeeded(handle1, {"stale": True}, 10)
            assert ok is False

            # Direct stale Redis ACK with (L1, 1) must ALSO be rejected.
            stale_ack = await queue.ack(
                task_id,
                lease_token=c1.lease_token,
                fencing_token=1,
            )
            assert stale_ack.ok is False
            assert (await queue.get_queue_depths()).inflight == 1

            async with db.session_factory() as session:
                db_task = await session.get(Task, task_id)
                assert db_task is not None
                assert db_task.status == TaskStatus.RUNNING.value
                assert db_task.assigned_worker_id == w2
                assert db_task.lease_token == l2
                assert db_task.fencing_token == 2
                worker1 = await session.get(Worker, w1)
                assert worker1 is not None and worker1.tasks_succeeded == 0
                attempts = (
                    (
                        await session.execute(
                            select(TaskAttempt)
                            .where(TaskAttempt.task_id == task_id)
                            .order_by(TaskAttempt.attempt_number.asc())
                        )
                    )
                    .scalars()
                    .all()
                )
                assert [a.status for a in attempts] == ["RUNNING", "RUNNING"]
                events = (
                    (await session.execute(select(TaskEvent).where(TaskEvent.task_id == task_id)))
                    .scalars()
                    .all()
                )
                ev_types = [e.event_type for e in events]
                assert "SUCCEEDED" not in ev_types
                assert "STALE_WRITE_REJECTED" in ev_types
        finally:
            executor.shutdown_thread_pool()
    finally:
        await _cleanup(db, [task_id], [w1, w2])


async def test_pg_finalization_failure_never_acks_redis(
    env: tuple[DatabaseManager, Redis, RedisTaskQueue, RedisHeartbeatStore, str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db, _, queue, _, prefix = env
    wid = f"w-dbfail-{uuid.uuid4().hex[:6]}"
    task_id = await _seed_and_enqueue(db, queue, task_type="email.send", payload={"to": "a@b.com"})
    ack_calls = 0

    class SpyQueue:
        async def ack(self, *args: Any, **kwargs: Any) -> LeaseMutationResult:
            nonlocal ack_calls
            ack_calls += 1
            return LeaseMutationResult(ok=True, reason="acked")

        async def requeue(self, *args: Any, **kwargs: Any) -> LeaseMutationResult:
            return LeaseMutationResult(ok=True, reason="requeued")

        async def enqueue(self, *args: Any, **kwargs: Any) -> EnqueueResult:
            return EnqueueResult(inserted=True, state="queued")

        async def enqueue_delayed(self, *args: Any, **kwargs: Any) -> EnqueueResult:
            return EnqueueResult(inserted=True, state="delayed")

        async def remove_queued(self, *args: Any, **kwargs: Any) -> RemoveResult:
            return RemoveResult(removed=True, reason="removed")

    try:
        await _register_worker_row(db, wid)
        claimed = await queue.claim(wid, lease_ttl_seconds=10)
        assert claimed is not None
        now = datetime.now(UTC)
        async with db.session_factory() as session, session.begin():
            t = await TaskRepository(session).acquire_lease(
                task_id,
                worker_id=wid,
                lease_token=claimed.lease_token,
                fencing_token=claimed.fencing_token,
                lease_expires_at=now + timedelta(seconds=10),
                now=now,
            )
            assert t is not None
            await TaskAttemptRepository(session).create_running(
                task_id=task_id,
                attempt_number=1,
                worker_id=wid,
                lease_token=claimed.lease_token,
                fencing_token=claimed.fencing_token,
                started_at=now,
            )

        # Force finalize_attempt to fail AFTER complete_task_fenced ran -> whole TX rolls back.
        async def _boom(self: Any, **kwargs: Any) -> bool:
            raise OperationalError("UPDATE task_attempts", {}, Exception("simulated db error"))

        monkeypatch.setattr(TaskAttemptRepository, "finalize_attempt", _boom)
        executor = TaskExecutor(
            worker_id=wid,
            settings=_settings(redis_key_prefix=prefix),
            db=db,
            queue=SpyQueue(),  # type: ignore[arg-type]
        )
        handle = ActiveTaskHandle(
            task_id=task_id,
            task_type="email.send",
            priority=TaskPriority.HIGH,
            worker_id=wid,
            lease_token=claimed.lease_token,
            fencing_token=claimed.fencing_token,
            attempt_number=1,
            timeout_seconds=30,
            correlation_id=None,
            started_at=now,
            started_monotonic=time.monotonic(),
            last_confirmed_monotonic=time.monotonic(),
            monotonic_deadline=time.monotonic() + 10,
        )
        try:
            assert await executor.finalize_succeeded(handle, {"ok": True}, 10) is False
            assert ack_calls == 0

            async with db.session_factory() as session:
                db_task = await session.get(Task, task_id)
                assert db_task is not None and db_task.status == TaskStatus.RUNNING.value
                worker = await session.get(Worker, wid)
                assert worker is not None and worker.tasks_succeeded == 0
                ev_types = [
                    e.event_type
                    for e in (
                        await session.execute(select(TaskEvent).where(TaskEvent.task_id == task_id))
                    )
                    .scalars()
                    .all()
                ]
                assert "SUCCEEDED" not in ev_types
        finally:
            executor.shutdown_thread_pool()
    finally:
        await _cleanup(db, [task_id], [wid])


async def test_pg_finalization_succeeds_but_redis_ack_fails_keeps_pg_authoritative(
    env: tuple[DatabaseManager, Redis, RedisTaskQueue, RedisHeartbeatStore, str],
) -> None:
    db, _, queue, _, prefix = env
    wid = f"w-ackfail-{uuid.uuid4().hex[:6]}"
    task_id = await _seed_and_enqueue(db, queue, task_type="email.send", payload={"to": "a@b.com"})

    class FailingAckQueue:
        async def ack(self, *args: Any, **kwargs: Any) -> LeaseMutationResult:
            raise RedisConnectionError("Simulated ACK failure")

    try:
        await _register_worker_row(db, wid)
        claimed = await queue.claim(wid, lease_ttl_seconds=10)
        assert claimed is not None
        now = datetime.now(UTC)
        async with db.session_factory() as session, session.begin():
            t = await TaskRepository(session).acquire_lease(
                task_id,
                worker_id=wid,
                lease_token=claimed.lease_token,
                fencing_token=claimed.fencing_token,
                lease_expires_at=now + timedelta(seconds=10),
                now=now,
            )
            assert t is not None
            await TaskAttemptRepository(session).create_running(
                task_id=task_id,
                attempt_number=1,
                worker_id=wid,
                lease_token=claimed.lease_token,
                fencing_token=claimed.fencing_token,
                started_at=now,
            )

        executor = TaskExecutor(
            worker_id=wid,
            settings=_settings(redis_key_prefix=prefix),
            db=db,
            queue=FailingAckQueue(),  # type: ignore[arg-type]
        )
        handle = ActiveTaskHandle(
            task_id=task_id,
            task_type="email.send",
            priority=TaskPriority.HIGH,
            worker_id=wid,
            lease_token=claimed.lease_token,
            fencing_token=claimed.fencing_token,
            attempt_number=1,
            timeout_seconds=30,
            correlation_id=None,
            started_at=now,
            started_monotonic=time.monotonic(),
            last_confirmed_monotonic=time.monotonic(),
            monotonic_deadline=time.monotonic() + 10,
        )
        try:
            assert await executor.finalize_succeeded(handle, {"ok": True}, 10) is True
            # Redis inflight still exists because ACK failed.
            assert (await queue.get_queue_depths()).inflight == 1
            # PG remains authoritative: SUCCEEDED and rejects reclaim!
            async with db.session_factory() as session, session.begin():
                db_task = await session.get(Task, task_id)
                assert db_task is not None and db_task.status == TaskStatus.SUCCEEDED.value
                reclaim = await TaskRepository(session).acquire_lease(
                    task_id,
                    worker_id=wid,
                    lease_token=uuid.uuid4(),
                    fencing_token=claimed.fencing_token + 1,
                    lease_expires_at=now + timedelta(seconds=30),
                    now=now,
                )
                assert reclaim is None
        finally:
            executor.shutdown_thread_pool()
    finally:
        await _cleanup(db, [task_id], [wid])


async def test_bounded_concurrency_and_lease_renewal(
    env: tuple[DatabaseManager, Redis, RedisTaskQueue, RedisHeartbeatStore, str],
) -> None:
    db, redis, queue, hb, prefix = env
    wid = f"w-conc-{uuid.uuid4().hex[:6]}"
    active_now = 0
    peak = 0
    lock = asyncio.Lock()
    registry = TaskRegistry()

    @registry.task(name="conc.work")
    async def conc_work(payload: dict[str, Any], ctx: TaskExecutionContext) -> dict[str, Any]:
        nonlocal active_now, peak
        async with lock:
            active_now += 1
            peak = max(peak, active_now)
        try:
            await asyncio.sleep(payload["delay"])
        finally:
            async with lock:
                active_now -= 1
        return {"ok": True}

    cfg = _settings(
        redis_key_prefix=prefix,
        worker_concurrency=2,
        task_lease_ttl_seconds=5,
        worker_heartbeat_interval_seconds=0.3,
    )
    runner = WorkerRunner(
        worker_id=wid,
        settings=cfg,
        db=db,
        queue=queue,
        heartbeat_store=hb,
        registry=registry,
    )
    ids = [
        await _seed_and_enqueue(db, queue, task_type="conc.work", payload={"delay": 0.25})
        for _ in range(5)
    ]
    long_id = await _seed_and_enqueue(db, queue, task_type="conc.work", payload={"delay": 0.9})
    ids.append(long_id)

    run_task = asyncio.create_task(runner.run())
    try:
        # Capture initial score/expiry of long_id and verify renewal advances it.
        await _wait_for_status(db, long_id, {"RUNNING"})
        await asyncio.sleep(0.1)
        initial_score = await redis.zscore(queue.keys.queue_inflight, str(long_id))
        await asyncio.sleep(0.55)
        renewed_score = await redis.zscore(queue.keys.queue_inflight, str(long_id))
        if initial_score is not None and renewed_score is not None:
            assert renewed_score > initial_score

        for tid in ids:
            await _wait_for_status(db, tid, {"SUCCEEDED"}, max_wait_seconds=8.0)
        assert peak <= 2
    finally:
        runner.request_shutdown()
        await asyncio.wait_for(run_task, timeout=5.0)
        await _cleanup(db, ids, [wid])


async def test_renewal_uncertainty_and_confirmed_loss_behavior(
    env: tuple[DatabaseManager, Redis, RedisTaskQueue, RedisHeartbeatStore, str],
) -> None:
    db, _, queue, hb, prefix = env
    wid = f"w-renew-{uuid.uuid4().hex[:6]}"
    paused_states: list[bool] = []
    cfg = _settings(
        redis_key_prefix=prefix,
        task_lease_ttl_seconds=10,
        worker_lease_safety_margin_seconds=1.0,
        worker_max_consecutive_renew_failures=2,
    )

    class ScriptedRenewQueue:
        def __init__(self, responses: list[Any]) -> None:
            self._responses = list(responses)

        async def renew_lease(self, *args: Any, **kwargs: Any) -> LeaseMutationResult:
            nxt = self._responses.pop(0)
            if isinstance(nxt, Exception):
                raise nxt
            return nxt

    now_mono = time.monotonic()
    initial_deadline = now_mono + 5.0
    lease_token = uuid.uuid4()
    now_utc = datetime.now(UTC)
    initial_pg_expiry = now_utc + timedelta(seconds=10)
    await _register_worker_row(db, wid)
    task_id = await _seed_and_enqueue(
        db,
        queue,
        task_type="email.send",
        enqueue=False,
    )
    async with db.session_factory() as session, session.begin():
        acquired = await TaskRepository(session).acquire_lease(
            task_id,
            worker_id=wid,
            lease_token=lease_token,
            fencing_token=1,
            lease_expires_at=initial_pg_expiry,
            now=now_utc,
        )
        assert acquired is not None

    handle = ActiveTaskHandle(
        task_id=task_id,
        task_type="email.send",
        priority=TaskPriority.HIGH,
        worker_id=wid,
        lease_token=lease_token,
        fencing_token=1,
        attempt_number=1,
        timeout_seconds=30,
        correlation_id=None,
        started_at=now_utc,
        started_monotonic=now_mono,
        last_confirmed_monotonic=now_mono,
        monotonic_deadline=initial_deadline,
    )

    try:
        # 1. Timeout is uncertain (deadline MUST NOT advance, claims pause).
        # 2. Positive ok=True resets failure count, advances deadline, extends PG lease.
        # 3. Two consecutive timeouts trip max_consecutive_renew_failures -> fail closed!
        scripted = ScriptedRenewQueue(
            [
                RedisTimeoutError("lost response"),
                LeaseMutationResult(ok=True, reason="renewed", lease_expires_at=time.time() + 10),
                RedisTimeoutError("outage 1"),
                RedisTimeoutError("outage 2"),
            ]
        )
        loop = HeartbeatLoop(
            worker_id=wid,
            settings=cfg,
            queues=(TaskPriority.HIGH,),
            db=db,
            queue=scripted,  # type: ignore[arg-type]
            heartbeat_store=hb,
            get_status=lambda: WorkerStatus.ACTIVE,
            get_active_handles=lambda: [handle],
            set_claims_paused=paused_states.append,
        )

        await loop.renew_active_leases_once()
        assert handle.monotonic_deadline == initial_deadline
        assert handle.consecutive_renew_failures == 1
        assert handle.ownership_lost is False
        assert paused_states[-1] is True

        await loop.renew_active_leases_once()
        assert handle.monotonic_deadline > initial_deadline
        assert handle.consecutive_renew_failures == 0
        assert handle.ownership_lost is False
        assert paused_states[-1] is False

        async with db.session_factory() as session:
            refreshed = await session.get(Task, task_id)
            assert refreshed is not None and refreshed.lease_expires_at is not None
            assert refreshed.lease_expires_at > initial_pg_expiry

        await loop.renew_active_leases_once()
        assert handle.ownership_lost is False
        await loop.renew_active_leases_once()
        assert handle.ownership_lost is True
        assert handle.cancel_event.is_set() is True

        # Confirmed lease loss cancels immediately on first failure.
        handle2 = ActiveTaskHandle(
            task_id=uuid.uuid4(),
            task_type="email.send",
            priority=TaskPriority.HIGH,
            worker_id=wid,
            lease_token=uuid.uuid4(),
            fencing_token=1,
            attempt_number=1,
            timeout_seconds=30,
            correlation_id=None,
            started_at=datetime.now(UTC),
            started_monotonic=time.monotonic(),
            last_confirmed_monotonic=time.monotonic(),
            monotonic_deadline=time.monotonic() + 10.0,
        )
        loop2 = HeartbeatLoop(
            worker_id=wid,
            settings=cfg,
            queues=(TaskPriority.HIGH,),
            db=db,
            queue=ScriptedRenewQueue(
                [LeaseMutationResult(ok=False, reason="fencing_token_mismatch")]
            ),  # type: ignore[arg-type]
            heartbeat_store=hb,
            get_status=lambda: WorkerStatus.ACTIVE,
            get_active_handles=lambda: [handle2],
            set_claims_paused=paused_states.append,
        )
        await loop2.renew_active_leases_once()
        assert handle2.ownership_lost is True
        assert handle2.cancel_event.is_set() is True
    finally:
        await _cleanup(db, [task_id], [wid])


async def test_error_classification_and_cooperative_async_and_sync_timeouts(
    env: tuple[DatabaseManager, Redis, RedisTaskQueue, RedisHeartbeatStore, str],
) -> None:
    db, _, queue, hb, prefix = env
    wid = f"w-err-{uuid.uuid4().hex[:6]}"
    runner = WorkerRunner(
        worker_id=wid,
        settings=_settings(redis_key_prefix=prefix, sync_cancel_grace_seconds=0.5),
        db=db,
        queue=queue,
        heartbeat_store=hb,
        registry=load_builtin_tasks(),
    )
    t_nonret = await _seed_and_enqueue(db, queue, task_type="demo.non_retryable_fail")
    t_unk = await _seed_and_enqueue(db, queue, task_type="does.not.exist")
    t_ret = await _seed_and_enqueue(db, queue, task_type="demo.retryable_fail")
    t_to_async = await _seed_and_enqueue(
        db,
        queue,
        task_type="demo.timeout",
        payload={"seconds": 5.0},
        timeout_seconds=1,
    )
    t_to_sync = await _seed_and_enqueue(
        db,
        queue,
        task_type="demo.sync_sleep",
        payload={"seconds": 5.0, "cooperative": True},
        timeout_seconds=1,
    )

    run_task = asyncio.create_task(runner.run())
    try:
        assert (await _wait_for_status(db, t_nonret, {"DEAD_LETTER"})).status == "DEAD_LETTER"
        assert (await _wait_for_status(db, t_unk, {"DEAD_LETTER"})).status == "DEAD_LETTER"
        assert (await _wait_for_status(db, t_ret, {"RETRYING"})).status == "RETRYING"
        assert (await _wait_for_status(db, t_to_async, {"RETRYING"})).status == "RETRYING"
        assert (await _wait_for_status(db, t_to_sync, {"RETRYING"})).status == "RETRYING"

        async with db.session_factory() as session:
            for tid in (t_to_async, t_to_sync):
                att = (
                    await session.execute(select(TaskAttempt).where(TaskAttempt.task_id == tid))
                ).scalar_one()
                assert att.status == AttemptStatus.TIMED_OUT.value
                assert att.is_retryable is True
            nonret_att = (
                await session.execute(select(TaskAttempt).where(TaskAttempt.task_id == t_nonret))
            ).scalar_one()
            assert nonret_att.is_retryable is False
    finally:
        runner.request_shutdown()
        await asyncio.wait_for(run_task, timeout=5.0)
        await _cleanup(db, [t_nonret, t_unk, t_ret, t_to_async, t_to_sync], [wid])


async def test_non_cooperative_sync_timeout_holds_slot_and_writes_nothing(
    env: tuple[DatabaseManager, Redis, RedisTaskQueue, RedisHeartbeatStore, str],
) -> None:
    db, _, queue, hb, prefix = env
    wid = f"w-stuckto-{uuid.uuid4().hex[:6]}"
    finished = threading.Event()
    registry = TaskRegistry()

    @registry.task(name="sync.uncoop")
    def uncoop(payload: dict[str, Any], ctx: TaskExecutionContext) -> dict[str, Any]:
        time.sleep(payload["seconds"])
        finished.set()
        return {"late": True}

    cfg = _settings(
        redis_key_prefix=prefix,
        worker_concurrency=1,
        sync_cancel_grace_seconds=0.15,
        task_lease_ttl_seconds=10,
    )
    runner = WorkerRunner(
        worker_id=wid,
        settings=cfg,
        db=db,
        queue=queue,
        heartbeat_store=hb,
        registry=registry,
    )
    t_stuck = await _seed_and_enqueue(
        db,
        queue,
        task_type="sync.uncoop",
        payload={"seconds": 1.6},
        timeout_seconds=1,
    )
    run_task = asyncio.create_task(runner.run())
    try:
        await _wait_for_status(db, t_stuck, {"RUNNING"})
        await asyncio.sleep(1.25)
        # Timeout + unwind grace elapsed while thread is still sleeping.
        assert finished.is_set() is False
        assert runner.has_stuck_threads is True
        assert (await queue.get_queue_depths()).high == 0
        assert (await queue.get_queue_depths()).inflight == 1

        # Wait until the non-cooperative thread exits on its own.
        await asyncio.to_thread(finished.wait, 3.0)
        await asyncio.sleep(0.2)
        assert runner.has_stuck_threads is False
        # Late completion must NOT write result or ACK Redis.
        async with db.session_factory() as session:
            row = await session.get(Task, t_stuck)
            assert row is not None and row.status == TaskStatus.RUNNING.value
            assert row.result is None
        assert (await queue.get_queue_depths()).inflight == 1
    finally:
        runner.request_shutdown()
        await asyncio.wait_for(run_task, timeout=5.0)
        await _cleanup(db, [t_stuck], [wid])


async def test_graceful_shutdown_preempts_async_and_refuses_stuck_sync(
    env: tuple[DatabaseManager, Redis, RedisTaskQueue, RedisHeartbeatStore, str],
) -> None:
    db, _, queue, hb, prefix = env
    w1, w2 = f"w-shut-1-{uuid.uuid4().hex[:6]}", f"w-shut-2-{uuid.uuid4().hex[:6]}"

    # 1. Async task exceeding shutdown grace -> PREEMPTED -> QUEUED (retry_count=0) -> w2 finishes.
    t_async = await _seed_and_enqueue(
        db,
        queue,
        task_type="demo.sleep",
        payload={"seconds": 10.0},
    )
    r1 = WorkerRunner(
        worker_id=w1,
        settings=_settings(
            redis_key_prefix=prefix,
            worker_shutdown_grace_seconds=1.0,
            sync_cancel_grace_seconds=0.2,
        ),
        db=db,
        queue=queue,
        heartbeat_store=hb,
        registry=load_builtin_tasks(),
    )
    task1 = asyncio.create_task(r1.run())
    try:
        await _wait_for_status(db, t_async, {"RUNNING"})
        r1.request_shutdown()
        await asyncio.wait_for(task1, timeout=8.0)

        async with db.session_factory() as session:
            row = await session.get(Task, t_async)
            assert row is not None
            assert row.status == TaskStatus.QUEUED.value
            assert row.retry_count == 0
            assert row.fencing_token == 1
            att = (
                await session.execute(select(TaskAttempt).where(TaskAttempt.task_id == t_async))
            ).scalar_one()
            assert att.status == AttemptStatus.PREEMPTED.value
        assert (await queue.get_queue_depths()).high == 1

        # Second worker picks it up with strictly higher fencing_token=2.
        reg2 = TaskRegistry()

        @reg2.task(name="demo.sleep")
        async def fast_sleep(payload: dict[str, Any], ctx: TaskExecutionContext) -> dict[str, Any]:
            return {"resumed": True}

        r2 = WorkerRunner(
            worker_id=w2,
            settings=_settings(redis_key_prefix=prefix),
            db=db,
            queue=queue,
            heartbeat_store=hb,
            registry=reg2,
        )
        task2 = asyncio.create_task(r2.run())
        try:
            done = await _wait_for_status(db, t_async, {"SUCCEEDED"})
            assert done.fencing_token == 2
            assert done.retry_count == 0
        finally:
            r2.request_shutdown()
            await asyncio.wait_for(task2, timeout=5.0)
    finally:
        await _cleanup(db, [t_async], [w1, w2])

    # 2. Non-cooperative sync task still running at shutdown grace -> NOT PREEMPTED, NOT requeued.
    w3 = f"w-shut-sync-{uuid.uuid4().hex[:6]}"
    release = threading.Event()
    reg3 = TaskRegistry()

    @reg3.task(name="sync.stuck.shutdown")
    def stuck_shutdown(payload: dict[str, Any], ctx: TaskExecutionContext) -> dict[str, Any]:
        release.wait(timeout=5.0)
        return {"done": True}

    t_sync = await _seed_and_enqueue(db, queue, task_type="sync.stuck.shutdown")
    r3 = WorkerRunner(
        worker_id=w3,
        settings=_settings(
            redis_key_prefix=prefix,
            worker_shutdown_grace_seconds=1.0,
            sync_cancel_grace_seconds=0.15,
        ),
        db=db,
        queue=queue,
        heartbeat_store=hb,
        registry=reg3,
    )
    task3 = asyncio.create_task(r3.run())
    try:
        await _wait_for_status(db, t_sync, {"RUNNING"})
        r3.request_shutdown()
        await asyncio.wait_for(task3, timeout=8.0)

        async with db.session_factory() as session:
            row = await session.get(Task, t_sync)
            assert row is not None
            assert row.status == TaskStatus.RUNNING.value
            assert row.lease_token is not None
            assert row.assigned_worker_id == w3
        assert (await queue.get_queue_depths()).high == 0
        assert (await queue.get_queue_depths()).inflight == 1
    finally:
        release.set()
        await asyncio.sleep(0.1)
        await _cleanup(db, [t_sync], [w3])


async def test_multi_worker_scaling_race(
    env: tuple[DatabaseManager, Redis, RedisTaskQueue, RedisHeartbeatStore, str],
) -> None:
    db, _, queue, hb, prefix = env
    wids = [f"w-scale-{i}-{uuid.uuid4().hex[:5]}" for i in range(3)]
    seen: list[uuid.UUID] = []
    seen_lock = asyncio.Lock()
    registry = TaskRegistry()

    @registry.task(name="scale.work")
    async def scale_work(payload: dict[str, Any], ctx: TaskExecutionContext) -> dict[str, Any]:
        await asyncio.sleep(0.05)
        async with seen_lock:
            seen.append(ctx.task_id)
        return {"worker": ctx.worker_id}

    priorities = [TaskPriority.HIGH, TaskPriority.MEDIUM, TaskPriority.LOW]
    task_ids = [
        await _seed_and_enqueue(
            db,
            queue,
            task_type="scale.work",
            priority=priorities[i % 3],
        )
        for i in range(24)
    ]

    runners = [
        WorkerRunner(
            worker_id=wid,
            settings=_settings(redis_key_prefix=prefix, worker_concurrency=2),
            db=db,
            queue=queue,
            heartbeat_store=hb,
            registry=registry,
        )
        for wid in wids
    ]
    tasks = [asyncio.create_task(r.run()) for r in runners]
    try:
        for tid in task_ids:
            await _wait_for_status(db, tid, {"SUCCEEDED"}, max_wait_seconds=10.0)
        assert len(seen) == 24
        assert set(seen) == set(task_ids)
        async with db.session_factory() as session:
            running = (
                (
                    await session.execute(
                        select(Task).where(Task.id.in_(task_ids), Task.status == "RUNNING")
                    )
                )
                .scalars()
                .all()
            )
            assert running == []
            total_succeeded = 0
            for wid in wids:
                w = await session.get(Worker, wid)
                assert w is not None
                total_succeeded += w.tasks_succeeded
            assert total_succeeded == 24
    finally:
        for r in runners:
            r.request_shutdown()
        await asyncio.gather(*[asyncio.wait_for(t, timeout=5.0) for t in tasks])
        await _cleanup(db, task_ids, wids)
