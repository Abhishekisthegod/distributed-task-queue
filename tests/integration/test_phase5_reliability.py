"""Live PostgreSQL 16 + Redis 7 integration and failure-injection tests for Phase 5.

Run inside Docker against an ephemeral database migrated to head (20261229_0005)
and an isolated Redis DB (e.g. DB 1) with per-test key prefixes:
    TEST_POSTGRES_URL=postgresql+asyncpg://dtq:dtq_dev_password@postgres:5432/dtq_p5_test
    TEST_REDIS_URL=redis://redis:6379/1
    pytest tests/integration/test_phase5_reliability.py -v
"""

from __future__ import annotations

import asyncio
import os
import time
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from redis.asyncio import Redis
from redis.exceptions import ConnectionError as RedisConnectionError
from sqlalchemy import delete, select
from sqlalchemy.exc import OperationalError

from dtq.broker.heartbeat import RedisHeartbeatStore
from dtq.broker.queue import LeaseMutationResult, RedisTaskQueue
from dtq.config import Settings
from dtq.db.models import DeadLetterTask, Task, TaskAttempt, TaskEvent, Worker
from dtq.db.repositories.attempt_repo import TaskAttemptRepository
from dtq.db.repositories.dlq_repo import DeadLetterRepository
from dtq.db.repositories.task_repo import TaskRepository
from dtq.db.repositories.worker_repo import WorkerRepository
from dtq.db.session import DatabaseManager
from dtq.domain.enums import (
    AttemptStatus,
    DLQStatus,
    FailureReason,
    TaskEventType,
    TaskPriority,
    TaskStatus,
    WorkerStatus,
)
from dtq.domain.exceptions import DLQReplayConflictError, NonRetryableTaskError, RetryableTaskError
from dtq.scheduler.runner import SchedulerRunner
from dtq.services.dlq_service import DeadLetterService
from dtq.services.lease_reaper import LeaseReaperService
from dtq.services.outbox_reconciler import OutboxReconcilerService
from dtq.services.redis_reconstructor import RedisReconstructorService
from dtq.services.scheduler_service import SchedulerService
from dtq.services.worker_health_monitor import WorkerHealthMonitorService
from dtq.tasks.context import TaskExecutionContext
from dtq.tasks.registry import TaskRegistry
from dtq.worker.executor import ActiveTaskHandle, TaskExecutor, classify_exception
from dtq.worker.runner import WorkerRunner

POSTGRES_URL = os.getenv("TEST_POSTGRES_URL")
REDIS_URL = os.getenv("TEST_REDIS_URL")

pytestmark = pytest.mark.skipif(
    not POSTGRES_URL or not REDIS_URL,
    reason="TEST_POSTGRES_URL and TEST_REDIS_URL must be set for Phase 5 live tests.",
)


def _settings(prefix: str, **overrides: Any) -> Settings:
    assert POSTGRES_URL is not None and REDIS_URL is not None
    defaults: dict[str, Any] = {
        "app_env": "test",
        "database_url": POSTGRES_URL,
        "redis_url": REDIS_URL,
        "redis_key_prefix": prefix,
        "db_pool_size": 15,
        "db_max_overflow": 10,
        "auth_enabled": False,
        "default_base_backoff_seconds": 0.2,
        "default_max_backoff_seconds": 1.0,
        "retry_jitter_ratio": 0.0,
        "worker_concurrency": 4,
        "worker_poll_timeout_seconds": 1,
        "worker_claim_error_backoff_seconds": 0.1,
        "worker_heartbeat_interval_seconds": 0.25,
        "worker_heartbeat_ttl_seconds": 3,
        "task_lease_ttl_seconds": 5,
        "worker_lease_safety_margin_seconds": 1.0,
        "worker_health_stale_after_seconds": 5.0,
        "worker_shutdown_grace_seconds": 1.0,
        "sync_cancel_grace_seconds": 0.3,
        "scheduler_poll_interval_seconds": 0.15,
        "reaper_poll_interval_seconds": 0.15,
        "outbox_poll_interval_seconds": 0.15,
        "worker_health_poll_interval_seconds": 0.2,
    }
    defaults.update(overrides)
    return Settings(**defaults)


@pytest.fixture
async def env() -> AsyncIterator[
    tuple[DatabaseManager, Redis, RedisTaskQueue, RedisHeartbeatStore, str]
]:
    assert POSTGRES_URL is not None and REDIS_URL is not None
    prefix = f"dtq_p5_{uuid.uuid4().hex[:10]}"
    db = DatabaseManager(_settings(prefix))
    redis: Redis = Redis.from_url(REDIS_URL, decode_responses=True)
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


async def _cleanup(db: DatabaseManager, task_ids: list[uuid.UUID], worker_ids: list[str]) -> None:
    async with db.session_factory() as session, session.begin():
        if task_ids:
            await session.execute(delete(Task).where(Task.id.in_(task_ids)))
        if worker_ids:
            await session.execute(delete(Worker).where(Worker.id.in_(worker_ids)))


async def _seed_task(
    db: DatabaseManager,
    *,
    task_type: str = "demo.job",
    priority: TaskPriority = TaskPriority.HIGH,
    status: TaskStatus = TaskStatus.PENDING,
    max_retries: int = 2,
    retry_count: int = 0,
    base_backoff_seconds: float = 0.2,
    next_run_at: datetime | None = None,
    enqueued_at: datetime | None = None,
    fencing_token: int = 0,
    timeout_seconds: int = 30,
) -> uuid.UUID:
    async with db.session_factory() as session, session.begin():
        task = Task(
            task_type=task_type,
            payload={"x": 1},
            priority=priority.value,
            status=status.value,
            max_retries=max_retries,
            retry_count=retry_count,
            base_backoff_seconds=base_backoff_seconds,
            next_run_at=next_run_at,
            enqueued_at=enqueued_at,
            fencing_token=fencing_token,
            timeout_seconds=timeout_seconds,
        )
        session.add(task)
        await session.flush()
        tid = task.id
        session.add(
            TaskEvent(
                task_id=tid,
                event_type=TaskEventType.CREATED.value,
                metadata_={"task_type": task_type},
            )
        )
    return tid


async def _wait_for(
    db: DatabaseManager,
    task_id: uuid.UUID,
    statuses: set[str],
    *,
    max_wait: float = 8.0,
) -> Task:
    deadline = time.monotonic() + max_wait
    while time.monotonic() < deadline:
        async with db.session_factory() as session:
            t = await session.get(Task, task_id)
            if t is not None and t.status in statuses:
                return t
        await asyncio.sleep(0.05)
    async with db.session_factory() as session:
        t = await session.get(Task, task_id)
        raise AssertionError(f"Task {task_id} stuck at {t.status if t else None}, want {statuses}")


async def test_e2e_retry_backoff_scheduler_and_eventual_success(
    env: tuple[DatabaseManager, Redis, RedisTaskQueue, RedisHeartbeatStore, str],
) -> None:
    db, redis, queue, hb, prefix = env
    wid = f"w-p5-ret-{uuid.uuid4().hex[:6]}"
    cfg = _settings(prefix, default_base_backoff_seconds=0.3, retry_jitter_ratio=0.0)
    calls = 0
    registry = TaskRegistry()

    @registry.task(name="flaky.once")
    async def flaky_once(payload: dict[str, Any], ctx: TaskExecutionContext) -> dict[str, Any]:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise RetryableTaskError("transient 503")
        return {"attempt": ctx.attempt_number, "ok": True}

    tid = await _seed_task(
        db,
        task_type="flaky.once",
        status=TaskStatus.QUEUED,
        enqueued_at=datetime.now(UTC),
        max_retries=2,
        base_backoff_seconds=0.3,
    )
    await queue.enqueue(tid, TaskPriority.HIGH, min_fencing_token=0)

    worker = WorkerRunner(
        worker_id=wid, settings=cfg, db=db, queue=queue, heartbeat_store=hb, registry=registry
    )
    scheduler = SchedulerService(db=db, queue=queue, settings=cfg, service_id="sched-e2e")
    w_task = asyncio.create_task(worker.run())
    try:
        retrying = await _wait_for(db, tid, {"RETRYING"})
        assert retrying.retry_count == 1
        assert retrying.next_run_at is not None
        assert await redis.zscore(queue.keys.queue_delayed, str(tid)) is not None

        # Not promoted before due time.
        early = await scheduler.run_once()
        assert early.retries_promoted == 0

        await asyncio.sleep(0.4)
        due = await scheduler.run_once()
        assert due.retries_promoted == 1

        done = await _wait_for(db, tid, {"SUCCEEDED"})
        assert done.result == {"attempt": 2, "ok": True}
        assert done.fencing_token == 2
        assert done.retry_count == 1

        async with db.session_factory() as session:
            attempts = (
                (
                    await session.execute(
                        select(TaskAttempt)
                        .where(TaskAttempt.task_id == tid)
                        .order_by(TaskAttempt.attempt_number.asc())
                    )
                )
                .scalars()
                .all()
            )
            assert [a.status for a in attempts] == ["FAILED", "SUCCEEDED"]
            events = [
                e.event_type
                for e in (
                    await session.execute(
                        select(TaskEvent).where(TaskEvent.task_id == tid).order_by(TaskEvent.id)
                    )
                )
                .scalars()
                .all()
            ]
            assert "RETRY_SCHEDULED" in events
            assert "SUCCEEDED" in events
    finally:
        worker.request_shutdown()
        await asyncio.wait_for(w_task, timeout=6.0)
        await _cleanup(db, [tid], [wid])


async def test_e2e_exhaust_dlq_concurrent_replay_and_reopen_preserves_history(
    env: tuple[DatabaseManager, Redis, RedisTaskQueue, RedisHeartbeatStore, str],
) -> None:
    db, _, queue, hb, prefix = env
    wid = f"w-p5-dlq-{uuid.uuid4().hex[:6]}"
    cfg = _settings(prefix, default_base_backoff_seconds=0.1, retry_jitter_ratio=0.0)
    should_fail = True
    registry = TaskRegistry()

    @registry.task(name="always.fail.until.fixed")
    async def op(payload: dict[str, Any], ctx: TaskExecutionContext) -> dict[str, Any]:
        if should_fail:
            raise RetryableTaskError("still broken")
        return {"recovered": True}

    tid = await _seed_task(
        db,
        task_type="always.fail.until.fixed",
        status=TaskStatus.QUEUED,
        enqueued_at=datetime.now(UTC),
        max_retries=1,
        base_backoff_seconds=0.1,
    )
    await queue.enqueue(tid, TaskPriority.HIGH, min_fencing_token=0)

    worker = WorkerRunner(
        worker_id=wid, settings=cfg, db=db, queue=queue, heartbeat_store=hb, registry=registry
    )
    scheduler = SchedulerService(db=db, queue=queue, settings=cfg, service_id="sched-dlq")
    w_task = asyncio.create_task(worker.run())
    try:
        # Attempt 1 fails -> RETRYING -> promote -> Attempt 2 exhausts -> DEAD_LETTER.
        await _wait_for(db, tid, {"RETRYING"})
        await asyncio.sleep(0.2)
        await scheduler.run_once()
        dead = await _wait_for(db, tid, {"DEAD_LETTER"})
        assert dead.retry_count == 1

        async with db.session_factory() as session:
            dlq_rows = (
                (await session.execute(select(DeadLetterTask).where(DeadLetterTask.task_id == tid)))
                .scalars()
                .all()
            )
            assert len(dlq_rows) == 1
            assert dlq_rows[0].failure_reason == FailureReason.MAX_RETRIES_EXCEEDED.value
            assert dlq_rows[0].dlq_status == DLQStatus.UNRESOLVED.value
            assert dlq_rows[0].total_attempts == 2

        # Concurrent replay calls: exactly 1 succeeds, the other raises DLQReplayConflictError.
        async def _replay_once() -> str:
            async with db.session_factory() as s:
                try:
                    await DeadLetterService(s, queue=queue).replay_task(tid, resolved_by="ops")
                    return "ok"
                except DLQReplayConflictError:
                    return "conflict"

        outcomes = sorted(await asyncio.gather(_replay_once(), _replay_once()))
        assert outcomes == ["conflict", "ok"]

        # Fail again after replay -> reopens same DLQ row and keeps replay_count=1.
        await _wait_for(db, tid, {"RETRYING"})
        await asyncio.sleep(0.2)
        await scheduler.run_once()
        await _wait_for(db, tid, {"DEAD_LETTER"})
        async with db.session_factory() as session:
            dlq_rows = (
                (await session.execute(select(DeadLetterTask).where(DeadLetterTask.task_id == tid)))
                .scalars()
                .all()
            )
            assert len(dlq_rows) == 1
            assert dlq_rows[0].dlq_status == DLQStatus.UNRESOLVED.value
            assert dlq_rows[0].replay_count == 1
            assert dlq_rows[0].total_attempts == 4

        # Now fix handler and replay -> succeeds with all 5 attempts preserved!
        should_fail = False
        async with db.session_factory() as s:
            await DeadLetterService(s, queue=queue).replay_task(tid, resolved_by="ops2")
        done = await _wait_for(db, tid, {"SUCCEEDED"})
        assert done.result == {"recovered": True}

        async with db.session_factory() as session:
            attempts = (
                (
                    await session.execute(
                        select(TaskAttempt)
                        .where(TaskAttempt.task_id == tid)
                        .order_by(TaskAttempt.attempt_number.asc())
                    )
                )
                .scalars()
                .all()
            )
            assert len(attempts) == 5
            assert attempts[-1].status == AttemptStatus.SUCCEEDED.value
            entry = (
                await session.execute(select(DeadLetterTask).where(DeadLetterTask.task_id == tid))
            ).scalar_one()
            assert entry.replay_count == 2
    finally:
        worker.request_shutdown()
        await asyncio.wait_for(w_task, timeout=6.0)
        await _cleanup(db, [tid], [wid])


async def test_unknown_exception_dead_letters_and_db_rollback_skips_redis(
    env: tuple[DatabaseManager, Redis, RedisTaskQueue, RedisHeartbeatStore, str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db, _, queue, _, prefix = env
    wid = f"w-p5-unk-{uuid.uuid4().hex[:6]}"
    cfg = _settings(prefix)
    t_unk = await _seed_task(db, status=TaskStatus.QUEUED, enqueued_at=datetime.now(UTC))
    t_rb = await _seed_task(db, status=TaskStatus.QUEUED, enqueued_at=datetime.now(UTC))
    redis_calls = 0

    class SpyQueue:
        async def schedule_retry(self, *args: Any, **kwargs: Any) -> LeaseMutationResult:
            nonlocal redis_calls
            redis_calls += 1
            return LeaseMutationResult(ok=True, reason="delayed")

        async def ack(self, *args: Any, **kwargs: Any) -> LeaseMutationResult:
            nonlocal redis_calls
            redis_calls += 1
            return LeaseMutationResult(ok=True, reason="acked")

    try:
        async with db.session_factory() as session, session.begin():
            await WorkerRepository(session).register_worker(
                worker_id=wid, hostname="h", pid=1, max_concurrency=2, queues=["HIGH"]
            )
        await queue.enqueue(t_unk, TaskPriority.HIGH, min_fencing_token=0)
        c1 = await queue.claim(wid, lease_ttl_seconds=10)
        assert c1 is not None
        now = datetime.now(UTC)
        async with db.session_factory() as session, session.begin():
            await TaskRepository(session).acquire_lease(
                t_unk,
                worker_id=wid,
                lease_token=c1.lease_token,
                fencing_token=1,
                lease_expires_at=now + timedelta(seconds=10),
                now=now,
            )
            await TaskAttemptRepository(session).create_running(
                task_id=t_unk,
                attempt_number=1,
                worker_id=wid,
                lease_token=c1.lease_token,
                fencing_token=1,
                started_at=now,
            )

        executor = TaskExecutor(worker_id=wid, settings=cfg, db=db, queue=queue)
        h1 = ActiveTaskHandle(
            task_id=t_unk,
            task_type="demo.job",
            priority=TaskPriority.HIGH,
            worker_id=wid,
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
        assert (
            await executor.finalize_failed(h1, classify_exception(RuntimeError("boom")), 5) is True
        )
        async with db.session_factory() as session:
            t_row = await session.get(Task, t_unk)
            assert t_row is not None and t_row.status == TaskStatus.DEAD_LETTER.value
            dlq = (
                await session.execute(select(DeadLetterTask).where(DeadLetterTask.task_id == t_unk))
            ).scalar_one()
            assert dlq.failure_reason == FailureReason.NON_RETRYABLE_ERROR.value
            assert dlq.last_error_type == "RuntimeError"

        # Transaction rollback during finalize_failed must never mutate Redis.
        await queue.enqueue(t_rb, TaskPriority.HIGH, min_fencing_token=0)
        c2 = await queue.claim(wid, lease_ttl_seconds=10)
        assert c2 is not None
        async with db.session_factory() as session, session.begin():
            await TaskRepository(session).acquire_lease(
                t_rb,
                worker_id=wid,
                lease_token=c2.lease_token,
                fencing_token=1,
                lease_expires_at=now + timedelta(seconds=10),
                now=now,
            )
            await TaskAttemptRepository(session).create_running(
                task_id=t_rb,
                attempt_number=1,
                worker_id=wid,
                lease_token=c2.lease_token,
                fencing_token=1,
                started_at=now,
            )

        async def _boom(self: Any, **kwargs: Any) -> Any:
            raise OperationalError("INSERT dlq", {}, Exception("db fail"))

        monkeypatch.setattr(DeadLetterRepository, "upsert_unresolved", _boom)
        spy_exec = TaskExecutor(
            worker_id=wid,
            settings=cfg,
            db=db,
            queue=SpyQueue(),  # type: ignore[arg-type]
        )
        h2 = ActiveTaskHandle(
            task_id=t_rb,
            task_type="demo.job",
            priority=TaskPriority.HIGH,
            worker_id=wid,
            lease_token=c2.lease_token,
            fencing_token=1,
            attempt_number=1,
            timeout_seconds=30,
            correlation_id=None,
            started_at=now,
            started_monotonic=time.monotonic(),
            last_confirmed_monotonic=time.monotonic(),
            monotonic_deadline=time.monotonic() + 10,
        )
        assert (
            await spy_exec.finalize_failed(h2, classify_exception(NonRetryableTaskError("perm")), 5)
            is False
        )
        assert redis_calls == 0
        async with db.session_factory() as session:
            row = await session.get(Task, t_rb)
            assert row is not None and row.status == TaskStatus.RUNNING.value
        executor.shutdown_thread_pool()
        spy_exec.shutdown_thread_pool()
    finally:
        await _cleanup(db, [t_unk, t_rb], [wid])


async def test_multi_scheduler_promotion_cancellation_race_and_redis_outage(
    env: tuple[DatabaseManager, Redis, RedisTaskQueue, RedisHeartbeatStore, str],
) -> None:
    db, _, queue, _, prefix = env
    cfg = _settings(prefix)
    now = datetime.now(UTC)
    t_future = await _seed_task(
        db, status=TaskStatus.QUEUED, enqueued_at=now, next_run_at=now + timedelta(seconds=60)
    )
    t_due = await _seed_task(
        db, status=TaskStatus.QUEUED, enqueued_at=now, next_run_at=now - timedelta(seconds=1)
    )
    t_cancelled = await _seed_task(
        db, status=TaskStatus.CANCELLED, enqueued_at=now, next_run_at=now - timedelta(seconds=1)
    )
    await queue.enqueue_delayed(t_future, TaskPriority.HIGH, now + timedelta(seconds=60))
    await queue.enqueue_delayed(t_due, TaskPriority.HIGH, now - timedelta(seconds=1))
    await queue.remove_queued(t_cancelled)

    try:
        s1 = SchedulerService(db=db, queue=queue, settings=cfg, service_id="s1")
        s2 = SchedulerService(db=db, queue=queue, settings=cfg, service_id="s2")
        r1, r2 = await asyncio.gather(s1.run_once(), s2.run_once())
        assert r1.scheduled_promoted + r2.scheduled_promoted == 1
        assert (await queue.get_queue_depths()).high == 1
        assert (await queue.get_queue_depths()).delayed == 1

        # Re-running scheduler after simulated post-Redis crash is idempotent.
        async with db.session_factory() as session, session.begin():
            row = await session.get(Task, t_due)
            assert row is not None
            row.next_run_at = now - timedelta(seconds=1)
        await s1.run_once()
        assert (await queue.get_queue_depths()).high == 1

        # Redis outage leaves scheduled retry row intact.
        t_outage = await _seed_task(
            db, status=TaskStatus.RETRYING, next_run_at=now - timedelta(seconds=1)
        )

        class DownQueue:
            async def promote_task(self, *args: Any, **kwargs: Any) -> Any:
                raise RedisConnectionError("redis down")

        s_down = SchedulerService(
            db=db,
            queue=DownQueue(),  # type: ignore[arg-type]
            settings=cfg,
            service_id="s-down",
        )
        res_down = await s_down.run_once()
        assert res_down.redis_errors == 1
        # Two-phase handoff leaves the retry durable as QUEUED (enqueued_at=NULL)
        # so OutboxReconcilerService republishes it once Redis returns.
        async with db.session_factory() as session:
            row_o = await session.get(Task, t_outage)
            assert row_o is not None
            assert row_o.status == TaskStatus.QUEUED.value
            assert row_o.enqueued_at is None
        await OutboxReconcilerService(db=db, queue=queue, settings=cfg).run_once()
        async with db.session_factory() as session:
            row_o2 = await session.get(Task, t_outage)
            assert row_o2 is not None and row_o2.enqueued_at is not None
        await _cleanup(db, [t_outage], [])
    finally:
        await _cleanup(db, [t_future, t_due, t_cancelled], [])


async def test_lease_reaper_recovery_exhaustion_fencing_and_unexpired_safety(
    env: tuple[DatabaseManager, Redis, RedisTaskQueue, RedisHeartbeatStore, str],
) -> None:
    db, _, queue, _, prefix = env
    wid = f"w-p5-reap-{uuid.uuid4().hex[:6]}"
    cfg = _settings(prefix, default_base_backoff_seconds=0.1, retry_jitter_ratio=0.0)
    t_exp_retry = await _seed_task(
        db, status=TaskStatus.QUEUED, enqueued_at=datetime.now(UTC), max_retries=2
    )
    t_exp_dlq = await _seed_task(
        db,
        status=TaskStatus.QUEUED,
        enqueued_at=datetime.now(UTC),
        max_retries=1,
        retry_count=1,
    )
    t_live = await _seed_task(
        db, status=TaskStatus.QUEUED, enqueued_at=datetime.now(UTC), max_retries=2
    )

    try:
        async with db.session_factory() as session, session.begin():
            await WorkerRepository(session).register_worker(
                worker_id=wid, hostname="h", pid=1, max_concurrency=4, queues=["HIGH"]
            )

        now = datetime.now(UTC)
        claimed: dict[uuid.UUID, Any] = {}
        for tid, ttl in [(t_exp_retry, 1.0), (t_exp_dlq, 1.0), (t_live, 30.0)]:
            await queue.enqueue(tid, TaskPriority.HIGH, min_fencing_token=0)
            c = await queue.claim(wid, lease_ttl_seconds=ttl)
            assert c is not None
            claimed[tid] = c
            pg_expiry = now - timedelta(seconds=2) if tid != t_live else now + timedelta(seconds=30)
            async with db.session_factory() as session, session.begin():
                await TaskRepository(session).acquire_lease(
                    tid,
                    worker_id=wid,
                    lease_token=c.lease_token,
                    fencing_token=c.fencing_token,
                    lease_expires_at=pg_expiry,
                    now=now - timedelta(seconds=5),
                )
                await TaskAttemptRepository(session).create_running(
                    task_id=tid,
                    attempt_number=1,
                    worker_id=wid,
                    lease_token=c.lease_token,
                    fencing_token=c.fencing_token,
                    started_at=now - timedelta(seconds=5),
                )

        # Wait until short Redis leases also expire.
        await asyncio.sleep(1.1)

        # Concurrent reaper instances recover each expired lease exactly once.
        r1 = LeaseReaperService(db=db, queue=queue, settings=cfg, service_id="r1")
        r2 = LeaseReaperService(db=db, queue=queue, settings=cfg, service_id="r2")
        res1, res2 = await asyncio.gather(r1.run_once(), r2.run_once())
        assert res1.recovered_for_retry + res2.recovered_for_retry == 1
        assert res1.dead_lettered + res2.dead_lettered == 1

        async with db.session_factory() as session:
            rr = await session.get(Task, t_exp_retry)
            assert rr is not None and rr.status == TaskStatus.RETRYING.value
            assert rr.retry_count == 1 and rr.fencing_token == 1
            dlq_t = await session.get(Task, t_exp_dlq)
            assert dlq_t is not None and dlq_t.status == TaskStatus.DEAD_LETTER.value
            live_t = await session.get(Task, t_live)
            assert live_t is not None and live_t.status == TaskStatus.RUNNING.value

        # Stale worker attempt to finalize recovered task fails closed.
        stale_exec = TaskExecutor(worker_id=wid, settings=cfg, db=db, queue=queue)
        stale_handle = ActiveTaskHandle(
            task_id=t_exp_retry,
            task_type="demo.job",
            priority=TaskPriority.HIGH,
            worker_id=wid,
            lease_token=claimed[t_exp_retry].lease_token,
            fencing_token=1,
            attempt_number=1,
            timeout_seconds=30,
            correlation_id=None,
            started_at=now,
            started_monotonic=time.monotonic(),
            last_confirmed_monotonic=time.monotonic(),
            monotonic_deadline=time.monotonic() + 10,
        )
        assert await stale_exec.finalize_succeeded(stale_handle, {"bad": True}, 10) is False
        stale_exec.shutdown_thread_pool()

        # Promote retry and verify next worker claim gets strictly higher fencing_token=2.
        await asyncio.sleep(0.2)
        await SchedulerService(db=db, queue=queue, settings=cfg).run_once()
        c_next = await queue.claim(wid, lease_ttl_seconds=10)
        assert c_next is not None and c_next.task_id == t_exp_retry
        assert c_next.fencing_token == 2
    finally:
        await _cleanup(db, [t_exp_retry, t_exp_dlq, t_live], [wid])


async def test_outbox_reconciler_multi_instance_and_replayed_handoff(
    env: tuple[DatabaseManager, Redis, RedisTaskQueue, RedisHeartbeatStore, str],
) -> None:
    db, _, queue, _, prefix = env
    cfg = _settings(prefix)
    t_pending = await _seed_task(db, status=TaskStatus.PENDING, enqueued_at=None)
    t_replay = await _seed_task(db, status=TaskStatus.QUEUED, enqueued_at=None, next_run_at=None)

    try:
        o1 = OutboxReconcilerService(db=db, queue=queue, settings=cfg, service_id="o1")
        o2 = OutboxReconcilerService(db=db, queue=queue, settings=cfg, service_id="o2")
        r1, r2 = await asyncio.gather(o1.run_once(), o2.run_once())
        assert r1.pending_republished + r2.pending_republished == 1
        assert r1.replayed_republished + r2.replayed_republished == 1
        assert (await queue.get_queue_depths()).high == 2

        async with db.session_factory() as session:
            p = await session.get(Task, t_pending)
            rp = await session.get(Task, t_replay)
            assert p is not None and p.status == TaskStatus.QUEUED.value
            assert p.enqueued_at is not None
            assert rp is not None and rp.enqueued_at is not None
    finally:
        await _cleanup(db, [t_pending, t_replay], [])


async def test_redis_reconstruction_protects_inflight_preserves_fencing_and_unrelated_keys(
    env: tuple[DatabaseManager, Redis, RedisTaskQueue, RedisHeartbeatStore, str],
) -> None:
    db, redis, queue, _, prefix = env
    unrelated_key = f"{prefix}:unrelated:keep"
    await redis.set(unrelated_key, "untouched")

    now = datetime.now(UTC)
    t_pending = await _seed_task(
        db, status=TaskStatus.PENDING, priority=TaskPriority.LOW, fencing_token=0
    )
    t_queued = await _seed_task(
        db,
        status=TaskStatus.QUEUED,
        priority=TaskPriority.HIGH,
        enqueued_at=now,
        fencing_token=5,
    )
    t_delayed = await _seed_task(
        db,
        status=TaskStatus.RETRYING,
        priority=TaskPriority.MEDIUM,
        next_run_at=now + timedelta(seconds=120),
        fencing_token=2,
    )
    t_cancelled = await _seed_task(db, status=TaskStatus.CANCELLED)
    t_succeeded = await _seed_task(db, status=TaskStatus.SUCCEEDED)
    t_dlq = await _seed_task(db, status=TaskStatus.DEAD_LETTER)
    t_inflight = await _seed_task(
        db, status=TaskStatus.QUEUED, priority=TaskPriority.HIGH, enqueued_at=now
    )
    await queue.enqueue(t_inflight, TaskPriority.HIGH, min_fencing_token=0)
    c_live = await queue.claim("live-w", lease_ttl_seconds=30)
    assert c_live is not None

    try:
        reconstructor = RedisReconstructorService(db=db, queue=queue, batch_size=2)
        rep1 = await reconstructor.reconstruct()
        assert rep1.errors == 0
        assert rep1.enqueued_immediate >= 2
        assert rep1.enqueued_delayed == 1

        # Second run is strictly idempotent (zero duplicates!).
        rep2 = await reconstructor.reconstruct()
        assert rep2.enqueued_immediate == 0
        assert rep2.enqueued_delayed == 0

        depths = await queue.get_queue_depths()
        assert depths.high >= 1
        assert depths.low >= 1
        assert depths.delayed == 1  # t_delayed
        assert depths.inflight == 1  # c_live untouched!

        # Verify t_pending, t_queued, and t_delayed are in their expected Redis structures.
        assert await redis.lpos(queue.keys.queue_low, str(t_pending)) is not None
        assert await redis.lpos(queue.keys.queue_high, str(t_queued)) is not None
        assert await redis.zscore(queue.keys.queue_delayed, str(t_delayed)) is not None
        assert await redis.hget(queue.keys.task_state(t_queued), "fencing_token") == "5"
        assert await redis.zscore(queue.keys.queue_inflight, str(t_inflight)) is not None

        assert await redis.get(unrelated_key) == "untouched"
        for terminal_id in (t_cancelled, t_succeeded, t_dlq):
            assert await redis.exists(queue.keys.task_state(terminal_id)) == 0
    finally:
        await redis.delete(unrelated_key)
        await _cleanup(
            db,
            [t_pending, t_queued, t_delayed, t_cancelled, t_succeeded, t_dlq, t_inflight],
            [],
        )


async def test_worker_health_monitor_and_scheduler_runner_lifecycle(
    env: tuple[DatabaseManager, Redis, RedisTaskQueue, RedisHeartbeatStore, str],
) -> None:
    db, _, queue, hb, prefix = env
    cfg = _settings(prefix, worker_heartbeat_ttl_seconds=3, worker_health_stale_after_seconds=5.0)
    w_stale = f"w-stale-{uuid.uuid4().hex[:6]}"
    w_fresh_redis = f"w-fresh-{uuid.uuid4().hex[:6]}"
    t_held = await _seed_task(db, status=TaskStatus.QUEUED, enqueued_at=datetime.now(UTC))

    try:
        old_ts = datetime.now(UTC) - timedelta(seconds=20)
        async with db.session_factory() as session, session.begin():
            repo = WorkerRepository(session)
            await repo.register_worker(
                worker_id=w_stale, hostname="h", pid=1, max_concurrency=4, queues=["HIGH"]
            )
            await repo.update_status_and_heartbeat(
                w_stale, status=WorkerStatus.ACTIVE, active_tasks_count=1, heartbeat_at=old_ts
            )
            await repo.increment_succeeded(w_stale)
            await repo.register_worker(
                worker_id=w_fresh_redis, hostname="h", pid=2, max_concurrency=4, queues=["HIGH"]
            )
            await repo.update_status_and_heartbeat(
                w_fresh_redis, status=WorkerStatus.ACTIVE, active_tasks_count=0, heartbeat_at=old_ts
            )
            # Active valid lease owned by w_stale must NOT be recovered by health monitor.
            await TaskRepository(session).acquire_lease(
                t_held,
                worker_id=w_stale,
                lease_token=uuid.uuid4(),
                fencing_token=1,
                lease_expires_at=datetime.now(UTC) + timedelta(seconds=30),
                now=datetime.now(UTC),
            )

        await hb.publish_heartbeat(
            w_fresh_redis,
            status=WorkerStatus.ACTIVE,
            active_tasks_count=0,
            max_concurrency=4,
            queues=(TaskPriority.HIGH,),
            ttl_seconds=10,
        )

        m1 = WorkerHealthMonitorService(db=db, heartbeat_store=hb, settings=cfg, service_id="m1")
        m2 = WorkerHealthMonitorService(db=db, heartbeat_store=hb, settings=cfg, service_id="m2")
        r1, r2 = await asyncio.gather(m1.run_once(), m2.run_once())
        assert r1.marked_unhealthy + r2.marked_unhealthy >= 1

        async with db.session_factory() as session:
            ws = await session.get(Worker, w_stale)
            wf = await session.get(Worker, w_fresh_redis)
            th = await session.get(Task, t_held)
            assert ws is not None and ws.status == WorkerStatus.UNHEALTHY.value
            assert ws.tasks_succeeded == 1  # history preserved!
            assert wf is not None and wf.status == WorkerStatus.ACTIVE.value
            assert th is not None and th.status == TaskStatus.RUNNING.value

        # SchedulerRunner duplicate startup guard & clean shutdown.
        _, redis, _, _, _ = env
        runner = SchedulerRunner(
            service_id=f"sched-life-{uuid.uuid4().hex[:6]}",
            settings=cfg,
            db=db,
            queue=queue,
            redis_client=redis,
            heartbeat_store=hb,
        )
        run_task = asyncio.create_task(runner.run())
        await asyncio.sleep(0.15)
        with pytest.raises(RuntimeError, match="already running"):
            await runner.run()
        runner.request_shutdown()
        await asyncio.wait_for(run_task, timeout=5.0)
    finally:
        await hb.remove_heartbeat(w_fresh_redis)
        await _cleanup(db, [t_held], [w_stale, w_fresh_redis])


async def test_orphan_inflight_exact_pg_commit_then_expired_redis_ack(
    env: tuple[DatabaseManager, Redis, RedisTaskQueue, RedisHeartbeatStore, str],
) -> None:
    """Reproduce PG SUCCEEDED commit followed by expired Redis ACK rejection."""
    db, redis, queue, _, prefix = env
    cfg = _settings(prefix)
    wid = f"w-orphan-{uuid.uuid4().hex[:6]}"
    tid = await _seed_task(db, status=TaskStatus.QUEUED, enqueued_at=datetime.now(UTC))

    try:
        async with db.session_factory() as session, session.begin():
            await WorkerRepository(session).register_worker(
                worker_id=wid, hostname="h", pid=1, max_concurrency=4, queues=["HIGH"]
            )

        await queue.enqueue(tid, TaskPriority.HIGH, min_fencing_token=0)
        claimed = await queue.claim(wid, lease_ttl_seconds=1.0)
        assert claimed is not None and claimed.task_id == tid

        now = datetime.now(UTC)
        async with db.session_factory() as session, session.begin():
            await TaskRepository(session).acquire_lease(
                tid,
                worker_id=wid,
                lease_token=claimed.lease_token,
                fencing_token=claimed.fencing_token,
                lease_expires_at=now + timedelta(seconds=30),
                now=now,
            )
            await TaskAttemptRepository(session).create_running(
                task_id=tid,
                attempt_number=1,
                worker_id=wid,
                lease_token=claimed.lease_token,
                fencing_token=claimed.fencing_token,
                started_at=now,
            )

        # PG commits SUCCEEDED before lease expiry.
        async with db.session_factory() as session, session.begin():
            assert (
                await TaskRepository(session).complete_task_fenced(
                    tid,
                    lease_token=claimed.lease_token,
                    fencing_token=claimed.fencing_token,
                    result_payload={"ok": True},
                    completed_at=now,
                )
                is True
            )
            assert (
                await TaskAttemptRepository(session).finalize_attempt(
                    task_id=tid,
                    attempt_number=1,
                    lease_token=claimed.lease_token,
                    fencing_token=claimed.fencing_token,
                    status=AttemptStatus.SUCCEEDED,
                    finished_at=now,
                )
                is True
            )

        # Redis lease expires before ACK arrives -> ack_task.lua rejects and orphans entry.
        await asyncio.sleep(1.1)
        ack_res = await queue.ack(
            tid,
            lease_token=claimed.lease_token,
            fencing_token=claimed.fencing_token,
        )
        assert ack_res.ok is False and ack_res.reason == "lease_expired"
        assert (await queue.get_queue_depths()).inflight == 1
        assert await redis.exists(queue.keys.inflight_meta(tid)) == 1
        assert await redis.hget(queue.keys.task_state(tid), "state") == "inflight"

        # Two concurrent scheduler reaper instances clean the orphan exactly once.
        r1 = LeaseReaperService(db=db, queue=queue, settings=cfg, service_id="r1")
        r2 = LeaseReaperService(db=db, queue=queue, settings=cfg, service_id="r2")
        res1, res2 = await asyncio.gather(r1.run_once(), r2.run_once())
        assert res1.orphans_cleaned + res2.orphans_cleaned == 1
        assert (await queue.get_queue_depths()).inflight == 0
        assert await redis.exists(queue.keys.inflight_meta(tid)) == 0
        assert await redis.hget(queue.keys.task_state(tid), "state") == "terminal"
        assert await redis.hget(queue.keys.task_state(tid), "fencing_token") == "1"
        assert await redis.ttl(queue.keys.task_state(tid)) > 0

        # Idempotent subsequent run and zero duplicate execution.
        res3 = await r1.run_once()
        assert res3.orphans_cleaned == 0
        assert await queue.claim(wid, lease_ttl_seconds=10) is None
    finally:
        await _cleanup(db, [tid], [wid])


async def test_orphan_inflight_terminal_states_and_guards_live(
    env: tuple[DatabaseManager, Redis, RedisTaskQueue, RedisHeartbeatStore, str],
) -> None:
    db, redis, queue, _, prefix = env
    cfg = _settings(prefix)
    wid = f"w-guards-{uuid.uuid4().hex[:6]}"
    now = datetime.now(UTC)

    t_dlq = await _seed_task(db, status=TaskStatus.QUEUED, enqueued_at=now)
    t_cancel = await _seed_task(db, status=TaskStatus.QUEUED, enqueued_at=now)
    t_running_pg_valid = await _seed_task(db, status=TaskStatus.QUEUED, enqueued_at=now)
    t_live = await _seed_task(db, status=TaskStatus.QUEUED, enqueued_at=now)
    t_replayed = await _seed_task(db, status=TaskStatus.QUEUED, enqueued_at=now)

    try:
        async with db.session_factory() as session, session.begin():
            await WorkerRepository(session).register_worker(
                worker_id=wid, hostname="h", pid=1, max_concurrency=4, queues=["HIGH"]
            )

        claims: dict[uuid.UUID, Any] = {}
        for tid, ttl in [
            (t_dlq, 1.0),
            (t_cancel, 1.0),
            (t_running_pg_valid, 1.0),
            (t_live, 30.0),
        ]:
            await queue.enqueue(tid, TaskPriority.HIGH, min_fencing_token=0)
            c = await queue.claim(wid, lease_ttl_seconds=ttl)
            assert c is not None
            claims[tid] = c

        async with db.session_factory() as session, session.begin():
            t_row_dlq = await session.get(Task, t_dlq)
            t_row_cancel = await session.get(Task, t_cancel)
            assert t_row_dlq is not None and t_row_cancel is not None
            t_row_dlq.status = TaskStatus.DEAD_LETTER.value
            t_row_dlq.fencing_token = 1
            t_row_dlq.lease_token = None
            t_row_cancel.status = TaskStatus.CANCELLED.value
            t_row_cancel.fencing_token = 1
            t_row_cancel.lease_token = None

            await TaskRepository(session).acquire_lease(
                t_running_pg_valid,
                worker_id=wid,
                lease_token=claims[t_running_pg_valid].lease_token,
                fencing_token=1,
                lease_expires_at=now + timedelta(seconds=30),
                now=now,
            )
            await TaskRepository(session).acquire_lease(
                t_live,
                worker_id=wid,
                lease_token=claims[t_live].lease_token,
                fencing_token=1,
                lease_expires_at=now + timedelta(seconds=30),
                now=now,
            )

        await asyncio.sleep(1.1)

        # Direct Lua guards on unexpired, wrong token, wrong fencing, and replay safety.
        unexp = await queue.cleanup_orphan_inflight(
            t_live,
            expected_lease_token=claims[t_live].lease_token,
            expected_fencing_token=1,
            authoritative_fencing_token=1,
        )
        assert unexp.reaped is False and unexp.reason == "redis_lease_unexpired"

        bad_tok = await queue.cleanup_orphan_inflight(
            t_dlq,
            expected_lease_token=uuid.uuid4(),
            expected_fencing_token=1,
            authoritative_fencing_token=1,
        )
        assert bad_tok.reaped is False and bad_tok.reason == "superseded_inflight"

        bad_gen = await queue.cleanup_orphan_inflight(
            t_dlq,
            expected_lease_token=claims[t_dlq].lease_token,
            expected_fencing_token=2,
            authoritative_fencing_token=1,
        )
        assert bad_gen.reaped is False and bad_gen.reason == "fencing_token_mismatch"

        # Repeated cleanup on an already-replayed/queued task must NOT overwrite state='queued'.
        await queue.enqueue(t_replayed, TaskPriority.HIGH, min_fencing_token=2)
        not_inf = await queue.cleanup_orphan_inflight(
            t_replayed,
            expected_lease_token=uuid.uuid4(),
            expected_fencing_token=1,
            authoritative_fencing_token=2,
        )
        assert not_inf.reaped is False and not_inf.reason == "not_inflight"
        assert await redis.hget(queue.keys.task_state(t_replayed), "state") == "queued"

        # Reaper cleans only DEAD_LETTER and CANCELLED orphans; RUNNING tasks remain untouched.
        res = await LeaseReaperService(db=db, queue=queue, settings=cfg).run_once()
        assert res.orphans_cleaned == 2
        assert await redis.zscore(queue.keys.queue_inflight, str(t_dlq)) is None
        assert await redis.zscore(queue.keys.queue_inflight, str(t_cancel)) is None
        assert await redis.zscore(queue.keys.queue_inflight, str(t_running_pg_valid)) is not None
        assert await redis.zscore(queue.keys.queue_inflight, str(t_live)) is not None

        # Drain state_conflict guard check: synthetic inflight entry whose state_key is 'queued'.
        await redis.zadd(queue.keys.queue_inflight, {str(t_replayed): time.time() - 5})
        await redis.hset(
            queue.keys.inflight_meta(t_replayed),
            mapping={
                "worker_id": wid,
                "lease_token": str(claims[t_dlq].lease_token),
                "fencing_token": "2",
                "priority": "HIGH",
            },
        )
        conflict = await queue.cleanup_orphan_inflight(
            t_replayed,
            expected_lease_token=claims[t_dlq].lease_token,
            expected_fencing_token=2,
            authoritative_fencing_token=2,
        )
        assert conflict.reaped is False and conflict.reason == "state_conflict"
        assert await redis.hget(queue.keys.task_state(t_replayed), "state") == "queued"
    finally:
        await _cleanup(
            db,
            [t_dlq, t_cancel, t_running_pg_valid, t_live, t_replayed],
            [wid],
        )


async def test_outbox_retry_vs_replay_metadata_and_past_scheduled_dispatch(
    env: tuple[DatabaseManager, Redis, RedisTaskQueue, RedisHeartbeatStore, str],
) -> None:
    db, _, queue, _, prefix = env
    cfg = _settings(prefix)
    now = datetime.now(UTC)

    t_retry = await _seed_task(
        db,
        status=TaskStatus.QUEUED,
        enqueued_at=None,
        next_run_at=None,
        retry_count=2,
    )
    t_replay = await _seed_task(
        db,
        status=TaskStatus.QUEUED,
        enqueued_at=None,
        next_run_at=None,
        retry_count=0,
    )
    t_past = await _seed_task(
        db,
        status=TaskStatus.PENDING,
        enqueued_at=None,
        next_run_at=now - timedelta(seconds=30),
    )

    try:
        outbox_res = await OutboxReconcilerService(db=db, queue=queue, settings=cfg).run_once()
        assert outbox_res.replayed_republished == 2
        assert outbox_res.pending_republished == 1

        # Past-scheduled immediate dispatch cleared next_run_at so SchedulerService does nothing.
        sched_res = await SchedulerService(db=db, queue=queue, settings=cfg).run_once()
        assert sched_res.scheduled_promoted == 0

        async with db.session_factory() as session:
            past_row = await session.get(Task, t_past)
            assert past_row is not None and past_row.next_run_at is None
            events = list(
                (
                    await session.execute(
                        select(TaskEvent).where(
                            TaskEvent.task_id.in_([t_retry, t_replay, t_past]),
                            TaskEvent.event_type == TaskEventType.ENQUEUED.value,
                        )
                    )
                )
                .scalars()
                .all()
            )
        by_task: dict[uuid.UUID, list[dict[str, Any] | None]] = {}
        for ev in events:
            by_task.setdefault(ev.task_id, []).append(ev.metadata_)

        assert len(by_task[t_past]) == 1
        assert len(by_task[t_retry]) == 1
        assert by_task[t_retry][0] is not None
        assert by_task[t_retry][0]["retry_promotion"] is True
        assert by_task[t_retry][0]["retry_count"] == 2
        assert "replay" not in by_task[t_retry][0]

        assert len(by_task[t_replay]) == 1
        assert by_task[t_replay][0] is not None
        assert by_task[t_replay][0]["replay"] is True
        assert "retry_promotion" not in by_task[t_replay][0]
    finally:
        await _cleanup(db, [t_retry, t_replay, t_past], [])
