"""Repository and Redis heartbeat integration tests for Phase 4 Checkpoint 2.

SQLite-backed repository tests run directly on the host venv. Live PostgreSQL 16
and Redis 7 tests run when TEST_POSTGRES_URL / TEST_REDIS_URL are configured
(typically inside the Linux Docker container against an ephemeral database).
"""

from __future__ import annotations

import os
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta

import pytest
from redis.asyncio import Redis
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from dtq.broker.heartbeat import RedisHeartbeatStore
from dtq.config import Settings
from dtq.db.models import Task, TaskAttempt, Worker
from dtq.db.repositories.attempt_repo import TaskAttemptRepository
from dtq.db.repositories.task_repo import TaskRepository
from dtq.db.repositories.worker_repo import WorkerRepository
from dtq.db.session import DatabaseManager
from dtq.domain.enums import AttemptStatus, TaskPriority, TaskStatus, WorkerStatus

POSTGRES_URL = os.getenv("TEST_POSTGRES_URL")
REDIS_URL = os.getenv("TEST_REDIS_URL")


async def _setup_worker(session: AsyncSession, worker_id: str = "worker-1") -> Worker:
    repo = WorkerRepository(session)
    return await repo.register_worker(
        worker_id=worker_id,
        hostname="host-a",
        pid=100,
        max_concurrency=4,
        queues=["HIGH", "MEDIUM", "LOW"],
        version="0.1.0",
    )


async def test_repositories_never_commit_and_atomic_rollback_preserves_counters(
    db_manager: DatabaseManager,
) -> None:
    now = datetime.now(UTC)
    lease = uuid.uuid4()

    # 1. Seed worker and QUEUED task inside caller transaction.
    async with db_manager.session_factory() as session, session.begin():
        await _setup_worker(session, "w-atomic")
        task = Task(
            task_type="email.send",
            payload={},
            priority=TaskPriority.HIGH.value,
            status=TaskStatus.QUEUED.value,
            fencing_token=0,
        )
        session.add(task)
        await session.flush()
        task_id = task.id

    # 2. Acquire lease and attempt inside caller transaction, then intentionally roll back.
    async with db_manager.session_factory() as session, session.begin():
        task_repo = TaskRepository(session)
        attempt_repo = TaskAttemptRepository(session)
        acquired = await task_repo.acquire_lease(
            task_id,
            worker_id="w-atomic",
            lease_token=lease,
            fencing_token=1,
            lease_expires_at=now + timedelta(seconds=30),
            now=now,
        )
        assert acquired is not None
        await attempt_repo.create_running(
            task_id=task_id,
            attempt_number=acquired.current_attempt,
            worker_id="w-atomic",
            lease_token=lease,
            fencing_token=1,
            started_at=now,
        )
        await session.rollback()

    # Verify rollback left task QUEUED and created zero attempt rows.
    async with db_manager.session_factory() as verify_session:
        t = await verify_session.get(Task, task_id)
        assert t is not None and t.status == TaskStatus.QUEUED.value
        assert t.fencing_token == 0
        assert (await verify_session.execute(select(TaskAttempt))).scalars().all() == []

    # 3. Acquire cleanly, then test counter rollback on failed finalization tx.
    async with db_manager.session_factory() as session, session.begin():
        acquired = await TaskRepository(session).acquire_lease(
            task_id,
            worker_id="w-atomic",
            lease_token=lease,
            fencing_token=1,
            lease_expires_at=now + timedelta(seconds=30),
            now=now,
        )
        assert acquired is not None
        await TaskAttemptRepository(session).create_running(
            task_id=task_id,
            attempt_number=acquired.current_attempt,
            worker_id="w-atomic",
            lease_token=lease,
            fencing_token=1,
            started_at=now,
        )

    with pytest.raises(RuntimeError, match="forced rollback"):
        async with db_manager.session_factory() as session, session.begin():
            assert await WorkerRepository(session).increment_succeeded("w-atomic") is True
            assert (
                await TaskRepository(session).complete_task_fenced(
                    task_id,
                    lease_token=lease,
                    fencing_token=1,
                    result_payload={"ok": True},
                    completed_at=now,
                )
                is True
            )
            raise RuntimeError("forced rollback")

    async with db_manager.session_factory() as verify_session:
        worker = await verify_session.get(Worker, "w-atomic")
        task_after = await verify_session.get(Task, task_id)
        assert worker is not None and worker.tasks_succeeded == 0
        assert task_after is not None and task_after.status == TaskStatus.RUNNING.value


async def test_fenced_task_attempt_and_expiry_guards(db_manager: DatabaseManager) -> None:
    now = datetime.now(UTC)
    l1, l2 = uuid.uuid4(), uuid.uuid4()

    async with db_manager.session_factory() as session, session.begin():
        await _setup_worker(session, "w-1")
        # PENDING task (lagged mark_enqueued) must still allow fenced acquisition.
        pending = Task(task_type="email.send", payload={}, status=TaskStatus.PENDING.value)
        cancelled = Task(task_type="email.send", payload={}, status=TaskStatus.CANCELLED.value)
        session.add_all([pending, cancelled])
        await session.flush()
        pending_id, cancelled_id = pending.id, cancelled.id

    async with db_manager.session_factory() as session, session.begin():
        task_repo = TaskRepository(session)
        attempt_repo = TaskAttemptRepository(session)

        # Cancelled task rejected.
        assert (
            await task_repo.acquire_lease(
                cancelled_id,
                worker_id="w-1",
                lease_token=l1,
                fencing_token=1,
                lease_expires_at=now + timedelta(seconds=30),
                now=now,
            )
            is None
        )

        # Stale fencing token (0 <= 0) rejected.
        assert (
            await task_repo.acquire_lease(
                pending_id,
                worker_id="w-1",
                lease_token=l1,
                fencing_token=0,
                lease_expires_at=now + timedelta(seconds=30),
                now=now,
            )
            is None
        )

        # Valid fenced PENDING -> RUNNING acquisition succeeds and sets enqueued_at.
        acq = await task_repo.acquire_lease(
            pending_id,
            worker_id="w-1",
            lease_token=l1,
            fencing_token=2,
            lease_expires_at=now + timedelta(seconds=10),
            now=now,
        )
        assert acq is not None
        assert acq.status == TaskStatus.RUNNING.value
        assert acq.enqueued_at is not None
        assert acq.current_attempt == 1
        assert acq.fencing_token == 2

        await attempt_repo.create_running(
            task_id=pending_id,
            attempt_number=1,
            worker_id="w-1",
            lease_token=l1,
            fencing_token=2,
            started_at=now,
        )

        # extend_lease_fenced succeeds while unexpired, rejects once expired.
        assert (
            await task_repo.extend_lease_fenced(
                pending_id,
                lease_token=l1,
                fencing_token=2,
                lease_expires_at=now + timedelta(seconds=20),
                now=now + timedelta(seconds=5),
            )
            is True
        )
        assert (
            await task_repo.extend_lease_fenced(
                pending_id,
                lease_token=l1,
                fencing_token=2,
                lease_expires_at=now + timedelta(seconds=60),
                now=now + timedelta(seconds=25),  # Past expiry!
            )
            is False
        )

        # Wrong lease_token or fencing_token rejected on complete/fail/preempt.
        assert (
            await task_repo.complete_task_fenced(
                pending_id,
                lease_token=l2,
                fencing_token=2,
                result_payload={},
            )
            is False
        )
        assert (
            await task_repo.fail_task_fenced(
                pending_id,
                lease_token=l1,
                fencing_token=1,
                target_status=TaskStatus.RETRYING,
                error_type="E",
                error_message="M",
            )
            is False
        )
        assert (
            await task_repo.preempt_task_fenced(
                pending_id,
                lease_token=l2,
                fencing_token=2,
            )
            is False
        )

        # Attempt finalization rejects wrong lease_token, wrong fencing_token, and RUNNING status.
        with pytest.raises(ValueError, match="RUNNING"):
            await attempt_repo.finalize_attempt(
                task_id=pending_id,
                attempt_number=1,
                lease_token=l1,
                fencing_token=2,
                status=AttemptStatus.RUNNING,
            )
        assert (
            await attempt_repo.finalize_attempt(
                task_id=pending_id,
                attempt_number=1,
                lease_token=l2,
                fencing_token=2,
                status=AttemptStatus.PREEMPTED,
            )
            is False
        )
        assert (
            await attempt_repo.finalize_attempt(
                task_id=pending_id,
                attempt_number=1,
                lease_token=l1,
                fencing_token=1,
                status=AttemptStatus.PREEMPTED,
            )
            is False
        )

        # Valid preemption succeeds once; retry_count untouched and fencing_token preserved.
        assert (
            await task_repo.preempt_task_fenced(
                pending_id,
                lease_token=l1,
                fencing_token=2,
                now=now,
            )
            is True
        )
        assert (
            await attempt_repo.finalize_attempt(
                task_id=pending_id,
                attempt_number=1,
                lease_token=l1,
                fencing_token=2,
                status=AttemptStatus.PREEMPTED,
                finished_at=now,
                duration_ms=50,
            )
            is True
        )
        # Re-finalizing already-finalized attempt is rejected.
        assert (
            await attempt_repo.finalize_attempt(
                task_id=pending_id,
                attempt_number=1,
                lease_token=l1,
                fencing_token=2,
                status=AttemptStatus.SUCCEEDED,
            )
            is False
        )

    async with db_manager.session_factory() as verify_session:
        t = await verify_session.get(Task, pending_id)
        assert t is not None
        assert t.status == TaskStatus.QUEUED.value
        assert t.retry_count == 0
        assert t.fencing_token == 2
        assert t.lease_token is None


async def test_worker_register_heartbeat_counters_and_restart_preserves_counters(
    db_manager: DatabaseManager,
) -> None:
    async with db_manager.session_factory() as session, session.begin():
        repo = WorkerRepository(session)
        w = await repo.register_worker(
            worker_id="w-life",
            hostname="host-1",
            pid=111,
            max_concurrency=2,
            queues=["HIGH"],
            version="0.1.0",
        )
        assert w.status == WorkerStatus.STARTING.value
        assert (
            await repo.update_status_and_heartbeat(
                "w-life",
                status=WorkerStatus.ACTIVE,
                active_tasks_count=1,
            )
            is True
        )
        assert await repo.increment_succeeded("w-life") is True
        assert await repo.increment_failed("w-life") is True
        assert await repo.mark_stopped("w-life") is True

    # Re-registering same worker_id updates metadata and resets status while keeping counters.
    async with db_manager.session_factory() as session, session.begin():
        w2 = await WorkerRepository(session).register_worker(
            worker_id="w-life",
            hostname="host-2",
            pid=222,
            max_concurrency=4,
            queues=["HIGH", "LOW"],
            version="0.2.0",
        )
        assert w2.hostname == "host-2"
        assert w2.pid == 222
        assert w2.status == WorkerStatus.STARTING.value
        assert w2.stopped_at is None
        assert w2.tasks_succeeded == 1
        assert w2.tasks_failed == 1


@pytest.fixture
async def live_pg_manager() -> AsyncIterator[DatabaseManager]:
    if not POSTGRES_URL:
        pytest.skip("TEST_POSTGRES_URL not set; skipping live PostgreSQL repository test.")
    settings = Settings(app_env="test", database_url=POSTGRES_URL, auth_enabled=False)
    manager = DatabaseManager(settings)
    try:
        yield manager
    finally:
        await manager.close()


@pytest.fixture
async def live_redis_store() -> AsyncIterator[tuple[Redis, RedisHeartbeatStore]]:
    if not REDIS_URL:
        pytest.skip("TEST_REDIS_URL not set; skipping live Redis heartbeat test.")
    client: Redis = Redis.from_url(REDIS_URL, decode_responses=True)
    prefix = f"dtq_hb_{uuid.uuid4().hex[:12]}"
    store = RedisHeartbeatStore(client, key_prefix=prefix)
    try:
        yield client, store
    finally:
        cursor = 0
        while True:
            cursor, keys = await client.scan(cursor=cursor, match=f"{prefix}:*", count=100)
            if keys:
                await client.delete(*keys)
            if cursor == 0:
                break
        await client.aclose()


async def test_live_postgres_fenced_repositories(live_pg_manager: DatabaseManager) -> None:
    now = datetime.now(UTC)
    l1 = uuid.uuid4()
    worker_id = f"pg-repo-{uuid.uuid4().hex[:8]}"

    async with live_pg_manager.session_factory() as session, session.begin():
        await _setup_worker(session, worker_id)
        task = Task(
            task_type="email.send",
            payload={"to": "pg@example.com"},
            priority=TaskPriority.HIGH.value,
            status=TaskStatus.QUEUED.value,
            fencing_token=0,
        )
        session.add(task)
        await session.flush()
        task_id = task.id

        acq = await TaskRepository(session).acquire_lease(
            task_id,
            worker_id=worker_id,
            lease_token=l1,
            fencing_token=1,
            lease_expires_at=now + timedelta(seconds=30),
            now=now,
        )
        assert acq is not None and acq.fencing_token == 1
        await TaskAttemptRepository(session).create_running(
            task_id=task_id,
            attempt_number=1,
            worker_id=worker_id,
            lease_token=l1,
            fencing_token=1,
            started_at=now,
        )
        assert (
            await TaskRepository(session).extend_lease_fenced(
                task_id,
                lease_token=l1,
                fencing_token=1,
                lease_expires_at=now + timedelta(seconds=45),
                now=now,
            )
            is True
        )
        assert (
            await TaskRepository(session).complete_task_fenced(
                task_id,
                lease_token=l1,
                fencing_token=1,
                result_payload={"delivered": True},
                completed_at=now,
            )
            is True
        )
        assert (
            await TaskAttemptRepository(session).finalize_attempt(
                task_id=task_id,
                attempt_number=1,
                lease_token=l1,
                fencing_token=1,
                status=AttemptStatus.SUCCEEDED,
                finished_at=now,
                duration_ms=12,
            )
            is True
        )
        assert await WorkerRepository(session).increment_succeeded(worker_id) is True

    async with live_pg_manager.session_factory() as verify_session:
        t = await verify_session.get(Task, task_id)
        w = await verify_session.get(Worker, worker_id)
        assert t is not None and t.status == TaskStatus.SUCCEEDED.value
        assert w is not None and w.tasks_succeeded == 1

    async with live_pg_manager.session_factory() as cleanup_session, cleanup_session.begin():
        t_del = await cleanup_session.get(Task, task_id)
        if t_del is not None:
            await cleanup_session.delete(t_del)
        w_del = await cleanup_session.get(Worker, worker_id)
        if w_del is not None:
            await cleanup_session.delete(w_del)


async def test_live_redis_heartbeat_isolation_and_ttl(
    live_redis_store: tuple[Redis, RedisHeartbeatStore],
) -> None:
    client, store = live_redis_store
    await store.publish_heartbeat(
        "worker-a",
        status=WorkerStatus.ACTIVE,
        active_tasks_count=2,
        max_concurrency=4,
        queues=[TaskPriority.HIGH, TaskPriority.LOW],
        ttl_seconds=15,
    )
    await store.publish_heartbeat(
        "worker-b",
        status=WorkerStatus.ACTIVE,
        active_tasks_count=0,
        max_concurrency=4,
        queues=[TaskPriority.MEDIUM],
        ttl_seconds=15,
    )

    hb_a = await store.get_heartbeat("worker-a")
    assert hb_a is not None
    assert hb_a["status"] == "ACTIVE"
    assert hb_a["active_tasks_count"] == 2
    assert hb_a["queues"] == ["HIGH", "LOW"]
    ttl_a = await client.ttl(store.keys.worker_heartbeat("worker-a"))
    assert 0 < ttl_a <= 15

    # Removing worker-a must not affect worker-b.
    await store.remove_heartbeat("worker-a")
    assert await store.get_heartbeat("worker-a") is None
    assert await store.get_heartbeat("worker-b") is not None
    members = await client.smembers(store.keys.workers_active)
    assert members == {"worker-b"}
