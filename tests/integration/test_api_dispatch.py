"""Real PostgreSQL 16 + Redis 7 integration tests for Checkpoint 3 durable dispatch.

Run inside the Linux api container against Docker Compose Postgres & Redis:
    docker compose run --rm --no-deps -v "${PWD}/src:/app/src:ro" -v "${PWD}/tests:/app/tests:ro" \
      -e "TEST_POSTGRES_URL=postgresql+asyncpg://dtq:dtq_dev_password@postgres:5432/dtq" \
      -e "TEST_REDIS_URL=redis://redis:6379/0" \
      api pytest tests/integration/test_api_dispatch.py -v
"""

from __future__ import annotations

import json
import os
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta

import pytest
from httpx import ASGITransport, AsyncClient
from redis.asyncio import Redis
from redis.exceptions import ConnectionError as RedisConnectionError
from sqlalchemy import delete, select
from sqlalchemy.exc import OperationalError

from dtq.api.deps import get_app_settings, get_db_session, get_task_queue, get_task_service
from dtq.api.main import create_app
from dtq.api.schemas.task import TaskCreateRequest
from dtq.broker.queue import EnqueueResult, RedisTaskQueue, RemoveResult
from dtq.config import Settings
from dtq.db.models import Task, TaskEvent
from dtq.db.repositories.task_repo import TaskRepository
from dtq.db.session import DatabaseManager
from dtq.domain.enums import TaskEventType, TaskPriority, TaskStatus
from dtq.services.task_service import TaskService
from tests.conftest import FakeRedisManager

POSTGRES_URL = os.getenv("TEST_POSTGRES_URL")
REDIS_URL = os.getenv("TEST_REDIS_URL")

pytestmark = pytest.mark.skipif(
    not POSTGRES_URL or not REDIS_URL,
    reason="TEST_POSTGRES_URL and TEST_REDIS_URL must be set for live dispatch integration tests.",
)


@pytest.fixture
async def pg_manager() -> AsyncIterator[tuple[Settings, DatabaseManager]]:
    assert POSTGRES_URL is not None
    assert REDIS_URL is not None
    settings = Settings(
        app_env="test",
        database_url=POSTGRES_URL,
        redis_url=REDIS_URL,
        db_pool_size=10,
        db_max_overflow=10,
        auth_enabled=False,
    )
    manager = DatabaseManager(settings)
    try:
        yield settings, manager
    finally:
        await manager.close()


@pytest.fixture
async def redis_env() -> AsyncIterator[tuple[Redis, RedisTaskQueue]]:
    assert REDIS_URL is not None
    client: Redis = Redis.from_url(REDIS_URL, decode_responses=True)
    prefix = f"dtq_dispatch_{uuid.uuid4().hex[:12]}"
    queue = RedisTaskQueue(
        client,
        key_prefix=prefix,
        terminal_state_ttl_seconds=120,
        notify_max_length=64,
    )
    try:
        yield client, queue
    finally:
        cursor = 0
        pattern = f"{prefix}:*"
        while True:
            cursor, keys = await client.scan(cursor=cursor, match=pattern, count=200)
            if keys:
                await client.delete(*keys)
            if cursor == 0:
                break
        await client.aclose()


async def _cleanup_tasks(manager: DatabaseManager, task_ids: list[uuid.UUID]) -> None:
    if not task_ids:
        return
    async with manager.session_factory() as session:
        await session.execute(delete(Task).where(Task.id.in_(task_ids)))
        await session.commit()


async def test_immediate_dispatch_and_events(
    pg_manager: tuple[Settings, DatabaseManager],
    redis_env: tuple[Redis, RedisTaskQueue],
) -> None:
    settings, manager = pg_manager
    client_redis, queue = redis_env
    created_ids: list[uuid.UUID] = []

    app = create_app(
        settings,
        db_manager=manager,
        redis_manager=FakeRedisManager(ok=True),  # type: ignore[arg-type]
        task_queue=queue,
    )
    try:
        async with (
            app.router.lifespan_context(app),
            AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client,
        ):
            resp = await client.post(
                "/api/v1/tasks",
                json={"task_type": "email.send", "payload": {"n": 1}, "priority": "HIGH"},
            )
            assert resp.status_code == 202
            body = resp.json()
            task_id = uuid.UUID(body["id"])
            created_ids.append(task_id)
            assert body["status"] == "QUEUED"
            assert body["enqueued_at"] is not None

            detail = (await client.get(f"/api/v1/tasks/{task_id}")).json()
            assert [e["event_type"] for e in detail["events"]] == ["CREATED", "ENQUEUED"]
            assert detail["events"][1]["metadata"] == {"queue": "high", "delayed": False}

            depths = await queue.get_queue_depths()
            assert depths.high == 1
            assert depths.delayed == 0
            assert await client_redis.lpos(queue.keys.queue_high, str(task_id)) == 0
    finally:
        await _cleanup_tasks(manager, created_ids)


async def test_past_and_future_scheduled_tasks(
    pg_manager: tuple[Settings, DatabaseManager],
    redis_env: tuple[Redis, RedisTaskQueue],
) -> None:
    settings, manager = pg_manager
    client_redis, queue = redis_env
    created_ids: list[uuid.UUID] = []
    past_ts = datetime.now(UTC) - timedelta(minutes=5)
    future_ts = datetime.now(UTC) + timedelta(minutes=15)

    app = create_app(
        settings,
        db_manager=manager,
        redis_manager=FakeRedisManager(ok=True),  # type: ignore[arg-type]
        task_queue=queue,
    )
    try:
        async with (
            app.router.lifespan_context(app),
            AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client,
        ):
            r_past = await client.post(
                "/api/v1/tasks",
                json={
                    "task_type": "email.send",
                    "priority": "MEDIUM",
                    "scheduled_at": past_ts.isoformat(),
                },
            )
            assert r_past.status_code == 202
            past_id = uuid.UUID(r_past.json()["id"])
            created_ids.append(past_id)
            assert r_past.json()["status"] == "QUEUED"
            assert r_past.json()["next_run_at"] is None
            assert r_past.json()["scheduled_at"] is not None
            past_events = (await client.get(f"/api/v1/tasks/{past_id}")).json()["events"]
            assert [e["event_type"] for e in past_events] == ["CREATED", "ENQUEUED"]
            assert past_events[1]["metadata"]["delayed"] is False
            assert past_events[1]["metadata"]["queue"] == "medium"

            r_future = await client.post(
                "/api/v1/tasks",
                json={
                    "task_type": "report.build",
                    "priority": "LOW",
                    "scheduled_at": future_ts.isoformat(),
                },
            )
            assert r_future.status_code == 202
            future_id = uuid.UUID(r_future.json()["id"])
            created_ids.append(future_id)
            assert r_future.json()["status"] == "QUEUED"
            assert r_future.json()["enqueued_at"] is not None
            future_events = (await client.get(f"/api/v1/tasks/{future_id}")).json()["events"]
            assert [e["event_type"] for e in future_events] == ["CREATED", "ENQUEUED"]
            assert future_events[1]["metadata"]["delayed"] is True
            assert future_events[1]["metadata"]["queue"] == "delayed"

            depths = await queue.get_queue_depths()
            assert depths.medium == 1
            assert depths.low == 0
            assert depths.delayed == 1
            score = await client_redis.zscore(queue.keys.queue_delayed, str(future_id))
            assert score is not None
            assert abs(score - future_ts.timestamp()) < 0.01
    finally:
        await _cleanup_tasks(manager, created_ids)


async def test_idempotent_replay_does_not_republish_to_redis(
    pg_manager: tuple[Settings, DatabaseManager],
    redis_env: tuple[Redis, RedisTaskQueue],
) -> None:
    settings, manager = pg_manager
    _, real_queue = redis_env
    created_ids: list[uuid.UUID] = []
    idem_key = f"dispatch-idem-{uuid.uuid4()}"

    class CountingQueue(RedisTaskQueue):
        def __init__(self) -> None:
            self.enqueue_calls = 0

        async def enqueue(  # type: ignore[override]
            self,
            task_id: uuid.UUID,
            priority: TaskPriority,
            *,
            min_fencing_token: int = 0,
            front: bool = False,
        ) -> EnqueueResult:
            self.enqueue_calls += 1
            return await real_queue.enqueue(
                task_id,
                priority,
                min_fencing_token=min_fencing_token,
                front=front,
            )

    spy = CountingQueue()
    app = create_app(
        settings,
        db_manager=manager,
        redis_manager=FakeRedisManager(ok=True),  # type: ignore[arg-type]
        task_queue=spy,
    )
    try:
        async with (
            app.router.lifespan_context(app),
            AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client,
        ):
            payload = {
                "task_type": "email.send",
                "payload": {"a": 1},
                "priority": "HIGH",
                "idempotency_key": idem_key,
            }
            first = await client.post("/api/v1/tasks", json=payload)
            assert first.status_code == 202
            task_id = uuid.UUID(first.json()["id"])
            created_ids.append(task_id)

            replay = await client.post("/api/v1/tasks", json=payload)
            assert replay.status_code == 200
            assert replay.headers["X-Idempotent-Replay"] == "true"
            assert replay.json()["id"] == str(task_id)
            assert spy.enqueue_calls == 1

            # Calling Redis enqueue directly again is also duplicate-suppressed.
            dup = await real_queue.enqueue(task_id, TaskPriority.HIGH)
            assert dup.inserted is False
            assert dup.state == "queued"
            assert (await real_queue.get_queue_depths()).high == 1
    finally:
        await _cleanup_tasks(manager, created_ids)


async def test_redis_unavailable_keeps_task_pending_with_created_event(
    pg_manager: tuple[Settings, DatabaseManager],
) -> None:
    settings, manager = pg_manager
    created_ids: list[uuid.UUID] = []

    class BrokenQueue:
        async def enqueue(
            self,
            task_id: uuid.UUID,
            priority: TaskPriority,
            *,
            min_fencing_token: int = 0,
            front: bool = False,
        ) -> EnqueueResult:
            raise RedisConnectionError("Simulated Redis outage")

        async def enqueue_delayed(
            self,
            task_id: uuid.UUID,
            priority: TaskPriority,
            run_at: datetime,
            *,
            min_fencing_token: int = 0,
        ) -> EnqueueResult:
            raise RedisConnectionError("Simulated Redis outage")

        async def remove_queued(self, task_id: uuid.UUID) -> RemoveResult:
            raise RedisConnectionError("Simulated Redis outage")

    app = create_app(
        settings,
        db_manager=manager,
        redis_manager=FakeRedisManager(ok=False, error="down"),  # type: ignore[arg-type]
        task_queue=BrokenQueue(),  # type: ignore[arg-type]
    )
    try:
        async with (
            app.router.lifespan_context(app),
            AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client,
        ):
            resp = await client.post("/api/v1/tasks", json={"task_type": "email.send"})
            assert resp.status_code == 202
            body = resp.json()
            task_id = uuid.UUID(body["id"])
            created_ids.append(task_id)
            assert body["status"] == "PENDING"
            assert body["enqueued_at"] is None

            detail = (await client.get(f"/api/v1/tasks/{task_id}")).json()
            assert [e["event_type"] for e in detail["events"]] == ["CREATED"]
    finally:
        await _cleanup_tasks(manager, created_ids)


async def test_redis_succeeds_but_mark_enqueued_fails_leaves_pending_and_dedups(
    pg_manager: tuple[Settings, DatabaseManager],
    redis_env: tuple[Redis, RedisTaskQueue],
) -> None:
    settings, manager = pg_manager
    _, queue = redis_env
    created_ids: list[uuid.UUID] = []

    class FailingMarkRepo(TaskRepository):
        async def mark_enqueued(
            self,
            task_id: uuid.UUID,
            *,
            enqueued_at: datetime | None = None,
        ) -> bool:
            raise OperationalError("UPDATE tasks", {}, Exception("db blip"))

    try:
        async with manager.session_factory() as session:
            service = TaskService(
                session,
                settings,
                task_repo=FailingMarkRepo(session),
                queue=queue,
            )
            result = await service.create_task(
                TaskCreateRequest(task_type="email.send", priority=TaskPriority.HIGH)
            )
            task_id = result.task.id
            created_ids.append(task_id)

        assert result.task.status == TaskStatus.PENDING.value
        assert result.task.enqueued_at is None

        # Verify task IS present in Redis and duplicate enqueue is suppressed.
        assert (await queue.get_queue_depths()).high == 1
        dup = await queue.enqueue(task_id, TaskPriority.HIGH)
        assert dup.inserted is False
        assert dup.state == "queued"

        async with manager.session_factory() as verify_session:
            events = (
                (
                    await verify_session.execute(
                        select(TaskEvent).where(TaskEvent.task_id == task_id)
                    )
                )
                .scalars()
                .all()
            )
            assert [e.event_type for e in events] == [TaskEventType.CREATED.value]
    finally:
        await _cleanup_tasks(manager, created_ids)


async def test_cancellation_racing_with_enqueue_cleans_redis_and_stays_cancelled(
    pg_manager: tuple[Settings, DatabaseManager],
    redis_env: tuple[Redis, RedisTaskQueue],
) -> None:
    settings, manager = pg_manager
    client_redis, queue = redis_env
    created_ids: list[uuid.UUID] = []

    class CancellingQueue:
        async def enqueue(
            self,
            task_id: uuid.UUID,
            priority: TaskPriority,
            *,
            min_fencing_token: int = 0,
            front: bool = False,
        ) -> EnqueueResult:
            # First push into real Redis.
            enq = await queue.enqueue(task_id, priority, min_fencing_token=min_fencing_token)
            # Simulate concurrent cancellation committing in PostgreSQL before TX 2.
            async with manager.session_factory() as other_session:
                other_service = TaskService(other_session, settings, queue=None)
                await other_service.cancel_task(task_id, reason="race winner")
            return enq

        async def enqueue_delayed(
            self,
            task_id: uuid.UUID,
            priority: TaskPriority,
            run_at: datetime,
            *,
            min_fencing_token: int = 0,
        ) -> EnqueueResult:
            return await queue.enqueue_delayed(
                task_id,
                priority,
                run_at,
                min_fencing_token=min_fencing_token,
            )

        async def remove_queued(self, task_id: uuid.UUID) -> RemoveResult:
            return await queue.remove_queued(task_id)

    try:
        async with manager.session_factory() as session:
            service = TaskService(session, settings, queue=CancellingQueue())  # type: ignore[arg-type]
            result = await service.create_task(
                TaskCreateRequest(task_type="email.send", priority=TaskPriority.HIGH)
            )
            task_id = result.task.id
            created_ids.append(task_id)

        assert result.task.status == TaskStatus.CANCELLED.value
        assert result.task.enqueued_at is None
        assert (await queue.get_queue_depths()).high == 0
        assert await client_redis.hget(queue.keys.task_state(task_id), "state") == "terminal"

        async with manager.session_factory() as verify_session:
            events = (
                (
                    await verify_session.execute(
                        select(TaskEvent)
                        .where(TaskEvent.task_id == task_id)
                        .order_by(TaskEvent.id.asc())
                    )
                )
                .scalars()
                .all()
            )
            assert [e.event_type for e in events] == [
                TaskEventType.CREATED.value,
                TaskEventType.CANCELLED.value,
            ]
    finally:
        await _cleanup_tasks(manager, created_ids)


async def test_cancel_queued_removes_from_redis_and_inflight_is_protected(
    pg_manager: tuple[Settings, DatabaseManager],
    redis_env: tuple[Redis, RedisTaskQueue],
) -> None:
    settings, manager = pg_manager
    client_redis, queue = redis_env
    created_ids: list[uuid.UUID] = []

    app = create_app(
        settings,
        db_manager=manager,
        redis_manager=FakeRedisManager(ok=True),  # type: ignore[arg-type]
        task_queue=queue,
    )
    try:
        async with (
            app.router.lifespan_context(app),
            AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client,
        ):
            # 1. Cancel QUEUED task -> DB CANCELLED + removed from Redis queue.
            r1 = await client.post("/api/v1/tasks", json={"task_type": "email.send"})
            q_id = uuid.UUID(r1.json()["id"])
            created_ids.append(q_id)
            assert (await queue.get_queue_depths()).medium == 1

            c1 = await client.post(f"/api/v1/tasks/{q_id}/cancel", json={"reason": "abort"})
            assert c1.status_code == 200
            assert c1.json()["status"] == "CANCELLED"
            assert [e["event_type"] for e in c1.json()["events"]] == [
                "CREATED",
                "ENQUEUED",
                "CANCELLED",
            ]
            assert (await queue.get_queue_depths()).medium == 0
            assert await client_redis.hget(queue.keys.task_state(q_id), "state") == "terminal"

            # 2. Task claimed inflight in Redis + marked RUNNING with lease in DB -> 409,
            #    inflight lease remains untouched.
            r2 = await client.post("/api/v1/tasks", json={"task_type": "email.send"})
            inf_id = uuid.UUID(r2.json()["id"])
            created_ids.append(inf_id)

            claimed = await queue.claim("worker-1", lease_ttl_seconds=30)
            assert claimed is not None and claimed.task_id == inf_id

            async with manager.session_factory() as session:
                db_task = await session.get(Task, inf_id)
                assert db_task is not None
                db_task.status = TaskStatus.RUNNING.value
                db_task.lease_token = claimed.lease_token
                db_task.fencing_token = claimed.fencing_token
                await session.commit()

            c2 = await client.post(f"/api/v1/tasks/{inf_id}/cancel")
            assert c2.status_code == 409
            assert (await queue.get_queue_depths()).inflight == 1
            assert await client_redis.hget(queue.keys.task_state(inf_id), "state") == "inflight"

            # 3. Direct remove_queued on inflight task also refuses.
            rm = await queue.remove_queued(inf_id)
            assert rm.removed is False
            assert rm.reason == "inflight"
    finally:
        await _cleanup_tasks(manager, created_ids)


async def test_mark_enqueued_conditional_semantics(
    pg_manager: tuple[Settings, DatabaseManager],
) -> None:
    _, manager = pg_manager
    created_ids: list[uuid.UUID] = []
    try:
        async with manager.session_factory() as session:
            t1 = Task(task_type="a", payload={})
            t2 = Task(task_type="a", payload={}, status=TaskStatus.CANCELLED.value)
            session.add_all([t1, t2])
            await session.commit()
            created_ids.extend([t1.id, t2.id])

            repo = TaskRepository(session)
            assert await repo.mark_enqueued(t1.id) is True
            assert await repo.mark_enqueued(t1.id) is False  # Already QUEUED/enqueued_at set
            assert await repo.mark_enqueued(t2.id) is False  # CANCELLED must not become QUEUED
            await session.commit()
    finally:
        await _cleanup_tasks(manager, created_ids)


async def test_redis_loss_and_manual_reconstruction_preserves_fencing_and_routing(
    pg_manager: tuple[Settings, DatabaseManager],
    redis_env: tuple[Redis, RedisTaskQueue],
) -> None:
    """Simulate Redis key loss within an isolated namespace and manually reconstruct from PG."""
    _, manager = pg_manager
    client_redis, queue = redis_env
    created_ids: list[uuid.UUID] = []

    now = datetime.now(UTC)
    past_ts = now - timedelta(minutes=5)
    future_ts = now + timedelta(minutes=15)

    try:
        async with manager.session_factory() as session:
            t_high = Task(
                task_type="recon.immediate",
                payload={"kind": "high"},
                priority=TaskPriority.HIGH.value,
                status=TaskStatus.QUEUED.value,
                enqueued_at=now,
                fencing_token=5,
            )
            t_past = Task(
                task_type="recon.past",
                payload={"kind": "past"},
                priority=TaskPriority.MEDIUM.value,
                status=TaskStatus.QUEUED.value,
                scheduled_at=past_ts,
                next_run_at=past_ts,
                enqueued_at=now,
                fencing_token=2,
            )
            t_future = Task(
                task_type="recon.future",
                payload={"kind": "future"},
                priority=TaskPriority.LOW.value,
                status=TaskStatus.QUEUED.value,
                scheduled_at=future_ts,
                next_run_at=future_ts,
                enqueued_at=now,
                fencing_token=0,
            )
            session.add_all([t_high, t_past, t_future])
            await session.commit()
            created_ids.extend([t_high.id, t_past.id, t_future.id])

        # Initial isolated Redis population.
        await queue.enqueue(t_high.id, TaskPriority.HIGH, min_fencing_token=5)
        await queue.enqueue(t_past.id, TaskPriority.MEDIUM, min_fencing_token=2)
        await queue.enqueue_delayed(t_future.id, TaskPriority.LOW, future_ts, min_fencing_token=0)
        assert (await queue.get_queue_depths()).high == 1
        assert (await queue.get_queue_depths()).delayed == 1

        # Simulate Redis loss strictly within this test's isolated prefix (never FLUSHDB).
        cursor = 0
        pattern = f"{queue.keys.prefix}:*"
        while True:
            cursor, keys = await client_redis.scan(cursor=cursor, match=pattern, count=200)
            if keys:
                await client_redis.delete(*keys)
            if cursor == 0:
                break

        empty_depths = await queue.get_queue_depths()
        assert empty_depths.high == 0
        assert empty_depths.medium == 0
        assert empty_depths.low == 0
        assert empty_depths.delayed == 0

        # Manual reconstruction directly from PostgreSQL QUEUED rows using queue abstraction.
        recon_time = datetime.now(UTC)
        async with manager.session_factory() as session:
            rows = (
                (
                    await session.execute(
                        select(Task).where(
                            Task.id.in_(created_ids),
                            Task.status == TaskStatus.QUEUED.value,
                        )
                    )
                )
                .scalars()
                .all()
            )
        assert len(rows) == 3

        for row in rows:
            prio = TaskPriority(row.priority)
            if row.scheduled_at is not None and row.scheduled_at > recon_time:
                res = await queue.enqueue_delayed(
                    row.id,
                    prio,
                    row.scheduled_at,
                    min_fencing_token=row.fencing_token,
                )
                assert res.inserted is True and res.state == "delayed"
            else:
                res = await queue.enqueue(
                    row.id,
                    prio,
                    min_fencing_token=row.fencing_token,
                )
                assert res.inserted is True and res.state == "queued"

        depths = await queue.get_queue_depths()
        assert depths.high == 1
        assert depths.medium == 1
        assert depths.low == 0
        assert depths.delayed == 1

        future_score = await client_redis.zscore(queue.keys.queue_delayed, str(t_future.id))
        assert future_score is not None
        assert abs(future_score - future_ts.timestamp()) < 0.01

        # Authoritative DB fencing_token=5 must produce claim fencing_token=6.
        claimed = await queue.claim(
            "worker-recon",
            lease_ttl_seconds=30,
            queues=[TaskPriority.HIGH],
        )
        assert claimed is not None
        assert claimed.task_id == t_high.id
        assert claimed.fencing_token == 6
    finally:
        await _cleanup_tasks(manager, created_ids)


async def test_cancel_succeeds_even_when_redis_cleanup_fails(
    pg_manager: tuple[Settings, DatabaseManager],
    redis_env: tuple[Redis, RedisTaskQueue],
    capsys: pytest.CaptureFixture[str],
) -> None:
    settings, manager = pg_manager
    _, real_queue = redis_env
    created_ids: list[uuid.UUID] = []

    class FailingRemoveQueue:
        async def enqueue(
            self,
            task_id: uuid.UUID,
            priority: TaskPriority,
            *,
            min_fencing_token: int = 0,
            front: bool = False,
        ) -> EnqueueResult:
            return await real_queue.enqueue(
                task_id,
                priority,
                min_fencing_token=min_fencing_token,
                front=front,
            )

        async def enqueue_delayed(
            self,
            task_id: uuid.UUID,
            priority: TaskPriority,
            run_at: datetime,
            *,
            min_fencing_token: int = 0,
        ) -> EnqueueResult:
            return await real_queue.enqueue_delayed(
                task_id,
                priority,
                run_at,
                min_fencing_token=min_fencing_token,
            )

        async def remove_queued(self, task_id: uuid.UUID) -> RemoveResult:
            raise RedisConnectionError("Simulated Redis failure during cancel cleanup")

    app = create_app(
        settings,
        db_manager=manager,
        redis_manager=FakeRedisManager(ok=True),  # type: ignore[arg-type]
        task_queue=FailingRemoveQueue(),  # type: ignore[arg-type]
    )
    try:
        async with (
            app.router.lifespan_context(app),
            AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client,
        ):
            created = await client.post("/api/v1/tasks", json={"task_type": "email.send"})
            assert created.status_code == 202
            task_id = uuid.UUID(created.json()["id"])
            created_ids.append(task_id)
            assert created.json()["status"] == "QUEUED"

            cancelled = await client.post(
                f"/api/v1/tasks/{task_id}/cancel",
                json={"reason": "cleanup failure tolerance"},
            )
            assert cancelled.status_code == 200
            body = cancelled.json()
            assert body["status"] == "CANCELLED"
            assert [e["event_type"] for e in body["events"]] == [
                "CREATED",
                "ENQUEUED",
                "CANCELLED",
            ]

        log_lines = [line for line in capsys.readouterr().out.splitlines() if line.strip()]
        parsed_logs = [json.loads(line) for line in log_lines if line.startswith("{")]
        assert any(
            entry.get("level") == "WARNING"
            and entry.get("logger") == "dtq.services.task_service"
            and entry.get("message") == "Best-effort Redis cancellation cleanup failed"
            and entry.get("task_id") == str(task_id)
            for entry in parsed_logs
        )
    finally:
        await _cleanup_tasks(manager, created_ids)


async def test_api_post_returns_202_pending_when_mark_enqueued_fails(
    pg_manager: tuple[Settings, DatabaseManager],
    redis_env: tuple[Redis, RedisTaskQueue],
) -> None:
    settings, manager = pg_manager
    _, queue = redis_env
    created_ids: list[uuid.UUID] = []

    class FailingMarkRepo(TaskRepository):
        async def mark_enqueued(
            self,
            task_id: uuid.UUID,
            *,
            enqueued_at: datetime | None = None,
        ) -> bool:
            raise OperationalError("UPDATE tasks", {}, Exception("simulated TX2 failure"))

    app = create_app(
        settings,
        db_manager=manager,
        redis_manager=FakeRedisManager(ok=True),  # type: ignore[arg-type]
        task_queue=queue,
    )

    from fastapi import Depends
    from sqlalchemy.ext.asyncio import AsyncSession

    def _override_task_service(
        session: AsyncSession = Depends(get_db_session),
        cfg: Settings = Depends(get_app_settings),
        broker: RedisTaskQueue | None = Depends(get_task_queue),
    ) -> TaskService:
        return TaskService(
            session=session,
            settings=cfg,
            task_repo=FailingMarkRepo(session),
            queue=broker,
        )

    app.dependency_overrides[get_task_service] = _override_task_service
    try:
        async with (
            app.router.lifespan_context(app),
            AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client,
        ):
            resp = await client.post(
                "/api/v1/tasks",
                json={"task_type": "email.send", "priority": "HIGH"},
            )
            assert resp.status_code == 202
            body = resp.json()
            task_id = uuid.UUID(body["id"])
            created_ids.append(task_id)
            assert body["status"] == "PENDING"
            assert body["enqueued_at"] is None

            detail = (await client.get(f"/api/v1/tasks/{task_id}")).json()
            assert detail["status"] == "PENDING"
            assert [e["event_type"] for e in detail["events"]] == ["CREATED"]

            assert (await queue.get_queue_depths()).high == 1
    finally:
        app.dependency_overrides.clear()
        await _cleanup_tasks(manager, created_ids)
