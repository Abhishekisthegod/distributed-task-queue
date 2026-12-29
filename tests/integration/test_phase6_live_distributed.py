"""Live PostgreSQL 16 + Redis 7 distributed tests for Phase 6.

Covers:
  - Shared Redis sessions & cross-replica rate limiting across two API replicas.
  - Real concurrent PostgreSQL out-of-order BIGSERIAL commit recovery in SSE cursor.
  - Concurrent replay vs discard race on dead_letter_tasks.
  - Live analytics SQL percentile_cont / bucket aggregation / queue wait.
  - Live dashboard smoke flow with real RedisTaskQueue + zero lease_token/session leaks.
"""

from __future__ import annotations

import asyncio
import os
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import delete

from dtq.api.main import create_app
from dtq.broker.client import RedisManager
from dtq.broker.heartbeat import RedisHeartbeatStore
from dtq.broker.queue import RedisTaskQueue
from dtq.config import Settings
from dtq.dashboard.analytics import AnalyticsService
from dtq.dashboard.auth import DashboardAuthService
from dtq.dashboard.sessions import RedisSessionStore, digest_token
from dtq.dashboard.sse import SafeEventCursor
from dtq.db.models import DeadLetterTask, Task, TaskAttempt, TaskEvent, Worker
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
from dtq.domain.exceptions import DLQDiscardConflictError, DLQReplayConflictError
from dtq.services.dlq_service import DeadLetterService

POSTGRES_URL = os.getenv("TEST_POSTGRES_URL")
REDIS_URL = os.getenv("TEST_REDIS_URL")

pytestmark = pytest.mark.skipif(
    not POSTGRES_URL or not REDIS_URL,
    reason="TEST_POSTGRES_URL and TEST_REDIS_URL must be set for Phase 6 live tests.",
)


@pytest.fixture
async def live_env() -> AsyncIterator[tuple[Settings, DatabaseManager, RedisManager, str]]:
    assert POSTGRES_URL is not None and REDIS_URL is not None
    prefix = f"p6live:{uuid.uuid4().hex[:8]}"
    cfg = Settings(
        app_env="test",
        database_url=POSTGRES_URL,
        redis_url=REDIS_URL,
        redis_key_prefix=prefix,
        auth_enabled=False,
        dashboard_bootstrap_admin_username="live-admin",
        dashboard_bootstrap_admin_password="LiveAdminPassword!99",  # type: ignore[arg-type]
        dashboard_viewer_username="live-viewer",
        dashboard_viewer_password="LiveViewerPassword!99",  # type: ignore[arg-type]
        dashboard_login_rate_limit=4,
        dashboard_cookie_secure=False,
        metrics_auth_required=False,
        metrics_cache_ttl_seconds=0.1,
    )
    db = DatabaseManager(cfg)
    rm = RedisManager(cfg)
    try:
        yield cfg, db, rm, prefix
    finally:
        # Surgical prefix-only cleanup (never FLUSHDB/FLUSHALL).
        keys: list[str] = []
        async for k in rm.client.scan_iter(match=f"{prefix}:*", count=200):
            keys.append(str(k))
        if keys:
            await rm.client.delete(*keys)
        await rm.close()
        await db.close()


async def _cleanup_pg(
    db: DatabaseManager, task_ids: list[uuid.UUID], worker_ids: list[str]
) -> None:
    async with db.session_factory() as session, session.begin():
        if task_ids:
            await session.execute(delete(Task).where(Task.id.in_(task_ids)))
        if worker_ids:
            await session.execute(delete(Worker).where(Worker.id.in_(worker_ids)))


async def test_two_api_replicas_share_redis_sessions_and_rate_limits(
    live_env: tuple[Settings, DatabaseManager, RedisManager, str],
) -> None:
    cfg, db, rm, prefix = live_env
    auth = DashboardAuthService.from_settings(cfg)
    queue = RedisTaskQueue(rm.client, key_prefix=prefix)
    hb = RedisHeartbeatStore(rm.client, key_prefix=prefix)
    store_a = RedisSessionStore(rm.client, key_prefix=prefix, rate_limit_max_attempts=4)
    store_b = RedisSessionStore(rm.client, key_prefix=prefix, rate_limit_max_attempts=4)

    app_a = create_app(
        cfg,
        db_manager=db,
        redis_manager=rm,
        task_queue=queue,
        session_store=store_a,
        heartbeat_store=hb,
        dashboard_auth=auth,
    )
    app_b = create_app(
        cfg,
        db_manager=db,
        redis_manager=rm,
        task_queue=queue,
        session_store=store_b,
        heartbeat_store=hb,
        dashboard_auth=auth,
    )

    async with (
        app_a.router.lifespan_context(app_a),
        app_b.router.lifespan_context(app_b),
        AsyncClient(transport=ASGITransport(app=app_a), base_url="http://replica-a") as ca,
        AsyncClient(transport=ASGITransport(app=app_b), base_url="http://replica-b") as cb,
    ):
        # Login on Replica A.
        r_login = await ca.post(
            "/dashboard/login",
            data={
                "username": "live-admin",
                "password": "LiveAdminPassword!99",
                "next": "/dashboard",
            },
            follow_redirects=False,
        )
        assert r_login.status_code == 303
        raw_cookie = ca.cookies.get(cfg.dashboard_session_cookie_name)
        assert raw_cookie is not None

        # Verify raw session token is NOT stored as a Redis key name.
        all_keys = [str(k) async for k in rm.client.scan_iter(match=f"{prefix}:dashboard:*")]
        assert all(raw_cookie not in k for k in all_keys)
        assert any(digest_token(raw_cookie) in k for k in all_keys)

        # Replay cookie directly against Replica B -> authenticated seamlessly!
        cb.cookies.set(cfg.dashboard_session_cookie_name, raw_cookie)
        sess_b = (await cb.get("/dashboard/session")).json()
        assert sess_b["authenticated"] is True and sess_b["role"] == "admin"
        assert (await cb.get("/dashboard")).status_code == 200
        assert (await cb.get("/api/v1/events/stream?once=true")).status_code == 200

        # Logout on Replica B invalidates session on Replica A!
        r_out = await cb.post(
            "/dashboard/logout",
            data={"csrf_token": sess_b["csrf_token"]},
            follow_redirects=False,
        )
        assert r_out.status_code == 303
        assert (await ca.get("/dashboard/session")).json()["authenticated"] is False

        # Cross-replica rate limiting: 2 failures on A + 2 failures on B -> 5th blocked (429).
        for _ in range(2):
            assert (
                await ca.post("/dashboard/login", data={"username": "rl-user", "password": "bad"})
            ).status_code == 401
        for _ in range(2):
            assert (
                await cb.post("/dashboard/login", data={"username": "rl-user", "password": "bad"})
            ).status_code == 401
        assert (
            await ca.post("/dashboard/login", data={"username": "rl-user", "password": "bad"})
        ).status_code == 429


async def test_pg_out_of_order_bigserial_commit_recovered_by_sse_cursor(
    live_env: tuple[Settings, DatabaseManager, RedisManager, str],
) -> None:
    """Real concurrent PG transactions allocating BIGSERIAL out of commit order."""
    _, db, _, _ = live_env
    tid = uuid.uuid4()
    now = datetime.now(UTC)

    try:
        async with db.session_factory() as session, session.begin():
            session.add(
                Task(
                    id=tid,
                    task_type="email.send",
                    payload={},
                    priority=TaskPriority.HIGH.value,
                    status=TaskStatus.QUEUED.value,
                    max_retries=1,
                    base_backoff_seconds=1.0,
                    timeout_seconds=10,
                    created_at=now,
                    updated_at=now,
                )
            )
            seed_ev = TaskEvent(
                task_id=tid,
                event_type=TaskEventType.CREATED.value,
                created_at=now,
            )
            session.add(seed_ev)
            await session.flush()
            base_id = seed_ev.id

        cursor = SafeEventCursor(high_id=base_id, lookback_ids=100, gap_ttl_seconds=60.0)
        tx_a_inserted = asyncio.Event()
        release_tx_a = asyncio.Event()
        ids_seen: dict[str, int] = {}

        async def _slow_tx_a() -> None:
            async with db.session_factory() as s, s.begin():
                ev = TaskEvent(
                    task_id=tid,
                    event_type=TaskEventType.ENQUEUED.value,
                    metadata_={"tx": "slow_a"},
                    created_at=datetime.now(UTC),
                )
                s.add(ev)
                await s.flush()
                ids_seen["slow_a"] = ev.id
                tx_a_inserted.set()
                await release_tx_a.wait()

        task_a = asyncio.create_task(_slow_tx_a())
        await tx_a_inserted.wait()

        # Tx B allocates a HIGHER id and commits BEFORE Tx A commits!
        async with db.session_factory() as s, s.begin():
            ev_b = TaskEvent(
                task_id=tid,
                event_type=TaskEventType.STARTED.value,
                metadata_={"tx": "fast_b"},
                created_at=datetime.now(UTC),
            )
            s.add(ev_b)
            await s.flush()
            ids_seen["fast_b"] = ev_b.id

        assert ids_seen["slow_a"] < ids_seen["fast_b"]

        # Poll 1 sees fast_b only, and tracks slow_a's missing ID in pending_gaps!
        async with db.session_factory() as s:
            batch1 = await cursor.poll(s)
        assert [r.id for r in batch1] == [ids_seen["fast_b"]]
        assert cursor.pending_gap_count >= 1

        # Release Tx A so the LOWER ID commits late.
        release_tx_a.set()
        await task_a

        # Poll 2 MUST recover slow_a with zero loss; poll 3 MUST return empty (zero dupes).
        async with db.session_factory() as s:
            batch2 = await cursor.poll(s)
            batch3 = await cursor.poll(s)
        assert [r.id for r in batch2] == [ids_seen["slow_a"]]
        assert batch3 == []
    finally:
        await _cleanup_pg(db, [tid], [])


async def test_live_concurrent_replay_vs_discard_and_analytics(
    live_env: tuple[Settings, DatabaseManager, RedisManager, str],
) -> None:
    cfg, db, rm, prefix = live_env
    queue = RedisTaskQueue(rm.client, key_prefix=prefix)
    hb = RedisHeartbeatStore(rm.client, key_prefix=prefix)
    tid = uuid.uuid4()
    t_ok = uuid.uuid4()
    wid = f"w-p6-{uuid.uuid4().hex[:6]}"
    now = datetime.now(UTC)

    try:
        async with db.session_factory() as session, session.begin():
            session.add(
                Worker(
                    id=wid,
                    hostname="h1",
                    pid=42,
                    status=WorkerStatus.ACTIVE.value,
                    max_concurrency=4,
                    active_tasks_count=0,
                    queues=["HIGH"],
                    tasks_succeeded=1,
                    tasks_failed=1,
                    last_heartbeat_at=now,
                    started_at=now - timedelta(minutes=5),
                )
            )
            session.add(
                Task(
                    id=tid,
                    task_type="demo.non_retryable_fail",
                    payload={"k": "v"},
                    priority=TaskPriority.HIGH.value,
                    status=TaskStatus.DEAD_LETTER.value,
                    max_retries=0,
                    current_attempt=1,
                    fencing_token=1,
                    lease_token=None,
                    base_backoff_seconds=1.0,
                    timeout_seconds=10,
                    created_at=now - timedelta(minutes=1),
                    updated_at=now - timedelta(seconds=30),
                )
            )
            session.add(
                DeadLetterTask(
                    task_id=tid,
                    task_type="demo.non_retryable_fail",
                    priority=TaskPriority.HIGH.value,
                    payload={"k": "v"},
                    failure_reason=FailureReason.NON_RETRYABLE_ERROR.value,
                    total_attempts=1,
                    replay_count=0,
                    dlq_status=DLQStatus.UNRESOLVED.value,
                    failed_at=now - timedelta(seconds=30),
                )
            )
            session.add(
                Task(
                    id=t_ok,
                    task_type="email.send",
                    payload={},
                    priority=TaskPriority.MEDIUM.value,
                    status=TaskStatus.SUCCEEDED.value,
                    max_retries=1,
                    current_attempt=1,
                    fencing_token=1,
                    lease_token=None,
                    base_backoff_seconds=1.0,
                    timeout_seconds=10,
                    enqueued_at=now - timedelta(seconds=20),
                    started_at=now - timedelta(seconds=18),
                    completed_at=now - timedelta(seconds=17),
                    created_at=now - timedelta(seconds=22),
                    updated_at=now - timedelta(seconds=17),
                )
            )
            session.add(
                TaskAttempt(
                    task_id=t_ok,
                    attempt_number=1,
                    worker_id=wid,
                    lease_token=uuid.uuid4(),
                    fencing_token=1,
                    status=AttemptStatus.SUCCEEDED.value,
                    started_at=now - timedelta(seconds=18),
                    finished_at=now - timedelta(seconds=17),
                    duration_ms=250,
                )
            )

        await hb.publish_heartbeat(
            wid,
            status=WorkerStatus.ACTIVE,
            active_tasks_count=0,
            max_concurrency=4,
            queues=(TaskPriority.HIGH,),
            ttl_seconds=20,
        )

        # Concurrent replay vs discard: exactly ONE wins, loser gets conflict.
        async def _replay() -> str:
            async with db.session_factory() as s:
                try:
                    await DeadLetterService(s, queue=queue).replay_task(tid, resolved_by="ops1")
                    return "replayed"
                except DLQReplayConflictError:
                    return "conflict"

        async def _discard() -> str:
            async with db.session_factory() as s:
                try:
                    await DeadLetterService(s, queue=queue).discard_task(tid, resolved_by="ops2")
                    return "discarded"
                except DLQDiscardConflictError:
                    return "conflict"

        outcomes = sorted(await asyncio.gather(_replay(), _discard()))
        assert "conflict" in outcomes
        assert outcomes.count("conflict") == 1

        # Verify native PG percentile_cont & bucket analytics.
        async with db.session_factory() as s:
            snap = await AnalyticsService(s).get_analytics(range_key="15m")
        assert snap.succeeded_attempts >= 1
        assert snap.p50_duration_ms is not None and snap.p95_duration_ms is not None
        assert snap.avg_queue_wait_ms is not None and snap.avg_queue_wait_ms >= 0
        assert len(snap.buckets) >= 1

        # Live Redis heartbeat merged in Workers API.
        app = create_app(
            cfg,
            db_manager=db,
            redis_manager=rm,
            task_queue=queue,
            heartbeat_store=hb,
            dashboard_auth=DashboardAuthService.from_settings(cfg),
        )
        async with (
            app.router.lifespan_context(app),
            AsyncClient(transport=ASGITransport(app=app), base_url="http://live") as client,
        ):
            w = (await client.get(f"/api/v1/workers/{wid}")).json()
            assert w["display_status"] == "IDLE"
            assert w["redis_heartbeat_present"] is True
            prom = (await client.get("/metrics")).text
            assert "dtq_broker_available 1.0" in prom
            assert "dtq_queue_depth" in prom
            assert str(tid) not in prom
    finally:
        await _cleanup_pg(db, [tid, t_ok], [wid])
