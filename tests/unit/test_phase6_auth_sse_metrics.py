"""Unit tests for Phase 6 auth, Redis sessions, safe SSE cursor, metrics, and sanitization."""

from __future__ import annotations

import asyncio
import time
import uuid
from datetime import UTC, datetime
from pathlib import Path

import pytest
from pydantic import ValidationError
from redis.exceptions import ConnectionError as RedisConnectionError
from sqlalchemy import event

from dtq.broker.queue import QueueDepths
from dtq.config import Settings
from dtq.dashboard.auth import DashboardAuthService, hash_password, verify_password
from dtq.dashboard.events import map_event_category, sanitize_mapping, serialize_task_event
from dtq.dashboard.schemas import DashboardRole
from dtq.dashboard.sessions import (
    RedisSessionStore,
    SessionStoreUnavailableError,
    digest_token,
    verify_csrf_token,
)
from dtq.dashboard.sse import SafeEventCursor, SSEConnectionLimiter, format_sse_message
from dtq.db.models import Base, Task, TaskEvent
from dtq.db.session import DatabaseManager
from dtq.domain.enums import TaskEventType, TaskPriority, TaskStatus
from dtq.observability.metrics import DTQMetricsRegistry
from dtq.services.metrics_service import MetricsService


class _FakeAsyncPipeline:
    def __init__(self, store: _FakeAsyncRedis) -> None:
        self._store = store
        self._ops: list[tuple[str, tuple[object, ...]]] = []

    async def __aenter__(self) -> _FakeAsyncPipeline:
        return self

    async def __aexit__(self, *_: object) -> None:
        return None

    def incr(self, key: str) -> None:
        self._ops.append(("incr", (key,)))

    def expire(self, key: str, ttl: int, nx: bool = False) -> None:
        self._ops.append(("expire", (key, ttl, nx)))

    async def execute(self) -> list[object]:
        out: list[object] = []
        for op, args in self._ops:
            if op == "incr":
                k = str(args[0])
                v = int(self._store.data.get(k, "0")) + 1
                self._store.data[k] = str(v)
                out.append(v)
            elif op == "expire":
                out.append(True)
        return out


class _FakeAsyncRedis:
    def __init__(self, *, fail: bool = False) -> None:
        self.data: dict[str, str] = {}
        self.fail = fail

    async def set(self, key: str, value: str, ex: int | None = None) -> None:
        if self.fail:
            raise RedisConnectionError("redis down")
        self.data[key] = value

    async def get(self, key: str) -> str | None:
        if self.fail:
            raise RedisConnectionError("redis down")
        return self.data.get(key)

    async def delete(self, key: str) -> int:
        if self.fail:
            raise RedisConnectionError("redis down")
        return 1 if self.data.pop(key, None) is not None else 0

    def pipeline(self, transaction: bool = True) -> _FakeAsyncPipeline:
        if self.fail:
            raise RedisConnectionError("redis down")
        return _FakeAsyncPipeline(self)


def test_argon2id_hashing_and_bootstrap_validation() -> None:
    pw = "CorrectHorseBatteryStaple!99"
    hashed = hash_password(pw)
    assert hashed.startswith("$argon2id$")
    assert hashed != pw
    assert verify_password(hashed, pw) is True
    assert verify_password(hashed, "wrong") is False
    assert verify_password("", pw) is False

    # Unconfigured auth has zero default accounts.
    empty_cfg = Settings(_env_file=None, app_env="test", auth_enabled=False)
    empty_auth = DashboardAuthService.from_settings(empty_cfg)
    assert empty_auth.is_configured is False
    assert empty_auth.authenticate("admin", "admin") is None

    # Pre-hashed non-Argon2id string rejected.
    bad_hash_cfg = Settings(
        _env_file=None,
        app_env="test",
        dashboard_bootstrap_admin_username="admin",
        dashboard_bootstrap_admin_password_hash="$2b$12$notargon2",
    )
    with pytest.raises(ValueError, match="Argon2id"):
        DashboardAuthService.from_settings(bad_hash_cfg)

    # Settings invariants reject incomplete or colliding bootstrap credentials.
    with pytest.raises(ValidationError):
        Settings(_env_file=None, app_env="test", dashboard_bootstrap_admin_username="admin")
    with pytest.raises(ValidationError):
        Settings(
            _env_file=None,
            app_env="test",
            dashboard_bootstrap_admin_username="same",
            dashboard_bootstrap_admin_password="pw1",  # type: ignore[arg-type]
            dashboard_viewer_username="same",
            dashboard_viewer_password="pw2",  # type: ignore[arg-type]
        )

    # Production defaults require Secure cookies and /metrics auth.
    prod_cfg = Settings(_env_file=None, app_env="production", auth_enabled=False)
    assert prod_cfg.effective_dashboard_cookie_secure is True
    assert prod_cfg.effective_metrics_auth_required is True
    dev_cfg = Settings(_env_file=None, app_env="development", auth_enabled=False)
    assert dev_cfg.effective_dashboard_cookie_secure is False
    assert dev_cfg.effective_metrics_auth_required is False


async def test_session_store_ttl_csrf_rate_limit_and_fail_closed() -> None:
    redis = _FakeAsyncRedis()
    store = RedisSessionStore(
        redis,  # type: ignore[arg-type]
        key_prefix="testdtq",
        session_ttl_seconds=60,
        rate_limit_max_attempts=2,
        rate_limit_window_seconds=300,
    )
    raw_token, _sess = await store.create_session(username="alice", role=DashboardRole.ADMIN)
    # Raw token must NEVER appear as a Redis key.
    assert all(raw_token not in k for k in redis.data)
    assert any(digest_token(raw_token) in k for k in redis.data)

    loaded = await store.get_session(raw_token)
    assert loaded is not None and loaded.username == "alice" and loaded.is_admin is True
    assert verify_csrf_token(loaded, loaded.csrf_token) is True
    assert verify_csrf_token(loaded, "bad-token") is False

    # Logout invalidates session.
    await store.delete_session(raw_token)
    assert await store.get_session(raw_token) is None

    # Rate limiting enforces threshold and resets on clear.
    assert await store.is_rate_limited("127.0.0.1:alice") is False
    assert await store.record_failed_login("127.0.0.1:alice") == 1
    assert await store.is_rate_limited("127.0.0.1:alice") is False
    assert await store.record_failed_login("127.0.0.1:alice") == 2
    assert await store.is_rate_limited("127.0.0.1:alice") is True
    await store.clear_failed_logins("127.0.0.1:alice")
    assert await store.is_rate_limited("127.0.0.1:alice") is False

    # Redis outage must fail closed.
    redis.fail = True
    with pytest.raises(SessionStoreUnavailableError):
        await store.create_session(username="alice", role=DashboardRole.ADMIN)
    with pytest.raises(SessionStoreUnavailableError):
        await store.get_session(raw_token)
    with pytest.raises(SessionStoreUnavailableError):
        await store.is_rate_limited("127.0.0.1:alice")


async def test_safe_event_cursor_recovers_out_of_order_commits_and_dedups(tmp_path: Path) -> None:
    db_file = tmp_path / "sse_cursor.db"
    cfg = Settings(
        _env_file=None,
        app_env="test",
        database_url=f"sqlite+aiosqlite:///{db_file.as_posix()}",
        auth_enabled=False,
    )
    manager = DatabaseManager(cfg)
    async with manager.engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    tid = uuid.uuid4()
    now = datetime.now(UTC)

    try:
        async with manager.session_factory() as session, session.begin():
            session.add(
                Task(
                    id=tid,
                    task_type="demo.job",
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
            # Simulate event id=10 and id=12 committed while id=11 is still in-flight!
            session.add(
                TaskEvent(
                    id=10,
                    task_id=tid,
                    event_type=TaskEventType.CREATED.value,
                    created_at=now,
                )
            )
            session.add(
                TaskEvent(
                    id=12,
                    task_id=tid,
                    event_type=TaskEventType.STARTED.value,
                    created_at=now,
                )
            )

        cursor = SafeEventCursor(high_id=9, lookback_ids=50, gap_ttl_seconds=60.0)
        async with manager.session_factory() as session:
            first_batch = await cursor.poll(session)
        assert [r.id for r in first_batch] == [10, 12]
        assert cursor.pending_gap_count == 1  # id=11 tracked!

        # Now late transaction id=11 commits AFTER id=12 was already delivered.
        async with manager.session_factory() as session, session.begin():
            session.add(
                TaskEvent(
                    id=11,
                    task_id=tid,
                    event_type=TaskEventType.ENQUEUED.value,
                    created_at=now,
                )
            )

        async with manager.session_factory() as session:
            second_batch = await cursor.poll(session)
            third_batch = await cursor.poll(session)
        assert [r.id for r in second_batch] == [11]
        assert third_batch == []  # Zero duplicates!
        assert cursor.pending_gap_count == 0

        # Rolled-back gap IDs expire cleanly after TTL.
        expiring = SafeEventCursor(high_id=0, lookback_ids=10, gap_ttl_seconds=0.05)
        async with manager.session_factory() as session:
            await expiring.poll(session)
        assert expiring.pending_gap_count > 0
        await asyncio.sleep(0.08)
        async with manager.session_factory() as session:
            await expiring.poll(session)
        assert expiring.pending_gap_count == 0

        # Reconnect with Last-Event-ID=12 still recovers recent overlapping id=11.
        rc = SafeEventCursor(
            high_id=12,
            lookback_ids=10,
            gap_ttl_seconds=60.0,
            reconnected_from_last_id=12,
        )
        async with manager.session_factory() as session:
            rec = await rc.poll(session)
        assert 11 in [r.id for r in rec]
        assert 12 not in [r.id for r in rec]
    finally:
        await manager.close()


async def test_sse_limiter_and_sanitization() -> None:
    limiter = SSEConnectionLimiter(max_connections=2)
    assert await limiter.try_acquire() is True
    assert await limiter.try_acquire() is True
    assert await limiter.try_acquire() is False
    await limiter.release()
    assert limiter.active_connections == 1
    limiter.signal_shutdown()
    assert await limiter.try_acquire() is False

    frame = format_sse_message(event="task.created", data={"ok": True}, event_id=42)
    assert "id: 42\n" in frame and "event: task.created\n" in frame

    sanitized = sanitize_mapping(
        {
            "normal": "hello",
            "api_key": "secret123",
            "nested": {"lease_token": "tok-abc", "password": "pw", "ok": 1},
        }
    )
    assert sanitized["normal"] == "hello"
    assert sanitized["api_key"] == "[redacted]"
    assert sanitized["nested"]["lease_token"] == "[redacted]"
    assert sanitized["nested"]["password"] == "[redacted]"
    assert sanitized["nested"]["ok"] == 1
    assert map_event_category("MOVED_TO_DLQ") == "task.dead_lettered"

    ev = TaskEvent(
        id=1,
        task_id=uuid.uuid4(),
        event_type=TaskEventType.FAILED.value,
        worker_id="w1",
        metadata_={"token": "must-hide", "attempt": 2},
        created_at=datetime.now(UTC),
    )
    ser = serialize_task_event(ev)
    assert ser["metadata"]["token"] == "[redacted]"
    assert ser["metadata"]["attempt"] == 2


async def test_metrics_caching_graceful_redis_failure_and_low_cardinality(tmp_path: Path) -> None:
    db_file = tmp_path / "metrics.db"
    cfg = Settings(
        _env_file=None,
        app_env="test",
        database_url=f"sqlite+aiosqlite:///{db_file.as_posix()}",
        auth_enabled=False,
    )
    manager = DatabaseManager(cfg)

    @event.listens_for(manager.engine.sync_engine, "connect")
    def _fk(dbapi_conn: object, _rec: object) -> None:
        cur = dbapi_conn.cursor()  # type: ignore[attr-defined]
        cur.execute("PRAGMA foreign_keys=ON")
        cur.close()

    async with manager.engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    class _CountingQueue:
        def __init__(self, *, fail: bool = False) -> None:
            self.calls = 0
            self.fail = fail

        async def get_queue_depths(self) -> QueueDepths:
            self.calls += 1
            if self.fail:
                raise RedisConnectionError("broker down")
            return QueueDepths(high=2, medium=3, low=1, delayed=0, inflight=1)

    try:
        q = _CountingQueue(fail=False)
        reg = DTQMetricsRegistry()
        reg.record_http_request(
            method="GET",
            route_template="/api/v1/tasks/{task_id}",
            status_code=200,
            duration_seconds=0.015,
        )
        svc = MetricsService(
            db=manager,
            queue=q,  # type: ignore[arg-type]
            heartbeat_store=None,
            registry=reg,
            cache_ttl_seconds=10.0,
        )
        s1 = await svc.get_summary()
        s2 = await svc.get_summary()
        assert q.calls == 1  # Served from TTL cache.
        assert s1.broker_available is True and s2.queue_depths == s1.queue_depths

        rendered = reg.render().decode("utf-8")
        assert "dtq_http_requests_total" in rendered
        assert 'route="/api/v1/tasks/{task_id}"' in rendered
        assert "dtq_queue_depth" in rendered
        assert "dtq_broker_available 1.0" in rendered

        # Redis failure degrades cleanly without fabricating 0 queue depths.
        q_down = _CountingQueue(fail=True)
        svc_down = MetricsService(
            db=manager,
            queue=q_down,  # type: ignore[arg-type]
            heartbeat_store=None,
            registry=DTQMetricsRegistry(),
            cache_ttl_seconds=1.0,
        )
        sd = await svc_down.get_summary(force_refresh=True)
        assert sd.broker_available is False
        assert sd.db_available is True
        assert sd.queue_depths is None
        rendered_down = svc_down.registry.render().decode("utf-8")
        assert "dtq_broker_available 0.0" in rendered_down
        assert "NaN" in rendered_down

        # Record start timestamp sanity.
        assert time.time() > 0
    finally:
        await manager.close()
