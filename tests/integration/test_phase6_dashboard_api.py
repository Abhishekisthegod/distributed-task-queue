"""Integration tests for Phase 6 dashboard, auth/RBAC, XSS, CSRF, SSE, and metrics."""

from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path

from httpx import ASGITransport, AsyncClient
from redis.exceptions import ConnectionError as RedisConnectionError

from dtq.api.main import create_app
from dtq.broker.queue import QueueDepths
from dtq.config import Settings
from dtq.dashboard.auth import DashboardAuthService
from dtq.dashboard.sessions import RedisSessionStore
from dtq.db.models import Base, DeadLetterTask, Task, TaskAttempt, TaskEvent, Worker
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
from tests.conftest import FakeRedisManager
from tests.unit.test_phase6_auth_sse_metrics import _FakeAsyncRedis

ADMIN_PW = "AdminSecret#2026"
VIEWER_PW = "ViewerSecret#2026"
API_KEY = "rest-api-key-phase6"
METRICS_KEY = "prom-scrape-token-phase6"


class _StubQueue:
    def __init__(self, *, fail: bool = False) -> None:
        self.fail = fail

    async def get_queue_depths(self) -> QueueDepths:
        if self.fail:
            raise RedisConnectionError("redis down")
        return QueueDepths(high=1, medium=2, low=0, delayed=1, inflight=0)

    async def enqueue(self, *_: object, **__: object) -> object:
        return type("R", (), {"inserted": True, "state": "queued"})()

    async def enqueue_delayed(self, *_: object, **__: object) -> object:
        return type("R", (), {"inserted": True, "state": "delayed"})()

    async def promote_task(self, *_: object, **__: object) -> object:
        return type("R", (), {"promoted": True, "state": "promoted"})()

    async def remove_queued(self, *_: object, **__: object) -> object:
        return type("R", (), {"removed": True, "reason": "removed"})()


def _make_settings(
    tmp_path: Path,
    *,
    auth_enabled: bool = False,
    metrics_auth_required: bool = False,
    rate_limit: int = 3,
) -> Settings:
    db_file = tmp_path / f"p6_{uuid.uuid4().hex[:6]}.db"
    return Settings(
        app_env="test",
        database_url=f"sqlite+aiosqlite:///{db_file.as_posix()}",
        auth_enabled=auth_enabled,
        api_key=API_KEY if auth_enabled else "",  # type: ignore[arg-type]
        dashboard_bootstrap_admin_username="ops-admin",
        dashboard_bootstrap_admin_password=ADMIN_PW,  # type: ignore[arg-type]
        dashboard_viewer_username="ops-viewer",
        dashboard_viewer_password=VIEWER_PW,  # type: ignore[arg-type]
        dashboard_login_rate_limit=rate_limit,
        dashboard_cookie_secure=False,
        metrics_auth_required=metrics_auth_required,
        metrics_api_key=METRICS_KEY if metrics_auth_required else "",  # type: ignore[arg-type]
        metrics_cache_ttl_seconds=0.1,
    )


async def _seed_fixtures(manager: DatabaseManager) -> dict[str, uuid.UUID]:
    now = datetime.now(UTC)
    t_xss = uuid.uuid4()
    t_dlq = uuid.uuid4()
    t_cancel = uuid.uuid4()
    lease_tok = uuid.uuid4()

    async with manager.session_factory() as session, session.begin():
        session.add(
            Worker(
                id="worker-ui-1",
                hostname="host-a",
                pid=101,
                status=WorkerStatus.ACTIVE.value,
                max_concurrency=4,
                active_tasks_count=1,
                queues=["HIGH", "MEDIUM"],
                tasks_succeeded=7,
                tasks_failed=1,
                last_heartbeat_at=now,
                started_at=now - timedelta(minutes=10),
            )
        )
        session.add(
            Task(
                id=t_xss,
                task_type="email.send",
                payload={"html": "<script>alert(1)</script>"},
                priority=TaskPriority.HIGH.value,
                status=TaskStatus.SUCCEEDED.value,
                max_retries=3,
                current_attempt=1,
                fencing_token=1,
                lease_token=None,
                base_backoff_seconds=1.0,
                timeout_seconds=30,
                enqueued_at=now - timedelta(seconds=10),
                started_at=now - timedelta(seconds=8),
                completed_at=now - timedelta(seconds=7),
                result={"msg": "<img src=x onerror=alert(2)>"},
                created_at=now - timedelta(seconds=12),
                updated_at=now - timedelta(seconds=7),
            )
        )
        session.add(
            TaskAttempt(
                task_id=t_xss,
                attempt_number=1,
                worker_id="worker-ui-1",
                lease_token=lease_tok,
                fencing_token=1,
                status=AttemptStatus.SUCCEEDED.value,
                started_at=now - timedelta(seconds=8),
                finished_at=now - timedelta(seconds=7),
                duration_ms=120,
                error_message="<script>bad</script>",
            )
        )
        session.add(
            TaskEvent(
                task_id=t_xss,
                event_type=TaskEventType.SUCCEEDED.value,
                worker_id="worker-ui-1",
                metadata_={"note": "<script>ev</script>"},
                created_at=now - timedelta(seconds=7),
            )
        )
        session.add(
            Task(
                id=t_dlq,
                task_type="demo.non_retryable_fail",
                payload={"x": 1},
                priority=TaskPriority.MEDIUM.value,
                status=TaskStatus.DEAD_LETTER.value,
                max_retries=0,
                current_attempt=1,
                fencing_token=1,
                lease_token=None,
                base_backoff_seconds=1.0,
                timeout_seconds=30,
                error_type="BoomError",
                error_message="<script>dlq_xss</script>",
                created_at=now - timedelta(minutes=2),
                updated_at=now - timedelta(minutes=1),
            )
        )
        session.add(
            DeadLetterTask(
                task_id=t_dlq,
                task_type="demo.non_retryable_fail",
                priority=TaskPriority.MEDIUM.value,
                payload={"x": 1},
                failure_reason=FailureReason.NON_RETRYABLE_ERROR.value,
                last_error_type="BoomError",
                last_error_message="<script>dlq_xss</script>",
                last_error_traceback="Traceback <script>tb</script>",
                total_attempts=1,
                replay_count=0,
                dlq_status=DLQStatus.UNRESOLVED.value,
                failed_at=now - timedelta(minutes=1),
            )
        )
        session.add(
            Task(
                id=t_cancel,
                task_type="email.send",
                payload={},
                priority=TaskPriority.LOW.value,
                status=TaskStatus.QUEUED.value,
                max_retries=2,
                current_attempt=0,
                fencing_token=0,
                lease_token=None,
                base_backoff_seconds=1.0,
                timeout_seconds=30,
                created_at=now - timedelta(seconds=5),
                updated_at=now - timedelta(seconds=5),
            )
        )
    return {"xss": t_xss, "dlq": t_dlq, "cancel": t_cancel, "lease_token": lease_tok}


async def _login(client: AsyncClient, username: str, password: str) -> str:
    r = await client.post(
        "/dashboard/login",
        data={"username": username, "password": password, "next": "/dashboard"},
        follow_redirects=False,
    )
    assert r.status_code == 303
    set_cookie = r.headers.get("set-cookie", "")
    assert "HttpOnly" in set_cookie
    assert "SameSite=lax" in set_cookie
    sess = (await client.get("/dashboard/session")).json()
    assert sess["authenticated"] is True
    return str(sess["csrf_token"])


async def test_dashboard_auth_rbac_csrf_xss_and_pages(tmp_path: Path) -> None:
    cfg = _make_settings(tmp_path, auth_enabled=True, metrics_auth_required=True)
    manager = DatabaseManager(cfg)
    async with manager.engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    ids = await _seed_fixtures(manager)
    fake_redis = _FakeAsyncRedis()
    store = RedisSessionStore(
        fake_redis,  # type: ignore[arg-type]
        key_prefix="p6",
        rate_limit_max_attempts=cfg.dashboard_login_rate_limit,
    )
    app = create_app(
        cfg,
        db_manager=manager,
        redis_manager=FakeRedisManager(ok=True),  # type: ignore[arg-type]
        task_queue=_StubQueue(),  # type: ignore[arg-type]
        session_store=store,
        dashboard_auth=DashboardAuthService.from_settings(cfg),
    )

    try:
        async with (
            app.router.lifespan_context(app),
            AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client,
        ):
            # Unauthenticated redirect to login & static vendor assets remain reachable.
            r_unauth = await client.get("/dashboard", follow_redirects=False)
            assert r_unauth.status_code == 303
            assert "/dashboard/login" in r_unauth.headers["location"]
            assert (await client.get("/static/vendor/htmx.min.js")).status_code == 200
            assert (await client.get("/static/vendor/chart.umd.min.js")).status_code == 200
            css_resp = await client.get("/static/css/dashboard.css")
            assert css_resp.status_code == 200
            assert "[hidden]" in css_resp.text and "display: none !important" in css_resp.text
            js_resp = await client.get("/static/js/dashboard.js")
            assert js_resp.status_code == 200
            assert "system.health_changed" in js_resp.text
            assert 'typeof payload.broker_available !== "boolean"' in js_resp.text

            # REST API still requires X-API-Key independently of dashboard login.
            assert (await client.get("/api/v1/workers")).status_code == 401
            assert (
                await client.get("/api/v1/workers", headers={"X-API-Key": API_KEY})
            ).status_code == 200
            assert (await client.get("/api/v1/events/stream?once=true")).status_code == 401
            assert (await client.get("/metrics")).status_code == 401
            assert (
                await client.get("/metrics", headers={"Authorization": f"Bearer {METRICS_KEY}"})
            ).status_code == 200

            # Open redirect rejected on login.
            r_redir = await client.post(
                "/dashboard/login",
                data={"username": "ops-admin", "password": ADMIN_PW, "next": "https://evil.com"},
                follow_redirects=False,
            )
            assert r_redir.status_code == 303 and r_redir.headers["location"] == "/dashboard"
            sess_info = (await client.get("/dashboard/session")).json()
            admin_csrf = sess_info["csrf_token"]
            assert "raw" not in json.dumps(sess_info).lower()

            # All 7 dashboard pages + HTMX partials render with CSP headers.
            for path in (
                "/dashboard",
                "/dashboard/tasks",
                f"/dashboard/tasks/{ids['xss']}",
                "/dashboard/workers",
                "/dashboard/analytics?range=1h",
                "/dashboard/dlq",
                "/dashboard/health",
                "/dashboard/partials/kpis",
                "/dashboard/partials/tasks-table",
                "/dashboard/partials/workers-grid",
                "/dashboard/partials/dlq-table",
            ):
                page = await client.get(path)
                assert page.status_code == 200, f"Failed page {path}: {page.status_code}"
                assert page.headers.get("X-Content-Type-Options") == "nosniff"
                assert page.headers.get("X-Frame-Options") == "DENY"
                if not path.startswith("/dashboard/partials"):
                    assert "script-src 'self'" in page.headers.get("Content-Security-Policy", "")
                assert str(ids["lease_token"]) not in page.text

            # XSS payloads are strictly escaped in Task Detail and DLQ HTML.
            detail_html = (await client.get(f"/dashboard/tasks/{ids['xss']}")).text
            assert "<script>alert(1)</script>" not in detail_html
            assert "&lt;script&gt;alert(1)&lt;/script&gt;" in detail_html
            assert "<img src=x onerror=alert(2)>" not in detail_html
            dlq_html = (await client.get("/dashboard/dlq")).text
            assert "<script>dlq_xss</script>" not in dlq_html
            assert "<script>tb</script>" not in dlq_html

            # CSRF enforced on mutations and logout.
            r_no_csrf = await client.post(
                f"/dashboard/actions/tasks/{ids['cancel']}/cancel",
                data={"reason": "no csrf"},
            )
            assert r_no_csrf.status_code == 403

            # Admin can cancel eligible task & access /metrics via session.
            assert (await client.get("/metrics")).status_code == 200
            r_cancel = await client.post(
                f"/dashboard/actions/tasks/{ids['cancel']}/cancel",
                data={"csrf_token": admin_csrf},
                follow_redirects=False,
            )
            assert r_cancel.status_code == 303

            # Admin SSE stream succeeds with session cookie and reports broker available.
            r_sse = await client.get("/api/v1/events/stream?once=true")
            assert r_sse.status_code == 200
            assert "event: snapshot" in r_sse.text
            assert '"broker_available":true' in r_sse.text
            assert '"historical_unhealthy_workers":0' in r_sse.text
            overview_ok_html = (await client.get("/dashboard")).text
            assert "Redis broker is unreachable." not in overview_ok_html
            assert (
                'id="broker-live-banner" class="banner banner-warning" hidden' in overview_ok_html
            )
            assert "Failed Attempts (1h)" in overview_ok_html
            kpi_html = (await client.get("/dashboard/partials/kpis")).text
            assert "Failed Attempts (1h)" in kpi_html
            assert "0 tasks" in kpi_html
            assert "Unhealthy: 0" in kpi_html

            # Logout invalidates session.
            r_out = await client.post(
                "/dashboard/logout",
                data={"csrf_token": admin_csrf},
                follow_redirects=False,
            )
            assert r_out.status_code == 303
            assert (await client.get("/dashboard/session")).json()["authenticated"] is False

            # Viewer can read all pages, CANNOT mutate, and CANNOT access Admin-only /metrics.
            viewer_csrf = await _login(client, "ops-viewer", VIEWER_PW)
            assert (await client.get("/dashboard")).status_code == 200
            assert (await client.get("/metrics")).status_code == 401
            assert (
                await client.post(
                    "/dashboard/actions/tasks",
                    data={
                        "task_type": "email.send",
                        "priority": "LOW",
                        "payload_json": "{}",
                        "csrf_token": viewer_csrf,
                    },
                )
            ).status_code == 403
            assert (
                await client.post(
                    f"/dashboard/actions/dlq/{ids['dlq']}/discard",
                    data={"csrf_token": viewer_csrf},
                )
            ).status_code == 403
            assert (
                await client.post(
                    f"/dashboard/actions/dlq/{ids['dlq']}/replay",
                    data={"csrf_token": viewer_csrf},
                )
            ).status_code == 403

            # Invalid logins trigger rate limiting (429).
            for _ in range(3):
                r_bad = await client.post(
                    "/dashboard/login",
                    data={"username": "brute", "password": "wrong"},
                )
                assert r_bad.status_code == 401
            r_rl = await client.post(
                "/dashboard/login",
                data={"username": "brute", "password": "wrong"},
            )
            assert r_rl.status_code == 429
    finally:
        await manager.close()


async def test_rest_workers_discard_metrics_and_broker_down_degradation(tmp_path: Path) -> None:
    cfg = _make_settings(tmp_path, auth_enabled=False, metrics_auth_required=False)
    manager = DatabaseManager(cfg)
    async with manager.engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    ids = await _seed_fixtures(manager)
    fake_redis = _FakeAsyncRedis()
    store = RedisSessionStore(fake_redis, key_prefix="p6d")  # type: ignore[arg-type]

    # Queue fails to simulate Redis broker outage while PG stays healthy.
    app = create_app(
        cfg,
        db_manager=manager,
        redis_manager=FakeRedisManager(ok=False, error="down"),  # type: ignore[arg-type]
        task_queue=_StubQueue(fail=True),  # type: ignore[arg-type]
        session_store=store,
        dashboard_auth=DashboardAuthService.from_settings(cfg),
    )

    try:
        async with (
            app.router.lifespan_context(app),
            AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client,
        ):
            # Workers API works & excludes lease_token.
            w_list = (await client.get("/api/v1/workers")).json()
            assert w_list["total"] == 1
            assert w_list["items"][0]["display_status"] == "ACTIVE"
            w_det = (await client.get("/api/v1/workers/worker-ui-1")).json()
            assert str(ids["lease_token"]) not in json.dumps(w_det)
            assert (await client.get("/api/v1/workers/missing")).status_code == 404

            # Discard endpoint works atomically and rejects duplicate/replayed conflicts.
            r_disc = await client.post(
                f"/api/v1/dead-letter-tasks/{ids['dlq']}/discard",
                json={"resolved_by": "ops", "notes": "known poison pill"},
            )
            assert r_disc.status_code == 200
            assert r_disc.json()["dlq_status"] == "DISCARDED"
            assert any(e["event_type"] == "DISCARDED" for e in r_disc.json()["events"])
            assert (
                await client.post(f"/api/v1/dead-letter-tasks/{ids['dlq']}/discard")
            ).status_code == 409
            assert (
                await client.post(f"/api/v1/dead-letter-tasks/{ids['dlq']}/replay")
            ).status_code == 409
            assert (
                await client.post(f"/api/v1/dead-letter-tasks/{uuid.uuid4()}/discard")
            ).status_code == 404

            # Broker down: summary & dashboard still return 200 without fabricating queue depths.
            summary = (await client.get("/api/v1/metrics/summary")).json()
            assert summary["db_available"] is True
            assert summary["broker_available"] is False
            assert summary["queue_depths"] is None
            assert summary["failed_attempts_1h"] == 0
            assert summary["failed_tasks_1h"] == 0
            assert summary["workers_tasks_failed"] == 1
            assert summary["active_workers"] == 1
            assert summary["unhealthy_workers"] == 0
            assert summary["historical_unhealthy_workers"] == 0

            await _login(client, "ops-admin", ADMIN_PW)
            health_html = (await client.get("/dashboard/health")).text
            assert "UNAVAILABLE" in health_html
            assert "Redis" in health_html
            overview_down_html = (await client.get("/dashboard")).text
            assert "Redis broker is unreachable." in overview_down_html
            assert (await client.get("/dashboard/workers")).status_code == 200
            r_sse_down = await client.get("/api/v1/events/stream?once=true")
            assert r_sse_down.status_code == 200
            assert '"broker_available":false' in r_sse_down.text

            # Prometheus endpoint still responds cleanly with low-cardinality labels.
            prom = await client.get("/metrics")
            assert prom.status_code == 200
            assert "dtq_broker_available 0.0" in prom.text
            assert str(ids["dlq"]) not in prom.text
    finally:
        await manager.close()
