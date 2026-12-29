"""Integration tests for Phase 2 Core Task Management REST APIs (SQLite)."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta, timezone

import pytest
from httpx import ASGITransport, AsyncClient
from pydantic import SecretStr
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from dtq.api.main import create_app
from dtq.api.schemas.task import TaskCreateRequest
from dtq.config import Settings
from dtq.db.models import Task, TaskEvent
from dtq.db.repositories.event_repo import TaskEventRepository
from dtq.db.session import DatabaseManager
from dtq.domain.enums import TaskEventType, TaskPriority, TaskStatus
from dtq.services.task_service import TaskService
from tests.conftest import FakeRedisManager


def _make_app(settings: Settings, db_manager: DatabaseManager):  # type: ignore[no-untyped-def]
    return create_app(
        settings,
        db_manager=db_manager,
        redis_manager=FakeRedisManager(ok=True),  # type: ignore[arg-type]
    )


async def test_create_retrieve_and_persist_task_with_created_event(
    test_settings: Settings,
    db_manager: DatabaseManager,
) -> None:
    app = _make_app(test_settings, db_manager)
    async with (
        app.router.lifespan_context(app),
        AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client,
    ):
        resp = await client.post(
            "/api/v1/tasks",
            headers={"X-Request-ID": "req-create-1"},
            json={
                "task_type": "email.send",
                "payload": {"to": "alice@example.com"},
                "priority": "HIGH",
            },
        )
        assert resp.status_code == 202
        assert "X-Idempotent-Replay" not in resp.headers
        data = resp.json()
        assert data["task_type"] == "email.send"
        assert data["payload"] == {"to": "alice@example.com"}
        assert data["priority"] == "HIGH"
        assert data["status"] == "PENDING"
        assert data["enqueued_at"] is None
        assert data["correlation_id"] == "req-create-1"
        assert "lease_token" not in data
        assert "request_hash" not in data

        task_id = data["id"]
        detail_resp = await client.get(f"/api/v1/tasks/{task_id}")
        assert detail_resp.status_code == 200
        detail = detail_resp.json()
        assert detail["id"] == task_id
        assert "lease_token" not in detail
        assert len(detail["events"]) == 1
        assert detail["events"][0]["event_type"] == "CREATED"
        assert detail["events"][0]["metadata"]["priority"] == "HIGH"


async def test_create_task_accepts_past_scheduled_at_and_normalizes_utc(
    test_settings: Settings,
    db_manager: DatabaseManager,
) -> None:
    app = _make_app(test_settings, db_manager)
    past_ist = (datetime.now(timezone(timedelta(hours=5, minutes=30))) - timedelta(hours=2))
    expected_utc = past_ist.astimezone(UTC)

    async with (
        app.router.lifespan_context(app),
        AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client,
    ):
        resp = await client.post(
            "/api/v1/tasks",
            json={
                "task_type": "report.generate",
                "scheduled_at": past_ist.isoformat(),
            },
        )
        assert resp.status_code == 202
        body = resp.json()
        parsed = datetime.fromisoformat(body["scheduled_at"].replace("Z", "+00:00"))
        assert parsed == expected_utc
        assert body["next_run_at"] == body["scheduled_at"]


async def test_create_task_validation_errors(
    test_settings: Settings,
    db_manager: DatabaseManager,
) -> None:
    app = _make_app(test_settings, db_manager)
    async with (
        app.router.lifespan_context(app),
        AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client,
    ):
        # Invalid priority
        r1 = await client.post(
            "/api/v1/tasks",
            json={"task_type": "a", "priority": "CRITICAL"},
        )
        assert r1.status_code == 422

        # Non-object payload
        r2 = await client.post(
            "/api/v1/tasks",
            json={"task_type": "a", "payload": ["not", "a", "dict"]},
        )
        assert r2.status_code == 422

        # Naive scheduled_at
        r3 = await client.post(
            "/api/v1/tasks",
            json={"task_type": "a", "scheduled_at": "2026-12-29T10:00:00"},
        )
        assert r3.status_code == 422

        # Unknown extra field
        r4 = await client.post(
            "/api/v1/tasks",
            json={"task_type": "a", "status": "SUCCEEDED"},
        )
        assert r4.status_code == 422


async def test_get_nonexistent_task_returns_404(
    test_settings: Settings,
    db_manager: DatabaseManager,
) -> None:
    app = _make_app(test_settings, db_manager)
    async with (
        app.router.lifespan_context(app),
        AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client,
    ):
        resp = await client.get(f"/api/v1/tasks/{uuid.uuid4()}")
        assert resp.status_code == 404


async def test_idempotent_submission_replay_and_conflict(
    test_settings: Settings,
    db_manager: DatabaseManager,
    db_session: AsyncSession,
) -> None:
    app = _make_app(test_settings, db_manager)
    async with (
        app.router.lifespan_context(app),
        AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client,
    ):
        first = await client.post(
            "/api/v1/tasks",
            json={
                "task_type": "email.send",
                "payload": {"a": 1, "b": 2},
                "priority": "MEDIUM",
                "idempotency_key": "idem-key-1",
            },
        )
        assert first.status_code == 202
        task_id = first.json()["id"]

        # Equivalent request (different JSON key order) -> 200 replay
        replay = await client.post(
            "/api/v1/tasks",
            json={
                "task_type": "email.send",
                "payload": {"b": 2, "a": 1},
                "priority": "MEDIUM",
                "idempotency_key": "idem-key-1",
            },
        )
        assert replay.status_code == 200
        assert replay.headers["X-Idempotent-Replay"] == "true"
        assert replay.json()["id"] == task_id

        # Different payload with same key -> 409 Conflict
        conflict = await client.post(
            "/api/v1/tasks",
            json={
                "task_type": "email.send",
                "payload": {"a": 1, "b": 999},
                "priority": "MEDIUM",
                "idempotency_key": "idem-key-1",
            },
        )
        assert conflict.status_code == 409
        assert conflict.json()["existing_task_id"] == task_id

    # Verify only 1 task and 1 CREATED event exist in DB
    tasks = (await db_session.execute(select(Task))).scalars().all()
    events = (await db_session.execute(select(TaskEvent))).scalars().all()
    assert len(tasks) == 1
    assert len(events) == 1
    assert events[0].event_type == TaskEventType.CREATED.value


async def test_legacy_row_without_request_hash_supports_idempotency_check(
    test_settings: Settings,
    db_manager: DatabaseManager,
    db_session: AsyncSession,
) -> None:
    legacy = Task(
        task_type="email.send",
        payload={"to": "legacy@example.com"},
        priority=TaskPriority.LOW.value,
        idempotency_key="legacy-idem-1",
        request_hash=None,
        max_retries=test_settings.default_max_retries,
        base_backoff_seconds=test_settings.default_base_backoff_seconds,
        timeout_seconds=test_settings.default_task_timeout_seconds,
    )
    db_session.add(legacy)
    await db_session.commit()

    app = _make_app(test_settings, db_manager)
    async with (
        app.router.lifespan_context(app),
        AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client,
    ):
        ok = await client.post(
            "/api/v1/tasks",
            json={
                "task_type": "email.send",
                "payload": {"to": "legacy@example.com"},
                "priority": "LOW",
                "idempotency_key": "legacy-idem-1",
            },
        )
        assert ok.status_code == 200
        assert ok.json()["id"] == str(legacy.id)

        bad = await client.post(
            "/api/v1/tasks",
            json={
                "task_type": "email.send",
                "payload": {"to": "different@example.com"},
                "priority": "LOW",
                "idempotency_key": "legacy-idem-1",
            },
        )
        assert bad.status_code == 409


async def test_list_tasks_pagination_and_filtering(
    test_settings: Settings,
    db_manager: DatabaseManager,
    db_session: AsyncSession,
) -> None:
    now = datetime.now(UTC)
    db_session.add_all(
        [
            Task(
                task_type="email.send",
                payload={"i": 1},
                priority=TaskPriority.HIGH.value,
                status=TaskStatus.PENDING.value,
                created_at=now - timedelta(seconds=3),
            ),
            Task(
                task_type="email.send",
                payload={"i": 2},
                priority=TaskPriority.LOW.value,
                status=TaskStatus.QUEUED.value,
                created_at=now - timedelta(seconds=2),
            ),
            Task(
                task_type="report.build",
                payload={"i": 3},
                priority=TaskPriority.HIGH.value,
                status=TaskStatus.SUCCEEDED.value,
                created_at=now - timedelta(seconds=1),
            ),
            Task(
                task_type="email.send",
                payload={"i": 4},
                priority=TaskPriority.HIGH.value,
                status=TaskStatus.PENDING.value,
                created_at=now,
            ),
        ]
    )
    await db_session.commit()

    app = _make_app(test_settings, db_manager)
    async with (
        app.router.lifespan_context(app),
        AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client,
    ):
        # Invalid pagination rejected
        assert (await client.get("/api/v1/tasks?limit=0")).status_code == 422
        assert (await client.get("/api/v1/tasks?limit=101")).status_code == 422
        assert (await client.get("/api/v1/tasks?offset=-1")).status_code == 422

        # Page 1 (desc)
        p1 = await client.get("/api/v1/tasks?limit=2&offset=0&order=desc")
        assert p1.status_code == 200
        b1 = p1.json()
        assert b1["total"] == 4
        assert b1["has_more"] is True
        assert [item["payload"]["i"] for item in b1["items"]] == [4, 3]

        # Page 2 (desc)
        p2 = await client.get("/api/v1/tasks?limit=2&offset=2&order=desc")
        b2 = p2.json()
        assert b2["total"] == 4
        assert b2["has_more"] is False
        assert [item["payload"]["i"] for item in b2["items"]] == [2, 1]

        # Filter by status + priority + task_type
        filtered = await client.get(
            "/api/v1/tasks?status=PENDING&priority=HIGH&task_type=email.send&order=asc"
        )
        fb = filtered.json()
        assert fb["total"] == 2
        assert fb["has_more"] is False
        assert [item["payload"]["i"] for item in fb["items"]] == [1, 4]


@pytest.mark.parametrize(
    "initial_status",
    [TaskStatus.PENDING, TaskStatus.QUEUED, TaskStatus.RETRYING],
)
async def test_valid_cancellation_records_event(
    test_settings: Settings,
    db_manager: DatabaseManager,
    db_session: AsyncSession,
    initial_status: TaskStatus,
) -> None:
    task = Task(
        task_type="email.send",
        payload={},
        priority=TaskPriority.MEDIUM.value,
        status=initial_status.value,
    )
    db_session.add(task)
    await db_session.commit()

    app = _make_app(test_settings, db_manager)
    async with (
        app.router.lifespan_context(app),
        AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client,
    ):
        resp = await client.post(
            f"/api/v1/tasks/{task.id}/cancel",
            json={"reason": "No longer needed"},
        )
        assert resp.status_code == 200
        body = resp.json()
        assert body["status"] == "CANCELLED"
        assert body["completed_at"] is not None
        assert len(body["events"]) == 1
        assert body["events"][0]["event_type"] == "CANCELLED"
        assert body["events"][0]["metadata"] == {
            "previous_status": initial_status.value,
            "reason": "No longer needed",
        }


@pytest.mark.parametrize(
    ("initial_status", "with_lease"),
    [
        (TaskStatus.SUCCEEDED, False),
        (TaskStatus.DEAD_LETTER, False),
        (TaskStatus.CANCELLED, False),
        (TaskStatus.RUNNING, True),
        (TaskStatus.QUEUED, True),  # Unexpected active lease blocks direct cancel
    ],
)
async def test_invalid_cancellation_returns_409_without_mutation(
    test_settings: Settings,
    db_manager: DatabaseManager,
    db_session: AsyncSession,
    initial_status: TaskStatus,
    with_lease: bool,
) -> None:
    lease = uuid.uuid4() if with_lease else None
    task = Task(
        task_type="email.send",
        payload={},
        priority=TaskPriority.MEDIUM.value,
        status=initial_status.value,
        lease_token=lease,
    )
    db_session.add(task)
    await db_session.commit()

    app = _make_app(test_settings, db_manager)
    async with (
        app.router.lifespan_context(app),
        AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client,
    ):
        resp = await client.post(f"/api/v1/tasks/{task.id}/cancel")
        assert resp.status_code == 409

    await db_session.refresh(task)
    assert task.status == initial_status.value
    assert task.lease_token == lease
    events = (await db_session.execute(select(TaskEvent))).scalars().all()
    assert events == []


async def test_cancel_nonexistent_task_returns_404(
    test_settings: Settings,
    db_manager: DatabaseManager,
) -> None:
    app = _make_app(test_settings, db_manager)
    async with (
        app.router.lifespan_context(app),
        AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client,
    ):
        resp = await client.post(f"/api/v1/tasks/{uuid.uuid4()}/cancel")
        assert resp.status_code == 404


async def test_transaction_rollback_when_event_insert_fails(
    test_settings: Settings,
    db_manager: DatabaseManager,
    db_session: AsyncSession,
) -> None:
    class FailingEventRepo(TaskEventRepository):
        async def append(self, **kwargs):  # type: ignore[no-untyped-def, override]
            raise RuntimeError("Simulated event persistence failure")

    service = TaskService(
        db_session,
        test_settings,
        event_repo=FailingEventRepo(db_session),
    )
    with pytest.raises(RuntimeError, match="Simulated event persistence failure"):
        await service.create_task(TaskCreateRequest(task_type="email.send", payload={"x": 1}))

    # Verify rollback left zero orphan tasks or events
    async with db_manager.session_factory() as verify_session:
        assert (await verify_session.execute(select(Task))).scalars().all() == []
        assert (await verify_session.execute(select(TaskEvent))).scalars().all() == []


async def test_tasks_endpoints_respect_optional_api_key_auth(
    test_settings: Settings,
    db_manager: DatabaseManager,
) -> None:
    auth_settings = test_settings.model_copy(
        update={"auth_enabled": True, "api_key": SecretStr("secret-task-key")}
    )
    app = _make_app(auth_settings, db_manager)
    async with (
        app.router.lifespan_context(app),
        AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client,
    ):
        assert (await client.get("/api/v1/tasks")).status_code == 401
        assert (
            await client.post("/api/v1/tasks", json={"task_type": "email.send"})
        ).status_code == 401
        assert (
            await client.get("/api/v1/tasks", headers={"X-API-Key": "wrong"})
        ).status_code == 401

        created = await client.post(
            "/api/v1/tasks",
            headers={"X-API-Key": "secret-task-key"},
            json={"task_type": "email.send"},
        )
        assert created.status_code == 202

        listed = await client.get(
            "/api/v1/tasks",
            headers={"X-API-Key": "secret-task-key"},
        )
        assert listed.status_code == 200
        assert listed.json()["total"] == 1
