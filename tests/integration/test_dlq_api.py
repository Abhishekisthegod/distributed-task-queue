"""API integration tests for Dead Letter Queue listing, detail, replay, and auth."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime

from httpx import ASGITransport, AsyncClient
from pydantic import SecretStr

from dtq.api.main import create_app
from dtq.config import Settings
from dtq.db.models import Task, TaskAttempt, TaskEvent
from dtq.db.repositories.dlq_repo import DeadLetterRepository
from dtq.db.session import DatabaseManager
from dtq.domain.enums import (
    AttemptStatus,
    DLQStatus,
    FailureReason,
    TaskEventType,
    TaskPriority,
    TaskStatus,
)
from tests.conftest import FakeRedisManager


async def _seed_dlq_task(
    db: DatabaseManager,
    *,
    task_type: str = "email.send",
    priority: TaskPriority = TaskPriority.HIGH,
    failure_reason: FailureReason = FailureReason.MAX_RETRIES_EXCEEDED,
    dlq_status: DLQStatus = DLQStatus.UNRESOLVED,
) -> uuid.UUID:
    now = datetime.now(UTC)
    async with db.session_factory() as session, session.begin():
        task = Task(
            task_type=task_type,
            payload={"to": "user@example.com"},
            priority=priority.value,
            status=TaskStatus.DEAD_LETTER.value,
            max_retries=2,
            retry_count=2,
            current_attempt=3,
            fencing_token=3,
            completed_at=now,
            error_type="RetryableTaskError",
            error_message="upstream 503",
        )
        session.add(task)
        await session.flush()
        task_id = task.id

        session.add(
            TaskAttempt(
                task_id=task_id,
                attempt_number=1,
                worker_id="w-1",
                lease_token=uuid.uuid4(),
                fencing_token=1,
                status=AttemptStatus.FAILED.value,
                started_at=now,
                finished_at=now,
                error_type="RetryableTaskError",
                error_message="attempt 1 fail",
                is_retryable=True,
            )
        )
        session.add(
            TaskEvent(
                task_id=task_id,
                event_type=TaskEventType.MOVED_TO_DLQ.value,
                metadata_={"failure_reason": failure_reason.value},
                created_at=now,
            )
        )
        dlq_repo = DeadLetterRepository(session)
        await dlq_repo.upsert_unresolved(
            task_id=task_id,
            task_type=task_type,
            priority=priority,
            payload={"to": "user@example.com"},
            failure_reason=failure_reason,
            last_error_type="RetryableTaskError",
            last_error_message="upstream 503",
            last_error_traceback="tb line",
            total_attempts=3,
            failed_at=now,
        )
        if dlq_status is DLQStatus.REPLAYED:
            await dlq_repo.mark_replayed_if_unresolved(task_id, resolved_by="ops")
    return task_id


async def test_dlq_list_filter_paginate_and_detail_hides_lease_token(
    test_settings: Settings,
    db_manager: DatabaseManager,
) -> None:
    t1 = await _seed_dlq_task(
        db_manager,
        task_type="email.send",
        priority=TaskPriority.HIGH,
        failure_reason=FailureReason.MAX_RETRIES_EXCEEDED,
    )
    await _seed_dlq_task(
        db_manager,
        task_type="webhook.deliver",
        priority=TaskPriority.LOW,
        failure_reason=FailureReason.NON_RETRYABLE_ERROR,
    )

    app = create_app(
        test_settings,
        db_manager=db_manager,
        redis_manager=FakeRedisManager(ok=True),  # type: ignore[arg-type]
    )
    async with (
        app.router.lifespan_context(app),
        AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client,
    ):
        r_all = await client.get("/api/v1/dead-letter-tasks?limit=1&offset=0")
        assert r_all.status_code == 200
        body = r_all.json()
        assert body["total"] == 2
        assert body["has_more"] is True
        assert len(body["items"]) == 1

        r_filt = await client.get(
            "/api/v1/dead-letter-tasks?task_type=email.send&failure_reason=MAX_RETRIES_EXCEEDED"
        )
        assert r_filt.status_code == 200
        filt_body = r_filt.json()
        assert filt_body["total"] == 1
        assert filt_body["items"][0]["task_id"] == str(t1)

        r_detail = await client.get(f"/api/v1/dead-letter-tasks/{t1}")
        assert r_detail.status_code == 200
        detail = r_detail.json()
        assert detail["task_id"] == str(t1)
        assert detail["total_attempts"] == 3
        assert len(detail["attempts"]) == 1
        assert "lease_token" not in detail["task"]
        assert "lease_token" not in detail["attempts"][0]
        assert len(detail["events"]) == 1

        r_missing = await client.get(f"/api/v1/dead-letter-tasks/{uuid.uuid4()}")
        assert r_missing.status_code == 404


async def test_dlq_replay_preserves_history_resets_retry_count_and_rejects_duplicate(
    test_settings: Settings,
    db_manager: DatabaseManager,
) -> None:
    tid = await _seed_dlq_task(db_manager)
    app = create_app(
        test_settings,
        db_manager=db_manager,
        redis_manager=FakeRedisManager(ok=True),  # type: ignore[arg-type]
    )
    async with (
        app.router.lifespan_context(app),
        AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client,
    ):
        r1 = await client.post(
            f"/api/v1/dead-letter-tasks/{tid}/replay",
            json={"resolved_by": "sre", "notes": "fixed downstream"},
        )
        assert r1.status_code == 200
        data = r1.json()
        assert data["dlq_status"] == "REPLAYED"
        assert data["replay_count"] == 1
        assert data["resolved_by"] == "sre"
        assert data["task"]["status"] == "QUEUED"
        assert data["task"]["retry_count"] == 0
        assert data["task"]["current_attempt"] == 3
        assert len(data["attempts"]) == 1
        assert any(e["event_type"] == "REPLAYED" for e in data["events"])

        # Second replay must conflict with 409.
        r2 = await client.post(f"/api/v1/dead-letter-tasks/{tid}/replay")
        assert r2.status_code == 409

        # Replay of missing entry returns 404.
        r3 = await client.post(f"/api/v1/dead-letter-tasks/{uuid.uuid4()}/replay")
        assert r3.status_code == 404


async def test_dlq_endpoints_respect_optional_api_key_auth(
    test_settings: Settings,
    db_manager: DatabaseManager,
) -> None:
    auth_settings = test_settings.model_copy(
        update={"auth_enabled": True, "api_key": SecretStr("secret-phase5")}
    )
    app = create_app(
        auth_settings,
        db_manager=db_manager,
        redis_manager=FakeRedisManager(ok=True),  # type: ignore[arg-type]
    )
    async with (
        app.router.lifespan_context(app),
        AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client,
    ):
        assert (await client.get("/api/v1/dead-letter-tasks")).status_code == 401
        ok = await client.get(
            "/api/v1/dead-letter-tasks",
            headers={"X-API-Key": "secret-phase5"},
        )
        assert ok.status_code == 200
