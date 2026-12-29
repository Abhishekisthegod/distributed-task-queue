"""Real PostgreSQL 16 concurrency tests using independent DB sessions.

Run explicitly against Docker Compose PostgreSQL by setting TEST_POSTGRES_URL:
    $env:TEST_POSTGRES_URL="postgresql+asyncpg://dtq:dtq_dev_password@localhost:5432/dtq"
    pytest tests/integration/test_postgres_concurrency.py -v
"""

from __future__ import annotations

import asyncio
import os
import uuid
from collections.abc import AsyncIterator

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import delete, select

from dtq.api.main import create_app
from dtq.config import Settings
from dtq.db.models import Task, TaskEvent
from dtq.db.session import DatabaseManager
from dtq.domain.enums import TaskEventType
from tests.conftest import FakeRedisManager

POSTGRES_URL = os.getenv("TEST_POSTGRES_URL")

pytestmark = pytest.mark.skipif(
    not POSTGRES_URL,
    reason="TEST_POSTGRES_URL is not set; skipping live PostgreSQL concurrency suite.",
)


@pytest.fixture
async def pg_db_manager() -> AsyncIterator[tuple[Settings, DatabaseManager]]:
    assert POSTGRES_URL is not None
    settings = Settings(
        app_env="test",
        database_url=POSTGRES_URL,
        db_pool_size=15,
        db_max_overflow=10,
        auth_enabled=False,
    )
    manager = DatabaseManager(settings)
    try:
        yield settings, manager
    finally:
        await manager.close()


async def test_postgres_concurrent_duplicate_submissions_create_single_task(
    pg_db_manager: tuple[Settings, DatabaseManager],
) -> None:
    settings, manager = pg_db_manager
    idem_key = f"pg-concurrent-dup-{uuid.uuid4()}"
    app = create_app(
        settings,
        db_manager=manager,
        redis_manager=FakeRedisManager(ok=True),  # type: ignore[arg-type]
    )

    try:
        async with (
            app.router.lifespan_context(app),
            AsyncClient(
                transport=ASGITransport(app=app),
                base_url="http://test",
            ) as client,
        ):
            payload = {
                "task_type": "email.send",
                "payload": {"recipient": "race@example.com"},
                "priority": "HIGH",
                "idempotency_key": idem_key,
            }
            responses = await asyncio.gather(
                *[client.post("/api/v1/tasks", json=payload) for _ in range(10)]
            )

        status_codes = sorted(r.status_code for r in responses)
        assert status_codes == [200] * 9 + [202]
        task_ids = {r.json()["id"] for r in responses}
        assert len(task_ids) == 1
        replay_headers = [
            r.headers.get("X-Idempotent-Replay") for r in responses if r.status_code == 200
        ]
        assert replay_headers == ["true"] * 9

        async with manager.session_factory() as verify_session:
            tasks = (
                await verify_session.execute(select(Task).where(Task.idempotency_key == idem_key))
            ).scalars().all()
            assert len(tasks) == 1
            events = (
                await verify_session.execute(
                    select(TaskEvent).where(TaskEvent.task_id == tasks[0].id)
                )
            ).scalars().all()
            assert len(events) == 1
            assert events[0].event_type == TaskEventType.CREATED.value
    finally:
        async with manager.session_factory() as cleanup_session:
            await cleanup_session.execute(delete(Task).where(Task.idempotency_key == idem_key))
            await cleanup_session.commit()


async def test_postgres_concurrent_idempotency_conflict_returns_409(
    pg_db_manager: tuple[Settings, DatabaseManager],
) -> None:
    settings, manager = pg_db_manager
    idem_key = f"pg-concurrent-conflict-{uuid.uuid4()}"
    app = create_app(
        settings,
        db_manager=manager,
        redis_manager=FakeRedisManager(ok=True),  # type: ignore[arg-type]
    )

    try:
        async with (
            app.router.lifespan_context(app),
            AsyncClient(
                transport=ASGITransport(app=app),
                base_url="http://test",
            ) as client,
        ):
            requests = [
                client.post(
                    "/api/v1/tasks",
                    json={
                        "task_type": "email.send",
                        "payload": {"variant": idx},
                        "idempotency_key": idem_key,
                    },
                )
                for idx in range(6)
            ]
            responses = await asyncio.gather(*requests)

        status_codes = sorted(r.status_code for r in responses)
        assert status_codes == [202] + [409] * 5
        winner_id = next(r.json()["id"] for r in responses if r.status_code == 202)
        for conflict in (r for r in responses if r.status_code == 409):
            assert conflict.json()["existing_task_id"] == winner_id
    finally:
        async with manager.session_factory() as cleanup_session:
            await cleanup_session.execute(delete(Task).where(Task.idempotency_key == idem_key))
            await cleanup_session.commit()


async def test_postgres_concurrent_cancellations_emit_single_cancelled_event(
    pg_db_manager: tuple[Settings, DatabaseManager],
) -> None:
    settings, manager = pg_db_manager
    app = create_app(
        settings,
        db_manager=manager,
        redis_manager=FakeRedisManager(ok=True),  # type: ignore[arg-type]
    )
    created_id: uuid.UUID | None = None

    try:
        async with (
            app.router.lifespan_context(app),
            AsyncClient(
                transport=ASGITransport(app=app),
                base_url="http://test",
            ) as client,
        ):
            create_resp = await client.post(
                "/api/v1/tasks",
                json={"task_type": "email.send", "payload": {"k": "cancel-race"}},
            )
            assert create_resp.status_code == 202
            created_id = uuid.UUID(create_resp.json()["id"])

            cancel_responses = await asyncio.gather(
                *[
                    client.post(
                        f"/api/v1/tasks/{created_id}/cancel",
                        json={"reason": f"racer-{i}"},
                    )
                    for i in range(5)
                ]
            )

        status_codes = sorted(r.status_code for r in cancel_responses)
        assert status_codes == [200] + [409] * 4

        async with manager.session_factory() as verify_session:
            events = (
                await verify_session.execute(
                    select(TaskEvent).where(
                        TaskEvent.task_id == created_id,
                        TaskEvent.event_type == TaskEventType.CANCELLED.value,
                    )
                )
            ).scalars().all()
            assert len(events) == 1
            assert events[0].metadata_ is not None
            assert events[0].metadata_["previous_status"] == "PENDING"
    finally:
        if created_id is not None:
            async with manager.session_factory() as cleanup_session:
                await cleanup_session.execute(delete(Task).where(Task.id == created_id))
                await cleanup_session.commit()
