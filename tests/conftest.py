"""Shared pytest fixtures for Phase 1 unit and integration tests."""

from __future__ import annotations

from collections.abc import AsyncIterator
from pathlib import Path

import pytest
from sqlalchemy import event
from sqlalchemy.ext.asyncio import AsyncSession

from dtq.config import Settings
from dtq.db.models import Base
from dtq.db.session import DatabaseManager


class FakeRedisManager:
    """Lightweight RedisManager test double for API/readiness tests."""

    def __init__(self, *, ok: bool = True, error: str | None = None) -> None:
        self.ok = ok
        self.error = error
        self.closed = False

    async def ping(self) -> tuple[bool, str | None]:
        return self.ok, self.error

    async def close(self) -> None:
        self.closed = True


@pytest.fixture
def test_settings(tmp_path: Path) -> Settings:
    """Isolated Settings pointing to a temporary SQLite async database."""
    db_file = tmp_path / "test_dtq.db"
    return Settings(
        app_env="test",
        log_format="json",
        database_url=f"sqlite+aiosqlite:///{db_file.as_posix()}",
        redis_url="redis://localhost:6379/15",
        auth_enabled=False,
    )


@pytest.fixture
async def db_manager(test_settings: Settings) -> AsyncIterator[DatabaseManager]:
    """Create a fresh DatabaseManager with schema and SQLite FK enforcement."""
    manager = DatabaseManager(test_settings)

    if test_settings.database_url.startswith("sqlite"):
        @event.listens_for(manager.engine.sync_engine, "connect")
        def _set_sqlite_pragma(dbapi_connection: object, _connection_record: object) -> None:
            cursor = dbapi_connection.cursor()  # type: ignore[attr-defined]
            cursor.execute("PRAGMA foreign_keys=ON")
            cursor.close()

    async with manager.engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    try:
        yield manager
    finally:
        await manager.close()


@pytest.fixture
async def db_session(db_manager: DatabaseManager) -> AsyncIterator[AsyncSession]:
    """Yield an async session bound to the isolated test database."""
    async with db_manager.session_factory() as session:
        yield session
