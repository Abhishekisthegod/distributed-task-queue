"""Async SQLAlchemy engine, session factory, and health check helpers."""

from __future__ import annotations

import logging
from collections.abc import AsyncIterator

from sqlalchemy import text
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from dtq.config import Settings

logger = logging.getLogger(__name__)


class DatabaseManager:
    """Manages lifecycle of the async SQLAlchemy engine and session pool."""

    def __init__(self, settings: Settings) -> None:
        connect_args: dict[str, object] = {}
        engine_kwargs: dict[str, object] = {
            "echo": settings.db_echo,
            "pool_pre_ping": True,
        }

        if settings.database_url.startswith("postgresql"):
            engine_kwargs["pool_size"] = settings.db_pool_size
            engine_kwargs["max_overflow"] = settings.db_max_overflow
            connect_args["timeout"] = settings.db_connect_timeout_seconds

        self.engine: AsyncEngine = create_async_engine(
            settings.database_url,
            connect_args=connect_args,
            **engine_kwargs,
        )
        self.session_factory: async_sessionmaker[AsyncSession] = async_sessionmaker(
            bind=self.engine,
            class_=AsyncSession,
            expire_on_commit=False,
            autoflush=False,
        )

    async def session(self) -> AsyncIterator[AsyncSession]:
        """Yield a database session and ensure proper close on exit."""
        async with self.session_factory() as session:
            yield session

    async def ping(self) -> tuple[bool, str | None]:
        """Verify database connectivity for readiness probes."""
        try:
            async with self.engine.connect() as conn:
                await conn.execute(text("SELECT 1"))
            return True, None
        except Exception as exc:
            logger.warning("Database readiness check failed", extra={"error": str(exc)})
            return False, str(exc)

    async def close(self) -> None:
        """Dispose connection pool cleanly."""
        await self.engine.dispose()
