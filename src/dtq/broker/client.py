"""Async Redis connection manager and readiness probe helper."""

from __future__ import annotations

import logging

from redis.asyncio import ConnectionPool, Redis

from dtq.config import Settings

logger = logging.getLogger(__name__)


class RedisManager:
    """Manages async Redis connection pool lifecycle."""

    def __init__(self, settings: Settings) -> None:
        self.pool: ConnectionPool = ConnectionPool.from_url(
            settings.redis_url,
            decode_responses=True,
            socket_connect_timeout=settings.redis_connect_timeout_seconds,
            socket_timeout=settings.redis_connect_timeout_seconds,
            health_check_interval=30,
        )
        self.client: Redis = Redis(connection_pool=self.pool)

    async def ping(self) -> tuple[bool, str | None]:
        """Verify Redis connectivity for readiness probes."""
        try:
            pong = await self.client.ping()
            return bool(pong), None if pong else "Redis PING returned falsy response."
        except Exception as exc:
            logger.warning("Redis readiness check failed", extra={"error": str(exc)})
            return False, str(exc)

    async def close(self) -> None:
        """Close Redis client and underlying connection pool cleanly."""
        await self.client.aclose()
        await self.pool.disconnect()
