"""Worker-isolated Redis heartbeat helper using RedisKeys."""

from __future__ import annotations

import json
from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Any

from redis.asyncio import Redis

from dtq.broker.keys import RedisKeys
from dtq.domain.enums import TaskPriority, WorkerStatus


class RedisHeartbeatStore:
    """Publishes and removes liveness keys strictly for an individual worker."""

    def __init__(self, client: Redis, *, key_prefix: str = "dtq") -> None:
        self._client = client
        self.keys = RedisKeys(prefix=key_prefix)

    async def publish_heartbeat(
        self,
        worker_id: str,
        *,
        status: WorkerStatus,
        active_tasks_count: int,
        max_concurrency: int,
        queues: Sequence[TaskPriority],
        ttl_seconds: int,
    ) -> None:
        """Write worker heartbeat payload with TTL and register in active set."""
        if isinstance(ttl_seconds, bool) or not isinstance(ttl_seconds, int) or ttl_seconds < 1:
            raise ValueError("ttl_seconds must be a positive integer.")

        payload = json.dumps(
            {
                "worker_id": worker_id,
                "status": status.value,
                "active_tasks_count": active_tasks_count,
                "max_concurrency": max_concurrency,
                "queues": [q.value for q in queues],
                "updated_at": datetime.now(UTC).isoformat(),
            },
            separators=(",", ":"),
        )
        hb_key = self.keys.worker_heartbeat(worker_id)
        async with self._client.pipeline(transaction=True) as pipe:
            pipe.set(hb_key, payload, ex=ttl_seconds)
            pipe.sadd(self.keys.workers_active, worker_id)
            await pipe.execute()

    async def remove_heartbeat(self, worker_id: str) -> None:
        """Delete only this worker's heartbeat key and active-set membership."""
        hb_key = self.keys.worker_heartbeat(worker_id)
        async with self._client.pipeline(transaction=True) as pipe:
            pipe.delete(hb_key)
            pipe.srem(self.keys.workers_active, worker_id)
            await pipe.execute()

    async def get_heartbeat(self, worker_id: str) -> dict[str, Any] | None:
        """Read and decode a single worker's heartbeat JSON payload, if present."""
        raw = await self._client.get(self.keys.worker_heartbeat(worker_id))
        if raw is None:
            return None
        parsed: Any = json.loads(raw)
        if not isinstance(parsed, dict):
            return None
        return parsed
