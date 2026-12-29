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

    async def get_heartbeats(self, worker_ids: Sequence[str]) -> dict[str, dict[str, Any] | None]:
        """Read live worker heartbeats in one pipelined round-trip (no SCAN)."""
        if not worker_ids:
            return {}
        async with self._client.pipeline(transaction=False) as pipe:
            for wid in worker_ids:
                pipe.get(self.keys.worker_heartbeat(wid))
            raws = await pipe.execute()

        result: dict[str, dict[str, Any] | None] = {}
        for wid, raw in zip(worker_ids, raws, strict=True):
            if raw is None:
                result[wid] = None
                continue
            try:
                parsed: Any = json.loads(raw)
                result[wid] = parsed if isinstance(parsed, dict) else None
            except (TypeError, ValueError):
                result[wid] = None
        return result

    async def list_scheduler_heartbeats(self, *, max_entries: int = 50) -> list[dict[str, str]]:
        """Read active scheduler heartbeats strictly under <prefix>:scheduler:hb:*."""
        pattern = f"{self.keys.scheduler_heartbeat_prefix}*"
        keys: list[str] = []
        async for key in self._client.scan_iter(match=pattern, count=50):
            key_str = key.decode("utf-8") if isinstance(key, bytes) else str(key)
            keys.append(key_str)
            if len(keys) >= max_entries:
                break

        if not keys:
            return []

        async with self._client.pipeline(transaction=False) as pipe:
            for key in keys:
                pipe.get(key)
                pipe.ttl(key)
            values = await pipe.execute()

        prefix_len = len(self.keys.scheduler_heartbeat_prefix)
        schedulers: list[dict[str, str]] = []
        for idx, key in enumerate(sorted(keys)):
            raw_pos = keys.index(key)
            raw_ts = values[raw_pos * 2]
            raw_ttl = values[raw_pos * 2 + 1]
            ts_str = (
                raw_ts.decode("utf-8")
                if isinstance(raw_ts, bytes)
                else (str(raw_ts) if raw_ts is not None else "")
            )
            if not ts_str:
                continue
            schedulers.append(
                {
                    "scheduler_id": key[prefix_len:],
                    "last_heartbeat_at": ts_str,
                    "ttl_seconds": str(int(raw_ttl)) if raw_ttl is not None else "0",
                }
            )
            _ = idx
        return schedulers
