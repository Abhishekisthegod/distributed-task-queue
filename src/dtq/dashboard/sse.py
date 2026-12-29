"""Safe PostgreSQL-backed SSE cursor tracker resilient to out-of-order commits.

Problem:
    PostgreSQL ``BIGSERIAL`` IDs are allocated before transaction commit. If
    Tx A allocates id=100 and commits *after* Tx B allocates id=101 and commits,
    a naive cursor (``WHERE id > 101``) permanently loses id=100.

Solution (zero schema migration):
    1. Track ``high_id`` (highest observed event ID).
    2. Whenever a forward scan returns IDs with numeric gaps above the previous
       ``high_id`` (e.g. seeing 101 after 99), record missing IDs in
       ``pending_gaps: dict[int, float]`` (monotonic discovery timestamp).
    3. On every poll tick:
       - Query new events strictly ``id > high_id`` (bounded PK range scan).
       - Query currently tracked ``pending_gaps`` via ``id IN (...)`` (PK lookup).
       - Evict gaps older than ``gap_ttl_seconds`` (rolled-back transactions)
         and cap ``pending_gaps`` to prevent unbounded memory growth.
    4. Track a bounded ``seen_ids`` ring (``OrderedDict``) to deduplicate
       overlapping reconnect windows and never emit duplicate event IDs on the
       same stream.
    5. On reconnect with ``Last-Event-ID``, also perform one bounded lookback
       window scan over ``[max(1, last_id - lookback_ids), last_id - 1]`` for
       events created within ``gap_ttl_seconds`` so late-committed events from
       the disconnect gap are recovered cleanly.
"""

from __future__ import annotations

import asyncio
import json
import time
from collections import OrderedDict
from datetime import UTC, datetime, timedelta
from typing import Any

from sqlalchemy.ext.asyncio import AsyncSession

from dtq.db.models import TaskEvent
from dtq.db.repositories.event_repo import TaskEventRepository


def format_sse_message(
    *,
    event: str,
    data: dict[str, Any],
    event_id: int | str | None = None,
) -> str:
    """Format a compliant Server-Sent Events frame."""
    lines: list[str] = []
    if event_id is not None:
        lines.append(f"id: {event_id}")
    lines.append(f"event: {event}")
    encoded = json.dumps(data, separators=(",", ":"), default=str)
    lines.append(f"data: {encoded}")
    return "\n".join(lines) + "\n\n"


class SafeEventCursor:
    """Maintains high watermark, late-commit gap IDs, and bounded dedup state."""

    def __init__(
        self,
        *,
        high_id: int,
        batch_size: int = 100,
        lookback_ids: int = 200,
        gap_ttl_seconds: float = 60.0,
        max_seen_ids: int = 4096,
        max_pending_gaps: int = 500,
        reconnected_from_last_id: int | None = None,
    ) -> None:
        self.high_id = max(0, high_id)
        self.batch_size = batch_size
        self.lookback_ids = lookback_ids
        self.gap_ttl_seconds = gap_ttl_seconds
        self.max_seen_ids = max_seen_ids
        self.max_pending_gaps = max_pending_gaps
        self._pending_gaps: OrderedDict[int, float] = OrderedDict()
        self._seen: OrderedDict[int, None] = OrderedDict()
        self._reconnect_catchup_id = reconnected_from_last_id

    @property
    def pending_gap_count(self) -> int:
        return len(self._pending_gaps)

    def _mark_seen(self, event_id: int) -> bool:
        """Record event_id; return True if newly seen, False if duplicate."""
        if event_id in self._seen:
            return False
        self._seen[event_id] = None
        while len(self._seen) > self.max_seen_ids:
            self._seen.popitem(last=False)
        return True

    def _record_gaps(self, start_exclusive: int, end_exclusive: int, now_mono: float) -> None:
        if end_exclusive <= start_exclusive + 1:
            return
        # Cap range recorded per jump to protect memory if sequence jumped hugely.
        effective_start = max(start_exclusive + 1, end_exclusive - self.lookback_ids)
        for missing_id in range(effective_start, end_exclusive):
            if missing_id not in self._seen and missing_id not in self._pending_gaps:
                self._pending_gaps[missing_id] = now_mono
        while len(self._pending_gaps) > self.max_pending_gaps:
            self._pending_gaps.popitem(last=False)

    def _evict_expired_gaps(self, now_mono: float) -> None:
        cutoff = now_mono - self.gap_ttl_seconds
        expired = [gid for gid, ts in self._pending_gaps.items() if ts < cutoff]
        for gid in expired:
            self._pending_gaps.pop(gid, None)

    async def poll(self, session: AsyncSession) -> list[TaskEvent]:
        """Fetch newly committed and late-committed gap events without duplicates."""
        repo = TaskEventRepository(session)
        now_mono = time.monotonic()
        emitted: list[TaskEvent] = []

        # 1. One-time overlapping catch-up on reconnect via Last-Event-ID.
        if self._reconnect_catchup_id is not None:
            last_id = self._reconnect_catchup_id
            self._reconnect_catchup_id = None
            self._mark_seen(last_id)
            if last_id > 1:
                min_id = max(1, last_id - self.lookback_ids)
                since = datetime.now(UTC) - timedelta(seconds=self.gap_ttl_seconds)
                overlap_rows = await repo.list_in_window(
                    min_id=min_id,
                    max_id=last_id - 1,
                    created_since=since,
                    limit=self.batch_size,
                )
                for row in overlap_rows:
                    if self._mark_seen(row.id):
                        emitted.append(row)
                # Track remaining recent IDs below last_id that are not yet seen.
                for missing_id in range(max(1, last_id - self.lookback_ids), last_id):
                    if missing_id not in self._seen:
                        self._pending_gaps[missing_id] = now_mono
                while len(self._pending_gaps) > self.max_pending_gaps:
                    self._pending_gaps.popitem(last=False)

        # 2. Check pending late-commit gaps via indexed PK lookup.
        self._evict_expired_gaps(now_mono)
        if self._pending_gaps:
            gap_ids = list(self._pending_gaps.keys())[: self.batch_size]
            gap_rows = await repo.list_by_ids(gap_ids)
            for row in gap_rows:
                self._pending_gaps.pop(row.id, None)
                if self._mark_seen(row.id):
                    emitted.append(row)

        # 3. Forward scan strictly past high_id.
        new_rows = await repo.list_after_id(after_id=self.high_id, limit=self.batch_size)
        for row in new_rows:
            if row.id > self.high_id:
                self._record_gaps(self.high_id, row.id, now_mono)
                self.high_id = row.id
            self._pending_gaps.pop(row.id, None)
            if self._mark_seen(row.id):
                emitted.append(row)

        emitted.sort(key=lambda r: r.id)
        return emitted


class SSEConnectionLimiter:
    """Bounded in-process SSE connection guard with clean shutdown signalling."""

    def __init__(self, max_connections: int) -> None:
        self.max_connections = max_connections
        self._active = 0
        self._lock = asyncio.Lock()
        self.shutdown_event = asyncio.Event()

    @property
    def active_connections(self) -> int:
        return self._active

    async def try_acquire(self) -> bool:
        async with self._lock:
            if self._active >= self.max_connections or self.shutdown_event.is_set():
                return False
            self._active += 1
            return True

    async def release(self) -> None:
        async with self._lock:
            self._active = max(0, self._active - 1)

    def signal_shutdown(self) -> None:
        self.shutdown_event.set()
