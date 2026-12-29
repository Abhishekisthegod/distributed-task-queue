"""Redis-backed priority queue with atomic Lua operations and strict fencing."""

from __future__ import annotations

import logging
import uuid
from collections.abc import Awaitable, Sequence
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Protocol, cast

from redis.asyncio import Redis

from dtq.broker.keys import RedisKeys
from dtq.domain.enums import TaskPriority
from dtq.domain.exceptions import DTQError
from dtq.domain.idempotency import normalize_utc

_LUA_DIR = Path(__file__).parent / "lua"
logger = logging.getLogger(__name__)
_ALL_PRIORITIES: tuple[TaskPriority, ...] = (
    TaskPriority.HIGH,
    TaskPriority.MEDIUM,
    TaskPriority.LOW,
)


class MissingTaskStateError(DTQError):
    """Raised when claim_task.lua pops a task whose state hash, state, or fencing seed is bad."""

    def __init__(
        self,
        task_id: uuid.UUID,
        priority: TaskPriority,
        detail: str = "missing_hash_or_seed",
    ) -> None:
        self.task_id = task_id
        self.priority = priority
        self.detail = detail
        super().__init__(
            f"Task '{task_id}' in priority '{priority.value}' cannot be safely claimed "
            f"({detail}); returned to queue tail without incrementing fencing_token."
        )


class InvalidClaimStateError(DTQError):
    """Raised when claim_task.lua pops a duplicate entry whose state is not 'queued'."""

    def __init__(self, task_id: uuid.UUID, priority: TaskPriority, current_state: str) -> None:
        self.task_id = task_id
        self.priority = priority
        self.current_state = current_state
        super().__init__(
            f"Task '{task_id}' popped from '{priority.value}' had unexpected state "
            f"'{current_state}'."
        )


@dataclass(frozen=True)
class EnqueueResult:
    """Outcome of calling enqueue_task.lua."""

    inserted: bool
    state: str


@dataclass(frozen=True)
class ClaimedTask:
    """Active lease returned from a successful claim_task.lua call."""

    task_id: uuid.UUID
    priority: TaskPriority
    worker_id: str
    lease_token: uuid.UUID
    fencing_token: int
    lease_expires_at: float


@dataclass(frozen=True)
class LeaseMutationResult:
    """Outcome of ack_task.lua, renew_lease.lua, or requeue_task.lua."""

    ok: bool
    reason: str
    lease_expires_at: float | None = None


@dataclass(frozen=True)
class RemoveResult:
    """Outcome of remove_queued_task.lua."""

    removed: bool
    reason: str


@dataclass(frozen=True)
class PromoteResult:
    """Outcome of promote_task.lua."""

    promoted: bool
    state: str


@dataclass(frozen=True)
class ReapResult:
    """Outcome of reap_inflight.lua or cleanup_orphan_inflight.lua."""

    reaped: bool
    reason: str


@dataclass(frozen=True)
class InflightCandidate:
    """Snapshot of an expired Redis inflight ZSET entry and its metadata hash."""

    task_id: uuid.UUID
    lease_expires_at: float
    lease_token: uuid.UUID | None
    fencing_token: int | None
    worker_id: str | None = None
    priority: str | None = None


@dataclass(frozen=True)
class QueueDepths:
    """Snapshot of queue and ZSet cardinalities."""

    high: int
    medium: int
    low: int
    delayed: int
    inflight: int


class TaskQueueProtocol(Protocol):
    """Minimal async broker contract for durable dispatch and queue operations."""

    async def enqueue(
        self,
        task_id: uuid.UUID,
        priority: TaskPriority,
        *,
        min_fencing_token: int = 0,
        front: bool = False,
    ) -> EnqueueResult: ...

    async def enqueue_delayed(
        self,
        task_id: uuid.UUID,
        priority: TaskPriority,
        run_at: datetime,
        *,
        min_fencing_token: int = 0,
    ) -> EnqueueResult: ...

    async def claim(
        self,
        worker_id: str,
        *,
        lease_ttl_seconds: float,
        lease_token: uuid.UUID | None = None,
        queues: Sequence[TaskPriority] | None = None,
    ) -> ClaimedTask | None: ...

    async def ack(
        self,
        task_id: uuid.UUID,
        *,
        lease_token: uuid.UUID,
        fencing_token: int,
    ) -> LeaseMutationResult: ...

    async def renew_lease(
        self,
        task_id: uuid.UUID,
        *,
        lease_token: uuid.UUID,
        fencing_token: int,
        lease_ttl_seconds: float,
    ) -> LeaseMutationResult: ...

    async def requeue(
        self,
        task_id: uuid.UUID,
        priority: TaskPriority,
        *,
        lease_token: uuid.UUID,
        fencing_token: int,
        front: bool = True,
    ) -> LeaseMutationResult: ...

    async def remove_queued(self, task_id: uuid.UUID) -> RemoveResult: ...

    async def schedule_retry(
        self,
        task_id: uuid.UUID,
        priority: TaskPriority,
        run_at: datetime,
        *,
        lease_token: uuid.UUID,
        fencing_token: int,
    ) -> LeaseMutationResult: ...

    async def reap_inflight(
        self,
        task_id: uuid.UUID,
        priority: TaskPriority,
        *,
        expected_lease_token: uuid.UUID,
        expected_fencing_token: int,
        target: str,
        run_at: datetime | None = None,
    ) -> ReapResult: ...

    async def list_expired_inflight(
        self,
        *,
        limit: int,
        offset: int = 0,
    ) -> list[InflightCandidate]: ...

    async def cleanup_orphan_inflight(
        self,
        task_id: uuid.UUID,
        *,
        expected_lease_token: uuid.UUID,
        expected_fencing_token: int,
        authoritative_fencing_token: int,
    ) -> ReapResult: ...

    async def promote_task(
        self,
        task_id: uuid.UUID,
        priority: TaskPriority,
        *,
        min_fencing_token: int = 0,
        allow_from_terminal: bool = False,
    ) -> PromoteResult: ...

    async def get_queue_depths(self) -> QueueDepths: ...

    async def wait_for_notification(self, timeout_seconds: int = 1) -> bool: ...


def _load_lua_script(filename: str) -> str:
    return (_LUA_DIR / filename).read_text(encoding="utf-8")


def _as_str(value: Any) -> str:
    if isinstance(value, bytes):
        return value.decode("utf-8")
    if isinstance(value, (str, int, float)):
        return str(value)
    raise RuntimeError(f"Unexpected Lua scalar type: {type(value).__name__}")


def _validate_non_negative_int(value: Any, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"{name} must be an int (not bool or float).")
    if value < 0:
        raise ValueError(f"{name} must be >= 0.")
    return int(value)


def _validate_positive_int(value: Any, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"{name} must be an int (not bool or float).")
    if value < 1:
        raise ValueError(f"{name} must be >= 1.")
    return int(value)


def _require_sequence(raw: Any, min_len: int, script_name: str) -> Sequence[Any]:
    if not isinstance(raw, (list, tuple)) or len(raw) < min_len:
        raise RuntimeError(
            f"Unexpected response shape from {script_name}: expected sequence of length "
            f">= {min_len}, got {raw!r}."
        )
    return raw


def _parse_flag(value: Any, script_name: str) -> bool:
    if isinstance(value, bool) or not isinstance(value, int):
        raise RuntimeError(f"Unexpected status flag from {script_name}: {value!r}")
    return bool(value == 1)


def _raise_if_invalid_lua_reason(reason: str, script_name: str) -> None:
    if reason.startswith("invalid_"):
        raise ValueError(f"{script_name} rejected arguments: {reason}")


class RedisTaskQueue:
    """Redis 7 broker implementing atomic Lua queue and lease primitives."""

    def __init__(
        self,
        client: Redis,
        *,
        key_prefix: str = "dtq",
        terminal_state_ttl_seconds: int = 86400,
        notify_max_length: int = 64,
    ) -> None:
        self._client = client
        self.keys = RedisKeys(prefix=key_prefix)
        self.terminal_state_ttl_seconds = _validate_positive_int(
            terminal_state_ttl_seconds, "terminal_state_ttl_seconds"
        )
        self.notify_max_length = _validate_positive_int(notify_max_length, "notify_max_length")

        self._enqueue_script = client.register_script(_load_lua_script("enqueue_task.lua"))
        self._claim_script = client.register_script(_load_lua_script("claim_task.lua"))
        self._ack_script = client.register_script(_load_lua_script("ack_task.lua"))
        self._renew_script = client.register_script(_load_lua_script("renew_lease.lua"))
        self._requeue_script = client.register_script(_load_lua_script("requeue_task.lua"))
        self._remove_script = client.register_script(_load_lua_script("remove_queued_task.lua"))
        self._schedule_retry_script = client.register_script(_load_lua_script("schedule_retry.lua"))
        self._reap_inflight_script = client.register_script(_load_lua_script("reap_inflight.lua"))
        self._cleanup_orphan_script = client.register_script(
            _load_lua_script("cleanup_orphan_inflight.lua")
        )
        self._promote_script = client.register_script(_load_lua_script("promote_task.lua"))

    async def enqueue(
        self,
        task_id: uuid.UUID,
        priority: TaskPriority,
        *,
        min_fencing_token: int = 0,
        front: bool = False,
    ) -> EnqueueResult:
        """Atomically enqueue task_id into its priority FIFO queue."""
        seed = _validate_non_negative_int(min_fencing_token, "min_fencing_token")

        raw = await self._enqueue_script(
            keys=[
                self.keys.queue_high,
                self.keys.queue_medium,
                self.keys.queue_low,
                self.keys.queue_delayed,
                self.keys.queue_inflight,
                self.keys.task_state(task_id),
                self.keys.queue_notify,
            ],
            args=[
                str(task_id),
                priority.value,
                "",
                str(seed),
                "1" if front else "0",
                str(self.notify_max_length),
            ],
        )
        seq = _require_sequence(raw, 2, "enqueue_task.lua")
        inserted = _parse_flag(seq[0], "enqueue_task.lua")
        state = _as_str(seq[1])
        _raise_if_invalid_lua_reason(state, "enqueue_task.lua")
        return EnqueueResult(inserted=inserted, state=state)

    async def enqueue_delayed(
        self,
        task_id: uuid.UUID,
        priority: TaskPriority,
        run_at: datetime,
        *,
        min_fencing_token: int = 0,
    ) -> EnqueueResult:
        """Atomically place a future-scheduled task_id into the delayed ZSET."""
        seed = _validate_non_negative_int(min_fencing_token, "min_fencing_token")
        utc_run_at = normalize_utc(run_at)
        if utc_run_at is None:
            raise ValueError("run_at must not be None.")

        raw = await self._enqueue_script(
            keys=[
                self.keys.queue_high,
                self.keys.queue_medium,
                self.keys.queue_low,
                self.keys.queue_delayed,
                self.keys.queue_inflight,
                self.keys.task_state(task_id),
                self.keys.queue_notify,
            ],
            args=[
                str(task_id),
                priority.value,
                f"{utc_run_at.timestamp():.6f}",
                str(seed),
                "0",
                str(self.notify_max_length),
            ],
        )
        seq = _require_sequence(raw, 2, "enqueue_task.lua")
        inserted = _parse_flag(seq[0], "enqueue_task.lua")
        state = _as_str(seq[1])
        _raise_if_invalid_lua_reason(state, "enqueue_task.lua")
        return EnqueueResult(inserted=inserted, state=state)

    async def claim(
        self,
        worker_id: str,
        *,
        lease_ttl_seconds: float,
        lease_token: uuid.UUID | None = None,
        queues: Sequence[TaskPriority] | None = None,
    ) -> ClaimedTask | None:
        """Claim a single task using 5:2:1 WFQ with Redis server TIME leases."""
        if isinstance(lease_ttl_seconds, bool) or lease_ttl_seconds <= 0:
            raise ValueError("lease_ttl_seconds must be > 0.")

        allowed = tuple(queues) if queues is not None else _ALL_PRIORITIES
        if not allowed:
            return None

        token = lease_token or uuid.uuid4()
        allowed_csv = ",".join(p.value for p in allowed)

        raw = await self._claim_script(
            keys=[
                self.keys.queue_high,
                self.keys.queue_medium,
                self.keys.queue_low,
                self.keys.queue_inflight,
                self.keys.wfq_cursor,
            ],
            args=[
                self.keys.task_state_prefix,
                self.keys.inflight_meta_prefix,
                worker_id,
                str(token),
                f"{lease_ttl_seconds:.6f}",
                allowed_csv,
            ],
        )
        seq = _require_sequence(raw, 1, "claim_task.lua")
        status = _as_str(seq[0])
        if status == "empty":
            return None
        if status == "error":
            detail = _as_str(_require_sequence(raw, 2, "claim_task.lua")[1])
            raise ValueError(f"claim_task.lua rejected arguments: {detail}")

        _require_sequence(raw, 3, "claim_task.lua")
        task_id = uuid.UUID(_as_str(seq[1]))
        priority = TaskPriority(_as_str(seq[2]))

        if status == "missing_state":
            detail = _as_str(seq[3]) if len(seq) >= 4 else "missing_hash_or_seed"
            raise MissingTaskStateError(task_id=task_id, priority=priority, detail=detail)
        if status == "invalid_state":
            _require_sequence(raw, 4, "claim_task.lua")
            raise InvalidClaimStateError(
                task_id=task_id,
                priority=priority,
                current_state=_as_str(seq[3]),
            )
        if status != "claimed":
            raise RuntimeError(f"Unexpected claim_task.lua status: {status}")

        _require_sequence(raw, 5, "claim_task.lua")
        return ClaimedTask(
            task_id=task_id,
            priority=priority,
            worker_id=worker_id,
            lease_token=token,
            fencing_token=int(_as_str(seq[3])),
            lease_expires_at=float(_as_str(seq[4])),
        )

    async def ack(
        self,
        task_id: uuid.UUID,
        *,
        lease_token: uuid.UUID,
        fencing_token: int,
    ) -> LeaseMutationResult:
        """Acknowledge an active lease (enforces expiry and exact 3-way fencing equality)."""
        gen = _validate_non_negative_int(fencing_token, "fencing_token")
        raw = await self._ack_script(
            keys=[
                self.keys.queue_inflight,
                self.keys.task_state(task_id),
                self.keys.inflight_meta(task_id),
            ],
            args=[
                str(task_id),
                str(lease_token),
                str(gen),
                str(self.terminal_state_ttl_seconds),
            ],
        )
        seq = _require_sequence(raw, 2, "ack_task.lua")
        ok = _parse_flag(seq[0], "ack_task.lua")
        reason = _as_str(seq[1])
        _raise_if_invalid_lua_reason(reason, "ack_task.lua")
        return LeaseMutationResult(ok=ok, reason=reason)

    async def renew_lease(
        self,
        task_id: uuid.UUID,
        *,
        lease_token: uuid.UUID,
        fencing_token: int,
        lease_ttl_seconds: float,
    ) -> LeaseMutationResult:
        """Extend an active lease (enforces expiry and exact 3-way fencing equality)."""
        gen = _validate_non_negative_int(fencing_token, "fencing_token")
        if isinstance(lease_ttl_seconds, bool) or lease_ttl_seconds <= 0:
            raise ValueError("lease_ttl_seconds must be > 0.")

        raw = await self._renew_script(
            keys=[
                self.keys.queue_inflight,
                self.keys.task_state(task_id),
                self.keys.inflight_meta(task_id),
            ],
            args=[
                str(task_id),
                str(lease_token),
                str(gen),
                f"{lease_ttl_seconds:.6f}",
            ],
        )
        seq = _require_sequence(raw, 2, "renew_lease.lua")
        ok = _parse_flag(seq[0], "renew_lease.lua")
        detail = _as_str(seq[1])
        _raise_if_invalid_lua_reason(detail, "renew_lease.lua")
        if ok:
            return LeaseMutationResult(ok=True, reason="renewed", lease_expires_at=float(detail))
        return LeaseMutationResult(ok=False, reason=detail)

    async def requeue(
        self,
        task_id: uuid.UUID,
        priority: TaskPriority,
        *,
        lease_token: uuid.UUID,
        fencing_token: int,
        front: bool = True,
    ) -> LeaseMutationResult:
        """Release an active lease and re-queue the task_id duplicate-safely."""
        gen = _validate_non_negative_int(fencing_token, "fencing_token")
        raw = await self._requeue_script(
            keys=[
                self.keys.queue_for_priority(priority),
                self.keys.queue_inflight,
                self.keys.task_state(task_id),
                self.keys.inflight_meta(task_id),
                self.keys.queue_notify,
            ],
            args=[
                str(task_id),
                str(lease_token),
                str(gen),
                "1" if front else "0",
                str(self.notify_max_length),
                priority.value,
            ],
        )
        seq = _require_sequence(raw, 2, "requeue_task.lua")
        ok = _parse_flag(seq[0], "requeue_task.lua")
        reason = _as_str(seq[1])
        _raise_if_invalid_lua_reason(reason, "requeue_task.lua")
        return LeaseMutationResult(ok=ok, reason=reason)

    async def remove_queued(self, task_id: uuid.UUID) -> RemoveResult:
        """Remove a queued/delayed task without ever invalidating an inflight lease."""
        raw = await self._remove_script(
            keys=[
                self.keys.queue_high,
                self.keys.queue_medium,
                self.keys.queue_low,
                self.keys.queue_delayed,
                self.keys.queue_inflight,
                self.keys.task_state(task_id),
                self.keys.inflight_meta(task_id),
            ],
            args=[
                str(task_id),
                str(self.terminal_state_ttl_seconds),
            ],
        )
        seq = _require_sequence(raw, 2, "remove_queued_task.lua")
        removed = _parse_flag(seq[0], "remove_queued_task.lua")
        reason = _as_str(seq[1])
        _raise_if_invalid_lua_reason(reason, "remove_queued_task.lua")
        return RemoveResult(removed=removed, reason=reason)

    async def schedule_retry(
        self,
        task_id: uuid.UUID,
        priority: TaskPriority,
        run_at: datetime,
        *,
        lease_token: uuid.UUID,
        fencing_token: int,
    ) -> LeaseMutationResult:
        """Atomically move an active inflight lease into the delayed retry ZSET."""
        gen = _validate_non_negative_int(fencing_token, "fencing_token")
        utc_run_at = normalize_utc(run_at)
        if utc_run_at is None:
            raise ValueError("run_at must not be None.")

        raw = await self._schedule_retry_script(
            keys=[
                self.keys.queue_inflight,
                self.keys.queue_delayed,
                self.keys.task_state(task_id),
                self.keys.inflight_meta(task_id),
            ],
            args=[
                str(task_id),
                str(lease_token),
                str(gen),
                f"{utc_run_at.timestamp():.6f}",
                priority.value,
            ],
        )
        seq = _require_sequence(raw, 2, "schedule_retry.lua")
        ok = _parse_flag(seq[0], "schedule_retry.lua")
        reason = _as_str(seq[1])
        _raise_if_invalid_lua_reason(reason, "schedule_retry.lua")
        return LeaseMutationResult(ok=ok, reason=reason)

    async def reap_inflight(
        self,
        task_id: uuid.UUID,
        priority: TaskPriority,
        *,
        expected_lease_token: uuid.UUID,
        expected_fencing_token: int,
        target: str,
        run_at: datetime | None = None,
    ) -> ReapResult:
        """Safely reap an expired Redis lease matching expected token & fencing."""
        gen = _validate_non_negative_int(expected_fencing_token, "expected_fencing_token")
        if target not in {"delayed", "terminal"}:
            raise ValueError("target must be 'delayed' or 'terminal'.")
        run_at_str = ""
        if target == "delayed":
            if run_at is None:
                raise ValueError("run_at is required when target='delayed'.")
            utc_run_at = normalize_utc(run_at)
            assert utc_run_at is not None
            run_at_str = f"{utc_run_at.timestamp():.6f}"

        raw = await self._reap_inflight_script(
            keys=[
                self.keys.queue_inflight,
                self.keys.queue_delayed,
                self.keys.task_state(task_id),
                self.keys.inflight_meta(task_id),
            ],
            args=[
                str(task_id),
                str(expected_lease_token),
                str(gen),
                target,
                run_at_str,
                priority.value,
                str(self.terminal_state_ttl_seconds),
            ],
        )
        seq = _require_sequence(raw, 2, "reap_inflight.lua")
        reaped = _parse_flag(seq[0], "reap_inflight.lua")
        reason = _as_str(seq[1])
        _raise_if_invalid_lua_reason(reason, "reap_inflight.lua")
        return ReapResult(reaped=reaped, reason=reason)

    async def list_expired_inflight(
        self,
        *,
        limit: int,
        offset: int = 0,
    ) -> list[InflightCandidate]:
        """Return a bounded batch of expired Redis inflight entries using server TIME."""
        batch_limit = _validate_positive_int(limit, "limit")
        batch_offset = _validate_non_negative_int(offset, "offset")

        time_parts = await self._client.time()
        now_epoch = float(time_parts[0]) + (float(time_parts[1]) / 1_000_000.0)
        entries = await self._client.zrangebyscore(
            self.keys.queue_inflight,
            "-inf",
            now_epoch,
            start=batch_offset,
            num=batch_limit,
            withscores=True,
        )
        if not entries:
            return []

        parsed_entries: list[tuple[uuid.UUID, float]] = []
        for raw_member, raw_score in entries:
            member_str = _as_str(raw_member)
            try:
                tid = uuid.UUID(member_str)
            except ValueError:
                logger.warning(
                    "Ignoring malformed non-UUID member in Redis inflight ZSET",
                    extra={"member": member_str},
                )
                continue
            parsed_entries.append((tid, float(raw_score)))

        if not parsed_entries:
            return []

        async with self._client.pipeline(transaction=False) as pipe:
            for tid, _ in parsed_entries:
                pipe.hgetall(self.keys.inflight_meta(tid))
            raw_metas = await pipe.execute()

        candidates: list[InflightCandidate] = []
        for (tid, score), raw_meta in zip(parsed_entries, raw_metas, strict=True):
            meta: dict[str, str] = {}
            if isinstance(raw_meta, dict):
                meta = {_as_str(k): _as_str(v) for k, v in raw_meta.items()}

            lease_token: uuid.UUID | None = None
            raw_lease = meta.get("lease_token")
            if raw_lease:
                try:
                    lease_token = uuid.UUID(raw_lease)
                except ValueError:
                    lease_token = None

            fencing_token: int | None = None
            raw_gen = meta.get("fencing_token")
            if raw_gen is not None:
                try:
                    parsed_gen = int(raw_gen)
                    if parsed_gen >= 0:
                        fencing_token = parsed_gen
                except ValueError:
                    fencing_token = None

            candidates.append(
                InflightCandidate(
                    task_id=tid,
                    lease_expires_at=score,
                    lease_token=lease_token,
                    fencing_token=fencing_token,
                    worker_id=meta.get("worker_id"),
                    priority=meta.get("priority"),
                )
            )
        return candidates

    async def cleanup_orphan_inflight(
        self,
        task_id: uuid.UUID,
        *,
        expected_lease_token: uuid.UUID,
        expected_fencing_token: int,
        authoritative_fencing_token: int,
    ) -> ReapResult:
        """Compare-and-remove an orphaned expired inflight entry for a terminal PG task."""
        exp_gen = _validate_non_negative_int(expected_fencing_token, "expected_fencing_token")
        auth_gen = _validate_non_negative_int(
            authoritative_fencing_token, "authoritative_fencing_token"
        )
        raw = await self._cleanup_orphan_script(
            keys=[
                self.keys.queue_inflight,
                self.keys.task_state(task_id),
                self.keys.inflight_meta(task_id),
            ],
            args=[
                str(task_id),
                str(expected_lease_token),
                str(exp_gen),
                str(auth_gen),
                str(self.terminal_state_ttl_seconds),
            ],
        )
        seq = _require_sequence(raw, 2, "cleanup_orphan_inflight.lua")
        reaped = _parse_flag(seq[0], "cleanup_orphan_inflight.lua")
        reason = _as_str(seq[1])
        _raise_if_invalid_lua_reason(reason, "cleanup_orphan_inflight.lua")
        return ReapResult(reaped=reaped, reason=reason)

    async def promote_task(
        self,
        task_id: uuid.UUID,
        priority: TaskPriority,
        *,
        min_fencing_token: int = 0,
        allow_from_terminal: bool = False,
    ) -> PromoteResult:
        """Atomically promote a due delayed, replayed, or missing task to its FIFO queue."""
        seed = _validate_non_negative_int(min_fencing_token, "min_fencing_token")
        raw = await self._promote_script(
            keys=[
                self.keys.queue_high,
                self.keys.queue_medium,
                self.keys.queue_low,
                self.keys.queue_delayed,
                self.keys.queue_inflight,
                self.keys.task_state(task_id),
                self.keys.queue_notify,
            ],
            args=[
                str(task_id),
                priority.value,
                str(seed),
                "1" if allow_from_terminal else "0",
                str(self.notify_max_length),
            ],
        )
        seq = _require_sequence(raw, 2, "promote_task.lua")
        promoted = _parse_flag(seq[0], "promote_task.lua")
        state = _as_str(seq[1])
        _raise_if_invalid_lua_reason(state, "promote_task.lua")
        return PromoteResult(promoted=promoted, state=state)

    async def get_queue_depths(self) -> QueueDepths:
        """Return counts for all priority lists, delayed ZSET, and inflight ZSET."""
        async with self._client.pipeline(transaction=False) as pipe:
            pipe.llen(self.keys.queue_high)
            pipe.llen(self.keys.queue_medium)
            pipe.llen(self.keys.queue_low)
            pipe.zcard(self.keys.queue_delayed)
            pipe.zcard(self.keys.queue_inflight)
            counts = await pipe.execute()

        return QueueDepths(
            high=int(counts[0]),
            medium=int(counts[1]),
            low=int(counts[2]),
            delayed=int(counts[3]),
            inflight=int(counts[4]),
        )

    async def wait_for_notification(self, timeout_seconds: int = 1) -> bool:
        """Block up to timeout_seconds waiting for a bounded queue wakeup hint."""
        timeout = _validate_non_negative_int(timeout_seconds, "timeout_seconds")
        call = self._client.brpop([self.keys.queue_notify], timeout=timeout)
        result = await cast(Awaitable[list[Any] | None], call)
        return result is not None
