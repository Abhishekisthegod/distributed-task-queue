"""Unit tests for RedisTaskQueue input validation and Lua result checking."""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any
from unittest.mock import MagicMock

import pytest

from dtq.broker.queue import RedisTaskQueue
from dtq.domain.enums import TaskPriority


class _FakeScript:
    def __init__(self, result: Any) -> None:
        self.result = result
        self.calls: int = 0

    async def __call__(self, *, keys: list[str], args: list[str]) -> Any:
        self.calls += 1
        return self.result


def _make_queue(script_result: Any = None) -> tuple[RedisTaskQueue, _FakeScript]:
    fake_script = _FakeScript(script_result)
    fake_client = MagicMock()
    fake_client.register_script.return_value = fake_script
    broker = RedisTaskQueue(fake_client, key_prefix="dtq_unit")
    return broker, fake_script


@pytest.mark.parametrize("bad_value", [True, False, 1.5, "1", -1])
async def test_rejects_bool_float_non_int_or_negative_fencing_tokens(bad_value: Any) -> None:
    broker, script = _make_queue([1, "queued"])
    tid = uuid.uuid4()
    token = uuid.uuid4()

    with pytest.raises(ValueError, match="min_fencing_token"):
        await broker.enqueue(tid, TaskPriority.HIGH, min_fencing_token=bad_value)

    with pytest.raises(ValueError, match="fencing_token"):
        await broker.ack(tid, lease_token=token, fencing_token=bad_value)

    with pytest.raises(ValueError, match="fencing_token"):
        await broker.renew_lease(
            tid,
            lease_token=token,
            fencing_token=bad_value,
            lease_ttl_seconds=10,
        )

    with pytest.raises(ValueError, match="fencing_token"):
        await broker.requeue(
            tid,
            TaskPriority.HIGH,
            lease_token=token,
            fencing_token=bad_value,
        )

    assert script.calls == 0


async def test_enqueue_delayed_rejects_naive_datetime() -> None:
    broker, script = _make_queue([1, "delayed"])
    with pytest.raises(ValueError, match="timezone-aware"):
        await broker.enqueue_delayed(
            uuid.uuid4(),
            TaskPriority.MEDIUM,
            datetime(2026, 12, 30, 10, 0, 0),
        )
    assert script.calls == 0


async def test_claim_with_empty_allowed_queues_returns_none_without_redis_call() -> None:
    broker, script = _make_queue(["empty"])
    result = await broker.claim("worker-1", lease_ttl_seconds=30, queues=[])
    assert result is None
    assert script.calls == 0


async def test_invalid_lua_result_raises_value_error() -> None:
    tid = uuid.uuid4()
    token = uuid.uuid4()

    enq_broker, _ = _make_queue([0, "invalid_fencing_seed"])
    with pytest.raises(ValueError, match="invalid_fencing_seed"):
        await enq_broker.enqueue(tid, TaskPriority.HIGH)

    ack_broker, _ = _make_queue([0, "invalid_tombstone_ttl"])
    with pytest.raises(ValueError, match="invalid_tombstone_ttl"):
        await ack_broker.ack(tid, lease_token=token, fencing_token=1)

    ren_broker, _ = _make_queue([0, "invalid_lease_ttl"])
    with pytest.raises(ValueError, match="invalid_lease_ttl"):
        await ren_broker.renew_lease(tid, lease_token=token, fencing_token=1, lease_ttl_seconds=5)

    req_broker, _ = _make_queue([0, "invalid_priority"])
    with pytest.raises(ValueError, match="invalid_priority"):
        await req_broker.requeue(tid, TaskPriority.HIGH, lease_token=token, fencing_token=1)

    rm_broker, _ = _make_queue([0, "invalid_tombstone_ttl"])
    with pytest.raises(ValueError, match="invalid_tombstone_ttl"):
        await rm_broker.remove_queued(tid)


@pytest.mark.parametrize("bad_raw", ["oops", [], [1], ["not-an-int", "queued"], [True, "queued"]])
async def test_malformed_lua_response_shape_raises_runtime_error(bad_raw: Any) -> None:
    broker, _ = _make_queue(bad_raw)
    with pytest.raises(RuntimeError):
        await broker.enqueue(uuid.uuid4(), TaskPriority.HIGH)
