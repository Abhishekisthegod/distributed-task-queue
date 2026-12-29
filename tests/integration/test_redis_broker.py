"""Real Redis 7 integration tests for Checkpoint 2 Lua scripts and RedisTaskQueue.

Run against Docker Compose Redis by setting TEST_REDIS_URL:
    $env:TEST_REDIS_URL="redis://localhost:6379/0"
    pytest tests/integration/test_redis_broker.py -v

Each test uses an isolated random key prefix and deletes only its own keys on teardown.
"""

from __future__ import annotations

import asyncio
import os
import uuid
from collections import Counter
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta

import pytest
from redis.asyncio import Redis
from redis.exceptions import RedisError

from dtq.broker.queue import MissingTaskStateError, RedisTaskQueue
from dtq.domain.enums import TaskPriority

REDIS_URL = os.getenv("TEST_REDIS_URL")

pytestmark = pytest.mark.skipif(
    not REDIS_URL,
    reason="TEST_REDIS_URL is not set; skipping live Redis 7 integration suite.",
)


@pytest.fixture
async def redis_client() -> AsyncIterator[Redis]:
    assert REDIS_URL is not None
    client: Redis = Redis.from_url(REDIS_URL, decode_responses=True)
    try:
        yield client
    finally:
        await client.aclose()


@pytest.fixture
async def queue(redis_client: Redis) -> AsyncIterator[RedisTaskQueue]:
    prefix = f"dtq_test_{uuid.uuid4().hex[:12]}"
    broker = RedisTaskQueue(
        redis_client,
        key_prefix=prefix,
        terminal_state_ttl_seconds=120,
        notify_max_length=64,
    )
    try:
        yield broker
    finally:
        cursor = 0
        pattern = f"{prefix}:*"
        while True:
            cursor, keys = await redis_client.scan(cursor=cursor, match=pattern, count=200)
            if keys:
                await redis_client.delete(*keys)
            if cursor == 0:
                break


async def test_redis_maxmemory_policy_is_noeviction(redis_client: Redis) -> None:
    cfg = await redis_client.config_get("maxmemory-policy")
    assert cfg.get("maxmemory-policy") == "noeviction"


async def test_fifo_ordering_within_priority_queue(queue: RedisTaskQueue) -> None:
    ids = [uuid.uuid4() for _ in range(4)]
    for task_id in ids:
        res = await queue.enqueue(task_id, TaskPriority.MEDIUM)
        assert res.inserted is True
        assert res.state == "queued"

    claimed_ids: list[uuid.UUID] = []
    for _ in range(4):
        claimed = await queue.claim("worker-1", lease_ttl_seconds=30)
        assert claimed is not None
        claimed_ids.append(claimed.task_id)

    assert claimed_ids == ids
    assert await queue.claim("worker-1", lease_ttl_seconds=30) is None


async def test_wfq_5_2_1_distribution_and_no_starvation(
    queue: RedisTaskQueue,
    redis_client: Redis,
) -> None:
    for _ in range(15):
        await queue.enqueue(uuid.uuid4(), TaskPriority.HIGH)
        await queue.enqueue(uuid.uuid4(), TaskPriority.MEDIUM)
        await queue.enqueue(uuid.uuid4(), TaskPriority.LOW)

    claimed_priorities: list[TaskPriority] = []
    for _ in range(16):
        claimed = await queue.claim("worker-1", lease_ttl_seconds=30)
        assert claimed is not None
        claimed_priorities.append(claimed.priority)

    counts = Counter(claimed_priorities)
    assert counts[TaskPriority.HIGH] == 10
    assert counts[TaskPriority.MEDIUM] == 4
    assert counts[TaskPriority.LOW] == 2
    assert int(await redis_client.get(queue.keys.wfq_cursor)) == 16

    # Empty claim does not advance WFQ cursor.
    subset_empty = await queue.claim(
        "worker-1",
        lease_ttl_seconds=30,
        queues=[TaskPriority.HIGH],
    )
    assert subset_empty is not None
    cursor_before_empty = int(await redis_client.get(queue.keys.wfq_cursor))
    # Drain remaining HIGH tasks.
    while await queue.claim("worker-1", lease_ttl_seconds=30, queues=[TaskPriority.HIGH]):
        cursor_before_empty = int(await redis_client.get(queue.keys.wfq_cursor))
    assert int(await redis_client.get(queue.keys.wfq_cursor)) == cursor_before_empty


async def test_selected_priority_subset_preserves_2_to_1_fairness(queue: RedisTaskQueue) -> None:
    for _ in range(10):
        await queue.enqueue(uuid.uuid4(), TaskPriority.HIGH)
        await queue.enqueue(uuid.uuid4(), TaskPriority.MEDIUM)
        await queue.enqueue(uuid.uuid4(), TaskPriority.LOW)

    claimed_priorities: list[TaskPriority] = []
    for _ in range(6):
        claimed = await queue.claim(
            "worker-ml",
            lease_ttl_seconds=30,
            queues=[TaskPriority.MEDIUM, TaskPriority.LOW],
        )
        assert claimed is not None
        claimed_priorities.append(claimed.priority)

    counts = Counter(claimed_priorities)
    assert counts[TaskPriority.HIGH] == 0
    assert counts[TaskPriority.MEDIUM] == 4
    assert counts[TaskPriority.LOW] == 2


async def test_concurrent_claims_have_zero_duplicates(queue: RedisTaskQueue) -> None:
    total = 25
    expected_ids = {uuid.uuid4() for _ in range(total)}
    for task_id in expected_ids:
        await queue.enqueue(task_id, TaskPriority.HIGH)

    results = await asyncio.gather(
        *[queue.claim(f"worker-{i}", lease_ttl_seconds=30) for i in range(total + 5)]
    )
    claimed = [item for item in results if item is not None]
    assert len(claimed) == total
    assert {item.task_id for item in claimed} == expected_ids


async def test_notify_list_is_bounded(queue: RedisTaskQueue, redis_client: Redis) -> None:
    for _ in range(100):
        await queue.enqueue(uuid.uuid4(), TaskPriority.LOW)

    notify_len = await redis_client.llen(queue.keys.queue_notify)
    assert notify_len == 64
    assert await queue.wait_for_notification(timeout_seconds=1) is True


async def test_duplicate_enqueue_across_queued_delayed_inflight_and_terminal(
    queue: RedisTaskQueue,
    redis_client: Redis,
) -> None:
    # 1. Queued (simulates crash before Postgres update + duplicate outbox publish)
    t_queued = uuid.uuid4()
    assert (await queue.enqueue(t_queued, TaskPriority.HIGH)).inserted is True
    dup_q = await queue.enqueue(t_queued, TaskPriority.HIGH)
    assert dup_q.inserted is False
    assert dup_q.state == "queued"
    assert await redis_client.llen(queue.keys.queue_high) == 1

    # 2. Delayed
    t_delayed = uuid.uuid4()
    future = datetime.now(UTC) + timedelta(minutes=10)
    assert (await queue.enqueue_delayed(t_delayed, TaskPriority.MEDIUM, future)).inserted is True
    dup_d = await queue.enqueue(t_delayed, TaskPriority.MEDIUM)
    assert dup_d.inserted is False
    assert dup_d.state == "delayed"

    # 3. Inflight
    claimed = await queue.claim("worker-1", lease_ttl_seconds=30)
    assert claimed is not None and claimed.task_id == t_queued
    dup_i = await queue.enqueue(t_queued, TaskPriority.HIGH)
    assert dup_i.inserted is False
    assert dup_i.state == "inflight"

    # 4. Terminal tombstone with TTL and preserved fencing_token
    ack_res = await queue.ack(
        t_queued,
        lease_token=claimed.lease_token,
        fencing_token=claimed.fencing_token,
    )
    assert ack_res.ok is True
    assert ack_res.reason == "acked"
    ttl = await redis_client.ttl(queue.keys.task_state(t_queued))
    assert 0 < ttl <= 120
    assert int(await redis_client.hget(queue.keys.task_state(t_queued), "fencing_token")) == 1

    dup_t = await queue.enqueue(t_queued, TaskPriority.HIGH)
    assert dup_t.inserted is False
    assert dup_t.state == "terminal"


@pytest.mark.parametrize(
    "priority",
    [TaskPriority.HIGH, TaskPriority.MEDIUM, TaskPriority.LOW],
)
async def test_missing_state_hash_with_queued_task_prevents_duplicate_and_safe_claim(
    queue: RedisTaskQueue,
    redis_client: Redis,
    priority: TaskPriority,
) -> None:
    task_id = uuid.uuid4()
    assert (await queue.enqueue(task_id, priority, min_fencing_token=5)).inserted is True

    # Simulate missing state hash while task_id remains in priority list.
    await redis_client.delete(queue.keys.task_state(task_id))

    # claim_task.lua must NOT HINCRBY from 0; must return task to queue and fail safely.
    with pytest.raises(MissingTaskStateError) as exc_info:
        await queue.claim("worker-1", lease_ttl_seconds=30)
    assert exc_info.value.task_id == task_id
    assert exc_info.value.priority == priority
    assert await redis_client.exists(queue.keys.task_state(task_id)) == 0
    assert await redis_client.llen(queue.keys.queue_for_priority(priority)) == 1

    # enqueue_task.lua detects existing list member via LPOS and repairs state hash.
    dup = await queue.enqueue(task_id, priority, min_fencing_token=5)
    assert dup.inserted is False
    assert dup.state == "queued"
    assert await redis_client.llen(queue.keys.queue_for_priority(priority)) == 1
    assert await redis_client.hget(queue.keys.task_state(task_id), "state") == "queued"

    # State hash exists with state='queued' but missing fencing_token seed -> must fail safely.
    await redis_client.hdel(queue.keys.task_state(task_id), "fencing_token")
    with pytest.raises(MissingTaskStateError) as seed_exc:
        await queue.claim("worker-1", lease_ttl_seconds=30)
    assert seed_exc.value.task_id == task_id
    assert await redis_client.hget(queue.keys.task_state(task_id), "fencing_token") is None
    assert await redis_client.llen(queue.keys.queue_for_priority(priority)) == 1


async def test_missing_state_hash_with_inflight_task_protects_lease(
    queue: RedisTaskQueue,
    redis_client: Redis,
) -> None:
    task_id = uuid.uuid4()
    await queue.enqueue(task_id, TaskPriority.HIGH, min_fencing_token=3)
    claimed = await queue.claim("worker-1", lease_ttl_seconds=30)
    assert claimed is not None and claimed.fencing_token == 4

    # Delete state hash while task remains actively inflight.
    await redis_client.delete(queue.keys.task_state(task_id))

    # enqueue detects inflight via ZSCORE and repairs state='inflight' without duplicate.
    dup = await queue.enqueue(task_id, TaskPriority.HIGH, min_fencing_token=3)
    assert dup.inserted is False
    assert dup.state == "inflight"
    assert await redis_client.hget(queue.keys.task_state(task_id), "state") == "inflight"
    assert await redis_client.hget(queue.keys.task_state(task_id), "fencing_token") is None

    # remove_queued must refuse to touch inflight task even with missing state hash.
    await redis_client.delete(queue.keys.task_state(task_id))
    rm = await queue.remove_queued(task_id)
    assert rm.removed is False
    assert rm.reason == "inflight"
    assert await redis_client.zscore(queue.keys.queue_inflight, str(task_id)) is not None

    # ack/renew/requeue must reject because state fencing_token is missing.
    assert (
        await queue.renew_lease(
            task_id,
            lease_token=claimed.lease_token,
            fencing_token=claimed.fencing_token,
            lease_ttl_seconds=30,
        )
    ).ok is False
    assert (
        await queue.ack(
            task_id,
            lease_token=claimed.lease_token,
            fencing_token=claimed.fencing_token,
        )
    ).ok is False
    assert (
        await queue.requeue(
            task_id,
            TaskPriority.HIGH,
            lease_token=claimed.lease_token,
            fencing_token=claimed.fencing_token,
        )
    ).ok is False


async def test_expired_lease_rejected_on_renew_ack_and_requeue(
    queue: RedisTaskQueue,
    redis_client: Redis,
) -> None:
    task_id = uuid.uuid4()
    await queue.enqueue(task_id, TaskPriority.HIGH)
    claimed = await queue.claim("worker-1", lease_ttl_seconds=0.15)
    assert claimed is not None

    await asyncio.sleep(0.25)
    original_score = await redis_client.zscore(queue.keys.queue_inflight, str(task_id))
    assert original_score is not None

    renew_res = await queue.renew_lease(
        task_id,
        lease_token=claimed.lease_token,
        fencing_token=claimed.fencing_token,
        lease_ttl_seconds=30,
    )
    assert renew_res.ok is False
    assert renew_res.reason == "lease_expired"
    assert await redis_client.zscore(queue.keys.queue_inflight, str(task_id)) == original_score

    ack_res = await queue.ack(
        task_id,
        lease_token=claimed.lease_token,
        fencing_token=claimed.fencing_token,
    )
    assert ack_res.ok is False
    assert ack_res.reason == "lease_expired"
    assert await redis_client.zscore(queue.keys.queue_inflight, str(task_id)) == original_score

    requeue_res = await queue.requeue(
        task_id,
        TaskPriority.HIGH,
        lease_token=claimed.lease_token,
        fencing_token=claimed.fencing_token,
    )
    assert requeue_res.ok is False
    assert requeue_res.reason == "lease_expired"
    assert await redis_client.llen(queue.keys.queue_high) == 0


async def test_exact_three_way_fencing_equality_enforced(
    queue: RedisTaskQueue,
    redis_client: Redis,
) -> None:
    task_id = uuid.uuid4()
    await queue.enqueue(task_id, TaskPriority.HIGH, min_fencing_token=1)
    claimed = await queue.claim("worker-1", lease_ttl_seconds=30)
    assert claimed is not None and claimed.fencing_token == 2

    # 1. Supplied != meta & state (stale generation 1)
    assert (
        await queue.renew_lease(
            task_id,
            lease_token=claimed.lease_token,
            fencing_token=1,
            lease_ttl_seconds=30,
        )
    ).reason == "fencing_token_mismatch"

    # 2. Supplied == meta (2), but state advanced to 3 (meta != state)
    await redis_client.hset(queue.keys.task_state(task_id), "fencing_token", "3")
    for op in (
        queue.renew_lease(
            task_id,
            lease_token=claimed.lease_token,
            fencing_token=2,
            lease_ttl_seconds=30,
        ),
        queue.ack(
            task_id,
            lease_token=claimed.lease_token,
            fencing_token=2,
        ),
        queue.requeue(
            task_id,
            TaskPriority.HIGH,
            lease_token=claimed.lease_token,
            fencing_token=2,
        ),
    ):
        res = await op
        assert res.ok is False
        assert res.reason == "fencing_token_mismatch"

    # 3. Supplied == state (3), but meta still 2 (supplied != meta)
    assert (
        await queue.ack(
            task_id,
            lease_token=claimed.lease_token,
            fencing_token=3,
        )
    ).reason == "fencing_token_mismatch"

    # Restore matching state=2 and confirm valid renew + ack succeed.
    await redis_client.hset(queue.keys.task_state(task_id), "fencing_token", "2")
    assert (
        await queue.renew_lease(
            task_id,
            lease_token=claimed.lease_token,
            fencing_token=2,
            lease_ttl_seconds=45,
        )
    ).ok is True
    assert (
        await queue.ack(
            task_id,
            lease_token=claimed.lease_token,
            fencing_token=2,
        )
    ).ok is True


async def test_requeue_is_duplicate_safe_and_preserves_monotonic_fencing(
    queue: RedisTaskQueue,
    redis_client: Redis,
) -> None:
    task_id = uuid.uuid4()
    await queue.enqueue(task_id, TaskPriority.MEDIUM, min_fencing_token=0)
    c1 = await queue.claim("worker-1", lease_ttl_seconds=30)
    assert c1 is not None and c1.fencing_token == 1

    # Requeue to head; fencing_token stays 1 until next claim increments it to 2.
    rq = await queue.requeue(
        task_id,
        TaskPriority.MEDIUM,
        lease_token=c1.lease_token,
        fencing_token=c1.fencing_token,
        front=True,
    )
    assert rq.ok is True
    assert rq.reason == "requeued"

    # Duplicate enqueue after requeue must be suppressed.
    dup = await queue.enqueue(task_id, TaskPriority.MEDIUM, min_fencing_token=0)
    assert dup.inserted is False
    assert dup.state == "queued"
    assert await redis_client.llen(queue.keys.queue_medium) == 1

    # Next claim produces strictly higher fencing_token=2.
    c2 = await queue.claim("worker-2", lease_ttl_seconds=30)
    assert c2 is not None and c2.task_id == task_id
    assert c2.fencing_token == 2

    # Old worker's token/generation rejected.
    assert (
        await queue.ack(task_id, lease_token=c1.lease_token, fencing_token=c1.fencing_token)
    ).ok is False
    assert (
        await queue.ack(task_id, lease_token=c2.lease_token, fencing_token=c2.fencing_token)
    ).ok is True


async def test_remove_queued_cleans_queue_and_delayed_and_protects_inflight(
    queue: RedisTaskQueue,
) -> None:
    t_queued = uuid.uuid4()
    t_delayed = uuid.uuid4()
    t_inflight = uuid.uuid4()

    await queue.enqueue(t_queued, TaskPriority.LOW)
    await queue.enqueue_delayed(
        t_delayed,
        TaskPriority.HIGH,
        datetime.now(UTC) + timedelta(minutes=5),
    )
    await queue.enqueue(t_inflight, TaskPriority.HIGH)
    claimed = await queue.claim("worker-1", lease_ttl_seconds=30)
    assert claimed is not None and claimed.task_id == t_inflight

    assert (await queue.remove_queued(t_queued)).removed is True
    assert (await queue.remove_queued(t_delayed)).removed is True
    rm_inf = await queue.remove_queued(t_inflight)
    assert rm_inf.removed is False
    assert rm_inf.reason == "inflight"

    depths = await queue.get_queue_depths()
    assert depths.high == 0
    assert depths.medium == 0
    assert depths.low == 0
    assert depths.delayed == 0
    assert depths.inflight == 1


async def test_partial_state_hash_missing_or_corrupt_state_is_preserved_and_recoverable(
    queue: RedisTaskQueue,
    redis_client: Redis,
) -> None:
    task_id = uuid.uuid4()
    await queue.enqueue(task_id, TaskPriority.HIGH, min_fencing_token=4)
    cursor_before = await redis_client.get(queue.keys.wfq_cursor)

    # 1. fencing_token present, 'state' field deleted -> must NOT drop task or advance cursor.
    await redis_client.hdel(queue.keys.task_state(task_id), "state")
    with pytest.raises(MissingTaskStateError) as missing_exc:
        await queue.claim("worker-1", lease_ttl_seconds=30)
    assert missing_exc.value.detail == "missing_state_field"
    assert await redis_client.llen(queue.keys.queue_high) == 1
    assert await redis_client.get(queue.keys.wfq_cursor) == cursor_before

    # 2. Corrupted state string -> still restored safely without advancing cursor.
    await redis_client.hset(queue.keys.task_state(task_id), "state", "corrupted_xyz")
    with pytest.raises(MissingTaskStateError) as corrupt_exc:
        await queue.claim("worker-1", lease_ttl_seconds=30)
    assert corrupt_exc.value.detail == "corrupted_xyz"
    assert await redis_client.llen(queue.keys.queue_high) == 1
    assert await redis_client.get(queue.keys.wfq_cursor) == cursor_before

    # 3. Once state is restored, task remains recoverable with monotonic fencing_token 4 -> 5.
    await redis_client.hset(queue.keys.task_state(task_id), "state", "queued")
    claimed = await queue.claim("worker-1", lease_ttl_seconds=30)
    assert claimed is not None and claimed.task_id == task_id
    assert claimed.fencing_token == 5


async def test_missing_state_restoration_prevents_duplicates_and_preserves_wfq_cursor(
    queue: RedisTaskQueue,
    redis_client: Redis,
) -> None:
    task_id = uuid.uuid4()
    await queue.enqueue(task_id, TaskPriority.MEDIUM, min_fencing_token=2)
    # Inject a zombie duplicate copy of task_id in the queue list and delete state hash.
    await redis_client.lpush(queue.keys.queue_medium, str(task_id))
    await redis_client.delete(queue.keys.task_state(task_id))
    cursor_before = await redis_client.get(queue.keys.wfq_cursor)

    with pytest.raises(MissingTaskStateError):
        await queue.claim("worker-1", lease_ttl_seconds=30)

    # LPOS guard prevented re-inserting a second copy; cursor did not advance.
    assert await redis_client.llen(queue.keys.queue_medium) == 1
    assert await redis_client.get(queue.keys.wfq_cursor) == cursor_before


async def test_concurrent_claim_vs_remove_queued_is_mutually_exclusive(
    queue: RedisTaskQueue,
) -> None:
    for _ in range(15):
        task_id = uuid.uuid4()
        await queue.enqueue(task_id, TaskPriority.HIGH)

        claim_res, remove_res = await asyncio.gather(
            queue.claim("worker-1", lease_ttl_seconds=30),
            queue.remove_queued(task_id),
        )

        # Exactly one side wins: never both claimed AND removed.
        if claim_res is not None:
            assert claim_res.task_id == task_id
            assert remove_res.removed is False
            assert remove_res.reason == "inflight"
            assert (
                await queue.ack(
                    task_id,
                    lease_token=claim_res.lease_token,
                    fencing_token=claim_res.fencing_token,
                )
            ).ok is True
        else:
            assert remove_res.removed is True
            assert remove_res.reason == "removed"
            assert await queue.claim("worker-2", lease_ttl_seconds=30) is None


async def test_wrong_lease_token_rejected_across_ack_renew_and_requeue(
    queue: RedisTaskQueue,
) -> None:
    task_id = uuid.uuid4()
    await queue.enqueue(task_id, TaskPriority.HIGH)
    claimed = await queue.claim("worker-1", lease_ttl_seconds=30)
    assert claimed is not None

    wrong_token = uuid.uuid4()
    assert (
        await queue.renew_lease(
            task_id,
            lease_token=wrong_token,
            fencing_token=claimed.fencing_token,
            lease_ttl_seconds=60,
        )
    ).reason == "lease_token_mismatch"
    assert (
        await queue.ack(
            task_id,
            lease_token=wrong_token,
            fencing_token=claimed.fencing_token,
        )
    ).reason == "lease_token_mismatch"
    assert (
        await queue.requeue(
            task_id,
            TaskPriority.HIGH,
            lease_token=wrong_token,
            fencing_token=claimed.fencing_token,
        )
    ).reason == "lease_token_mismatch"

    # Original lease remains valid.
    assert (
        await queue.ack(
            task_id,
            lease_token=claimed.lease_token,
            fencing_token=claimed.fencing_token,
        )
    ).ok is True


async def test_missing_state_hash_on_delayed_task_repairs_without_duplicate(
    queue: RedisTaskQueue,
    redis_client: Redis,
) -> None:
    task_id = uuid.uuid4()
    run_at = datetime.now(UTC) + timedelta(minutes=15)
    await queue.enqueue_delayed(task_id, TaskPriority.LOW, run_at, min_fencing_token=2)
    await redis_client.delete(queue.keys.task_state(task_id))

    dup = await queue.enqueue_delayed(task_id, TaskPriority.LOW, run_at, min_fencing_token=2)
    assert dup.inserted is False
    assert dup.state == "delayed"
    assert await redis_client.zcard(queue.keys.queue_delayed) == 1
    assert await redis_client.hget(queue.keys.task_state(task_id), "state") == "delayed"
    assert await redis_client.hget(queue.keys.task_state(task_id), "fencing_token") is None


async def test_requeue_with_mismatched_priority_rejected_without_mutation(
    queue: RedisTaskQueue,
    redis_client: Redis,
) -> None:
    task_id = uuid.uuid4()
    await queue.enqueue(task_id, TaskPriority.HIGH)
    claimed = await queue.claim("worker-1", lease_ttl_seconds=30)
    assert claimed is not None

    mismatch = await queue.requeue(
        task_id,
        TaskPriority.LOW,
        lease_token=claimed.lease_token,
        fencing_token=claimed.fencing_token,
    )
    assert mismatch.ok is False
    assert mismatch.reason == "priority_mismatch"

    # No Redis structures mutated: still inflight, meta intact, LOW queue empty.
    assert await redis_client.llen(queue.keys.queue_low) == 0
    assert await redis_client.zscore(queue.keys.queue_inflight, str(task_id)) is not None
    assert await redis_client.exists(queue.keys.inflight_meta(task_id)) == 1
    assert await redis_client.hget(queue.keys.task_state(task_id), "state") == "inflight"

    # Matching priority requeue still succeeds.
    ok = await queue.requeue(
        task_id,
        TaskPriority.HIGH,
        lease_token=claimed.lease_token,
        fencing_token=claimed.fencing_token,
    )
    assert ok.ok is True


async def test_double_ack_and_double_requeue_rejected(queue: RedisTaskQueue) -> None:
    t_ack = uuid.uuid4()
    await queue.enqueue(t_ack, TaskPriority.HIGH)
    c_ack = await queue.claim("worker-1", lease_ttl_seconds=30)
    assert c_ack is not None

    assert (
        await queue.ack(t_ack, lease_token=c_ack.lease_token, fencing_token=c_ack.fencing_token)
    ).ok is True
    second_ack = await queue.ack(
        t_ack,
        lease_token=c_ack.lease_token,
        fencing_token=c_ack.fencing_token,
    )
    assert second_ack.ok is False
    assert second_ack.reason == "lease_expired"

    t_req = uuid.uuid4()
    await queue.enqueue(t_req, TaskPriority.MEDIUM)
    c_req = await queue.claim("worker-1", lease_ttl_seconds=30)
    assert c_req is not None

    assert (
        await queue.requeue(
            t_req,
            TaskPriority.MEDIUM,
            lease_token=c_req.lease_token,
            fencing_token=c_req.fencing_token,
        )
    ).ok is True
    second_req = await queue.requeue(
        t_req,
        TaskPriority.MEDIUM,
        lease_token=c_req.lease_token,
        fencing_token=c_req.fencing_token,
    )
    assert second_req.ok is False
    assert second_req.reason == "lease_expired"


async def test_redis_connection_failure_propagates() -> None:
    bad_client: Redis = Redis.from_url(
        "redis://127.0.0.1:1/0",
        decode_responses=True,
        socket_connect_timeout=0.5,
        socket_timeout=0.5,
    )
    try:
        broker = RedisTaskQueue(bad_client, key_prefix="dtq_unreachable")
        with pytest.raises(RedisError):
            await broker.enqueue(uuid.uuid4(), TaskPriority.HIGH)
    finally:
        await bad_client.aclose()
