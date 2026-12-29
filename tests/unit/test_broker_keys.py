"""Unit tests for centralized RedisKeys builder."""

from __future__ import annotations

import uuid

import pytest

from dtq.broker.keys import RedisKeys
from dtq.domain.enums import TaskPriority


def test_default_keyspace_names() -> None:
    keys = RedisKeys()
    task_id = uuid.uuid4()

    assert keys.queue_high == "dtq:queue:high"
    assert keys.queue_medium == "dtq:queue:medium"
    assert keys.queue_low == "dtq:queue:low"
    assert keys.queue_for_priority(TaskPriority.HIGH) == "dtq:queue:high"
    assert keys.queue_for_priority(TaskPriority.MEDIUM) == "dtq:queue:medium"
    assert keys.queue_for_priority(TaskPriority.LOW) == "dtq:queue:low"
    assert keys.queue_delayed == "dtq:queue:delayed"
    assert keys.queue_inflight == "dtq:queue:inflight"
    assert keys.wfq_cursor == "dtq:wfq:cursor"
    assert keys.queue_notify == "dtq:queue:notify"
    assert keys.task_state_prefix == "dtq:task:state:"
    assert keys.inflight_meta_prefix == "dtq:inflight:meta:"
    assert keys.task_state(task_id) == f"dtq:task:state:{task_id}"
    assert keys.inflight_meta(task_id) == f"dtq:inflight:meta:{task_id}"
    assert keys.worker_heartbeat_prefix == "dtq:worker:hb:"
    assert keys.worker_heartbeat("worker-1") == "dtq:worker:hb:worker-1"
    assert keys.workers_active == "dtq:workers:active"


def test_custom_prefix_is_normalized() -> None:
    keys = RedisKeys(prefix="  dtq_test:  ")
    assert keys.prefix == "dtq_test"
    assert keys.queue_high == "dtq_test:queue:high"
    assert keys.task_state("abc") == "dtq_test:task:state:abc"


def test_blank_prefix_rejected() -> None:
    with pytest.raises(ValueError, match="must not be empty"):
        RedisKeys(prefix="   :")
