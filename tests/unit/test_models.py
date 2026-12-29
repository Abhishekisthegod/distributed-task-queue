"""Unit tests for SQLAlchemy 2.0 ORM models, constraints, and relationships."""

from __future__ import annotations

import uuid

import pytest
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from dtq.db.models import DeadLetterTask, Task, TaskAttempt, TaskEvent, Worker
from dtq.domain.enums import (
    AttemptStatus,
    DLQStatus,
    FailureReason,
    TaskEventType,
    TaskPriority,
    TaskStatus,
    WorkerStatus,
)


async def test_full_relational_graph_and_cascade_delete(db_session: AsyncSession) -> None:
    worker = Worker(
        id="worker-host-1",
        hostname="host-1",
        pid=1234,
        status=WorkerStatus.ACTIVE.value,
        max_concurrency=4,
        queues=["high", "medium", "low"],
    )
    lease = uuid.uuid4()
    task = Task(
        task_type="email.send",
        payload={"to": "user@example.com"},
        priority=TaskPriority.HIGH.value,
        status=TaskStatus.RUNNING.value,
        assigned_worker_id=worker.id,
        lease_token=lease,
        current_attempt=1,
    )
    db_session.add_all([worker, task])
    await db_session.flush()

    attempt = TaskAttempt(
        task_id=task.id,
        attempt_number=1,
        worker_id=worker.id,
        lease_token=lease,
        status=AttemptStatus.FAILED.value,
        error_type="ConnectionError",
        error_message="SMTP unavailable",
        is_retryable=True,
    )
    dlq = DeadLetterTask(
        task_id=task.id,
        task_type=task.task_type,
        priority=task.priority,
        payload=task.payload,
        failure_reason=FailureReason.MAX_RETRIES_EXCEEDED.value,
        last_error_type="ConnectionError",
        last_error_message="SMTP unavailable",
        total_attempts=1,
        dlq_status=DLQStatus.UNRESOLVED.value,
    )
    event = TaskEvent(
        task_id=task.id,
        event_type=TaskEventType.MOVED_TO_DLQ.value,
        worker_id=worker.id,
        metadata_={"attempt": 1},
    )
    db_session.add_all([attempt, dlq, event])
    await db_session.commit()

    # Cascade delete task -> removes attempts, dlq_entry, and events
    await db_session.delete(task)
    await db_session.commit()

    assert (await db_session.execute(select(TaskAttempt))).scalars().all() == []
    assert (await db_session.execute(select(DeadLetterTask))).scalars().all() == []
    assert (await db_session.execute(select(TaskEvent))).scalars().all() == []
    # Worker remains intact
    assert await db_session.get(Worker, worker.id) is not None


async def test_idempotency_key_unique_when_not_null(db_session: AsyncSession) -> None:
    db_session.add_all(
        [
            Task(task_type="a", payload={}, idempotency_key=None),
            Task(task_type="a", payload={}, idempotency_key=None),
            Task(task_type="a", payload={}, idempotency_key="idem-1"),
        ]
    )
    await db_session.commit()

    db_session.add(Task(task_type="a", payload={}, idempotency_key="idem-1"))
    with pytest.raises(IntegrityError):
        await db_session.commit()
    await db_session.rollback()


async def test_check_constraints_reject_invalid_values(db_session: AsyncSession) -> None:
    db_session.add(Task(task_type="a", payload={}, priority="URGENT"))
    with pytest.raises(IntegrityError):
        await db_session.commit()
    await db_session.rollback()

    db_session.add(Task(task_type="a", payload={}, max_retries=-1))
    with pytest.raises(IntegrityError):
        await db_session.commit()
    await db_session.rollback()

    db_session.add(Task(task_type="a", payload={}, status="UNKNOWN"))
    with pytest.raises(IntegrityError):
        await db_session.commit()
    await db_session.rollback()

    db_session.add(Task(task_type="a", payload={}, fencing_token=-1))
    with pytest.raises(IntegrityError):
        await db_session.commit()
    await db_session.rollback()


async def test_task_fencing_token_defaults_to_zero(db_session: AsyncSession) -> None:
    task = Task(task_type="email.send", payload={})
    db_session.add(task)
    await db_session.commit()
    await db_session.refresh(task)
    assert task.fencing_token == 0


async def test_unique_attempt_number_per_task(db_session: AsyncSession) -> None:
    task = Task(task_type="email.send", payload={})
    db_session.add(task)
    await db_session.flush()

    db_session.add(TaskAttempt(task_id=task.id, attempt_number=1, lease_token=uuid.uuid4()))
    await db_session.commit()

    db_session.add(TaskAttempt(task_id=task.id, attempt_number=1, lease_token=uuid.uuid4()))
    with pytest.raises(IntegrityError):
        await db_session.commit()
    await db_session.rollback()


async def test_task_attempt_fencing_token_default_and_non_negative(
    db_session: AsyncSession,
) -> None:
    task = Task(task_type="email.send", payload={})
    db_session.add(task)
    await db_session.flush()

    attempt = TaskAttempt(task_id=task.id, attempt_number=1, lease_token=uuid.uuid4())
    db_session.add(attempt)
    await db_session.commit()
    await db_session.refresh(attempt)
    assert attempt.fencing_token == 0

    db_session.add(
        TaskAttempt(
            task_id=task.id,
            attempt_number=2,
            lease_token=uuid.uuid4(),
            fencing_token=-1,
        )
    )
    with pytest.raises(IntegrityError):
        await db_session.commit()
    await db_session.rollback()
