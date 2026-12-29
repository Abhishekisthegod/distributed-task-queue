"""Unit tests for orphaned Redis inflight cleanup guards and outbox ENQUEUED metadata."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from redis.exceptions import ConnectionError as RedisConnectionError
from sqlalchemy import select

from dtq.broker.queue import InflightCandidate, PromoteResult, ReapResult
from dtq.config import Settings
from dtq.db.models import Base, Task, TaskEvent
from dtq.db.session import DatabaseManager
from dtq.domain.enums import TaskEventType, TaskPriority, TaskStatus
from dtq.services.lease_reaper import LeaseReaperService
from dtq.services.outbox_reconciler import OutboxReconcilerService


def _sqlite_settings(tmp_path: Path, *, batch_size: int = 50) -> Settings:
    db_file = tmp_path / "unit_orphan.db"
    return Settings(
        app_env="test",
        database_url=f"sqlite+aiosqlite:///{db_file.as_posix()}",
        auth_enabled=False,
        reaper_batch_size=batch_size,
        outbox_batch_size=batch_size,
    )


async def _init_db(settings: Settings) -> DatabaseManager:
    manager = DatabaseManager(settings)
    async with manager.engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    return manager


async def _add_task(
    manager: DatabaseManager,
    *,
    status: str,
    fencing_token: int = 1,
    lease_token: uuid.UUID | None = None,
    lease_expires_at: datetime | None = None,
    retry_count: int = 0,
    enqueued_at: datetime | None = None,
    next_run_at: datetime | None = None,
) -> uuid.UUID:
    tid = uuid.uuid4()
    now = datetime.now(UTC)
    async with manager.session_factory() as session, session.begin():
        session.add(
            Task(
                id=tid,
                task_type="demo.job",
                payload={"i": 1},
                priority=TaskPriority.HIGH.value,
                status=status,
                max_retries=3,
                retry_count=retry_count,
                current_attempt=1,
                fencing_token=fencing_token,
                lease_token=lease_token,
                lease_expires_at=lease_expires_at,
                base_backoff_seconds=1.0,
                timeout_seconds=30,
                enqueued_at=enqueued_at,
                next_run_at=next_run_at,
                created_at=now,
                updated_at=now,
            )
        )
    return tid


class _FakeOrphanQueue:
    """Minimal queue stub for testing LeaseReaperService orphan cleanup logic."""

    def __init__(
        self,
        candidates: list[InflightCandidate],
        *,
        list_error: Exception | None = None,
        cleanup_error: Exception | None = None,
    ) -> None:
        self.candidates = list(candidates)
        self.list_error = list_error
        self.cleanup_error = cleanup_error
        self.cleaned_calls: list[dict[str, Any]] = []
        self.list_calls: list[tuple[int, int]] = []

    async def list_expired_inflight(
        self, *, limit: int, offset: int = 0
    ) -> list[InflightCandidate]:
        self.list_calls.append((limit, offset))
        if self.list_error is not None:
            raise self.list_error
        return self.candidates[offset : offset + limit]

    async def cleanup_orphan_inflight(
        self,
        task_id: uuid.UUID,
        *,
        expected_lease_token: uuid.UUID,
        expected_fencing_token: int,
        authoritative_fencing_token: int,
    ) -> ReapResult:
        if self.cleanup_error is not None:
            raise self.cleanup_error
        self.cleaned_calls.append(
            {
                "task_id": task_id,
                "expected_lease_token": expected_lease_token,
                "expected_fencing_token": expected_fencing_token,
                "authoritative_fencing_token": authoritative_fencing_token,
            }
        )
        self.candidates = [c for c in self.candidates if c.task_id != task_id]
        return ReapResult(reaped=True, reason="cleaned")

    async def promote_task(
        self,
        task_id: uuid.UUID,
        priority: TaskPriority,
        *,
        min_fencing_token: int = 0,
        allow_from_terminal: bool = False,
    ) -> PromoteResult:
        return PromoteResult(promoted=True, state="promoted")

    async def reap_inflight(self, *args: Any, **kwargs: Any) -> ReapResult:
        return ReapResult(reaped=True, reason="delayed")


async def test_orphan_cleanup_handles_terminal_states_and_fails_closed(tmp_path: Path) -> None:
    settings = _sqlite_settings(tmp_path)
    manager = await _init_db(settings)
    try:
        future_expiry = datetime.now(UTC) + timedelta(minutes=5)
        t_succeeded = await _add_task(manager, status=TaskStatus.SUCCEEDED.value, fencing_token=2)
        t_dlq = await _add_task(manager, status=TaskStatus.DEAD_LETTER.value, fencing_token=1)
        t_cancelled = await _add_task(manager, status=TaskStatus.CANCELLED.value, fencing_token=1)
        t_running = await _add_task(
            manager,
            status=TaskStatus.RUNNING.value,
            fencing_token=1,
            lease_token=uuid.uuid4(),
            lease_expires_at=future_expiry,
        )
        t_retrying = await _add_task(manager, status=TaskStatus.RETRYING.value, fencing_token=1)
        t_queued = await _add_task(manager, status=TaskStatus.QUEUED.value, fencing_token=1)
        t_term_with_lease = await _add_task(
            manager,
            status=TaskStatus.SUCCEEDED.value,
            fencing_token=1,
            lease_token=uuid.uuid4(),
        )
        t_fencing_ahead = await _add_task(
            manager, status=TaskStatus.SUCCEEDED.value, fencing_token=1
        )
        t_missing_pg = uuid.uuid4()
        t_corrupt_meta = await _add_task(
            manager, status=TaskStatus.SUCCEEDED.value, fencing_token=1
        )

        candidates = [
            InflightCandidate(t_succeeded, 1.0, uuid.uuid4(), 1, "w1", "HIGH"),
            InflightCandidate(t_dlq, 2.0, uuid.uuid4(), 1, "w1", "HIGH"),
            InflightCandidate(t_cancelled, 3.0, uuid.uuid4(), 1, "w1", "HIGH"),
            InflightCandidate(t_running, 4.0, uuid.uuid4(), 1, "w1", "HIGH"),
            InflightCandidate(t_retrying, 5.0, uuid.uuid4(), 1, "w1", "HIGH"),
            InflightCandidate(t_queued, 6.0, uuid.uuid4(), 1, "w1", "HIGH"),
            InflightCandidate(t_term_with_lease, 7.0, uuid.uuid4(), 1, "w1", "HIGH"),
            InflightCandidate(t_fencing_ahead, 8.0, uuid.uuid4(), 5, "w1", "HIGH"),
            InflightCandidate(t_missing_pg, 9.0, uuid.uuid4(), 1, "w1", "HIGH"),
            InflightCandidate(t_corrupt_meta, 10.0, None, 1, "w1", "HIGH"),
        ]
        queue = _FakeOrphanQueue(candidates)
        reaper = LeaseReaperService(db=manager, queue=queue, settings=settings)  # type: ignore[arg-type]

        res = await reaper.run_once()
        assert res.orphans_cleaned == 3
        assert res.redis_errors == 0
        assert {c["task_id"] for c in queue.cleaned_calls} == {
            t_succeeded,
            t_dlq,
            t_cancelled,
        }
        # Confirm authoritative fencing token from PG was passed for t_succeeded (2 >= 1).
        succ_call = next(c for c in queue.cleaned_calls if c["task_id"] == t_succeeded)
        assert succ_call["expected_fencing_token"] == 1
        assert succ_call["authoritative_fencing_token"] == 2
    finally:
        await manager.close()


async def test_orphan_cleanup_paginates_past_running_tasks_and_handles_redis_errors(
    tmp_path: Path,
) -> None:
    settings = _sqlite_settings(tmp_path, batch_size=2)
    manager = await _init_db(settings)
    try:
        future_expiry = datetime.now(UTC) + timedelta(minutes=5)
        t_r1 = await _add_task(
            manager,
            status=TaskStatus.RUNNING.value,
            lease_token=uuid.uuid4(),
            lease_expires_at=future_expiry,
        )
        t_r2 = await _add_task(
            manager,
            status=TaskStatus.RUNNING.value,
            lease_token=uuid.uuid4(),
            lease_expires_at=future_expiry,
        )
        t_done = await _add_task(manager, status=TaskStatus.SUCCEEDED.value, fencing_token=1)

        candidates = [
            InflightCandidate(t_r1, 1.0, uuid.uuid4(), 1, "w1", "HIGH"),
            InflightCandidate(t_r2, 2.0, uuid.uuid4(), 1, "w1", "HIGH"),
            InflightCandidate(t_done, 3.0, uuid.uuid4(), 1, "w1", "HIGH"),
        ]
        queue = _FakeOrphanQueue(candidates)
        reaper = LeaseReaperService(db=manager, queue=queue, settings=settings)  # type: ignore[arg-type]

        res1 = await reaper.run_once()
        assert res1.orphans_cleaned == 0
        res2 = await reaper.run_once()
        assert res2.orphans_cleaned == 1
        assert queue.list_calls == [(2, 0), (2, 2)]

        # After partial batch (< 2), offset resets to 0 cleanly.
        res3 = await reaper.run_once()
        assert res3.orphans_cleaned == 0
        assert queue.list_calls[-1] == (2, 0)

        # Redis errors are contained and reported.
        err_queue = _FakeOrphanQueue(candidates, list_error=RedisConnectionError("down"))
        err_reaper = LeaseReaperService(db=manager, queue=err_queue, settings=settings)  # type: ignore[arg-type]
        res_err = await err_reaper.run_once()
        assert res_err.orphans_cleaned == 0
        assert res_err.redis_errors == 1
    finally:
        await manager.close()


async def test_outbox_distinguishes_retry_promotion_from_dlq_replay(tmp_path: Path) -> None:
    settings = _sqlite_settings(tmp_path)
    manager = await _init_db(settings)
    try:
        t_retry = await _add_task(
            manager,
            status=TaskStatus.QUEUED.value,
            retry_count=2,
            enqueued_at=None,
            next_run_at=None,
        )
        t_replay = await _add_task(
            manager,
            status=TaskStatus.QUEUED.value,
            retry_count=0,
            enqueued_at=None,
            next_run_at=None,
        )
        queue = _FakeOrphanQueue([])
        outbox = OutboxReconcilerService(db=manager, queue=queue, settings=settings)  # type: ignore[arg-type]
        res = await outbox.run_once()
        assert res.replayed_republished == 2

        async with manager.session_factory() as session:
            events = list(
                (
                    await session.execute(
                        select(TaskEvent).where(
                            TaskEvent.event_type == TaskEventType.ENQUEUED.value
                        )
                    )
                )
                .scalars()
                .all()
            )
        by_task = {e.task_id: e.metadata_ for e in events}
        assert by_task[t_retry] is not None
        assert by_task[t_retry]["retry_promotion"] is True
        assert by_task[t_retry]["retry_count"] == 2
        assert "replay" not in by_task[t_retry]
        assert by_task[t_replay] is not None
        assert by_task[t_replay]["replay"] is True
        assert "retry_promotion" not in by_task[t_replay]
    finally:
        await manager.close()
