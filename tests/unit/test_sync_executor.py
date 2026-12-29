"""Deterministic regression tests for TaskExecutor._execute_sync completion ordering."""

from __future__ import annotations

import asyncio
import threading
import time
import uuid
from datetime import UTC, datetime
from typing import Any

import pytest

from dtq.config import Settings
from dtq.domain.enums import AttemptStatus, TaskPriority, TaskStatus
from dtq.domain.exceptions import NonRetryableTaskError, RetryableTaskError, TaskPreemptedError
from dtq.tasks.context import TaskExecutionContext
from dtq.tasks.registry import TaskDefinition
from dtq.worker.executor import ActiveTaskHandle, FailureClassification, TaskExecutor


def _settings(**overrides: Any) -> Settings:
    defaults: dict[str, Any] = {
        "app_env": "test",
        "database_url": "sqlite+aiosqlite:///:memory:",
        "redis_url": "redis://localhost:6379/0",
        "worker_concurrency": 2,
        "sync_cancel_grace_seconds": 0.5,
        "default_task_timeout_seconds": 5,
    }
    defaults.update(overrides)
    return Settings(**defaults)


def _make_handle(timeout_seconds: int = 5) -> ActiveTaskHandle:
    now_mono = time.monotonic()
    return ActiveTaskHandle(
        task_id=uuid.uuid4(),
        task_type="sync.test",
        priority=TaskPriority.HIGH,
        worker_id="w-unit",
        lease_token=uuid.uuid4(),
        fencing_token=1,
        attempt_number=1,
        timeout_seconds=timeout_seconds,
        correlation_id=None,
        started_at=datetime.now(UTC),
        started_monotonic=now_mono,
        last_confirmed_monotonic=now_mono,
        monotonic_deadline=now_mono + 30.0,
    )


def _patch_unresolved_executor_future(
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[list[asyncio.Future[Any]], list[threading.Thread]]:
    """Run _thread_entry on a real thread while returning an unresolved asyncio.Future.

    Deterministically reproduces the race where thread_done is signalled before
    the executor Future is resolved on the event loop.
    """
    loop = asyncio.get_running_loop()
    orig_run_in_executor = loop.run_in_executor
    futures: list[asyncio.Future[Any]] = []
    threads: list[threading.Thread] = []

    def _fake_run_in_executor(_executor: Any, func: Any, *args: Any) -> asyncio.Future[Any]:
        if getattr(func, "__name__", "") != "_thread_entry":
            return orig_run_in_executor(_executor, func, *args)
        unresolved: asyncio.Future[Any] = loop.create_future()
        futures.append(unresolved)
        thread = threading.Thread(target=func, args=args, daemon=True)
        threads.append(thread)
        thread.start()
        return unresolved

    monkeypatch.setattr(loop, "run_in_executor", _fake_run_in_executor)
    return futures, threads


class _RecordingExecutor(TaskExecutor):
    def __init__(self, settings: Settings) -> None:
        super().__init__(
            worker_id="w-unit",
            settings=settings,
            db=None,  # type: ignore[arg-type]
            queue=None,  # type: ignore[arg-type]
        )
        self.succeeded: list[dict[str, Any] | None] = []
        self.failed: list[FailureClassification] = []
        self.preempted: int = 0

    async def finalize_succeeded(
        self,
        handle: ActiveTaskHandle,
        result_payload: dict[str, Any] | None,
        duration_ms: int,
    ) -> bool:
        self.succeeded.append(result_payload)
        return True

    async def finalize_failed(
        self,
        handle: ActiveTaskHandle,
        classification: FailureClassification,
        duration_ms: int,
    ) -> bool:
        self.failed.append(classification)
        return True

    async def finalize_preempted(self, handle: ActiveTaskHandle, duration_ms: int) -> bool:
        self.preempted += 1
        return True


async def test_sync_success_with_unresolved_future(monkeypatch: pytest.MonkeyPatch) -> None:
    futures, threads = _patch_unresolved_executor_future(monkeypatch)
    executor = _RecordingExecutor(_settings())
    handle = _make_handle()

    def _ok_handler(payload: dict[str, Any], ctx: TaskExecutionContext) -> dict[str, Any]:
        return {"rows_processed": payload["rows"]}

    defn = TaskDefinition(
        name="sync.ok",
        handler=_ok_handler,
        is_async=False,
        default_timeout_seconds=5,
    )
    try:
        await executor.execute(handle, defn, {"rows": 42})
        assert len(futures) == 1 and not futures[0].done()
        assert executor.succeeded == [{"rows_processed": 42}]
        assert executor.failed == []
        assert executor.preempted == 0
    finally:
        for t in threads:
            t.join(timeout=2.0)
        executor.shutdown_thread_pool()


async def test_sync_exception_preserves_type_and_traceback_with_unresolved_future(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    futures, threads = _patch_unresolved_executor_future(monkeypatch)
    executor = _RecordingExecutor(_settings())
    handle = _make_handle()

    def _boom_helper() -> None:
        raise NonRetryableTaskError("bad domain payload")

    def _failing_handler(payload: dict[str, Any], ctx: TaskExecutionContext) -> dict[str, Any]:
        _boom_helper()
        return {}

    defn = TaskDefinition(
        name="sync.fail",
        handler=_failing_handler,
        is_async=False,
        default_timeout_seconds=5,
    )
    try:
        await executor.execute(handle, defn, {})
        assert len(futures) == 1 and not futures[0].done()
        assert executor.succeeded == []
        assert executor.preempted == 0
        assert len(executor.failed) == 1
        failure = executor.failed[0]
        assert failure.error_type == "NonRetryableTaskError"
        assert failure.error_message == "bad domain payload"
        assert failure.target_task_status is TaskStatus.DEAD_LETTER
        assert failure.is_retryable is False
        assert failure.error_traceback is not None
        assert "_boom_helper" in failure.error_traceback
        assert "InvalidStateError" not in failure.error_traceback
    finally:
        for t in threads:
            t.join(timeout=2.0)
        executor.shutdown_thread_pool()


async def test_sync_retryable_exception_preserves_type_with_unresolved_future(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    futures, threads = _patch_unresolved_executor_future(monkeypatch)
    executor = _RecordingExecutor(_settings())
    handle = _make_handle()

    def _retry_handler(payload: dict[str, Any], ctx: TaskExecutionContext) -> dict[str, Any]:
        raise RetryableTaskError("transient upstream error")

    defn = TaskDefinition(
        name="sync.retry",
        handler=_retry_handler,
        is_async=False,
        default_timeout_seconds=5,
    )
    try:
        await executor.execute(handle, defn, {})
        assert len(futures) == 1 and not futures[0].done()
        assert len(executor.failed) == 1
        assert executor.failed[0].error_type == "RetryableTaskError"
        assert executor.failed[0].attempt_status is AttemptStatus.FAILED
        assert executor.failed[0].target_task_status is TaskStatus.RETRYING
        assert executor.failed[0].error_traceback is not None
        assert "_retry_handler" in executor.failed[0].error_traceback
    finally:
        for t in threads:
            t.join(timeout=2.0)
        executor.shutdown_thread_pool()


async def test_sync_shutdown_unwind_reads_captured_outcome_not_future(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    futures, threads = _patch_unresolved_executor_future(monkeypatch)
    executor = _RecordingExecutor(_settings(sync_cancel_grace_seconds=1.0))

    # Case 1: Cooperative cancellation raises TaskPreemptedError during shutdown unwind.
    entered1 = threading.Event()

    def _coop_cancel(payload: dict[str, Any], ctx: TaskExecutionContext) -> dict[str, Any]:
        entered1.set()
        while not ctx.cancel_event.is_set():
            time.sleep(0.01)
        raise TaskPreemptedError("stopped cleanly")

    handle1 = _make_handle()
    defn1 = TaskDefinition(
        name="sync.coop_cancel",
        handler=_coop_cancel,
        is_async=False,
        default_timeout_seconds=5,
    )
    task1 = asyncio.create_task(executor.execute(handle1, defn1, {}))
    handle1.asyncio_task = task1
    await asyncio.to_thread(entered1.wait, 2.0)
    handle1.cancel_reason = "shutdown"
    task1.cancel()
    await task1
    assert not futures[0].done()
    assert executor.preempted == 1
    assert executor.failed == []
    assert executor.succeeded == []

    # Case 2: Thread finishes returning a result just after shutdown cancellation begins.
    entered2 = threading.Event()
    proceed2 = threading.Event()

    def _coop_finish(payload: dict[str, Any], ctx: TaskExecutionContext) -> dict[str, Any]:
        entered2.set()
        proceed2.wait(timeout=2.0)
        return {"completed_before_deadline": True}

    handle2 = _make_handle()
    defn2 = TaskDefinition(
        name="sync.coop_finish",
        handler=_coop_finish,
        is_async=False,
        default_timeout_seconds=5,
    )
    task2 = asyncio.create_task(executor.execute(handle2, defn2, {}))
    handle2.asyncio_task = task2
    await asyncio.to_thread(entered2.wait, 2.0)
    handle2.cancel_reason = "shutdown"
    task2.cancel()
    await asyncio.sleep(0.05)
    proceed2.set()
    await task2
    assert not futures[1].done()
    assert executor.succeeded == [{"completed_before_deadline": True}]
    assert executor.failed == []
    assert executor.preempted == 1

    for t in threads:
        t.join(timeout=2.0)
    executor.shutdown_thread_pool()


async def test_sync_non_cooperative_timeout_still_refuses_finalization() -> None:
    executor = _RecordingExecutor(_settings(sync_cancel_grace_seconds=0.1))
    release = threading.Event()
    exited = threading.Event()

    def _stuck(payload: dict[str, Any], ctx: TaskExecutionContext) -> dict[str, Any]:
        release.wait(timeout=5.0)
        exited.set()
        return {"late": True}

    handle = _make_handle(timeout_seconds=1)
    defn = TaskDefinition(
        name="sync.stuck",
        handler=_stuck,
        is_async=False,
        default_timeout_seconds=1,
    )
    task = asyncio.create_task(executor.execute(handle, defn, {}))
    try:
        await asyncio.sleep(1.25)
        assert handle.stuck_thread is True
        assert handle.stop_renewal is True
        assert handle.ownership_lost is True
        assert not task.done()
        assert executor.succeeded == []
        assert executor.failed == []
        assert executor.preempted == 0
    finally:
        release.set()
        await asyncio.to_thread(exited.wait, 2.0)
        await asyncio.wait_for(task, timeout=2.0)
        executor.shutdown_thread_pool()

    assert executor.succeeded == []
    assert executor.failed == []
    assert executor.preempted == 0
