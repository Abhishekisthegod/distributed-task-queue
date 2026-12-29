"""Unit tests for worker exception classification and traceback truncation."""

from __future__ import annotations

from dtq.domain.enums import AttemptStatus, FailureReason, TaskStatus
from dtq.domain.exceptions import (
    NonRetryableTaskError,
    RetryableTaskError,
    TaskPreemptedError,
)
from dtq.tasks.registry import UnknownTaskTypeError
from dtq.worker.executor import MAX_TRACEBACK_CHARS, classify_exception, truncate_traceback


def test_classify_all_exception_categories() -> None:
    pre = classify_exception(TaskPreemptedError("sigterm"), tb_text="ignored")
    assert pre.attempt_status is AttemptStatus.PREEMPTED
    assert pre.target_task_status is TaskStatus.QUEUED
    assert pre.is_retryable is None
    assert pre.error_traceback is None
    assert pre.failure_reason is None

    non_ret = classify_exception(NonRetryableTaskError("bad payload"), tb_text="tb")
    assert non_ret.attempt_status is AttemptStatus.FAILED
    assert non_ret.target_task_status is TaskStatus.DEAD_LETTER
    assert non_ret.is_retryable is False
    assert non_ret.error_traceback == "tb"
    assert non_ret.failure_reason is FailureReason.NON_RETRYABLE_ERROR

    unk = classify_exception(UnknownTaskTypeError("missing.op"), tb_text="tb")
    assert unk.attempt_status is AttemptStatus.FAILED
    assert unk.target_task_status is TaskStatus.DEAD_LETTER
    assert unk.is_retryable is False
    assert unk.failure_reason is FailureReason.POISON_PILL

    to = classify_exception(TimeoutError("too slow"), tb_text="tb")
    assert to.attempt_status is AttemptStatus.TIMED_OUT
    assert to.target_task_status is TaskStatus.RETRYING
    assert to.is_retryable is True
    assert to.failure_reason is FailureReason.TIMEOUT_EXHAUSTED

    ret = classify_exception(RetryableTaskError("temp 503"), tb_text="tb")
    assert ret.attempt_status is AttemptStatus.FAILED
    assert ret.target_task_status is TaskStatus.RETRYING
    assert ret.is_retryable is True
    assert ret.failure_reason is FailureReason.MAX_RETRIES_EXCEEDED

    # Phase 5: unknown exceptions are NOT retried by default.
    other = classify_exception(RuntimeError("unexpected"), tb_text="tb")
    assert other.attempt_status is AttemptStatus.FAILED
    assert other.target_task_status is TaskStatus.DEAD_LETTER
    assert other.is_retryable is False
    assert other.failure_reason is FailureReason.NON_RETRYABLE_ERROR

    # Explicitly configured exception class names ARE retried.
    configured = classify_exception(
        ConnectionResetError("peer reset"),
        tb_text="tb",
        retryable_exception_types=frozenset({"ConnectionError"}),
    )
    assert configured.attempt_status is AttemptStatus.FAILED
    assert configured.target_task_status is TaskStatus.RETRYING
    assert configured.is_retryable is True
    assert configured.failure_reason is FailureReason.MAX_RETRIES_EXCEEDED


def test_truncate_traceback_preserves_trailing_error_and_caps_length() -> None:
    assert truncate_traceback(None) is None
    short = "short traceback"
    assert truncate_traceback(short) == short

    long_tb = ("frame line\n" * 1200) + "ValueError: root cause"
    truncated = truncate_traceback(long_tb)
    assert truncated is not None
    assert len(truncated) <= MAX_TRACEBACK_CHARS
    assert truncated.startswith("...[truncated]...\n")
    assert truncated.endswith("ValueError: root cause")
