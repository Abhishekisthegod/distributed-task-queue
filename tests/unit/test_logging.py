"""Unit tests for structured JSON logging and correlation contextvars."""

from __future__ import annotations

import json
import logging

from dtq.observability.logging import (
    JSONLogFormatter,
    attempt_var,
    request_id_var,
    task_id_var,
    worker_id_var,
)


def test_json_formatter_emits_correlation_fields_and_extras() -> None:
    formatter = JSONLogFormatter()
    record = logging.LogRecord(
        name="dtq.worker",
        level=logging.INFO,
        pathname=__file__,
        lineno=10,
        msg="Task executed",
        args=(),
        exc_info=None,
    )
    record.duration_ms = 42.5

    t_req = request_id_var.set("req-123")
    t_task = task_id_var.set("task-456")
    t_worker = worker_id_var.set("worker-1")
    t_attempt = attempt_var.set(2)
    try:
        raw = formatter.format(record)
    finally:
        request_id_var.reset(t_req)
        task_id_var.reset(t_task)
        worker_id_var.reset(t_worker)
        attempt_var.reset(t_attempt)

    parsed = json.loads(raw)
    assert parsed["level"] == "INFO"
    assert parsed["logger"] == "dtq.worker"
    assert parsed["message"] == "Task executed"
    assert parsed["request_id"] == "req-123"
    assert parsed["task_id"] == "task-456"
    assert parsed["worker_id"] == "worker-1"
    assert parsed["attempt"] == 2
    assert parsed["duration_ms"] == 42.5
    assert "timestamp" in parsed


def test_json_formatter_includes_exception_traceback() -> None:
    formatter = JSONLogFormatter()
    try:
        raise ValueError("boom")
    except ValueError:
        import sys

        exc_info = sys.exc_info()

    record = logging.LogRecord(
        name="dtq.test",
        level=logging.ERROR,
        pathname=__file__,
        lineno=25,
        msg="Unhandled error",
        args=(),
        exc_info=exc_info,
    )
    parsed = json.loads(formatter.format(record))
    assert "ValueError: boom" in parsed["exception"]
