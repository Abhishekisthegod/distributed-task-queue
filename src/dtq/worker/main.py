"""Worker process entrypoint: python -m dtq.worker.main."""

from __future__ import annotations

import asyncio
import logging
import os
import signal
import socket
import uuid
from pathlib import Path

from dtq.broker.client import RedisManager
from dtq.broker.heartbeat import RedisHeartbeatStore
from dtq.broker.queue import RedisTaskQueue
from dtq.config import get_settings
from dtq.db.session import DatabaseManager
from dtq.observability.logging import configure_logging, worker_id_var
from dtq.tasks.builtin import load_builtin_tasks
from dtq.worker.runner import WorkerRunner

logger = logging.getLogger(__name__)


def _build_worker_id(configured: str | None) -> str:
    if configured and configured.strip():
        return configured.strip()
    return f"worker-{socket.gethostname()}-{uuid.uuid4().hex[:8]}"


def _install_signal_handlers(loop: asyncio.AbstractEventLoop, runner: WorkerRunner) -> None:
    def _handle_signal(sig_name: str) -> None:
        logger.info("Received shutdown signal", extra={"signal": sig_name})
        runner.request_shutdown()

    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, _handle_signal, sig.name)
        except NotImplementedError:
            # Windows event loops do not implement add_signal_handler.
            def _win_handler(_signum: int, _frame: object, name: str = sig.name) -> None:
                loop.call_soon_threadsafe(_handle_signal, name)

            signal.signal(sig, _win_handler)


async def run_worker() -> None:
    """Initialize resources, run WorkerRunner until shutdown, and close pools."""
    settings = get_settings()
    configure_logging(level=settings.log_level, log_format=settings.log_format)

    worker_id = _build_worker_id(settings.worker_id)
    token = worker_id_var.set(worker_id)

    db = DatabaseManager(settings)
    redis = RedisManager(settings)
    queue = RedisTaskQueue(
        redis.client,
        key_prefix=settings.redis_key_prefix,
        terminal_state_ttl_seconds=settings.redis_terminal_state_ttl_seconds,
        notify_max_length=settings.redis_notify_max_length,
    )
    heartbeat_store = RedisHeartbeatStore(redis.client, key_prefix=settings.redis_key_prefix)
    registry = load_builtin_tasks()

    hb_file_env = os.getenv("WORKER_HEARTBEAT_FILE", "/tmp/dtq_worker_heartbeat").strip()
    heartbeat_file = Path(hb_file_env) if hb_file_env else None

    runner = WorkerRunner(
        worker_id=worker_id,
        settings=settings,
        db=db,
        queue=queue,
        heartbeat_store=heartbeat_store,
        registry=registry,
        heartbeat_file=heartbeat_file,
    )
    loop = asyncio.get_running_loop()
    _install_signal_handlers(loop, runner)

    try:
        await runner.run()
    finally:
        await redis.close()
        await db.close()
        worker_id_var.reset(token)


def main() -> None:
    asyncio.run(run_worker())


if __name__ == "__main__":
    main()
