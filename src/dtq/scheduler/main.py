"""Scheduler/reaper/reconciler entrypoint: python -m dtq.scheduler.main."""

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
from dtq.observability.logging import configure_logging
from dtq.scheduler.runner import SchedulerRunner

logger = logging.getLogger(__name__)


def _build_service_id() -> str:
    configured = os.getenv("SCHEDULER_ID", "").strip()
    if configured:
        return configured
    return f"scheduler-{socket.gethostname()}-{uuid.uuid4().hex[:8]}"


def _install_signal_handlers(loop: asyncio.AbstractEventLoop, runner: SchedulerRunner) -> None:
    def _handle_signal(sig_name: str) -> None:
        logger.info("Scheduler received shutdown signal", extra={"signal": sig_name})
        runner.request_shutdown()

    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, _handle_signal, sig.name)
        except NotImplementedError:

            def _win_handler(_signum: int, _frame: object, name: str = sig.name) -> None:
                loop.call_soon_threadsafe(_handle_signal, name)

            signal.signal(sig, _win_handler)


async def run_scheduler() -> None:
    """Initialize DB/Redis pools and run SchedulerRunner until shutdown."""
    settings = get_settings()
    configure_logging(level=settings.log_level, log_format=settings.log_format)

    service_id = _build_service_id()
    db = DatabaseManager(settings)
    redis = RedisManager(settings)
    queue = RedisTaskQueue(
        redis.client,
        key_prefix=settings.redis_key_prefix,
        terminal_state_ttl_seconds=settings.redis_terminal_state_ttl_seconds,
        notify_max_length=settings.redis_notify_max_length,
    )
    heartbeat_store = RedisHeartbeatStore(redis.client, key_prefix=settings.redis_key_prefix)

    hb_env = os.getenv("SCHEDULER_HEARTBEAT_FILE", "/tmp/dtq_scheduler_heartbeat").strip()
    heartbeat_file = Path(hb_env) if hb_env else None

    runner = SchedulerRunner(
        service_id=service_id,
        settings=settings,
        db=db,
        queue=queue,
        redis_client=redis.client,
        heartbeat_store=heartbeat_store,
        heartbeat_file=heartbeat_file,
    )
    loop = asyncio.get_running_loop()
    _install_signal_handlers(loop, runner)

    try:
        await runner.run()
    finally:
        await redis.close()
        await db.close()


def main() -> None:
    asyncio.run(run_scheduler())


if __name__ == "__main__":
    main()
