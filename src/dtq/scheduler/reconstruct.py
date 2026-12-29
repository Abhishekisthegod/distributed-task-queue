"""Operator CLI to reconstruct Redis broker state safely from PostgreSQL.

Usage:
    python -m dtq.scheduler.reconstruct
    python -m dtq.scheduler.reconstruct --key-prefix dtq --batch-size 200
"""

from __future__ import annotations

import argparse
import asyncio
import json
import uuid
from datetime import datetime

from dtq.broker.client import RedisManager
from dtq.broker.queue import RedisTaskQueue
from dtq.config import get_settings
from dtq.db.session import DatabaseManager
from dtq.observability.logging import configure_logging
from dtq.services.redis_reconstructor import RedisReconstructorService


async def _run(args: argparse.Namespace) -> int:
    settings = get_settings()
    configure_logging(level=settings.log_level, log_format=settings.log_format)

    prefix = args.key_prefix or settings.redis_key_prefix
    batch_size = args.batch_size or settings.reconstruct_batch_size
    after_ts = datetime.fromisoformat(args.after_created_at) if args.after_created_at else None
    after_id = uuid.UUID(args.after_id) if args.after_id else None

    db = DatabaseManager(settings)
    redis = RedisManager(settings)
    try:
        queue = RedisTaskQueue(
            redis.client,
            key_prefix=prefix,
            terminal_state_ttl_seconds=settings.redis_terminal_state_ttl_seconds,
            notify_max_length=settings.redis_notify_max_length,
        )
        service = RedisReconstructorService(db=db, queue=queue, batch_size=batch_size)
        report = await service.reconstruct(
            after_created_at=after_ts,
            after_id=after_id,
            max_batches=args.max_batches,
        )
        print(
            json.dumps(
                {
                    "key_prefix": prefix,
                    "scanned": report.scanned,
                    "enqueued_immediate": report.enqueued_immediate,
                    "enqueued_delayed": report.enqueued_delayed,
                    "already_present": report.already_present,
                    "skipped_inflight": report.skipped_inflight,
                    "skipped_terminal": report.skipped_terminal,
                    "errors": report.errors,
                    "last_created_at": (
                        report.last_created_at.isoformat() if report.last_created_at else None
                    ),
                    "last_task_id": str(report.last_task_id) if report.last_task_id else None,
                },
                indent=2,
            )
        )
        return 0 if report.errors == 0 else 1
    finally:
        await redis.close()
        await db.close()


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Idempotently reconstruct Redis broker state from authoritative PostgreSQL."
    )
    parser.add_argument("--key-prefix", default=None, help="Target Redis key prefix.")
    parser.add_argument("--batch-size", type=int, default=None, help="Keyset batch size.")
    parser.add_argument("--max-batches", type=int, default=None, help="Optional batch cap.")
    parser.add_argument("--after-created-at", default=None, help="ISO-8601 resume timestamp.")
    parser.add_argument("--after-id", default=None, help="UUID resume task_id.")
    args = parser.parse_args()
    raise SystemExit(asyncio.run(_run(args)))


if __name__ == "__main__":
    main()
