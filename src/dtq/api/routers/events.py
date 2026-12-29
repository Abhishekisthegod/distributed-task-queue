"""Server-Sent Events endpoint streaming durable PostgreSQL task_events safely."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from collections.abc import AsyncIterator
from datetime import UTC, datetime

from fastapi import APIRouter, Depends, HTTPException, Request, status
from fastapi.responses import StreamingResponse
from sqlalchemy.exc import SQLAlchemyError

from dtq.api.deps import get_app_settings, get_db_manager, get_metrics_service
from dtq.config import Settings
from dtq.dashboard.events import serialize_task_event
from dtq.dashboard.permissions import require_sse_access
from dtq.dashboard.schemas import DashboardSession
from dtq.dashboard.sse import SafeEventCursor, SSEConnectionLimiter, format_sse_message
from dtq.db.repositories.event_repo import TaskEventRepository
from dtq.db.session import DatabaseManager
from dtq.services.metrics_service import MetricsService

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/api/v1/events", tags=["events"])


def _parse_last_event_id(request: Request) -> int | None:
    raw = request.headers.get("Last-Event-ID") or request.query_params.get("last_event_id")
    if not raw:
        return None
    try:
        parsed = int(raw.strip())
        return parsed if parsed >= 0 else None
    except ValueError:
        return None


@router.get("/stream")
async def stream_events(
    request: Request,
    once: bool = False,
    _: DashboardSession | None = Depends(require_sse_access),
    settings: Settings = Depends(get_app_settings),
    db: DatabaseManager = Depends(get_db_manager),
    metrics_service: MetricsService = Depends(get_metrics_service),
) -> StreamingResponse:
    """Stream incremental task events and periodic KPI snapshots over SSE.

    Protected by dashboard session auth (or ``X-API-Key`` when
    ``AUTH_ENABLED=true``). Uses ``SafeEventCursor`` (overlapping lookback +
    gap tracking + bounded deduplication) so late-committed lower BIGSERIAL
    IDs are never silently dropped.
    """
    limiter: SSEConnectionLimiter = request.app.state.sse_limiter
    acquired = await limiter.try_acquire()
    if not acquired:
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail="Maximum concurrent SSE connections reached.",
        )

    metrics_service.registry.set_sse_connections(limiter.active_connections)
    last_event_id = _parse_last_event_id(request)

    async def event_generator() -> AsyncIterator[str]:
        try:
            if last_event_id is not None:
                cursor = SafeEventCursor(
                    high_id=last_event_id,
                    batch_size=settings.sse_max_batch_size,
                    lookback_ids=settings.sse_cursor_lookback_ids,
                    gap_ttl_seconds=settings.sse_gap_ttl_seconds,
                    reconnected_from_last_id=last_event_id,
                )
                # Instruct reconnecting clients to refresh authoritative KPI/table views.
                yield format_sse_message(
                    event="resync",
                    data={
                        "reason": "reconnect",
                        "last_event_id": last_event_id,
                        "ts": datetime.now(UTC).isoformat(),
                    },
                )
            else:
                try:
                    async with db.session_factory() as session:
                        latest_id = await TaskEventRepository(session).get_latest_id()
                except (SQLAlchemyError, OSError):
                    latest_id = 0
                cursor = SafeEventCursor(
                    high_id=latest_id,
                    batch_size=settings.sse_max_batch_size,
                    lookback_ids=settings.sse_cursor_lookback_ids,
                    gap_ttl_seconds=settings.sse_gap_ttl_seconds,
                )

            # Emit an initial authoritative health/KPI snapshot.
            summary = await metrics_service.get_summary()
            last_broker_available = summary.broker_available
            yield format_sse_message(
                event="snapshot",
                data={
                    "broker_available": summary.broker_available,
                    "db_available": summary.db_available,
                    "queue_depths": summary.queue_depths,
                    "tasks_by_status": summary.tasks_by_status,
                    "active_workers": summary.active_workers,
                    "unhealthy_workers": summary.unhealthy_workers,
                    "historical_unhealthy_workers": summary.historical_unhealthy_workers,
                    "active_schedulers": summary.active_schedulers,
                    "dlq_unresolved": summary.dlq_by_status.get("UNRESOLVED", 0),
                    "generated_at": summary.generated_at.isoformat(),
                },
            )

            last_keepalive = time.monotonic()
            last_snapshot = time.monotonic()

            while not limiter.shutdown_event.is_set():
                if await request.is_disconnected():
                    break

                try:
                    async with db.session_factory() as session:
                        rows = await cursor.poll(session)
                    for row in rows:
                        payload = serialize_task_event(row)
                        yield format_sse_message(
                            event=payload["category"],
                            data=payload,
                            event_id=row.id,
                        )
                except (SQLAlchemyError, OSError) as exc:
                    logger.warning("SSE poll failed", extra={"error": str(exc)})
                    yield format_sse_message(
                        event="system.health_changed",
                        data={
                            "db_available": False,
                            "error": "Event store temporarily unavailable.",
                            "ts": datetime.now(UTC).isoformat(),
                        },
                    )

                now_mono = time.monotonic()
                if (now_mono - last_snapshot) >= max(3.0, settings.metrics_cache_ttl_seconds):
                    last_snapshot = now_mono
                    snap = await metrics_service.get_summary()
                    if snap.broker_available != last_broker_available:
                        last_broker_available = snap.broker_available
                        yield format_sse_message(
                            event="system.health_changed",
                            data={
                                "broker_available": snap.broker_available,
                                "db_available": snap.db_available,
                                "ts": snap.generated_at.isoformat(),
                            },
                        )
                    yield format_sse_message(
                        event="snapshot",
                        data={
                            "broker_available": snap.broker_available,
                            "db_available": snap.db_available,
                            "queue_depths": snap.queue_depths,
                            "tasks_by_status": snap.tasks_by_status,
                            "active_workers": snap.active_workers,
                            "unhealthy_workers": snap.unhealthy_workers,
                            "historical_unhealthy_workers": snap.historical_unhealthy_workers,
                            "active_schedulers": snap.active_schedulers,
                            "dlq_unresolved": snap.dlq_by_status.get("UNRESOLVED", 0),
                            "generated_at": snap.generated_at.isoformat(),
                        },
                    )
                    if snap.active_schedulers is not None:
                        yield format_sse_message(
                            event="scheduler.heartbeat",
                            data={
                                "active_schedulers": snap.active_schedulers,
                                "last_heartbeat_at": (
                                    snap.scheduler_last_heartbeat_at.isoformat()
                                    if snap.scheduler_last_heartbeat_at is not None
                                    else None
                                ),
                            },
                        )

                if once:
                    break

                if (now_mono - last_keepalive) >= settings.sse_keepalive_seconds:
                    last_keepalive = now_mono
                    yield ": keepalive\n\n"

                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(
                        limiter.shutdown_event.wait(),
                        timeout=settings.sse_poll_interval_seconds,
                    )
        except asyncio.CancelledError:
            raise
        finally:
            await limiter.release()
            metrics_service.registry.set_sse_connections(limiter.active_connections)

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache, no-transform",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )
