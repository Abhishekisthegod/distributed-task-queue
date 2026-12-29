"""TTL-cached fleet metrics snapshot collector with graceful Redis/DB fallback."""

from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from redis.exceptions import RedisError
from sqlalchemy.exc import SQLAlchemyError

from dtq.broker.heartbeat import RedisHeartbeatStore
from dtq.broker.queue import TaskQueueProtocol
from dtq.db.models import Worker
from dtq.db.repositories.attempt_repo import TaskAttemptRepository
from dtq.db.repositories.dlq_repo import DeadLetterRepository
from dtq.db.repositories.event_repo import TaskEventRepository
from dtq.db.repositories.task_repo import TaskRepository
from dtq.db.repositories.worker_repo import WorkerRepository
from dtq.db.session import DatabaseManager
from dtq.domain.enums import DLQStatus, TaskEventType, TaskStatus, WorkerStatus
from dtq.observability.metrics import DTQMetricsRegistry

logger = logging.getLogger(__name__)


def _as_utc(dt: datetime) -> datetime:
    return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)


@dataclass(frozen=True)
class MetricsSummary:
    """Fleet-wide operational KPI snapshot (cached for metrics_cache_ttl_seconds)."""

    generated_at: datetime
    db_available: bool
    broker_available: bool
    queue_depths: dict[str, int] | None
    tasks_total: int
    tasks_by_status: dict[str, int]
    tasks_by_priority: dict[str, int]
    dlq_by_status: dict[str, int]
    workers_by_status: dict[str, int]
    active_workers: int
    unhealthy_workers: int
    historical_unhealthy_workers: int
    active_schedulers: int | None
    scheduler_last_heartbeat_at: datetime | None
    workers_tasks_succeeded: int
    workers_tasks_failed: int
    failed_attempts_1h: int
    failed_tasks_1h: int
    recent_throughput_15m_per_min: float
    recent_throughput_1h_per_min: float
    recent_failure_rate_1h_pct: float
    p50_duration_1h_ms: float | None
    p95_duration_1h_ms: float | None
    p99_duration_1h_ms: float | None
    retries_24h: int
    scheduler_ops_24h: dict[str, int]


class MetricsService:
    """Collects and caches operational snapshots without hammering PG/Redis."""

    def __init__(
        self,
        *,
        db: DatabaseManager,
        queue: TaskQueueProtocol | None,
        heartbeat_store: RedisHeartbeatStore | None,
        registry: DTQMetricsRegistry,
        cache_ttl_seconds: float = 5.0,
        worker_stale_after_seconds: float = 30.0,
        worker_retired_after_seconds: float = 3600.0,
    ) -> None:
        self._db = db
        self._queue = queue
        self._heartbeat_store = heartbeat_store
        self.registry = registry
        self.cache_ttl_seconds = cache_ttl_seconds
        self.worker_stale_after_seconds = max(1.0, worker_stale_after_seconds)
        self.worker_retired_after_seconds = max(
            self.worker_stale_after_seconds, worker_retired_after_seconds
        )
        self._lock = asyncio.Lock()
        self._cached: MetricsSummary | None = None
        self._cached_at_mono = 0.0

    async def get_summary(self, *, force_refresh: bool = False) -> MetricsSummary:
        """Return cached fleet summary or refresh safely under a single lock."""
        now_mono = time.monotonic()
        if (
            not force_refresh
            and self._cached is not None
            and (now_mono - self._cached_at_mono) < self.cache_ttl_seconds
        ):
            return self._cached

        async with self._lock:
            now_mono = time.monotonic()
            if (
                not force_refresh
                and self._cached is not None
                and (now_mono - self._cached_at_mono) < self.cache_ttl_seconds
            ):
                return self._cached
            summary = await self._collect()
            self._cached = summary
            self._cached_at_mono = time.monotonic()
            return summary

    async def _collect(self) -> MetricsSummary:
        now = datetime.now(UTC)

        # 1. Redis broker snapshot (optional — degrades cleanly when unreachable).
        broker_available = False
        queue_depths: dict[str, int] | None = None
        active_schedulers: int | None = None
        sched_last_hb: datetime | None = None
        sched_last_epoch: float | None = None

        if self._queue is not None:
            try:
                depths = await self._queue.get_queue_depths()
                queue_depths = {
                    "HIGH": depths.high,
                    "MEDIUM": depths.medium,
                    "LOW": depths.low,
                    "delayed": depths.delayed,
                    "inflight": depths.inflight,
                }
                broker_available = True
            except (RedisError, OSError, TimeoutError) as exc:
                logger.warning(
                    "Metrics collector could not reach Redis queue depths",
                    extra={"error": str(exc)},
                )

        if self._heartbeat_store is not None and broker_available:
            try:
                scheds = await self._heartbeat_store.list_scheduler_heartbeats()
                active_schedulers = len(scheds)
                for item in scheds:
                    ts_raw = item.get("last_heartbeat_at", "")
                    if ts_raw:
                        parsed = datetime.fromisoformat(ts_raw)
                        if parsed.tzinfo is None:
                            parsed = parsed.replace(tzinfo=UTC)
                        if sched_last_hb is None or parsed > sched_last_hb:
                            sched_last_hb = parsed
                if sched_last_hb is not None:
                    sched_last_epoch = sched_last_hb.timestamp()
            except (RedisError, OSError, TimeoutError, ValueError) as exc:
                logger.warning(
                    "Metrics collector could not read scheduler heartbeats",
                    extra={"error": str(exc)},
                )

        # 2. PostgreSQL authoritative snapshot (errors contained cleanly).
        db_available = False
        task_counts: dict[str, int] = {s.value: 0 for s in TaskStatus}
        priority_counts: dict[str, int] = {}
        dlq_counts: dict[str, int] = {d.value: 0 for d in DLQStatus}
        worker_counts: dict[str, int] = {w.value: 0 for w in WorkerStatus}
        workers_succeeded = 0
        workers_failed = 0
        active_workers = 0
        unhealthy_workers = 0
        historical_unhealthy_workers = 0
        failed_attempts_1h = 0
        failed_tasks_1h = 0
        non_stopped_workers: list[Worker] = []
        p50: float | None = None
        p95: float | None = None
        p99: float | None = None
        tput_15m = 0.0
        tput_1h = 0.0
        fail_rate_1h = 0.0
        retries_24h = 0
        sched_ops: dict[str, int] = {
            "enqueued": 0,
            "retry_scheduled": 0,
            "lease_expired": 0,
            "moved_to_dlq": 0,
            "replayed": 0,
            "discarded": 0,
        }

        try:
            async with self._db.session_factory() as session:
                task_repo = TaskRepository(session)
                attempt_repo = TaskAttemptRepository(session)
                dlq_repo = DeadLetterRepository(session)
                worker_repo = WorkerRepository(session)
                event_repo = TaskEventRepository(session)

                db_tasks = await task_repo.count_by_status()
                for k, v in db_tasks.items():
                    task_counts[k] = v
                priority_counts = await task_repo.count_by_priority()

                db_dlq = await dlq_repo.count_by_status()
                for k, v in db_dlq.items():
                    dlq_counts[k] = v

                db_workers = await worker_repo.count_by_status()
                for k, v in db_workers.items():
                    worker_counts[k] = v
                workers_succeeded, workers_failed = await worker_repo.aggregate_counters()
                non_stopped_workers = await worker_repo.list_non_stopped()

                since_15m = now - timedelta(minutes=15)
                since_1h = now - timedelta(hours=1)
                since_24h = now - timedelta(hours=24)

                att_15m = await attempt_repo.count_by_status_since(since=since_15m, until=now)
                att_1h = await attempt_repo.count_by_status_since(since=since_1h, until=now)
                failed_tasks_1h = await attempt_repo.count_failed_tasks_since(
                    since=since_1h, until=now
                )
                p50, p95, p99 = await attempt_repo.duration_percentiles_ms(
                    since=since_1h, until=now
                )

                succ_15m = att_15m.get("SUCCEEDED", 0)
                succ_1h = att_1h.get("SUCCEEDED", 0)
                failed_attempts_1h = att_1h.get("FAILED", 0) + att_1h.get("TIMED_OUT", 0)
                total_1h = sum(att_1h.values())
                tput_15m = round(succ_15m / 15.0, 2)
                tput_1h = round(succ_1h / 60.0, 2)
                fail_rate_1h = (
                    round((failed_attempts_1h / total_1h) * 100.0, 2) if total_1h > 0 else 0.0
                )

                ev_24h = await event_repo.count_by_type_since(since=since_24h, until=now)
                retries_24h = ev_24h.get(TaskEventType.RETRY_SCHEDULED.value, 0)
                sched_ops = {
                    "enqueued": ev_24h.get(TaskEventType.ENQUEUED.value, 0),
                    "retry_scheduled": retries_24h,
                    "lease_expired": ev_24h.get(TaskEventType.LEASE_EXPIRED.value, 0),
                    "moved_to_dlq": ev_24h.get(TaskEventType.MOVED_TO_DLQ.value, 0),
                    "replayed": ev_24h.get(TaskEventType.REPLAYED.value, 0),
                    "discarded": ev_24h.get(TaskEventType.DISCARDED.value, 0),
                }
                db_available = True
        except (SQLAlchemyError, OSError, TimeoutError) as exc:
            logger.warning(
                "Metrics collector failed to query PostgreSQL snapshot",
                extra={"error": str(exc)},
            )

        # 3. Classify current vs. historical/retired workers using PG freshness + Redis HBs.
        if db_available and non_stopped_workers:
            redis_hb_map: dict[str, dict[str, object] | None] | None = None
            if self._heartbeat_store is not None and broker_available:
                try:
                    redis_hb_map = await self._heartbeat_store.get_heartbeats(
                        [w.id for w in non_stopped_workers]
                    )
                except (RedisError, OSError, TimeoutError) as exc:
                    logger.warning(
                        "Metrics collector could not read worker heartbeats from Redis",
                        extra={"error": str(exc)},
                    )
                    redis_hb_map = None

            active_workers, unhealthy_workers, historical_unhealthy_workers = (
                self._classify_workers(
                    non_stopped_workers,
                    now=now,
                    redis_hb_map=redis_hb_map,
                )
            )

        self.registry.update_from_snapshot(
            broker_available=broker_available,
            queue_depths=queue_depths,
            task_counts=task_counts,
            dlq_counts=dlq_counts,
            worker_counts=worker_counts,
            workers_succeeded=workers_succeeded,
            workers_failed=workers_failed,
            p50_ms=p50,
            p95_ms=p95,
            p99_ms=p99,
            retries_24h=retries_24h,
            scheduler_ops_24h=sched_ops,
            scheduler_last_hb_epoch=sched_last_epoch,
        )

        return MetricsSummary(
            generated_at=now,
            db_available=db_available,
            broker_available=broker_available,
            queue_depths=queue_depths,
            tasks_total=sum(task_counts.values()),
            tasks_by_status=task_counts,
            tasks_by_priority=priority_counts,
            dlq_by_status=dlq_counts,
            workers_by_status=worker_counts,
            active_workers=active_workers,
            unhealthy_workers=unhealthy_workers,
            historical_unhealthy_workers=historical_unhealthy_workers,
            active_schedulers=active_schedulers,
            scheduler_last_heartbeat_at=sched_last_hb,
            workers_tasks_succeeded=workers_succeeded,
            workers_tasks_failed=workers_failed,
            failed_attempts_1h=failed_attempts_1h,
            failed_tasks_1h=failed_tasks_1h,
            recent_throughput_15m_per_min=tput_15m,
            recent_throughput_1h_per_min=tput_1h,
            recent_failure_rate_1h_pct=fail_rate_1h,
            p50_duration_1h_ms=p50,
            p95_duration_1h_ms=p95,
            p99_duration_1h_ms=p99,
            retries_24h=retries_24h,
            scheduler_ops_24h=sched_ops,
        )

    def _classify_workers(
        self,
        workers: list[Worker],
        *,
        now: datetime,
        redis_hb_map: dict[str, dict[str, object] | None] | None,
    ) -> tuple[int, int, int]:
        """Split non-STOPPED workers into (active, unhealthy_current, unhealthy_historical).

        Rules:
            - ACTIVE with fresh PG heartbeat (<= stale_after) OR live Redis heartbeat -> active.
            - STARTING/ACTIVE/DRAINING with stale PG heartbeat:
                - Redis confirmed missing (or no heartbeat_store configured) -> unhealthy_current.
                - Redis configured but unreachable -> excluded conservatively (not falsely flipped).
            - UNHEALTHY with live Redis heartbeat OR PG heartbeat <= retired_after
              -> unhealthy_current (keeps recent incidents loudly visible).
            - UNHEALTHY with PG heartbeat > retired_after and no live Redis heartbeat
              -> unhealthy_historical (retired container from an earlier run).
        """
        active = 0
        unhealthy = 0
        historical_unhealthy = 0
        redis_confirmed_available = redis_hb_map is not None
        no_redis_store = self._heartbeat_store is None

        for w in workers:
            pg_age = max(0.0, (now - _as_utc(w.last_heartbeat_at)).total_seconds())
            redis_present = (
                redis_hb_map.get(w.id) is not None if redis_hb_map is not None else False
            )

            if w.status == WorkerStatus.ACTIVE.value:
                if pg_age <= self.worker_stale_after_seconds or redis_present:
                    active += 1
                elif redis_confirmed_available or no_redis_store:
                    unhealthy += 1
            elif w.status in {WorkerStatus.STARTING.value, WorkerStatus.DRAINING.value}:
                if (
                    pg_age > self.worker_stale_after_seconds
                    and not redis_present
                    and (redis_confirmed_available or no_redis_store)
                ):
                    unhealthy += 1
            elif w.status == WorkerStatus.UNHEALTHY.value:
                if redis_present or pg_age <= self.worker_retired_after_seconds:
                    unhealthy += 1
                else:
                    historical_unhealthy += 1

        return active, unhealthy, historical_unhealthy
