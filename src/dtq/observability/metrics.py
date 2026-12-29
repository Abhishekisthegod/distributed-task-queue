"""Centralized Prometheus metrics registry with strict low-cardinality labels.

Design note:
    Metrics exposed at ``GET /metrics`` represent:
      1. In-process API HTTP request counters/histograms and active SSE count.
      2. Centralized, TTL-cached fleet snapshots queried from PostgreSQL and
         Redis (not per-process worker/scheduler in-memory histograms).
"""

from __future__ import annotations

from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram, generate_latest

from dtq.domain.enums import DLQStatus, TaskStatus, WorkerStatus

_ALL_TASK_STATUSES: tuple[str, ...] = tuple(s.value for s in TaskStatus)
_ALL_DLQ_STATUSES: tuple[str, ...] = tuple(s.value for s in DLQStatus)
_ALL_WORKER_STATUSES: tuple[str, ...] = tuple(s.value for s in WorkerStatus)
_ALL_QUEUE_LABELS: tuple[str, ...] = ("HIGH", "MEDIUM", "LOW", "delayed", "inflight")
_ALL_SCHEDULER_OPS: tuple[str, ...] = (
    "enqueued",
    "retry_scheduled",
    "lease_expired",
    "moved_to_dlq",
    "replayed",
    "discarded",
)


class DTQMetricsRegistry:
    """Isolated Prometheus CollectorRegistry per FastAPI app instance."""

    def __init__(self) -> None:
        self.registry = CollectorRegistry(auto_describe=True)

        self.http_requests_total = Counter(
            "dtq_http_requests_total",
            "Total HTTP requests served by the DTQ API.",
            labelnames=("method", "route", "status_code"),
            registry=self.registry,
        )
        self.http_request_duration_seconds = Histogram(
            "dtq_http_request_duration_seconds",
            "HTTP request latency in seconds (route template cardinality).",
            labelnames=("method", "route"),
            buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0),
            registry=self.registry,
        )
        self.queue_depth = Gauge(
            "dtq_queue_depth",
            "Current Redis queue depth by priority or scheduling set.",
            labelnames=("priority",),
            registry=self.registry,
        )
        self.tasks_by_status = Gauge(
            "dtq_tasks_by_status",
            "Authoritative PostgreSQL task counts grouped by status.",
            labelnames=("status",),
            registry=self.registry,
        )
        self.dlq_entries = Gauge(
            "dtq_dlq_entries",
            "Authoritative PostgreSQL Dead Letter Queue counts grouped by status.",
            labelnames=("dlq_status",),
            registry=self.registry,
        )
        self.workers_by_status = Gauge(
            "dtq_workers_by_status",
            "Registered PostgreSQL worker counts grouped by status.",
            labelnames=("status",),
            registry=self.registry,
        )
        self.workers_tasks_succeeded_total = Gauge(
            "dtq_workers_tasks_succeeded_total",
            "Aggregate succeeded tasks across all registered workers (from PostgreSQL).",
            registry=self.registry,
        )
        self.workers_tasks_failed_total = Gauge(
            "dtq_workers_tasks_failed_total",
            "Aggregate failed tasks across all registered workers (from PostgreSQL).",
            registry=self.registry,
        )
        self.task_attempt_duration_seconds = Gauge(
            "dtq_task_attempt_duration_seconds",
            "Recent task attempt execution duration quantiles in seconds (1h PG snapshot).",
            labelnames=("quantile",),
            registry=self.registry,
        )
        self.task_retries_total = Gauge(
            "dtq_task_retries_total",
            "Cumulative retry_scheduled events in PostgreSQL (24h rolling fleet snapshot).",
            registry=self.registry,
        )
        self.broker_available = Gauge(
            "dtq_broker_available",
            "Whether Redis broker responded during the latest metrics snapshot (1 or 0).",
            registry=self.registry,
        )
        self.sse_active_connections = Gauge(
            "dtq_sse_active_connections",
            "Active SSE client connections held by this API process.",
            registry=self.registry,
        )
        self.scheduler_operations_total = Gauge(
            "dtq_scheduler_operations_total",
            "Recent lifecycle event counts from PostgreSQL task_events (24h window).",
            labelnames=("operation",),
            registry=self.registry,
        )
        self.scheduler_last_success_timestamp = Gauge(
            "dtq_scheduler_last_success_timestamp",
            "Unix epoch timestamp of the freshest active scheduler heartbeat in Redis.",
            registry=self.registry,
        )

    def record_http_request(
        self,
        *,
        method: str,
        route_template: str,
        status_code: int,
        duration_seconds: float,
    ) -> None:
        safe_route = route_template if route_template.startswith("/") else "unmatched"
        self.http_requests_total.labels(
            method=method.upper(),
            route=safe_route,
            status_code=str(status_code),
        ).inc()
        self.http_request_duration_seconds.labels(
            method=method.upper(),
            route=safe_route,
        ).observe(max(0.0, duration_seconds))

    def set_sse_connections(self, count: int) -> None:
        self.sse_active_connections.set(max(0, count))

    def update_from_snapshot(
        self,
        *,
        broker_available: bool,
        queue_depths: dict[str, int] | None,
        task_counts: dict[str, int],
        dlq_counts: dict[str, int],
        worker_counts: dict[str, int],
        workers_succeeded: int,
        workers_failed: int,
        p50_ms: float | None,
        p95_ms: float | None,
        p99_ms: float | None,
        retries_24h: int,
        scheduler_ops_24h: dict[str, int],
        scheduler_last_hb_epoch: float | None,
    ) -> None:
        self.broker_available.set(1.0 if broker_available else 0.0)
        if queue_depths is not None:
            for label in _ALL_QUEUE_LABELS:
                self.queue_depth.labels(priority=label).set(queue_depths.get(label, 0))
        else:
            for label in _ALL_QUEUE_LABELS:
                self.queue_depth.labels(priority=label).set(float("nan"))

        for st in _ALL_TASK_STATUSES:
            self.tasks_by_status.labels(status=st).set(task_counts.get(st, 0))
        for dst in _ALL_DLQ_STATUSES:
            self.dlq_entries.labels(dlq_status=dst).set(dlq_counts.get(dst, 0))
        for wst in _ALL_WORKER_STATUSES:
            self.workers_by_status.labels(status=wst).set(worker_counts.get(wst, 0))

        self.workers_tasks_succeeded_total.set(workers_succeeded)
        self.workers_tasks_failed_total.set(workers_failed)

        for q_label, ms_val in (("0.50", p50_ms), ("0.95", p95_ms), ("0.99", p99_ms)):
            self.task_attempt_duration_seconds.labels(quantile=q_label).set(
                (ms_val / 1000.0) if ms_val is not None else 0.0
            )

        self.task_retries_total.set(retries_24h)
        for op in _ALL_SCHEDULER_OPS:
            self.scheduler_operations_total.labels(operation=op).set(scheduler_ops_24h.get(op, 0))
        self.scheduler_last_success_timestamp.set(
            scheduler_last_hb_epoch if scheduler_last_hb_epoch is not None else 0.0
        )

    def render(self) -> bytes:
        """Render Prometheus text exposition bytes."""
        return generate_latest(self.registry)
