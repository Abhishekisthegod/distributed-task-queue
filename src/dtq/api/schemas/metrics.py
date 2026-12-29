"""Pydantic v2 response schemas for Metrics Summary API."""

from __future__ import annotations

from datetime import datetime

from pydantic import BaseModel

from dtq.services.metrics_service import MetricsSummary


class MetricsSummaryResponse(BaseModel):
    """Aggregated operational KPI snapshot."""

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

    @classmethod
    def from_summary(cls, summary: MetricsSummary) -> MetricsSummaryResponse:
        return cls(**summary.__dict__)
