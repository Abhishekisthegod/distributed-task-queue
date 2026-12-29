"""REST KPI summary (/api/v1/metrics/summary) and Prometheus scrape (/metrics)."""

from __future__ import annotations

import secrets

from fastapi import APIRouter, Depends, HTTPException, Request, Response, status
from prometheus_client import CONTENT_TYPE_LATEST

from dtq.api.deps import get_app_settings, get_metrics_service
from dtq.api.schemas.metrics import MetricsSummaryResponse
from dtq.config import Settings
from dtq.dashboard.permissions import get_optional_dashboard_session
from dtq.dashboard.schemas import DashboardRole, DashboardSession
from dtq.services.metrics_service import MetricsService

router = APIRouter(tags=["metrics"])


async def _authorize_metrics(
    request: Request,
    settings: Settings = Depends(get_app_settings),
    session: DashboardSession | None = Depends(get_optional_dashboard_session),
) -> None:
    """Apply explicit configurable auth policy on /metrics."""
    if not settings.metrics_enabled:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Metrics endpoint is disabled.",
        )
    if not settings.effective_metrics_auth_required:
        return

    # Allow authenticated Admin dashboard sessions.
    if session is not None and session.role is DashboardRole.ADMIN:
        return

    expected = settings.effective_metrics_api_key
    if not expected:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Metrics authentication is required but no scrape key is configured.",
        )

    auth_header = request.headers.get("Authorization", "")
    bearer = auth_header[7:].strip() if auth_header.lower().startswith("bearer ") else ""
    provided = (
        bearer
        or request.headers.get("X-Metrics-Token", "").strip()
        or request.headers.get("X-API-Key", "").strip()
    )
    if not provided or not secrets.compare_digest(provided, expected):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid or missing metrics credentials.",
            headers={"WWW-Authenticate": "Bearer"},
        )


@router.get("/api/v1/metrics/summary", response_model=MetricsSummaryResponse)
async def get_metrics_summary(
    service: MetricsService = Depends(get_metrics_service),
) -> MetricsSummaryResponse:
    """Return cached operational KPI summary (degrades cleanly if Redis is down)."""
    summary = await service.get_summary()
    return MetricsSummaryResponse.from_summary(summary)


@router.get("/metrics", include_in_schema=True)
async def prometheus_metrics(
    _: None = Depends(_authorize_metrics),
    service: MetricsService = Depends(get_metrics_service),
) -> Response:
    """Expose Prometheus text metrics (centralized API + cached PG/Redis snapshots)."""
    await service.get_summary()
    payload = service.registry.render()
    return Response(content=payload, media_type=CONTENT_TYPE_LATEST)
