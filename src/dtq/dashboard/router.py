"""Browser dashboard routes, authentication endpoints, HTMX partials, and Admin actions."""

from __future__ import annotations

import json
import logging
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.parse import quote

from fastapi import APIRouter, Depends, Form, HTTPException, Query, Request, status
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse, Response
from fastapi.templating import Jinja2Templates
from sqlalchemy.ext.asyncio import AsyncSession

from dtq.api.deps import (
    get_app_settings,
    get_db_session,
    get_dlq_service,
    get_metrics_service,
    get_task_service,
    get_worker_service,
)
from dtq.api.schemas.task import SortOrder, TaskCreateRequest
from dtq.config import Settings
from dtq.dashboard.analytics import AnalyticsService
from dtq.dashboard.auth import DashboardAuthService
from dtq.dashboard.events import sanitize_mapping
from dtq.dashboard.permissions import (
    get_optional_dashboard_session,
    get_session_store,
    require_dashboard_admin,
    require_dashboard_page_session,
    validate_csrf,
)
from dtq.dashboard.schemas import DashboardSession, SessionInfoResponse
from dtq.dashboard.sessions import RedisSessionStore, SessionStoreUnavailableError
from dtq.db.repositories.attempt_repo import TaskAttemptRepository
from dtq.db.repositories.event_repo import TaskEventRepository
from dtq.db.repositories.task_repo import TaskRepository
from dtq.domain.enums import DLQStatus, FailureReason, TaskEventType, TaskPriority, TaskStatus
from dtq.domain.exceptions import (
    DLQDiscardConflictError,
    DLQNotFoundError,
    DLQReplayConflictError,
    IdempotencyConflictError,
    TaskCancellationConflictError,
    TaskNotFoundError,
)
from dtq.services.dlq_service import DeadLetterService
from dtq.services.metrics_service import MetricsService
from dtq.services.task_service import TaskService
from dtq.services.worker_service import WorkerService
from dtq.tasks.builtin import load_builtin_tasks

logger = logging.getLogger(__name__)

_TEMPLATES_DIR = Path(__file__).resolve().parent.parent / "templates"
templates = Jinja2Templates(directory=str(_TEMPLATES_DIR))
templates.env.autoescape = True

_BUILTIN_TASK_TYPES = [d.name for d in load_builtin_tasks().list_registered()]

router = APIRouter(tags=["dashboard"])


def _safe_next_url(next_url: str | None) -> str:
    """Reject open redirects; permit only local /dashboard* paths."""
    if not next_url:
        return "/dashboard"
    candidate = next_url.strip()
    if (
        not candidate.startswith("/dashboard")
        or candidate.startswith("//")
        or "\\" in candidate
        or "\n" in candidate
        or "\r" in candidate
    ):
        return "/dashboard"
    return candidate


def _client_rate_limit_key(request: Request, username: str) -> str:
    host = request.client.host if request.client is not None else "unknown"
    return f"{host}:{username.strip().lower()}"


def _base_context(
    request: Request,
    *,
    session: DashboardSession,
    active_nav: str,
    title: str,
) -> dict[str, Any]:
    return {
        "request": request,
        "session": session,
        "active_nav": active_nav,
        "title": title,
        "is_admin": session.is_admin,
        "csrf_token": session.csrf_token,
        "task_types": _BUILTIN_TASK_TYPES,
    }


def _parse_iso_opt(raw: str | None) -> datetime | None:
    if not raw or not raw.strip():
        return None
    text = raw.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)


def _format_duration_ms(ms: int | float | None) -> str:
    if ms is None:
        return "—"
    if ms < 1000:
        return f"{ms:.0f} ms"
    return f"{ms / 1000.0:.2f} s"


def _format_age(seconds: float | None) -> str:
    if seconds is None:
        return "—"
    if seconds < 60:
        return f"{seconds:.0f}s"
    if seconds < 3600:
        return f"{seconds / 60:.1f}m"
    return f"{seconds / 3600:.1f}h"


templates.env.filters["fmt_ms"] = _format_duration_ms
templates.env.filters["fmt_age"] = _format_age
templates.env.filters["safe_json"] = lambda val: json.dumps(
    sanitize_mapping(val), indent=2, default=str
)


@router.get("/", include_in_schema=False)
async def root_redirect() -> RedirectResponse:
    return RedirectResponse(url="/dashboard", status_code=status.HTTP_302_FOUND)


# ---------------------------------------------------------------------------
# Browser Authentication & Session Management
# ---------------------------------------------------------------------------


@router.get("/dashboard/login", response_class=HTMLResponse, include_in_schema=False)
async def login_page(
    request: Request,
    next: str | None = Query(default=None),
    error: str | None = Query(default=None),
    settings: Settings = Depends(get_app_settings),
    session: DashboardSession | None = Depends(get_optional_dashboard_session),
) -> Response:
    if session is not None:
        return RedirectResponse(url=_safe_next_url(next), status_code=status.HTTP_303_SEE_OTHER)
    auth_service: DashboardAuthService = request.app.state.dashboard_auth
    return templates.TemplateResponse(
        request,
        "auth/login.html",
        {
            "request": request,
            "next_url": _safe_next_url(next),
            "error": error,
            "auth_configured": auth_service.is_configured,
            "dashboard_enabled": settings.dashboard_enabled,
        },
    )


@router.post("/dashboard/login", include_in_schema=False)
async def login_submit(
    request: Request,
    username: str = Form(default=""),
    password: str = Form(default=""),
    next: str = Form(default="/dashboard"),
    settings: Settings = Depends(get_app_settings),
    store: RedisSessionStore = Depends(get_session_store),
) -> Response:
    auth_service: DashboardAuthService = request.app.state.dashboard_auth
    safe_next = _safe_next_url(next)

    if not auth_service.is_configured:
        return templates.TemplateResponse(
            request,
            "auth/login.html",
            {
                "request": request,
                "next_url": safe_next,
                "error": (
                    "Dashboard authentication is not configured. Set "
                    "DASHBOARD_BOOTSTRAP_ADMIN_USERNAME and password."
                ),
                "auth_configured": False,
            },
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
        )

    rl_key = _client_rate_limit_key(request, username)
    try:
        if await store.is_rate_limited(rl_key):
            logger.warning("Dashboard login rate limited", extra={"username": username.strip()})
            return templates.TemplateResponse(
                request,
                "auth/login.html",
                {
                    "request": request,
                    "next_url": safe_next,
                    "error": "Too many failed login attempts. Please wait and try again.",
                    "auth_configured": True,
                },
                status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            )
    except SessionStoreUnavailableError:
        return templates.TemplateResponse(
            request,
            "auth/login.html",
            {
                "request": request,
                "next_url": safe_next,
                "error": "Authentication session store (Redis) is unavailable. Failing closed.",
                "auth_configured": True,
            },
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
        )

    user = auth_service.authenticate(username, password)
    if user is None:
        try:
            await store.record_failed_login(rl_key)
        except SessionStoreUnavailableError:
            return templates.TemplateResponse(
                request,
                "auth/login.html",
                {
                    "request": request,
                    "next_url": safe_next,
                    "error": "Authentication session store (Redis) is unavailable.",
                    "auth_configured": True,
                },
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            )
        logger.warning("Dashboard login failed", extra={"username": username.strip()})
        return templates.TemplateResponse(
            request,
            "auth/login.html",
            {
                "request": request,
                "next_url": safe_next,
                "error": "Invalid username or password.",
                "auth_configured": True,
            },
            status_code=status.HTTP_401_UNAUTHORIZED,
        )

    # Rotate away any previous cookie (session fixation prevention).
    old_token = request.cookies.get(settings.dashboard_session_cookie_name)
    try:
        if old_token:
            await store.delete_session(old_token)
        await store.clear_failed_logins(rl_key)
        raw_token, _ = await store.create_session(username=user.username, role=user.role)
    except SessionStoreUnavailableError:
        return templates.TemplateResponse(
            request,
            "auth/login.html",
            {
                "request": request,
                "next_url": safe_next,
                "error": "Authentication session store (Redis) is unavailable. Failing closed.",
                "auth_configured": True,
            },
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
        )

    logger.info(
        "Dashboard login succeeded", extra={"username": user.username, "role": user.role.value}
    )
    resp = RedirectResponse(url=safe_next, status_code=status.HTTP_303_SEE_OTHER)
    resp.set_cookie(
        key=settings.dashboard_session_cookie_name,
        value=raw_token,
        max_age=settings.dashboard_session_ttl,
        httponly=True,
        samesite="lax",
        secure=settings.effective_dashboard_cookie_secure,
        path="/",
    )
    return resp


@router.post("/dashboard/logout", include_in_schema=False)
async def logout_submit(
    request: Request,
    csrf_token: str | None = Form(default=None),
    settings: Settings = Depends(get_app_settings),
    store: RedisSessionStore = Depends(get_session_store),
    session: DashboardSession | None = Depends(get_optional_dashboard_session),
) -> Response:
    if session is not None:
        await validate_csrf(request, session, settings, form_csrf_token=csrf_token)

    raw_token = request.cookies.get(settings.dashboard_session_cookie_name)
    try:
        await store.delete_session(raw_token)
    except SessionStoreUnavailableError as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Authentication session store is temporarily unavailable.",
        ) from exc

    resp = RedirectResponse(url="/dashboard/login", status_code=status.HTTP_303_SEE_OTHER)
    resp.delete_cookie(
        key=settings.dashboard_session_cookie_name,
        path="/",
        httponly=True,
        samesite="lax",
        secure=settings.effective_dashboard_cookie_secure,
    )
    return resp


@router.get("/dashboard/session", response_model=SessionInfoResponse)
async def get_dashboard_session(
    session: DashboardSession | None = Depends(get_optional_dashboard_session),
) -> SessionInfoResponse:
    if session is None:
        return SessionInfoResponse(authenticated=False)
    return SessionInfoResponse(
        authenticated=True,
        username=session.username,
        role=session.role,
        csrf_token=session.csrf_token,
        expires_at=session.expires_at,
    )


# ---------------------------------------------------------------------------
# Dashboard Pages (Admin & Viewer read-only access)
# ---------------------------------------------------------------------------


@router.get("/dashboard", response_class=HTMLResponse, include_in_schema=False)
async def dashboard_overview(
    request: Request,
    session: DashboardSession = Depends(require_dashboard_page_session),
    metrics_service: MetricsService = Depends(get_metrics_service),
    db_session: AsyncSession = Depends(get_db_session),
) -> HTMLResponse:
    summary = await metrics_service.get_summary()
    analytics = await AnalyticsService(db_session).get_analytics(range_key="1h")
    recent_events = await TaskEventRepository(db_session).list_recent(limit=20)
    ctx = _base_context(request, session=session, active_nav="overview", title="Overview")
    ctx.update(
        {
            "summary": summary,
            "analytics": analytics,
            "recent_events": recent_events,
            "chart_payload": {
                "queues": summary.queue_depths,
                "status_counts": summary.tasks_by_status,
                "buckets": [b.__dict__ for b in analytics.buckets],
                "succeeded_total": analytics.succeeded_attempts,
                "failed_total": analytics.failed_attempts + analytics.timed_out_attempts,
            },
        }
    )
    return templates.TemplateResponse(request, "dashboard/overview.html", ctx)


@router.get("/dashboard/partials/kpis", response_class=HTMLResponse, include_in_schema=False)
async def partial_kpis(
    request: Request,
    session: DashboardSession = Depends(require_dashboard_page_session),
    metrics_service: MetricsService = Depends(get_metrics_service),
) -> HTMLResponse:
    summary = await metrics_service.get_summary()
    ctx = _base_context(request, session=session, active_nav="overview", title="KPIs")
    ctx["summary"] = summary
    return templates.TemplateResponse(request, "partials/kpi_cards.html", ctx)


@router.get("/dashboard/tasks", response_class=HTMLResponse, include_in_schema=False)
async def dashboard_tasks(
    request: Request,
    task_status: str | None = Query(default=None, alias="status"),
    priority: str | None = Query(default=None),
    task_type: str | None = Query(default=None),
    search: str | None = Query(default=None),
    created_after: str | None = Query(default=None),
    created_before: str | None = Query(default=None),
    sort_by: str = Query(default="created_at"),
    order: str = Query(default="desc"),
    limit: int = Query(default=20, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
    notice: str | None = Query(default=None),
    error: str | None = Query(default=None),
    session: DashboardSession = Depends(require_dashboard_page_session),
    task_service: TaskService = Depends(get_task_service),
    db_session: AsyncSession = Depends(get_db_session),
) -> HTMLResponse:
    result, parsed_filters, invalid_search = await _query_tasks(
        task_service=task_service,
        task_status=task_status,
        priority=priority,
        task_type=task_type,
        search=search,
        created_after=created_after,
        created_before=created_before,
        sort_by=sort_by,
        order=order,
        limit=limit,
        offset=offset,
    )
    distinct_types = await TaskRepository(db_session).list_distinct_task_types()
    all_types = sorted(set(_BUILTIN_TASK_TYPES) | set(distinct_types))
    ctx = _base_context(request, session=session, active_nav="tasks", title="Task Explorer")
    ctx.update(
        {
            "result": result,
            "filters": parsed_filters,
            "all_task_types": all_types,
            "notice": notice,
            "error": error or ("Search must be a valid task UUID." if invalid_search else None),
        }
    )
    return templates.TemplateResponse(request, "dashboard/tasks.html", ctx)


@router.get("/dashboard/partials/tasks-table", response_class=HTMLResponse, include_in_schema=False)
async def partial_tasks_table(
    request: Request,
    task_status: str | None = Query(default=None, alias="status"),
    priority: str | None = Query(default=None),
    task_type: str | None = Query(default=None),
    search: str | None = Query(default=None),
    created_after: str | None = Query(default=None),
    created_before: str | None = Query(default=None),
    sort_by: str = Query(default="created_at"),
    order: str = Query(default="desc"),
    limit: int = Query(default=20, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
    session: DashboardSession = Depends(require_dashboard_page_session),
    task_service: TaskService = Depends(get_task_service),
) -> HTMLResponse:
    result, parsed_filters, _ = await _query_tasks(
        task_service=task_service,
        task_status=task_status,
        priority=priority,
        task_type=task_type,
        search=search,
        created_after=created_after,
        created_before=created_before,
        sort_by=sort_by,
        order=order,
        limit=limit,
        offset=offset,
    )
    ctx = _base_context(request, session=session, active_nav="tasks", title="Tasks")
    ctx.update({"result": result, "filters": parsed_filters})
    return templates.TemplateResponse(request, "partials/tasks_table.html", ctx)


async def _query_tasks(
    *,
    task_service: TaskService,
    task_status: str | None,
    priority: str | None,
    task_type: str | None,
    search: str | None,
    created_after: str | None,
    created_before: str | None,
    sort_by: str,
    order: str,
    limit: int,
    offset: int,
) -> tuple[Any, dict[str, Any], bool]:
    st_enum = TaskStatus(task_status) if task_status in {s.value for s in TaskStatus} else None
    pr_enum = TaskPriority(priority) if priority in {p.value for p in TaskPriority} else None
    sort_order = SortOrder.ASC if order.lower() == "asc" else SortOrder.DESC
    valid_sort = (
        sort_by
        if sort_by in {"created_at", "updated_at", "priority", "status", "retry_count"}
        else "created_at"
    )
    task_id_filter: uuid.UUID | None = None
    invalid_search = False
    if search and search.strip():
        try:
            task_id_filter = uuid.UUID(search.strip())
        except ValueError:
            invalid_search = True
            return (
                type(
                    "Empty",
                    (),
                    {"items": [], "total": 0, "limit": limit, "offset": offset, "has_more": False},
                )(),
                {
                    "status": task_status or "",
                    "priority": priority or "",
                    "task_type": task_type or "",
                    "search": search.strip(),
                    "created_after": created_after or "",
                    "created_before": created_before or "",
                    "sort_by": valid_sort,
                    "order": sort_order.value,
                },
                True,
            )

    clean_type = task_type.strip() if task_type and task_type.strip() else None
    result = await task_service.list_tasks(
        limit=limit,
        offset=offset,
        status=st_enum,
        priority=pr_enum,
        task_type=clean_type,
        task_id=task_id_filter,
        created_after=_parse_iso_opt(created_after),
        created_before=_parse_iso_opt(created_before),
        sort_by=valid_sort,
        order=sort_order,
    )
    filters = {
        "status": task_status or "",
        "priority": priority or "",
        "task_type": clean_type or "",
        "search": (search or "").strip(),
        "created_after": created_after or "",
        "created_before": created_before or "",
        "sort_by": valid_sort,
        "order": sort_order.value,
    }
    return result, filters, invalid_search


@router.get("/dashboard/tasks/{task_id}", response_class=HTMLResponse, include_in_schema=False)
async def dashboard_task_detail(
    request: Request,
    task_id: uuid.UUID,
    notice: str | None = Query(default=None),
    error: str | None = Query(default=None),
    session: DashboardSession = Depends(require_dashboard_page_session),
    task_service: TaskService = Depends(get_task_service),
    db_session: AsyncSession = Depends(get_db_session),
) -> HTMLResponse:
    try:
        detail = await task_service.get_task(task_id)
    except TaskNotFoundError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc

    attempts = await TaskAttemptRepository(db_session).list_by_task_id(task_id)
    duration_ms: float | None = None
    if detail.task.started_at is not None and detail.task.completed_at is not None:
        duration_ms = (detail.task.completed_at - detail.task.started_at).total_seconds() * 1000.0
    cancellable = detail.task.status in {
        TaskStatus.PENDING.value,
        TaskStatus.QUEUED.value,
        TaskStatus.RETRYING.value,
    }
    ctx = _base_context(request, session=session, active_nav="tasks", title=f"Task {task_id}")
    ctx.update(
        {
            "task": detail.task,
            "events": detail.events,
            "attempts": attempts,
            "duration_ms": duration_ms,
            "cancellable": cancellable,
            "notice": notice,
            "error": error,
        }
    )
    return templates.TemplateResponse(request, "dashboard/task_detail.html", ctx)


@router.get("/dashboard/workers", response_class=HTMLResponse, include_in_schema=False)
async def dashboard_workers(
    request: Request,
    session: DashboardSession = Depends(require_dashboard_page_session),
    worker_service: WorkerService = Depends(get_worker_service),
    db_session: AsyncSession = Depends(get_db_session),
) -> HTMLResponse:
    fleet = await worker_service.list_workers(limit=100, offset=0)
    active_by_worker: dict[str, list[Any]] = {}
    task_repo = TaskRepository(db_session)
    for snap in fleet.items:
        if snap.worker.active_tasks_count > 0:
            active_by_worker[snap.worker.id] = await task_repo.list_running_by_worker(
                snap.worker.id, limit=10
            )
    ctx = _base_context(request, session=session, active_nav="workers", title="Workers")
    ctx.update({"fleet": fleet, "active_by_worker": active_by_worker})
    return templates.TemplateResponse(request, "dashboard/workers.html", ctx)


@router.get(
    "/dashboard/partials/workers-grid", response_class=HTMLResponse, include_in_schema=False
)
async def partial_workers_grid(
    request: Request,
    session: DashboardSession = Depends(require_dashboard_page_session),
    worker_service: WorkerService = Depends(get_worker_service),
    db_session: AsyncSession = Depends(get_db_session),
) -> HTMLResponse:
    fleet = await worker_service.list_workers(limit=100, offset=0)
    active_by_worker: dict[str, list[Any]] = {}
    task_repo = TaskRepository(db_session)
    for snap in fleet.items:
        if snap.worker.active_tasks_count > 0:
            active_by_worker[snap.worker.id] = await task_repo.list_running_by_worker(
                snap.worker.id, limit=10
            )
    ctx = _base_context(request, session=session, active_nav="workers", title="Workers")
    ctx.update({"fleet": fleet, "active_by_worker": active_by_worker})
    return templates.TemplateResponse(request, "partials/workers_grid.html", ctx)


@router.get("/dashboard/analytics", response_class=HTMLResponse, include_in_schema=False)
async def dashboard_analytics(
    request: Request,
    range_key: str = Query(default="1h", alias="range"),
    start: str | None = Query(default=None),
    end: str | None = Query(default=None),
    session: DashboardSession = Depends(require_dashboard_page_session),
    db_session: AsyncSession = Depends(get_db_session),
) -> HTMLResponse:
    error: str | None = None
    try:
        analytics = await AnalyticsService(db_session).get_analytics(
            range_key=range_key,
            custom_start=_parse_iso_opt(start),
            custom_end=_parse_iso_opt(end),
        )
    except ValueError as exc:
        error = str(exc)
        analytics = await AnalyticsService(db_session).get_analytics(range_key="1h")

    ctx = _base_context(request, session=session, active_nav="analytics", title="Analytics")
    ctx.update(
        {
            "analytics": analytics,
            "start_raw": start or "",
            "end_raw": end or "",
            "error": error,
            "chart_payload": {
                "buckets": [b.__dict__ for b in analytics.buckets],
                "succeeded": analytics.succeeded_attempts,
                "failed": analytics.failed_attempts,
                "timed_out": analytics.timed_out_attempts,
                "p50": analytics.p50_duration_ms or 0,
                "p95": analytics.p95_duration_ms or 0,
                "p99": analytics.p99_duration_ms or 0,
            },
        }
    )
    return templates.TemplateResponse(request, "dashboard/analytics.html", ctx)


@router.get("/dashboard/dlq", response_class=HTMLResponse, include_in_schema=False)
async def dashboard_dlq(
    request: Request,
    dlq_status: str | None = Query(default=None, alias="status"),
    failure_reason: str | None = Query(default=None),
    task_type: str | None = Query(default=None),
    limit: int = Query(default=20, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
    notice: str | None = Query(default=None),
    error: str | None = Query(default=None),
    session: DashboardSession = Depends(require_dashboard_page_session),
    dlq_service: DeadLetterService = Depends(get_dlq_service),
) -> HTMLResponse:
    st_enum = DLQStatus(dlq_status) if dlq_status in {s.value for s in DLQStatus} else None
    fr_enum = (
        FailureReason(failure_reason)
        if failure_reason in {r.value for r in FailureReason}
        else None
    )
    clean_type = task_type.strip() if task_type and task_type.strip() else None
    result = await dlq_service.list_entries(
        limit=limit,
        offset=offset,
        dlq_status=st_enum,
        failure_reason=fr_enum,
        task_type=clean_type,
    )
    ctx = _base_context(request, session=session, active_nav="dlq", title="Dead Letter Queue")
    ctx.update(
        {
            "result": result,
            "filters": {
                "status": dlq_status or "",
                "failure_reason": failure_reason or "",
                "task_type": clean_type or "",
            },
            "notice": notice,
            "error": error,
        }
    )
    return templates.TemplateResponse(request, "dashboard/dead_letter.html", ctx)


@router.get("/dashboard/partials/dlq-table", response_class=HTMLResponse, include_in_schema=False)
async def partial_dlq_table(
    request: Request,
    dlq_status: str | None = Query(default=None, alias="status"),
    failure_reason: str | None = Query(default=None),
    task_type: str | None = Query(default=None),
    limit: int = Query(default=20, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
    session: DashboardSession = Depends(require_dashboard_page_session),
    dlq_service: DeadLetterService = Depends(get_dlq_service),
) -> HTMLResponse:
    st_enum = DLQStatus(dlq_status) if dlq_status in {s.value for s in DLQStatus} else None
    fr_enum = (
        FailureReason(failure_reason)
        if failure_reason in {r.value for r in FailureReason}
        else None
    )
    clean_type = task_type.strip() if task_type and task_type.strip() else None
    result = await dlq_service.list_entries(
        limit=limit,
        offset=offset,
        dlq_status=st_enum,
        failure_reason=fr_enum,
        task_type=clean_type,
    )
    ctx = _base_context(request, session=session, active_nav="dlq", title="DLQ")
    ctx.update(
        {
            "result": result,
            "filters": {
                "status": dlq_status or "",
                "failure_reason": failure_reason or "",
                "task_type": clean_type or "",
            },
        }
    )
    return templates.TemplateResponse(request, "partials/dlq_table.html", ctx)


@router.get("/dashboard/health", response_class=HTMLResponse, include_in_schema=False)
async def dashboard_health(
    request: Request,
    session: DashboardSession = Depends(require_dashboard_page_session),
    metrics_service: MetricsService = Depends(get_metrics_service),
    worker_service: WorkerService = Depends(get_worker_service),
    db_session: AsyncSession = Depends(get_db_session),
) -> HTMLResponse:
    summary = await metrics_service.get_summary(force_refresh=True)
    schedulers, _ = await worker_service.list_schedulers()
    recent_errors = await TaskEventRepository(db_session).list_recent(
        limit=20,
        event_types=[
            TaskEventType.FAILED,
            TaskEventType.LEASE_EXPIRED,
            TaskEventType.STALE_WRITE_REJECTED,
            TaskEventType.MOVED_TO_DLQ,
        ],
    )
    ctx = _base_context(request, session=session, active_nav="health", title="System Health")
    ctx.update(
        {
            "summary": summary,
            "schedulers": schedulers,
            "recent_errors": recent_errors,
            "sse_connections": request.app.state.sse_limiter.active_connections,
        }
    )
    return templates.TemplateResponse(request, "dashboard/health.html", ctx)


# ---------------------------------------------------------------------------
# Admin-Only Browser Mutations (server-enforced role + CSRF)
# ---------------------------------------------------------------------------


@router.post("/dashboard/actions/tasks", include_in_schema=False)
async def action_submit_task(
    request: Request,
    task_type: str = Form(...),
    priority: str = Form(default="MEDIUM"),
    payload_json: str = Form(default="{}"),
    scheduled_at: str = Form(default=""),
    idempotency_key: str = Form(default=""),
    csrf_token: str | None = Form(default=None),
    session: DashboardSession = Depends(require_dashboard_admin),
    settings: Settings = Depends(get_app_settings),
    task_service: TaskService = Depends(get_task_service),
) -> Response:
    await validate_csrf(request, session, settings, form_csrf_token=csrf_token)
    try:
        payload = json.loads(payload_json.strip() or "{}")
        if not isinstance(payload, dict):
            raise ValueError("Payload must be a JSON object.")
        req = TaskCreateRequest(
            task_type=task_type,
            payload=payload,
            priority=TaskPriority(priority),
            scheduled_at=_parse_iso_opt(scheduled_at),
            idempotency_key=idempotency_key.strip() or None,
        )
        submission = await task_service.create_task(req)
    except (ValueError, IdempotencyConflictError) as exc:
        return RedirectResponse(
            url=f"/dashboard/tasks?error={quote(str(exc), safe='')}",
            status_code=status.HTTP_303_SEE_OTHER,
        )

    msg = f"Task {submission.task.id} submitted ({submission.task.status})."
    return RedirectResponse(
        url=f"/dashboard/tasks/{submission.task.id}?notice={quote(msg, safe='')}",
        status_code=status.HTTP_303_SEE_OTHER,
    )


@router.post("/dashboard/actions/tasks/{task_id}/cancel", include_in_schema=False)
async def action_cancel_task(
    request: Request,
    task_id: uuid.UUID,
    reason: str = Form(default="Cancelled from operator dashboard"),
    csrf_token: str | None = Form(default=None),
    session: DashboardSession = Depends(require_dashboard_admin),
    settings: Settings = Depends(get_app_settings),
    task_service: TaskService = Depends(get_task_service),
) -> Response:
    await validate_csrf(request, session, settings, form_csrf_token=csrf_token)
    try:
        await task_service.cancel_task(task_id, reason=reason.strip() or None)
    except (TaskNotFoundError, TaskCancellationConflictError) as exc:
        return RedirectResponse(
            url=f"/dashboard/tasks/{task_id}?error={quote(str(exc), safe='')}",
            status_code=status.HTTP_303_SEE_OTHER,
        )
    return RedirectResponse(
        url=f"/dashboard/tasks/{task_id}?notice={quote('Task cancelled.', safe='')}",
        status_code=status.HTTP_303_SEE_OTHER,
    )


@router.post("/dashboard/actions/dlq/{task_id}/replay", include_in_schema=False)
async def action_replay_dlq(
    request: Request,
    task_id: uuid.UUID,
    notes: str = Form(default=""),
    csrf_token: str | None = Form(default=None),
    session: DashboardSession = Depends(require_dashboard_admin),
    settings: Settings = Depends(get_app_settings),
    dlq_service: DeadLetterService = Depends(get_dlq_service),
) -> Response:
    await validate_csrf(request, session, settings, form_csrf_token=csrf_token)
    try:
        await dlq_service.replay_task(
            task_id,
            resolved_by=session.username,
            notes=notes.strip() or None,
        )
    except (DLQNotFoundError, DLQReplayConflictError) as exc:
        return RedirectResponse(
            url=f"/dashboard/dlq?error={quote(str(exc), safe='')}",
            status_code=status.HTTP_303_SEE_OTHER,
        )
    return RedirectResponse(
        url=f"/dashboard/dlq?notice={quote(f'Task {task_id} replayed.', safe='')}",
        status_code=status.HTTP_303_SEE_OTHER,
    )


@router.post("/dashboard/actions/dlq/{task_id}/discard", include_in_schema=False)
async def action_discard_dlq(
    request: Request,
    task_id: uuid.UUID,
    notes: str = Form(default=""),
    csrf_token: str | None = Form(default=None),
    session: DashboardSession = Depends(require_dashboard_admin),
    settings: Settings = Depends(get_app_settings),
    dlq_service: DeadLetterService = Depends(get_dlq_service),
) -> Response:
    await validate_csrf(request, session, settings, form_csrf_token=csrf_token)
    try:
        await dlq_service.discard_task(
            task_id,
            resolved_by=session.username,
            notes=notes.strip() or None,
        )
    except (DLQNotFoundError, DLQDiscardConflictError) as exc:
        return RedirectResponse(
            url=f"/dashboard/dlq?error={quote(str(exc), safe='')}",
            status_code=status.HTTP_303_SEE_OTHER,
        )
    return RedirectResponse(
        url=f"/dashboard/dlq?notice={quote(f'Task {task_id} discarded.', safe='')}",
        status_code=status.HTTP_303_SEE_OTHER,
    )


@router.get("/dashboard/api/analytics", response_class=JSONResponse, include_in_schema=False)
async def dashboard_analytics_json(
    range_key: str = Query(default="1h", alias="range"),
    start: str | None = Query(default=None),
    end: str | None = Query(default=None),
    _: DashboardSession = Depends(require_dashboard_page_session),
    db_session: AsyncSession = Depends(get_db_session),
) -> JSONResponse:
    analytics = await AnalyticsService(db_session).get_analytics(
        range_key=range_key,
        custom_start=_parse_iso_opt(start),
        custom_end=_parse_iso_opt(end),
    )
    return JSONResponse(
        {
            "range_key": analytics.range_key,
            "buckets": [b.__dict__ for b in analytics.buckets],
            "p50": analytics.p50_duration_ms,
            "p95": analytics.p95_duration_ms,
            "p99": analytics.p99_duration_ms,
            "succeeded": analytics.succeeded_attempts,
            "failed": analytics.failed_attempts,
            "timed_out": analytics.timed_out_attempts,
        }
    )
