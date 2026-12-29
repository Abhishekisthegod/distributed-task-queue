"""Server-side authorization and CSRF dependencies for dashboard routes."""

from __future__ import annotations

import secrets
from urllib.parse import quote

from fastapi import Depends, HTTPException, Request, status

from dtq.config import Settings
from dtq.dashboard.schemas import DashboardRole, DashboardSession
from dtq.dashboard.sessions import (
    RedisSessionStore,
    SessionStoreUnavailableError,
    verify_csrf_token,
)


def get_session_store(request: Request) -> RedisSessionStore:
    """Return RedisSessionStore attached to app state."""
    store: RedisSessionStore = request.app.state.session_store
    return store


def get_settings_dep(request: Request) -> Settings:
    settings: Settings = request.app.state.settings
    return settings


async def get_optional_dashboard_session(
    request: Request,
    settings: Settings = Depends(get_settings_dep),
    store: RedisSessionStore = Depends(get_session_store),
) -> DashboardSession | None:
    """Load active dashboard session if cookie is present (raises 503 if Redis is down)."""
    raw_token = request.cookies.get(settings.dashboard_session_cookie_name)
    if not raw_token:
        return None
    try:
        return await store.get_session(raw_token)
    except SessionStoreUnavailableError as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Authentication session store is temporarily unavailable.",
        ) from exc


async def require_dashboard_session(
    session: DashboardSession | None = Depends(get_optional_dashboard_session),
) -> DashboardSession:
    """Require an authenticated dashboard session (JSON 401)."""
    if session is None:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Dashboard authentication required.",
        )
    return session


async def require_dashboard_admin(
    session: DashboardSession = Depends(require_dashboard_session),
) -> DashboardSession:
    """Require an authenticated Admin session (JSON 403 for Viewer)."""
    if session.role is not DashboardRole.ADMIN:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Admin role is required for this operation.",
        )
    return session


class RedirectToLoginError(Exception):
    """Internal sentinel redirecting unauthenticated HTML page loads to login."""

    def __init__(self, next_url: str) -> None:
        self.next_url = next_url


async def require_dashboard_page_session(
    request: Request,
    session: DashboardSession | None = Depends(get_optional_dashboard_session),
) -> DashboardSession:
    """Require auth for HTML dashboard pages, redirecting browsers to /dashboard/login."""
    if session is None:
        next_target = request.url.path
        if request.url.query:
            next_target = f"{next_target}?{request.url.query}"
        raise RedirectToLoginError(next_url=quote(next_target, safe="/?=&"))
    return session


async def validate_csrf(
    request: Request,
    session: DashboardSession,
    settings: Settings,
    form_csrf_token: str | None = None,
) -> None:
    """Validate CSRF token from X-CSRF-Token header or form field."""
    if not settings.dashboard_csrf_enabled:
        return
    header_token = request.headers.get("X-CSRF-Token")
    candidate = header_token or form_csrf_token
    if not verify_csrf_token(session, candidate):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Invalid or missing CSRF token.",
        )


async def require_sse_access(
    request: Request,
    settings: Settings = Depends(get_settings_dep),
    session: DashboardSession | None = Depends(get_optional_dashboard_session),
) -> DashboardSession | None:
    """Authorize SSE connections: always accept valid dashboard session cookie.

    When ``AUTH_ENABLED=true``, also allow headless API callers presenting a
    valid ``X-API-Key`` header. When unauthenticated, return 401.
    """
    if session is not None:
        return session
    if settings.auth_enabled:
        provided = request.headers.get("X-API-Key", "")
        expected = settings.api_key.get_secret_value()
        if provided and expected and secrets.compare_digest(provided, expected):
            return None
    raise HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Authentication required to subscribe to event stream.",
    )
