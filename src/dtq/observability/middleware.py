"""HTTP middlewares: request correlation ID, security headers, metrics, and X-API-Key auth."""

from __future__ import annotations

import logging
import secrets
import time
import uuid
from collections.abc import Awaitable, Callable

from fastapi import Request, Response
from fastapi.responses import JSONResponse
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.types import ASGIApp

from dtq.observability.logging import request_id_var

logger = logging.getLogger("dtq.http")

EXEMPT_AUTH_PATHS = frozenset(
    {
        "/",
        "/healthz",
        "/readyz",
        "/docs",
        "/redoc",
        "/openapi.json",
        "/metrics",
        "/api/v1/events/stream",
    }
)
EXEMPT_AUTH_PREFIXES = ("/dashboard", "/static")

_DASHBOARD_CSP = (
    "default-src 'self'; "
    "script-src 'self'; "
    "style-src 'self' 'unsafe-inline'; "
    "img-src 'self' data:; "
    "connect-src 'self'; "
    "font-src 'self'; "
    "frame-ancestors 'none'; "
    "base-uri 'self'; "
    "form-action 'self'"
)


def _is_exempt_from_api_key(path: str) -> bool:
    if path in EXEMPT_AUTH_PATHS:
        return True
    return any(path == p or path.startswith(f"{p}/") for p in EXEMPT_AUTH_PREFIXES)


class RequestContextMiddleware(BaseHTTPMiddleware):
    """Attach X-Request-ID, record low-cardinality metrics, apply security headers."""

    async def dispatch(
        self,
        request: Request,
        call_next: Callable[[Request], Awaitable[Response]],
    ) -> Response:
        request_id = request.headers.get("X-Request-ID") or str(uuid.uuid4())
        token = request_id_var.set(request_id)
        start = time.perf_counter()

        try:
            response = await call_next(request)
        finally:
            duration_s = time.perf_counter() - start
            duration_ms = round(duration_s * 1000, 2)
            request_id_var.reset(token)

        response.headers["X-Request-ID"] = request_id
        response.headers.setdefault("X-Content-Type-Options", "nosniff")
        response.headers.setdefault("X-Frame-Options", "DENY")
        response.headers.setdefault("Referrer-Policy", "same-origin")
        if request.url.path == "/" or request.url.path.startswith("/dashboard"):
            response.headers.setdefault("Content-Security-Policy", _DASHBOARD_CSP)

        # Record low-cardinality HTTP metrics using FastAPI route template.
        registry = getattr(request.app.state, "metrics_registry", None)
        if registry is not None and not request.url.path.startswith("/static"):
            route_obj = request.scope.get("route")
            route_template = getattr(route_obj, "path", "unmatched")
            registry.record_http_request(
                method=request.method,
                route_template=str(route_template),
                status_code=response.status_code,
                duration_seconds=duration_s,
            )

        # Skip noisy probe/static access logs unless they fail.
        if (
            request.url.path not in {"/healthz", "/readyz", "/metrics"}
            and not request.url.path.startswith("/static")
        ) or response.status_code >= 400:
            logger.info(
                "HTTP request completed",
                extra={
                    "request_id": request_id,
                    "method": request.method,
                    "path": request.url.path,
                    "status_code": response.status_code,
                    "duration_ms": duration_ms,
                },
            )
        return response


class OptionalAPIKeyMiddleware(BaseHTTPMiddleware):
    """Enforce X-API-Key authentication for REST APIs when AUTH_ENABLED=true.

    Dashboard routes (/dashboard*, /static*, /) use separate browser-based
    Argon2id login + Redis session auth + CSRF protection. SSE and /metrics
    enforce their own explicit auth policies inside their route dependencies.
    """

    def __init__(self, app: ASGIApp, *, enabled: bool, api_key: str) -> None:
        super().__init__(app)
        self.enabled = enabled
        self._expected_key = api_key

    async def dispatch(
        self,
        request: Request,
        call_next: Callable[[Request], Awaitable[Response]],
    ) -> Response:
        if not self.enabled or _is_exempt_from_api_key(request.url.path):
            return await call_next(request)

        provided = request.headers.get("X-API-Key", "")
        if not provided or not secrets.compare_digest(provided, self._expected_key):
            request_id = request_id_var.get()
            return JSONResponse(
                status_code=401,
                content={
                    "detail": "Invalid or missing X-API-Key header.",
                    "request_id": request_id,
                },
                headers={"WWW-Authenticate": "ApiKey"},
            )

        return await call_next(request)
