"""HTTP middlewares: request correlation ID logging and optional X-API-Key auth."""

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

EXEMPT_AUTH_PATHS = frozenset({"/healthz", "/readyz", "/docs", "/redoc", "/openapi.json"})


class RequestContextMiddleware(BaseHTTPMiddleware):
    """Attach a correlation X-Request-ID and emit structured access logs."""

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
            duration_ms = round((time.perf_counter() - start) * 1000, 2)
            request_id_var.reset(token)

        response.headers["X-Request-ID"] = request_id

        # Skip noisy probe access logs unless they fail.
        if request.url.path not in {"/healthz", "/readyz"} or response.status_code >= 400:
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
    """Enforce X-API-Key authentication when AUTH_ENABLED=true.

    Engineering decision:
        Disabled by default in development for frictionless local demos, and
        uses constant-time comparison (secrets.compare_digest) when enabled.
        Health probes and OpenAPI docs remain exempt.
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
        if not self.enabled or request.url.path in EXEMPT_AUTH_PATHS:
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
