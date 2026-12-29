"""Integration tests for health probes, request ID middleware, and optional X-API-Key auth."""

from __future__ import annotations

from fastapi import APIRouter
from httpx import ASGITransport, AsyncClient
from pydantic import SecretStr

from dtq.api.main import create_app
from dtq.config import Settings
from dtq.db.session import DatabaseManager
from tests.conftest import FakeRedisManager


def _attach_protected_probe_route(app) -> None:  # type: ignore[no-untyped-def]
    router = APIRouter()

    @router.get("/api/v1/_probe")
    async def protected_probe() -> dict[str, str]:
        return {"ok": "true"}

    app.include_router(router)


async def test_healthz_and_readyz_healthy(
    test_settings: Settings,
    db_manager: DatabaseManager,
) -> None:
    app = create_app(
        test_settings,
        db_manager=db_manager,
        redis_manager=FakeRedisManager(ok=True),  # type: ignore[arg-type]
    )
    async with app.router.lifespan_context(app):
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            live = await client.get("/healthz", headers={"X-Request-ID": "custom-req-1"})
            assert live.status_code == 200
            assert live.json()["status"] == "ok"
            assert live.headers["X-Request-ID"] == "custom-req-1"

            ready = await client.get("/readyz")
            assert ready.status_code == 200
            assert ready.json() == {
                "status": "ready",
                "checks": {
                    "postgres": {"ok": True, "error": None},
                    "redis": {"ok": True, "error": None},
                },
            }
            assert "X-Request-ID" in ready.headers


async def test_readyz_returns_503_when_redis_unavailable(
    test_settings: Settings,
    db_manager: DatabaseManager,
) -> None:
    app = create_app(
        test_settings,
        db_manager=db_manager,
        redis_manager=FakeRedisManager(ok=False, error="Connection refused"),  # type: ignore[arg-type]
    )
    async with app.router.lifespan_context(app):
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            ready = await client.get("/readyz")
            assert ready.status_code == 503
            body = ready.json()
            assert body["status"] == "not_ready"
            assert body["checks"]["postgres"]["ok"] is True
            assert body["checks"]["redis"]["ok"] is False
            assert body["checks"]["redis"]["error"] == "Connection refused"


async def test_auth_disabled_allows_requests_without_key(
    test_settings: Settings,
    db_manager: DatabaseManager,
) -> None:
    app = create_app(
        test_settings,
        db_manager=db_manager,
        redis_manager=FakeRedisManager(ok=True),  # type: ignore[arg-type]
    )
    _attach_protected_probe_route(app)

    async with app.router.lifespan_context(app):
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            resp = await client.get("/api/v1/_probe")
            assert resp.status_code == 200


async def test_auth_enabled_enforces_api_key_and_exempts_probes(
    test_settings: Settings,
    db_manager: DatabaseManager,
) -> None:
    auth_settings = test_settings.model_copy(
        update={"auth_enabled": True, "api_key": SecretStr("dev-secret-123")}
    )
    app = create_app(
        auth_settings,
        db_manager=db_manager,
        redis_manager=FakeRedisManager(ok=True),  # type: ignore[arg-type]
    )
    _attach_protected_probe_route(app)

    async with app.router.lifespan_context(app):
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            # Probes remain exempt
            assert (await client.get("/healthz")).status_code == 200
            assert (await client.get("/readyz")).status_code == 200

            # Missing header -> 401 with correlation request_id
            missing = await client.get("/api/v1/_probe")
            assert missing.status_code == 401
            assert missing.json()["request_id"] == missing.headers["X-Request-ID"]

            # Wrong key -> 401
            wrong = await client.get("/api/v1/_probe", headers={"X-API-Key": "wrong"})
            assert wrong.status_code == 401

            # Valid key -> 200
            valid = await client.get("/api/v1/_probe", headers={"X-API-Key": "dev-secret-123"})
            assert valid.status_code == 200
