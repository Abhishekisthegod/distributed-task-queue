"""Redis-backed server-side sessions, CSRF tokens, and login rate limiting."""

from __future__ import annotations

import hashlib
import json
import secrets
from datetime import UTC, datetime, timedelta

from redis.asyncio import Redis
from redis.exceptions import RedisError

from dtq.broker.keys import RedisKeys
from dtq.dashboard.schemas import DashboardRole, DashboardSession


class SessionStoreUnavailableError(RuntimeError):
    """Raised when Redis cannot be reached; auth always fails closed."""


def digest_token(raw_token: str) -> str:
    """Hash an opaque session token or rate-limit key so raw secrets never hit Redis keys."""
    return hashlib.sha256(raw_token.encode("utf-8")).hexdigest()


class RedisSessionStore:
    """Stores opaque dashboard sessions and login rate limits in Redis with TTL."""

    def __init__(
        self,
        client: Redis | None,
        *,
        key_prefix: str = "dtq",
        session_ttl_seconds: int = 28800,
        rate_limit_max_attempts: int = 10,
        rate_limit_window_seconds: int = 300,
    ) -> None:
        self._client = client
        self.keys = RedisKeys(prefix=key_prefix)
        self.session_ttl_seconds = session_ttl_seconds
        self.rate_limit_max_attempts = rate_limit_max_attempts
        self.rate_limit_window_seconds = rate_limit_window_seconds

    def _require_client(self) -> Redis:
        if self._client is None:
            raise SessionStoreUnavailableError("Redis session store unavailable.")
        return self._client

    async def create_session(
        self,
        *,
        username: str,
        role: DashboardRole,
    ) -> tuple[str, DashboardSession]:
        """Mint a brand-new opaque session (preventing fixation) and persist in Redis."""
        raw_token = secrets.token_urlsafe(32)
        csrf_token = secrets.token_urlsafe(32)
        token_hash = digest_token(raw_token)
        now = datetime.now(UTC)
        expires_at = now + timedelta(seconds=self.session_ttl_seconds)

        payload = json.dumps(
            {
                "username": username,
                "role": role.value,
                "csrf_token": csrf_token,
                "created_at": now.isoformat(),
                "expires_at": expires_at.isoformat(),
            },
            separators=(",", ":"),
        )
        try:
            client = self._require_client()
            await client.set(
                self.keys.dashboard_session(token_hash),
                payload,
                ex=self.session_ttl_seconds,
            )
        except (RedisError, OSError, TimeoutError) as exc:
            raise SessionStoreUnavailableError("Redis session store unavailable.") from exc

        session = DashboardSession(
            session_digest=token_hash,
            username=username,
            role=role,
            csrf_token=csrf_token,
            created_at=now,
            expires_at=expires_at,
        )
        return raw_token, session

    async def get_session(self, raw_token: str | None) -> DashboardSession | None:
        """Load and validate an active session from Redis (fails closed on outage)."""
        if not raw_token:
            return None
        token_hash = digest_token(raw_token)
        try:
            client = self._require_client()
            raw = await client.get(self.keys.dashboard_session(token_hash))
        except (RedisError, OSError, TimeoutError) as exc:
            raise SessionStoreUnavailableError("Redis session store unavailable.") from exc

        if raw is None:
            return None
        try:
            data = json.loads(raw)
            if not isinstance(data, dict):
                return None
            expires_at = datetime.fromisoformat(str(data["expires_at"]))
            if expires_at.tzinfo is None:
                expires_at = expires_at.replace(tzinfo=UTC)
            if expires_at <= datetime.now(UTC):
                await self.delete_session(raw_token)
                return None
            created_at = datetime.fromisoformat(str(data["created_at"]))
            if created_at.tzinfo is None:
                created_at = created_at.replace(tzinfo=UTC)
            return DashboardSession(
                session_digest=token_hash,
                username=str(data["username"]),
                role=DashboardRole(str(data["role"])),
                csrf_token=str(data["csrf_token"]),
                created_at=created_at,
                expires_at=expires_at,
            )
        except (KeyError, ValueError, TypeError):
            await self.delete_session(raw_token)
            return None

    async def delete_session(self, raw_token: str | None) -> None:
        """Invalidate a session in Redis."""
        if not raw_token:
            return
        token_hash = digest_token(raw_token)
        try:
            client = self._require_client()
            await client.delete(self.keys.dashboard_session(token_hash))
        except (RedisError, OSError, TimeoutError) as exc:
            raise SessionStoreUnavailableError("Redis session store unavailable.") from exc

    async def is_rate_limited(self, client_key: str) -> bool:
        """Return True when failed logins for client_key reached the configured limit."""
        rl_key = self.keys.dashboard_login_rate_limit(digest_token(client_key))
        try:
            client = self._require_client()
            raw = await client.get(rl_key)
        except (RedisError, OSError, TimeoutError) as exc:
            raise SessionStoreUnavailableError("Redis session store unavailable.") from exc
        if raw is None:
            return False
        try:
            return int(raw) >= self.rate_limit_max_attempts
        except ValueError:
            return False

    async def record_failed_login(self, client_key: str) -> int:
        """Increment failed-login counter atomically with window TTL."""
        rl_key = self.keys.dashboard_login_rate_limit(digest_token(client_key))
        try:
            client = self._require_client()
            async with client.pipeline(transaction=True) as pipe:
                pipe.incr(rl_key)
                pipe.expire(rl_key, self.rate_limit_window_seconds, nx=True)
                res = await pipe.execute()
            return int(res[0])
        except (RedisError, OSError, TimeoutError) as exc:
            raise SessionStoreUnavailableError("Redis session store unavailable.") from exc

    async def clear_failed_logins(self, client_key: str) -> None:
        """Reset failed-login counter after a successful authentication."""
        rl_key = self.keys.dashboard_login_rate_limit(digest_token(client_key))
        try:
            client = self._require_client()
            await client.delete(rl_key)
        except (RedisError, OSError, TimeoutError) as exc:
            raise SessionStoreUnavailableError("Redis session store unavailable.") from exc


def verify_csrf_token(session: DashboardSession, candidate: str | None) -> bool:
    """Constant-time CSRF token validation against the active session."""
    if not candidate:
        return False
    return secrets.compare_digest(session.csrf_token, candidate)
