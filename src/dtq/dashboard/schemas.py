"""Pydantic/dataclass models for dashboard authentication and sessions."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum

from pydantic import BaseModel


class DashboardRole(StrEnum):
    """Authorization roles for browser dashboard users."""

    ADMIN = "admin"
    VIEWER = "viewer"


@dataclass(frozen=True)
class DashboardUser:
    """Configured dashboard account with Argon2id password hash."""

    username: str
    role: DashboardRole
    password_hash: str


@dataclass(frozen=True)
class DashboardSession:
    """Active server-side browser session loaded from Redis (excludes raw token)."""

    session_digest: str
    username: str
    role: DashboardRole
    csrf_token: str
    created_at: datetime
    expires_at: datetime

    @property
    def is_admin(self) -> bool:
        return self.role is DashboardRole.ADMIN


class SessionInfoResponse(BaseModel):
    """Public response for GET /dashboard/session (never exposes raw session ID)."""

    authenticated: bool
    username: str | None = None
    role: DashboardRole | None = None
    csrf_token: str | None = None
    expires_at: datetime | None = None
