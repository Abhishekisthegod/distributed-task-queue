"""Argon2id password hashing and bootstrap user store (zero default credentials)."""

from __future__ import annotations

import logging

from argon2 import PasswordHasher
from argon2.exceptions import InvalidHashError, VerificationError, VerifyMismatchError

from dtq.config import Settings
from dtq.dashboard.schemas import DashboardRole, DashboardUser

logger = logging.getLogger(__name__)

# OWASP-aligned Argon2id defaults (memory=64 MiB, time=3, parallelism=1).
_HASHER = PasswordHasher(time_cost=3, memory_cost=65536, parallelism=1)
# Pre-computed dummy Argon2id hash to equalize timing when username does not exist.
_DUMMY_HASH = _HASHER.hash("dtq-nonexistent-timing-equalizer-placeholder")


def hash_password(password: str) -> str:
    """Hash a plaintext password using Argon2id."""
    if not password:
        raise ValueError("Password must not be empty.")
    return _HASHER.hash(password)


def verify_password(password_hash: str, password: str) -> bool:
    """Verify a plaintext password against an Argon2id hash."""
    if not password_hash or not password:
        return False
    try:
        return _HASHER.verify(password_hash, password)
    except (VerifyMismatchError, VerificationError, InvalidHashError):
        return False


class DashboardAuthService:
    """Validates login credentials against configured Argon2id dashboard users."""

    def __init__(self, users: dict[str, DashboardUser]) -> None:
        self._users = {username.lower(): user for username, user in users.items()}

    @property
    def is_configured(self) -> bool:
        return bool(self._users)

    def authenticate(self, username: str, password: str) -> DashboardUser | None:
        """Verify username and password in constant-ish time via Argon2id."""
        normalized = username.strip().lower()
        user = self._users.get(normalized)
        if user is None:
            verify_password(_DUMMY_HASH, password)
            return None
        if not verify_password(user.password_hash, password):
            return None
        return user

    @classmethod
    def from_settings(cls, settings: Settings) -> DashboardAuthService:
        """Build bootstrap Admin (and optional Viewer) accounts from Settings.

        Never creates hardcoded default credentials. If no credentials are
        supplied, ``is_configured`` is False and login fails closed (503).
        """
        users: dict[str, DashboardUser] = {}

        admin_user = settings.dashboard_bootstrap_admin_username.strip()
        if admin_user:
            admin_hash = settings.dashboard_bootstrap_admin_password_hash.strip()
            if not admin_hash:
                admin_hash = hash_password(
                    settings.dashboard_bootstrap_admin_password.get_secret_value()
                )
            elif not admin_hash.startswith("$argon2id$"):
                raise ValueError("DASHBOARD_BOOTSTRAP_ADMIN_PASSWORD_HASH must use Argon2id.")
            users[admin_user] = DashboardUser(
                username=admin_user,
                role=DashboardRole.ADMIN,
                password_hash=admin_hash,
            )

        viewer_user = settings.dashboard_viewer_username.strip()
        if viewer_user:
            viewer_hash = settings.dashboard_viewer_password_hash.strip()
            if not viewer_hash:
                viewer_hash = hash_password(settings.dashboard_viewer_password.get_secret_value())
            elif not viewer_hash.startswith("$argon2id$"):
                raise ValueError("DASHBOARD_VIEWER_PASSWORD_HASH must use Argon2id.")
            users[viewer_user] = DashboardUser(
                username=viewer_user,
                role=DashboardRole.VIEWER,
                password_hash=viewer_hash,
            )

        logger.info(
            "Dashboard auth initialized",
            extra={
                "configured": bool(users),
                "has_admin": any(u.role is DashboardRole.ADMIN for u in users.values()),
                "has_viewer": any(u.role is DashboardRole.VIEWER for u in users.values()),
            },
        )
        return cls(users)
