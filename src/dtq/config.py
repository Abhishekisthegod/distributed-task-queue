"""Typed application settings loaded from environment variables."""

from functools import lru_cache
from typing import Literal

from pydantic import Field, SecretStr, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from dtq.domain.enums import TaskPriority


class Settings(BaseSettings):
    """Centralized runtime configuration for API, Worker, and Scheduler."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    # Application
    app_name: str = "distributed-task-queue"
    app_env: Literal["development", "staging", "production", "test"] = "development"
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"] = "INFO"
    log_format: Literal["json", "text"] = "json"

    # API server
    api_host: str = "0.0.0.0"
    api_port: int = Field(default=8000, ge=1, le=65535)

    # Optional API Key auth (disabled by default in development)
    auth_enabled: bool = False
    api_key: SecretStr = SecretStr("")

    # Database (PostgreSQL + SQLAlchemy async)
    database_url: str = "postgresql+asyncpg://dtq:dtq_dev_password@localhost:5432/dtq"
    db_pool_size: int = Field(default=10, ge=1, le=100)
    db_max_overflow: int = Field(default=20, ge=0, le=100)
    db_echo: bool = False
    db_connect_timeout_seconds: float = Field(default=5.0, gt=0)

    # Redis
    redis_url: str = "redis://localhost:6379/0"
    redis_key_prefix: str = "dtq"
    redis_connect_timeout_seconds: float = Field(default=5.0, gt=0)
    redis_socket_timeout_seconds: float = Field(default=5.0, gt=0)
    redis_terminal_state_ttl_seconds: int = Field(default=86400, ge=60)
    redis_notify_max_length: int = Field(default=64, ge=1)

    # Worker / Lease / Retry defaults
    worker_id: str | None = None
    worker_queues: str = "HIGH,MEDIUM,LOW"
    worker_concurrency: int = Field(default=4, ge=1, le=512)
    worker_poll_timeout_seconds: int = Field(default=1, ge=0)
    worker_claim_error_backoff_seconds: float = Field(default=0.5, gt=0)
    worker_heartbeat_interval_seconds: float = Field(default=5.0, gt=0)
    worker_heartbeat_ttl_seconds: int = Field(default=15, ge=3)
    task_lease_ttl_seconds: int = Field(default=30, ge=5)
    worker_lease_safety_margin_seconds: float = Field(default=2.0, gt=0)
    worker_max_consecutive_renew_failures: int = Field(default=3, ge=1)
    sync_cancel_grace_seconds: float = Field(default=2.0, ge=0.1)
    worker_shutdown_grace_seconds: float = Field(default=30.0, ge=1.0)
    default_max_retries: int = Field(default=3, ge=0, le=20)
    default_base_backoff_seconds: float = Field(default=2.0, gt=0)
    default_max_backoff_seconds: float = Field(default=300.0, gt=0)
    retry_jitter_ratio: float = Field(default=0.2, ge=0.0, le=1.0)
    retryable_exception_types: str = ""
    default_task_timeout_seconds: int = Field(default=300, ge=1)

    # Phase 5 background services (scheduler, lease reaper, outbox, health monitor)
    scheduler_poll_interval_seconds: float = Field(default=1.0, gt=0)
    scheduler_batch_size: int = Field(default=50, ge=1, le=500)
    reaper_poll_interval_seconds: float = Field(default=2.0, gt=0)
    reaper_batch_size: int = Field(default=50, ge=1, le=500)
    outbox_poll_interval_seconds: float = Field(default=2.0, gt=0)
    outbox_batch_size: int = Field(default=50, ge=1, le=500)
    worker_health_poll_interval_seconds: float = Field(default=5.0, gt=0)
    worker_health_stale_after_seconds: float = Field(default=30.0, gt=0)
    scheduler_heartbeat_ttl_seconds: int = Field(default=15, ge=3)
    reconstruct_batch_size: int = Field(default=200, ge=1, le=2000)

    # Phase 6 dashboard, auth, SSE, and metrics
    dashboard_enabled: bool = True
    dashboard_session_ttl: int = Field(default=28800, ge=60, le=604800)
    dashboard_cookie_secure: bool | None = None
    dashboard_session_cookie_name: str = Field(default="dtq_session", min_length=1, max_length=64)
    dashboard_bootstrap_admin_username: str = ""
    dashboard_bootstrap_admin_password: SecretStr = SecretStr("")
    dashboard_bootstrap_admin_password_hash: str = ""
    dashboard_viewer_username: str = ""
    dashboard_viewer_password: SecretStr = SecretStr("")
    dashboard_viewer_password_hash: str = ""
    dashboard_login_rate_limit: int = Field(default=10, ge=1, le=200)
    dashboard_login_rate_window_seconds: int = Field(default=300, ge=10, le=3600)
    dashboard_csrf_enabled: bool = True

    metrics_enabled: bool = True
    metrics_cache_ttl_seconds: float = Field(default=5.0, gt=0)
    metrics_auth_required: bool | None = None
    metrics_api_key: SecretStr = SecretStr("")

    sse_poll_interval_seconds: float = Field(default=1.0, gt=0)
    sse_keepalive_seconds: float = Field(default=15.0, gt=0)
    sse_max_batch_size: int = Field(default=100, ge=1, le=500)
    sse_max_connections: int = Field(default=50, ge=1, le=500)
    sse_cursor_lookback_ids: int = Field(default=200, ge=10, le=5000)
    sse_gap_ttl_seconds: float = Field(default=60.0, gt=0)

    @property
    def effective_dashboard_cookie_secure(self) -> bool:
        """Default Secure cookie flag to True in staging/production."""
        if self.dashboard_cookie_secure is not None:
            return self.dashboard_cookie_secure
        return self.app_env in {"production", "staging"}

    @property
    def effective_metrics_auth_required(self) -> bool:
        """Default /metrics auth to required in staging/production."""
        if self.metrics_auth_required is not None:
            return self.metrics_auth_required
        return self.app_env in {"production", "staging"}

    @property
    def effective_metrics_api_key(self) -> str:
        """Return explicit METRICS_API_KEY, falling back to API_KEY."""
        explicit = self.metrics_api_key.get_secret_value().strip()
        if explicit:
            return explicit
        return self.api_key.get_secret_value().strip()

    def parsed_retryable_exception_types(self) -> frozenset[str]:
        """Parse comma-separated exception class names configured as retryable."""
        return frozenset(
            token.strip() for token in self.retryable_exception_types.split(",") if token.strip()
        )

    def parsed_worker_queues(self) -> tuple[TaskPriority, ...]:
        """Parse and validate worker_queues CSV into a deduplicated priority tuple."""
        result: list[TaskPriority] = []
        seen: set[TaskPriority] = set()
        for raw_token in self.worker_queues.split(","):
            token = raw_token.strip().upper()
            if not token:
                continue
            try:
                priority = TaskPriority(token)
            except ValueError as exc:
                raise ValueError(
                    f"Invalid priority '{token}' in WORKER_QUEUES; expected HIGH, MEDIUM, or LOW."
                ) from exc
            if priority not in seen:
                seen.add(priority)
                result.append(priority)
        if not result:
            raise ValueError("WORKER_QUEUES must contain at least one valid priority.")
        return tuple(result)

    @model_validator(mode="after")
    def validate_invariants(self) -> "Settings":
        """Enforce cross-field configuration invariants at startup."""
        if self.auth_enabled and not self.api_key.get_secret_value().strip():
            raise ValueError("API_KEY must be set and non-empty when AUTH_ENABLED=true.")
        if self.worker_heartbeat_ttl_seconds <= self.worker_heartbeat_interval_seconds:
            raise ValueError(
                "WORKER_HEARTBEAT_TTL_SECONDS must be greater than "
                "WORKER_HEARTBEAT_INTERVAL_SECONDS."
            )
        if self.worker_lease_safety_margin_seconds >= self.task_lease_ttl_seconds:
            raise ValueError(
                "WORKER_LEASE_SAFETY_MARGIN_SECONDS must be less than TASK_LEASE_TTL_SECONDS."
            )
        if self.default_max_backoff_seconds < self.default_base_backoff_seconds:
            raise ValueError("DEFAULT_MAX_BACKOFF_SECONDS must be >= DEFAULT_BASE_BACKOFF_SECONDS.")
        if self.worker_health_stale_after_seconds <= self.worker_heartbeat_ttl_seconds:
            raise ValueError(
                "WORKER_HEALTH_STALE_AFTER_SECONDS must be greater than "
                "WORKER_HEARTBEAT_TTL_SECONDS."
            )
        admin_user = self.dashboard_bootstrap_admin_username.strip()
        admin_pw = self.dashboard_bootstrap_admin_password.get_secret_value()
        admin_hash = self.dashboard_bootstrap_admin_password_hash.strip()
        if admin_user and not (admin_pw or admin_hash):
            raise ValueError(
                "DASHBOARD_BOOTSTRAP_ADMIN_PASSWORD or DASHBOARD_BOOTSTRAP_ADMIN_PASSWORD_HASH "
                "must be set when DASHBOARD_BOOTSTRAP_ADMIN_USERNAME is configured."
            )
        if (admin_pw or admin_hash) and not admin_user:
            raise ValueError(
                "DASHBOARD_BOOTSTRAP_ADMIN_USERNAME must be set when admin credentials are given."
            )
        viewer_user = self.dashboard_viewer_username.strip()
        viewer_pw = self.dashboard_viewer_password.get_secret_value()
        viewer_hash = self.dashboard_viewer_password_hash.strip()
        if viewer_user and not (viewer_pw or viewer_hash):
            raise ValueError(
                "DASHBOARD_VIEWER_PASSWORD or DASHBOARD_VIEWER_PASSWORD_HASH "
                "must be set when DASHBOARD_VIEWER_USERNAME is configured."
            )
        if (viewer_pw or viewer_hash) and not viewer_user:
            raise ValueError(
                "DASHBOARD_VIEWER_USERNAME must be set when viewer credentials are given."
            )
        if admin_user and viewer_user and admin_user.lower() == viewer_user.lower():
            raise ValueError(
                "DASHBOARD_BOOTSTRAP_ADMIN_USERNAME and DASHBOARD_VIEWER_USERNAME must differ."
            )
        self.parsed_worker_queues()
        return self


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return cached Settings instance."""
    return Settings()
