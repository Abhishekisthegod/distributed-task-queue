"""Unit tests for typed Settings validation invariants."""

from __future__ import annotations

import pytest
from pydantic import SecretStr, ValidationError

from dtq.config import Settings


def test_default_settings_disable_auth_in_development() -> None:
    cfg = Settings(_env_file=None)
    assert cfg.app_env == "development"
    assert cfg.auth_enabled is False
    assert cfg.api_key.get_secret_value() == ""
    assert cfg.log_format == "json"
    assert cfg.worker_heartbeat_ttl_seconds > cfg.worker_heartbeat_interval_seconds


def test_auth_enabled_requires_non_empty_api_key() -> None:
    with pytest.raises(ValidationError, match="API_KEY must be set"):
        Settings(_env_file=None, auth_enabled=True, api_key=SecretStr(""))

    with pytest.raises(ValidationError, match="API_KEY must be set"):
        Settings(_env_file=None, auth_enabled=True, api_key=SecretStr("   "))


def test_auth_enabled_with_valid_api_key_succeeds() -> None:
    cfg = Settings(_env_file=None, auth_enabled=True, api_key=SecretStr("super-secret-key"))
    assert cfg.auth_enabled is True
    assert cfg.api_key.get_secret_value() == "super-secret-key"


def test_heartbeat_ttl_must_exceed_interval() -> None:
    with pytest.raises(ValidationError, match="WORKER_HEARTBEAT_TTL_SECONDS"):
        Settings(
            _env_file=None,
            worker_heartbeat_interval_seconds=10,
            worker_heartbeat_ttl_seconds=10,
        )


def test_max_backoff_must_be_gte_base_backoff() -> None:
    with pytest.raises(ValidationError, match="DEFAULT_MAX_BACKOFF_SECONDS"):
        Settings(
            _env_file=None,
            default_base_backoff_seconds=10.0,
            default_max_backoff_seconds=5.0,
        )


def test_redis_broker_settings_defaults_and_bounds() -> None:
    from dtq.broker.client import RedisManager

    cfg = Settings(_env_file=None)
    assert cfg.redis_connect_timeout_seconds == 5.0
    assert cfg.redis_socket_timeout_seconds == 5.0
    assert cfg.redis_terminal_state_ttl_seconds == 86400
    assert cfg.redis_notify_max_length == 64

    custom = Settings(
        _env_file=None,
        redis_connect_timeout_seconds=2.5,
        redis_socket_timeout_seconds=7.5,
    )
    mgr = RedisManager(custom)
    assert mgr.pool.connection_kwargs["socket_connect_timeout"] == 2.5
    assert mgr.pool.connection_kwargs["socket_timeout"] == 7.5

    with pytest.raises(ValidationError):
        Settings(_env_file=None, redis_connect_timeout_seconds=0)

    with pytest.raises(ValidationError):
        Settings(_env_file=None, redis_socket_timeout_seconds=0)

    with pytest.raises(ValidationError):
        Settings(_env_file=None, redis_terminal_state_ttl_seconds=10)

    with pytest.raises(ValidationError):
        Settings(_env_file=None, redis_notify_max_length=0)


def test_phase4_worker_settings_defaults_and_invariants() -> None:
    from dtq.domain.enums import TaskPriority

    cfg = Settings(_env_file=None)
    assert cfg.worker_id is None
    assert cfg.parsed_worker_queues() == (
        TaskPriority.HIGH,
        TaskPriority.MEDIUM,
        TaskPriority.LOW,
    )
    assert cfg.worker_poll_timeout_seconds == 1
    assert cfg.worker_claim_error_backoff_seconds == 0.5
    assert cfg.sync_cancel_grace_seconds == 2.0
    assert cfg.worker_max_consecutive_renew_failures == 3
    assert cfg.worker_lease_safety_margin_seconds == 2.0

    custom = Settings(_env_file=None, worker_queues=" medium , low, MEDIUM ")
    assert custom.parsed_worker_queues() == (TaskPriority.MEDIUM, TaskPriority.LOW)

    with pytest.raises(ValidationError, match="WORKER_QUEUES"):
        Settings(_env_file=None, worker_queues="HIGH,URGENT")

    with pytest.raises(ValidationError, match="WORKER_QUEUES"):
        Settings(_env_file=None, worker_queues=" , ")

    with pytest.raises(ValidationError, match="WORKER_LEASE_SAFETY_MARGIN_SECONDS"):
        Settings(
            _env_file=None,
            task_lease_ttl_seconds=10,
            worker_lease_safety_margin_seconds=10.0,
        )


def test_phase5_retry_and_background_service_settings() -> None:
    cfg = Settings(_env_file=None)
    assert cfg.retry_jitter_ratio == 0.2
    assert cfg.parsed_retryable_exception_types() == frozenset()
    assert cfg.worker_health_stale_after_seconds > cfg.worker_heartbeat_ttl_seconds

    custom = Settings(_env_file=None, retryable_exception_types=" ConnectionError , OSError , ")
    assert custom.parsed_retryable_exception_types() == frozenset({"ConnectionError", "OSError"})

    with pytest.raises(ValidationError):
        Settings(_env_file=None, retry_jitter_ratio=1.5)

    with pytest.raises(ValidationError, match="WORKER_HEALTH_STALE_AFTER_SECONDS"):
        Settings(
            _env_file=None,
            worker_heartbeat_ttl_seconds=15,
            worker_health_stale_after_seconds=15.0,
        )
