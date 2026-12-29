"""Unit tests for exponential backoff, max delay cap, and bounded jitter."""

from __future__ import annotations

import random
from datetime import UTC, datetime, timedelta

import pytest

from dtq.domain.retry import compute_backoff_seconds, compute_next_run_at


def test_exponential_backoff_without_jitter() -> None:
    assert (
        compute_backoff_seconds(
            base_delay_seconds=2.0,
            retry_count=0,
            max_delay_seconds=30.0,
            jitter_ratio=0.0,
        )
        == 2.0
    )
    assert (
        compute_backoff_seconds(
            base_delay_seconds=2.0,
            retry_count=1,
            max_delay_seconds=30.0,
            jitter_ratio=0.0,
        )
        == 4.0
    )
    assert (
        compute_backoff_seconds(
            base_delay_seconds=2.0,
            retry_count=3,
            max_delay_seconds=30.0,
            jitter_ratio=0.0,
        )
        == 16.0
    )
    # Capped at max_delay_seconds
    assert (
        compute_backoff_seconds(
            base_delay_seconds=2.0,
            retry_count=10,
            max_delay_seconds=30.0,
            jitter_ratio=0.0,
        )
        == 30.0
    )
    # Huge retry_count never overflows
    assert (
        compute_backoff_seconds(
            base_delay_seconds=2.0,
            retry_count=1000,
            max_delay_seconds=60.0,
            jitter_ratio=0.0,
        )
        == 60.0
    )


def test_jitter_stays_within_bounds_and_respects_max_delay() -> None:
    rng = random.Random(42)
    for _ in range(200):
        d = compute_backoff_seconds(
            base_delay_seconds=2.0,
            retry_count=2,  # raw = 8.0
            max_delay_seconds=30.0,
            jitter_ratio=0.25,
            rng=rng,
        )
        assert 6.0 <= d <= 10.0

    for _ in range(200):
        d_capped = compute_backoff_seconds(
            base_delay_seconds=5.0,
            retry_count=5,  # raw capped at 20.0
            max_delay_seconds=20.0,
            jitter_ratio=0.5,
            rng=rng,
        )
        assert 10.0 <= d_capped <= 20.0


def test_compute_next_run_at_uses_utc() -> None:
    now = datetime(2026, 12, 29, 0, 0, 0, tzinfo=UTC)
    next_run, delay = compute_next_run_at(
        now,
        base_delay_seconds=3.0,
        retry_count=1,
        max_delay_seconds=60.0,
        jitter_ratio=0.0,
    )
    assert delay == 6.0
    assert next_run == now + timedelta(seconds=6.0)
    assert next_run.tzinfo == UTC


def test_invalid_backoff_parameters_rejected() -> None:
    with pytest.raises(ValueError):
        compute_backoff_seconds(base_delay_seconds=0.0, retry_count=0, max_delay_seconds=10.0)
    with pytest.raises(ValueError):
        compute_backoff_seconds(base_delay_seconds=10.0, retry_count=0, max_delay_seconds=5.0)
    with pytest.raises(ValueError):
        compute_backoff_seconds(base_delay_seconds=1.0, retry_count=-1, max_delay_seconds=10.0)
    with pytest.raises(ValueError):
        compute_backoff_seconds(
            base_delay_seconds=1.0,
            retry_count=0,
            max_delay_seconds=10.0,
            jitter_ratio=1.1,
        )
