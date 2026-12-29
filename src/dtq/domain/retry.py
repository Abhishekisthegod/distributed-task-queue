"""Exponential backoff with bounded jitter and retry eligibility policy."""

from __future__ import annotations

import random
from datetime import datetime, timedelta


def compute_backoff_seconds(
    *,
    base_delay_seconds: float,
    retry_count: int,
    max_delay_seconds: float,
    jitter_ratio: float = 0.0,
    rng: random.Random | None = None,
) -> float:
    """Compute retry delay using capped exponential backoff with symmetric jitter.

    Formula before jitter:
        ``delay = min(base_delay * (2 ** retry_count), max_delay)``

    With ``jitter_ratio`` in ``[0.0, 1.0]``, multiplies ``delay`` by a uniform
    factor in ``[1.0 - jitter_ratio, 1.0 + jitter_ratio]`` and clamps the result
    to ``[0.0, max_delay]`` so retries never exceed the configured maximum delay.
    """
    if base_delay_seconds <= 0:
        raise ValueError("base_delay_seconds must be > 0.")
    if max_delay_seconds < base_delay_seconds:
        raise ValueError("max_delay_seconds must be >= base_delay_seconds.")
    if retry_count < 0:
        raise ValueError("retry_count must be >= 0.")
    if not (0.0 <= jitter_ratio <= 1.0):
        raise ValueError("jitter_ratio must be within [0.0, 1.0].")

    # Guard against floating-point overflow for very large retry_count values.
    if retry_count >= 62:
        raw_delay = max_delay_seconds
    else:
        raw_delay = min(base_delay_seconds * (2**retry_count), max_delay_seconds)

    if jitter_ratio == 0.0:
        return raw_delay

    generator = rng if rng is not None else random
    factor = generator.uniform(1.0 - jitter_ratio, 1.0 + jitter_ratio)
    return min(max(0.0, raw_delay * factor), max_delay_seconds)


def compute_next_run_at(
    now: datetime,
    *,
    base_delay_seconds: float,
    retry_count: int,
    max_delay_seconds: float,
    jitter_ratio: float = 0.0,
    rng: random.Random | None = None,
) -> tuple[datetime, float]:
    """Return ``(next_run_at_utc, delay_seconds)`` for a scheduled retry."""
    delay = compute_backoff_seconds(
        base_delay_seconds=base_delay_seconds,
        retry_count=retry_count,
        max_delay_seconds=max_delay_seconds,
        jitter_ratio=jitter_ratio,
        rng=rng,
    )
    return now + timedelta(seconds=delay), delay
