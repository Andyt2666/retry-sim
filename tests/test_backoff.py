"""Tests for backoff curves and jitter bounds."""

import random
import pytest

from retry_sim.backoff import compute_backoff_delay_ms, compute_base_delay_ms, fibonacci
from retry_sim.models import BackoffStrategy, JitterMode, RetryPolicy


def test_fibonacci_sequence():
    assert [fibonacci(i) for i in range(1, 8)] == [1, 1, 2, 3, 5, 8, 13]


def test_base_delay_curves_and_cap():
    assert compute_base_delay_ms(3, 50.0, 500.0, 2.0, BackoffStrategy.CONSTANT) == 50.0
    assert compute_base_delay_ms(3, 50.0, 500.0, 2.0, BackoffStrategy.LINEAR) == 150.0
    assert compute_base_delay_ms(4, 50.0, 500.0, 2.0, BackoffStrategy.EXPONENTIAL) == 400.0
    assert compute_base_delay_ms(5, 50.0, 500.0, 2.0, BackoffStrategy.EXPONENTIAL) == 500.0
    assert compute_base_delay_ms(6, 20.0, 500.0, 2.0, BackoffStrategy.FIBONACCI) == 160.0
    # Very high attempt should cap cleanly without OverflowError
    assert compute_base_delay_ms(500, 10.0, 2000.0, 2.0, BackoffStrategy.EXPONENTIAL) == 2000.0


@pytest.mark.parametrize(
    "jitter,expected_min,expected_max",
    [
        (JitterMode.NONE, 200.0, 200.0),
        (JitterMode.FULL, 0.0, 200.0),
        (JitterMode.EQUAL, 100.0, 200.0),
    ],
)
def test_jitter_bounds(jitter, expected_min, expected_max):
    policy = RetryPolicy(
        base_delay_ms=50.0,
        max_delay_ms=1000.0,
        multiplier=2.0,
        backoff=BackoffStrategy.EXPONENTIAL,
        jitter=jitter,
    )
    rng = random.Random(123)
    samples = [compute_backoff_delay_ms(3, policy, rng) for _ in range(200)]
    assert min(samples) >= expected_min - 1e-9
    assert max(samples) <= expected_max + 1e-9
    if jitter != JitterMode.NONE:
        assert len(set(round(s, 3) for s in samples)) > 20


def test_decorrelated_jitter_progression():
    policy = RetryPolicy(
        base_delay_ms=40.0,
        max_delay_ms=300.0,
        jitter=JitterMode.DECORRELATED,
    )
    rng = random.Random(7)
    prev = None
    for attempt in range(1, 10):
        d = compute_backoff_delay_ms(attempt, policy, rng, prev_delay_ms=prev)
        assert 40.0 <= d <= 300.0
        prev = d
