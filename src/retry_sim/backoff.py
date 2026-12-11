"""Deterministic backoff curves and jitter functions."""

from __future__ import annotations

import random

from retry_sim.models import BackoffStrategy, JitterMode, RetryPolicy


def fibonacci(n: int) -> int:
    """Return the 1-indexed Fibonacci number: fib(1)=1, fib(2)=1, fib(3)=2."""
    if n <= 0:
        return 0
    if n <= 2:
        return 1
    a, b = 1, 1
    for _ in range(3, n + 1):
        a, b = b, a + b
    return b


def compute_base_delay_ms(
    attempt: int,
    base_delay_ms: float,
    max_delay_ms: float,
    multiplier: float,
    strategy: BackoffStrategy,
) -> float:
    """Compute the unjittered capped backoff delay for 1-indexed retry attempt."""
    if attempt < 1:
        raise ValueError("attempt must be >= 1")
    if base_delay_ms <= 0 or max_delay_ms <= 0:
        return 0.0

    if strategy == BackoffStrategy.CONSTANT:
        raw = base_delay_ms
    elif strategy == BackoffStrategy.LINEAR:
        raw = base_delay_ms * attempt
    elif strategy == BackoffStrategy.EXPONENTIAL:
        # Guard against float overflow for large attempt numbers
        if multiplier > 1.0 and attempt > 100:
            raw = max_delay_ms
        else:
            raw = base_delay_ms * (multiplier ** (attempt - 1))
    elif strategy == BackoffStrategy.FIBONACCI:
        raw = base_delay_ms * fibonacci(min(attempt, 60))
    else:
        raise ValueError(f"Unsupported backoff strategy: {strategy}")

    return min(raw, max_delay_ms)


def compute_backoff_delay_ms(
    attempt: int,
    policy: RetryPolicy,
    rng: random.Random,
    prev_delay_ms: float | None = None,
) -> float:
    """Compute retry delay in milliseconds with the configured jitter mode.

    Args:
        attempt: 1-indexed retry number (1 for first retry after initial failure).
        policy: RetryPolicy specifying base delay, cap, strategy, and jitter.
        rng: Deterministic PRNG instance.
        prev_delay_ms: Previous computed delay used by decorrelated jitter.

    Returns:
        Delay in milliseconds before dispatching the next retry attempt.
    """
    cap = compute_base_delay_ms(
        attempt=attempt,
        base_delay_ms=policy.base_delay_ms,
        max_delay_ms=policy.max_delay_ms,
        multiplier=policy.multiplier,
        strategy=policy.backoff,
    )

    if policy.jitter == JitterMode.NONE:
        return cap
    if policy.jitter == JitterMode.FULL:
        return rng.uniform(0.0, cap)
    if policy.jitter == JitterMode.EQUAL:
        half = cap * 0.5
        return half + rng.uniform(0.0, half)
    if policy.jitter == JitterMode.DECORRELATED:
        if policy.max_delay_ms <= 0:
            return 0.0
        base = min(policy.base_delay_ms, policy.max_delay_ms)
        prev = base if prev_delay_ms is None else max(prev_delay_ms, base)
        upper = max(base, prev * 3.0)
        return min(policy.max_delay_ms, rng.uniform(base, upper))

    raise ValueError(f"Unsupported jitter mode: {policy.jitter}")
