"""Tests for CircuitBreaker, RetryBudget, TokenBucketRateLimiter, and AIMDConcurrencyLimiter."""

from retry_sim.models import (
    CircuitBreakerConfig,
    CircuitState,
    ConcurrencyLimitConfig,
    RateLimiterConfig,
    RetryBudgetConfig,
)
from retry_sim.resilience import (
    AIMDConcurrencyLimiter,
    CircuitBreaker,
    RetryBudget,
    TokenBucketRateLimiter,
)


def test_circuit_breaker_trip_half_open_and_recover():
    cb = CircuitBreaker(
        CircuitBreakerConfig(
            enabled=True,
            window_size=10,
            min_samples=4,
            failure_rate_threshold=0.5,
            reset_timeout_ms=1000.0,
            half_open_max_calls=2,
            half_open_success_threshold=2,
        )
    )
    assert cb.state == CircuitState.CLOSED
    # 2 ok, 2 fail -> 50% failure rate -> trips OPEN
    cb.record_outcome(100.0, True, 20.0)
    cb.record_outcome(200.0, True, 20.0)
    cb.record_outcome(300.0, False, 20.0)
    assert cb.state == CircuitState.CLOSED
    cb.record_outcome(400.0, False, 20.0)
    assert cb.state == CircuitState.OPEN
    assert not cb.allow_request(900.0)

    # After reset_timeout_ms=1000 -> HALF_OPEN
    assert cb.allow_request(1400.0)
    assert cb.state == CircuitState.HALF_OPEN
    assert cb.allow_request(1410.0)
    assert not cb.allow_request(1420.0)  # max 2 probes

    cb.record_outcome(1450.0, True, 15.0)
    cb.record_outcome(1460.0, True, 15.0)
    assert cb.state == CircuitState.CLOSED
    assert len(cb.transitions) == 3


def test_circuit_breaker_reopens_on_half_open_failure():
    cb = CircuitBreaker(
        CircuitBreakerConfig(
            enabled=True,
            window_size=4,
            min_samples=2,
            failure_rate_threshold=0.5,
            reset_timeout_ms=500.0,
            half_open_max_calls=2,
            half_open_success_threshold=2,
        )
    )
    cb.record_outcome(10.0, False, 10.0)
    cb.record_outcome(20.0, False, 10.0)
    assert cb.state == CircuitState.OPEN
    assert cb.allow_request(520.0)
    assert cb.state == CircuitState.HALF_OPEN
    cb.record_outcome(530.0, False, 10.0)
    assert cb.state == CircuitState.OPEN


def test_circuit_breaker_slow_call_trip():
    cb = CircuitBreaker(
        CircuitBreakerConfig(
            enabled=True,
            window_size=5,
            min_samples=4,
            failure_rate_threshold=0.9,
            slow_call_threshold_ms=100.0,
            slow_call_rate_threshold=0.75,
        )
    )
    for i in range(4):
        cb.record_outcome(i * 10.0, True, 150.0)
    assert cb.state == CircuitState.OPEN


def test_retry_budget_limits_and_refills():
    budget = RetryBudget(
        RetryBudgetConfig(
            enabled=True,
            capacity=3.0,
            deposit_per_request=0.5,
            min_retries_per_sec=1.0,
        )
    )
    assert budget.try_consume_retry(0.0)
    assert budget.try_consume_retry(0.0)
    assert budget.try_consume_retry(0.0)
    assert not budget.try_consume_retry(0.0)

    # Two original requests deposit 2 * 0.5 = 1.0 token
    budget.deposit_request(0.0)
    budget.deposit_request(0.0)
    assert budget.try_consume_retry(0.0)
    assert not budget.try_consume_retry(0.0)

    # 1.2s later, min_retries_per_sec=1.0 replenishes >= 1.0 token
    assert budget.try_consume_retry(1200.0)


def test_token_bucket_rate_limiter():
    rl = TokenBucketRateLimiter(RateLimiterConfig(enabled=True, rate_per_sec=10.0, burst=2.0))
    assert rl.allow(0.0)
    assert rl.allow(0.0)
    assert not rl.allow(0.0)
    assert rl.allow(150.0)  # +1.5 tokens


def test_aimd_concurrency_limiter():
    lim = AIMDConcurrencyLimiter(
        ConcurrencyLimitConfig(
            enabled=True,
            initial_limit=4.0,
            min_limit=2.0,
            max_limit=8.0,
            rtt_threshold_ms=100.0,
            additive_increment=1.0,
            backoff_ratio=0.5,
        )
    )
    for _ in range(4):
        assert lim.try_acquire()
    assert not lim.try_acquire()
    lim.release(success=True, rtt_ms=50.0)
    assert lim.limit == 5.0
    lim.release(success=False, rtt_ms=200.0)
    assert lim.limit == 2.5
