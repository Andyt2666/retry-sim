"""Stateful client-side resilience primitives: Circuit Breaker, Retry Budget, Rate Limiter, AIMD Concurrency."""

from __future__ import annotations

from collections import deque
from typing import Deque, List, Tuple

from retry_sim.models import (
    CircuitBreakerConfig,
    CircuitState,
    CircuitTransition,
    ConcurrencyLimitConfig,
    RateLimiterConfig,
    RetryBudgetConfig,
)


class CircuitBreaker:
    """Sliding-count-window circuit breaker with half-open probing."""

    def __init__(self, config: CircuitBreakerConfig) -> None:
        self.config = config
        self.state: CircuitState = CircuitState.CLOSED
        self._window: Deque[Tuple[bool, bool]] = deque(maxlen=config.window_size)
        self._opened_at_ms: float = 0.0
        self._half_open_dispatched: int = 0
        self._half_open_completed: int = 0
        self._half_open_successes: int = 0
        self.transitions: List[CircuitTransition] = []

    def allow_request(self, now_ms: float) -> bool:
        """Check whether an attempt may proceed at now_ms, transitioning OPEN->HALF_OPEN if ready."""
        if not self.config.enabled:
            return True

        if self.state == CircuitState.CLOSED:
            return True

        if self.state == CircuitState.OPEN:
            if now_ms - self._opened_at_ms >= self.config.reset_timeout_ms:
                self._transition(now_ms, CircuitState.HALF_OPEN, "reset_timeout_elapsed")
                self._half_open_dispatched = 1
                self._half_open_completed = 0
                self._half_open_successes = 0
                return True
            return False

        # HALF_OPEN: admit up to half_open_max_calls probe requests
        if self._half_open_dispatched < self.config.half_open_max_calls:
            self._half_open_dispatched += 1
            return True
        return False

    def record_outcome(self, now_ms: float, success: bool, latency_ms: float) -> None:
        """Record a completed attempt and update circuit state accordingly."""
        if not self.config.enabled:
            return

        is_slow = (
            self.config.slow_call_threshold_ms is not None
            and latency_ms >= self.config.slow_call_threshold_ms
        )

        if self.state == CircuitState.HALF_OPEN:
            if not success:
                self._opened_at_ms = now_ms
                self._transition(now_ms, CircuitState.OPEN, "half_open_probe_failed")
                return
            self._half_open_completed += 1
            self._half_open_successes += 1
            if self._half_open_successes >= self.config.half_open_success_threshold:
                self._window.clear()
                self._transition(now_ms, CircuitState.CLOSED, "half_open_probes_succeeded")
            elif self._half_open_completed >= self.config.half_open_max_calls:
                self._opened_at_ms = now_ms
                self._transition(now_ms, CircuitState.OPEN, "half_open_insufficient_successes")
            return

        if self.state == CircuitState.OPEN:
            # Late in-flight responses while open do not mutate open timer.
            return

        # CLOSED state
        self._window.append((success, is_slow))
        if len(self._window) < self.config.min_samples:
            return

        n = len(self._window)
        failures = sum(1 for ok, _ in self._window if not ok)
        slows = sum(1 for _, slow in self._window if slow)
        failure_rate = failures / n
        slow_rate = slows / n

        if failure_rate >= self.config.failure_rate_threshold:
            self._opened_at_ms = now_ms
            self._transition(
                now_ms,
                CircuitState.OPEN,
                f"failure_rate={failure_rate:.2f}>={self.config.failure_rate_threshold:.2f}",
            )
        elif (
            self.config.slow_call_threshold_ms is not None
            and slow_rate >= self.config.slow_call_rate_threshold
        ):
            self._opened_at_ms = now_ms
            self._transition(
                now_ms,
                CircuitState.OPEN,
                f"slow_rate={slow_rate:.2f}>={self.config.slow_call_rate_threshold:.2f}",
            )

    def _transition(self, now_ms: float, to_state: CircuitState, reason: str) -> None:
        if to_state == self.state:
            return
        self.transitions.append(
            CircuitTransition(
                time_ms=now_ms,
                from_state=self.state,
                to_state=to_state,
                reason=reason,
            )
        )
        self.state = to_state


class RetryBudget:
    """Token-bucket retry budget limiting aggregate retry amplification."""

    def __init__(self, config: RetryBudgetConfig) -> None:
        self.config = config
        self._tokens: float = config.capacity
        self._last_refill_ms: float = 0.0

    def _refill(self, now_ms: float) -> None:
        if now_ms > self._last_refill_ms and self.config.min_retries_per_sec > 0:
            dt_sec = (now_ms - self._last_refill_ms) / 1000.0
            self._tokens = min(
                self.config.capacity,
                self._tokens + dt_sec * self.config.min_retries_per_sec,
            )
        self._last_refill_ms = now_ms

    def deposit_request(self, now_ms: float) -> None:
        """Deposit fractional retry tokens for an original incoming request."""
        if not self.config.enabled:
            return
        self._refill(now_ms)
        self._tokens = min(self.config.capacity, self._tokens + self.config.deposit_per_request)

    def try_consume_retry(self, now_ms: float) -> bool:
        """Attempt to consume 1 retry token; returns True if retry is allowed."""
        if not self.config.enabled:
            return True
        self._refill(now_ms)
        if self._tokens >= 1.0:
            self._tokens -= 1.0
            return True
        return False

    @property
    def available_tokens(self) -> float:
        return self._tokens


class TokenBucketRateLimiter:
    """Continuous-time token-bucket rate limiter."""

    def __init__(self, config: RateLimiterConfig) -> None:
        self.config = config
        self._tokens: float = config.burst
        self._last_ms: float = 0.0

    def allow(self, now_ms: float) -> bool:
        """Refill tokens up to now_ms and consume 1 token if available."""
        if not self.config.enabled:
            return True
        if now_ms > self._last_ms:
            dt_sec = (now_ms - self._last_ms) / 1000.0
            self._tokens = min(
                self.config.burst,
                self._tokens + dt_sec * self.config.rate_per_sec,
            )
            self._last_ms = now_ms
        if self._tokens >= 1.0:
            self._tokens -= 1.0
            return True
        return False


class AIMDConcurrencyLimiter:
    """Adaptive concurrency limiter using Additive Increase / Multiplicative Decrease."""

    def __init__(self, config: ConcurrencyLimitConfig) -> None:
        self.config = config
        self.limit: float = config.initial_limit
        self.in_flight: int = 0

    def try_acquire(self) -> bool:
        """Acquire a concurrency slot if below current adaptive limit."""
        if not self.config.enabled:
            return True
        if self.in_flight < int(self.limit):
            self.in_flight += 1
            return True
        return False

    def release(self, success: bool, rtt_ms: float) -> None:
        """Release a concurrency slot and adapt limit based on RTT and outcome."""
        if not self.config.enabled:
            return
        if self.in_flight > 0:
            self.in_flight -= 1

        if success and rtt_ms <= self.config.rtt_threshold_ms:
            self.limit = min(self.config.max_limit, self.limit + self.config.additive_increment)
        else:
            self.limit = max(self.config.min_limit, self.limit * self.config.backoff_ratio)
