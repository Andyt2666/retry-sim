"""Core data models and configuration schemas for retry-sim."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Dict, List, Optional, Tuple


class BackoffStrategy(str, Enum):
    """Supported deterministic base backoff delay curves."""

    CONSTANT = "constant"
    LINEAR = "linear"
    EXPONENTIAL = "exponential"
    FIBONACCI = "fibonacci"


class JitterMode(str, Enum):
    """Jitter strategies applied on top of computed backoff delays."""

    NONE = "none"
    FULL = "full"
    EQUAL = "equal"
    DECORRELATED = "decorrelated"


class ServiceTimeDistribution(str, Enum):
    """Supported server processing-time distributions."""

    CONSTANT = "constant"
    EXPONENTIAL = "exponential"
    LOGNORMAL = "lognormal"
    PARETO = "pareto"


class CircuitState(str, Enum):
    """Circuit breaker finite-state-machine states."""

    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


@dataclass(frozen=True)
class RetryPolicy:
    """Client retry, backoff, deadline, and hedging configuration."""

    name: str = "default"
    max_retries: int = 3
    base_delay_ms: float = 50.0
    max_delay_ms: float = 2000.0
    multiplier: float = 2.0
    backoff: BackoffStrategy = BackoffStrategy.EXPONENTIAL
    jitter: JitterMode = JitterMode.FULL
    request_timeout_ms: Optional[float] = 500.0
    total_deadline_ms: Optional[float] = 5000.0
    retry_on_timeout: bool = True
    retry_on_overload: bool = True
    cancel_on_timeout: bool = False
    hedge_delay_ms: Optional[float] = None
    max_hedges: int = 0

    def __post_init__(self) -> None:
        if self.max_retries < 0:
            raise ValueError("max_retries must be >= 0")
        if self.base_delay_ms < 0 or self.max_delay_ms < 0:
            raise ValueError("delays must be >= 0")
        if self.multiplier < 1.0:
            raise ValueError("multiplier must be >= 1.0")
        if self.max_hedges < 0:
            raise ValueError("max_hedges must be >= 0")
        if self.hedge_delay_ms is not None and self.hedge_delay_ms <= 0:
            raise ValueError("hedge_delay_ms must be > 0")


@dataclass(frozen=True)
class CircuitBreakerConfig:
    """Sliding-window circuit breaker configuration."""

    enabled: bool = False
    window_size: int = 20
    min_samples: int = 10
    failure_rate_threshold: float = 0.5
    slow_call_threshold_ms: Optional[float] = None
    slow_call_rate_threshold: float = 0.8
    reset_timeout_ms: float = 5000.0
    half_open_max_calls: int = 3
    half_open_success_threshold: int = 3

    def __post_init__(self) -> None:
        if self.window_size < 1:
            raise ValueError("window_size must be >= 1")
        if self.min_samples < 1:
            raise ValueError("min_samples must be >= 1")
        if not 0.0 < self.failure_rate_threshold <= 1.0:
            raise ValueError("failure_rate_threshold must be in (0, 1]")
        if not 0.0 < self.slow_call_rate_threshold <= 1.0:
            raise ValueError("slow_call_rate_threshold must be in (0, 1]")
        if self.reset_timeout_ms <= 0:
            raise ValueError("reset_timeout_ms must be > 0")
        if self.half_open_max_calls < 1:
            raise ValueError("half_open_max_calls must be >= 1")
        if self.half_open_success_threshold < 1 or self.half_open_success_threshold > self.half_open_max_calls:
            raise ValueError("half_open_success_threshold must be in [1, half_open_max_calls]")


@dataclass(frozen=True)
class RetryBudgetConfig:
    """Google SRE / Finagle style token-bucket retry budget."""

    enabled: bool = False
    capacity: float = 20.0
    deposit_per_request: float = 0.2
    min_retries_per_sec: float = 1.0

    def __post_init__(self) -> None:
        if self.capacity <= 0:
            raise ValueError("capacity must be > 0")
        if self.deposit_per_request < 0:
            raise ValueError("deposit_per_request must be >= 0")
        if self.min_retries_per_sec < 0:
            raise ValueError("min_retries_per_sec must be >= 0")


@dataclass(frozen=True)
class RateLimiterConfig:
    """Client-side token-bucket rate limiter applied to all outbound attempts."""

    enabled: bool = False
    rate_per_sec: float = 100.0
    burst: float = 20.0

    def __post_init__(self) -> None:
        if self.rate_per_sec <= 0 or self.burst <= 0:
            raise ValueError("rate_per_sec and burst must be > 0")


@dataclass(frozen=True)
class ConcurrencyLimitConfig:
    """AIMD adaptive concurrency limiter configuration."""

    enabled: bool = False
    initial_limit: float = 16.0
    min_limit: float = 2.0
    max_limit: float = 256.0
    rtt_threshold_ms: float = 120.0
    additive_increment: float = 1.0
    backoff_ratio: float = 0.8

    def __post_init__(self) -> None:
        if not (1.0 <= self.min_limit <= self.initial_limit <= self.max_limit):
            raise ValueError("Require 1 <= min_limit <= initial_limit <= max_limit")
        if not (0.0 < self.backoff_ratio < 1.0):
            raise ValueError("backoff_ratio must be in (0, 1)")


@dataclass(frozen=True)
class FaultEvent:
    """Time-windowed failure or latency-degradation injection on the server."""

    start_ms: float
    end_ms: float
    error_rate: float = 1.0
    latency_multiplier: float = 1.0
    worker_scale: float = 1.0
    label: str = "fault"

    def __post_init__(self) -> None:
        if self.end_ms <= self.start_ms:
            raise ValueError("end_ms must be > start_ms")
        if not 0.0 <= self.error_rate <= 1.0:
            raise ValueError("error_rate must be in [0, 1]")
        if self.latency_multiplier <= 0:
            raise ValueError("latency_multiplier must be > 0")
        if not 0.0 < self.worker_scale <= 1.0:
            raise ValueError("worker_scale must be in (0, 1]")


@dataclass(frozen=True)
class ServiceConfig:
    """Downstream service capacity, queuing, and service-time model."""

    workers: int = 8
    queue_capacity: int = 64
    mean_service_ms: float = 40.0
    distribution: ServiceTimeDistribution = ServiceTimeDistribution.LOGNORMAL
    lognormal_sigma: float = 0.6
    pareto_alpha: float = 2.2
    base_error_rate: float = 0.01
    reject_latency_ms: float = 2.0
    error_latency_factor: float = 0.4
    degradation_factor: float = 0.35
    faults: Tuple[FaultEvent, ...] = ()

    def __post_init__(self) -> None:
        if self.workers < 1:
            raise ValueError("workers must be >= 1")
        if self.queue_capacity < 0:
            raise ValueError("queue_capacity must be >= 0")
        if self.mean_service_ms <= 0:
            raise ValueError("mean_service_ms must be > 0")
        if not 0.0 <= self.base_error_rate <= 1.0:
            raise ValueError("base_error_rate must be in [0, 1]")
        if self.degradation_factor < 0:
            raise ValueError("degradation_factor must be >= 0")


@dataclass(frozen=True)
class TrafficSegment:
    """Piecewise-constant arrival rate segment in [start_ms, end_ms)."""

    start_ms: float
    end_ms: float
    rps: float

    def __post_init__(self) -> None:
        if self.end_ms <= self.start_ms:
            raise ValueError("end_ms must be > start_ms")
        if self.rps < 0:
            raise ValueError("rps must be >= 0")


@dataclass(frozen=True)
class TrafficProfile:
    """Arrival process specification (constant, spike, or piecewise segments)."""

    base_rps: float = 100.0
    segments: Tuple[TrafficSegment, ...] = ()

    def __post_init__(self) -> None:
        if self.base_rps < 0:
            raise ValueError("base_rps must be >= 0")

    def rate_at(self, time_ms: float) -> float:
        """Return instantaneous arrival rate (req/s) at time_ms."""
        for seg in self.segments:
            if seg.start_ms <= time_ms < seg.end_ms:
                return seg.rps
        return self.base_rps

    def max_rps(self) -> float:
        """Upper bound of arrival rate across the profile (used for thinning)."""
        peak = self.base_rps
        for seg in self.segments:
            if seg.rps > peak:
                peak = seg.rps
        return peak


@dataclass(frozen=True)
class SimulationConfig:
    """Complete self-contained specification for a simulation run."""

    duration_ms: float = 30000.0
    warmup_ms: float = 0.0
    bucket_ms: float = 1000.0
    seed: int = 42
    traffic: TrafficProfile = field(default_factory=TrafficProfile)
    service: ServiceConfig = field(default_factory=ServiceConfig)
    retry: RetryPolicy = field(default_factory=RetryPolicy)
    circuit_breaker: CircuitBreakerConfig = field(default_factory=CircuitBreakerConfig)
    retry_budget: RetryBudgetConfig = field(default_factory=RetryBudgetConfig)
    rate_limiter: RateLimiterConfig = field(default_factory=RateLimiterConfig)
    concurrency_limiter: ConcurrencyLimitConfig = field(default_factory=ConcurrencyLimitConfig)

    def __post_init__(self) -> None:
        if self.duration_ms <= 0:
            raise ValueError("duration_ms must be > 0")
        if not 0.0 <= self.warmup_ms < self.duration_ms:
            raise ValueError("warmup_ms must be in [0, duration_ms)")
        if self.bucket_ms <= 0:
            raise ValueError("bucket_ms must be > 0")


@dataclass(frozen=True)
class CircuitTransition:
    """Recorded state transition of the client circuit breaker."""

    time_ms: float
    from_state: CircuitState
    to_state: CircuitState
    reason: str


@dataclass(frozen=True)
class RequestOutcome:
    """Per-request telemetry captured when the logical request resolves."""

    request_id: int
    arrival_ms: float
    finish_ms: float
    latency_ms: float
    succeeded: bool
    attempts: int
    hedges_sent: int
    failure_reason: Optional[str]


@dataclass(frozen=True)
class TimeBucket:
    """Aggregated time-series metrics for one time window [start_ms, end_ms)."""

    start_ms: float
    end_ms: float
    arrivals: int
    succeeded: int
    failed: int
    attempts_sent: int
    shed_count: int
    server_rejected: int
    mean_latency_ms: float
    p95_latency_ms: float
    peak_queue_depth: int
    mean_utilization: float
    circuit_open_fraction: float

    @property
    def arrival_rps(self) -> float:
        return self.arrivals / ((self.end_ms - self.start_ms) / 1000.0)

    @property
    def goodput_rps(self) -> float:
        return self.succeeded / ((self.end_ms - self.start_ms) / 1000.0)

    @property
    def attempt_rps(self) -> float:
        return self.attempts_sent / ((self.end_ms - self.start_ms) / 1000.0)


@dataclass(frozen=True)
class LatencyStats:
    """Summary percentiles and dispersion for request latencies."""

    count: int
    mean_ms: float
    min_ms: float
    p50_ms: float
    p90_ms: float
    p95_ms: float
    p99_ms: float
    p999_ms: float
    max_ms: float


@dataclass(frozen=True)
class SimulationResult:
    """Complete output metrics, time-series, and diagnostics of a run."""

    policy_name: str
    config: SimulationConfig
    duration_measured_ms: float
    total_requests: int
    succeeded_requests: int
    failed_requests: int
    total_attempts: int
    hedge_attempts: int
    shed_by_circuit_breaker: int
    shed_by_retry_budget: int
    shed_by_rate_limiter: int
    shed_by_concurrency_limit: int
    server_rejected_overload: int
    server_errors: int
    client_timeouts: int
    availability: float
    goodput_rps: float
    attempt_rps: float
    retry_amplification_ratio: float
    peak_queue_depth: int
    mean_worker_utilization: float
    circuit_open_pct: float
    latency_all: LatencyStats
    latency_succeeded: LatencyStats
    buckets: Tuple[TimeBucket, ...]
    transitions: Tuple[CircuitTransition, ...]
    failure_breakdown: Dict[str, int]
    outcomes: Tuple[RequestOutcome, ...] = field(repr=False, default=())
