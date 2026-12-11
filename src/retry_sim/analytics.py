"""Analytical queuing theory (Erlang-C) and retry-storm metastable risk analysis."""

from __future__ import annotations

from dataclasses import dataclass
from typing import List, Optional, Tuple

from retry_sim.models import (
    CircuitBreakerConfig,
    JitterMode,
    RetryBudgetConfig,
    RetryPolicy,
    ServiceConfig,
)


@dataclass(frozen=True)
class ErlangCMetrics:
    """Exact M/M/c analytical steady-state metrics."""

    utilization: float
    stable: bool
    prob_wait: float
    mean_wait_ms: float
    mean_response_ms: float
    mean_queue_depth: float


@dataclass(frozen=True)
class StormAnalysis:
    """Analytical retry-storm amplification and metastable collapse assessment."""

    capacity_rps: float
    offered_rps: float
    base_utilization: float
    expected_attempts_healthy: float
    expected_attempts_brownout: float
    effective_utilization_healthy: float
    effective_utilization_brownout: float
    max_amplification: float
    metastable_trap_possible: bool
    critical_base_utilization: Optional[float]
    risk_level: str
    erlang_c: ErlangCMetrics
    recommendations: Tuple[str, ...]


def service_capacity_rps(service: ServiceConfig) -> float:
    """Return theoretical maximum steady-state throughput (req/s)."""
    return service.workers * (1000.0 / service.mean_service_ms)


def expected_attempts(max_retries: int, fail_prob: float) -> float:
    """Compute expected attempts per request under independent failure probability p."""
    p = max(0.0, min(1.0, fail_prob))
    if max_retries <= 0:
        return 1.0
    if p >= 1.0 - 1e-12:
        return float(max_retries + 1)
    if p <= 1e-12:
        return 1.0
    return (1.0 - (p ** (max_retries + 1))) / (1.0 - p)


def erlang_c_metrics(
    arrival_rps: float, workers: int, mean_service_ms: float
) -> ErlangCMetrics:
    """Compute exact M/M/c queuing metrics stably for arbitrary worker counts."""
    mu_rps = 1000.0 / mean_service_ms
    capacity = workers * mu_rps
    rho = arrival_rps / capacity if capacity > 0 else float("inf")

    if rho >= 1.0:
        return ErlangCMetrics(
            utilization=rho,
            stable=False,
            prob_wait=1.0,
            mean_wait_ms=float("inf"),
            mean_response_ms=float("inf"),
            mean_queue_depth=float("inf"),
        )
    if arrival_rps <= 0.0:
        return ErlangCMetrics(
            utilization=0.0,
            stable=True,
            prob_wait=0.0,
            mean_wait_ms=0.0,
            mean_response_ms=mean_service_ms,
            mean_queue_depth=0.0,
        )

    a = arrival_rps / mu_rps  # offered traffic in Erlangs
    # Compute terms a^k / k! iteratively to avoid factorial overflow
    sum_terms = 1.0
    term = 1.0
    for k in range(1, workers):
        term *= a / k
        sum_terms += term
    last_term = term * (a / workers)
    tail = last_term / (1.0 - rho)
    p0 = 1.0 / (sum_terms + tail)
    p_wait = tail * p0

    mean_wait_sec = p_wait / (workers * mu_rps * (1.0 - rho))
    mean_wait_ms = mean_wait_sec * 1000.0
    mean_queue_depth = p_wait * rho / (1.0 - rho)
    return ErlangCMetrics(
        utilization=rho,
        stable=True,
        prob_wait=p_wait,
        mean_wait_ms=mean_wait_ms,
        mean_response_ms=mean_service_ms + mean_wait_ms,
        mean_queue_depth=mean_queue_depth,
    )


def _effective_overload_fail_prob(
    rho_eff: float,
    service: ServiceConfig,
    retry: RetryPolicy,
) -> float:
    """Approximate server failure+timeout probability under effective utilization rho_eff."""
    if rho_eff <= 1.0:
        return service.base_error_rate
    slowdown = 1.0 + service.degradation_factor * (rho_eff - 1.0)
    effective_load = rho_eff * slowdown
    # Excess offered load beyond degraded capacity is shed/dropped
    p_drop = 1.0 - (1.0 / effective_load)

    # Queue saturation also induces client timeouts (zombie work)
    p_timeout = 0.0
    if retry.request_timeout_ms is not None and retry.request_timeout_ms > 0:
        fill = min(1.0, (rho_eff - 1.0) / 0.4)
        full_queue_ms = (
            (service.queue_capacity / max(1, service.workers))
            * service.mean_service_ms
            * slowdown
        )
        est_lat_ms = service.mean_service_ms * slowdown + fill * full_queue_ms
        ratio = est_lat_ms / retry.request_timeout_ms
        if ratio > 0.5:
            p_timeout = min(0.95, (ratio - 0.5) / 0.8)

    p_load = 1.0 - (1.0 - p_drop) * (1.0 - p_timeout)
    return 1.0 - (1.0 - service.base_error_rate) * (1.0 - p_load)


def _effective_attempts_with_budget(
    max_retries: int,
    fail_prob: float,
    retry_budget: Optional[RetryBudgetConfig],
) -> float:
    """Expected attempts capped by steady-state retry budget ratio."""
    raw = expected_attempts(max_retries, fail_prob)
    if retry_budget is not None and retry_budget.enabled:
        budget_cap = 1.0 + retry_budget.deposit_per_request
        return min(raw, budget_cap)
    return raw


def has_metastable_trap(
    base_rho: float,
    service: ServiceConfig,
    retry: RetryPolicy,
    retry_budget: Optional[RetryBudgetConfig] = None,
    circuit_breaker: Optional[CircuitBreakerConfig] = None,
) -> bool:
    """Return True if load-coupled retries can sustain an overloaded fixed point rho_eff > 1."""
    if base_rho <= 0.0 or retry.max_retries == 0:
        return False
    if circuit_breaker is not None and circuit_breaker.enabled:
        # An enabled circuit breaker breaks self-sustaining overload loops
        return False

    # Scan candidate rho_eff > 1.02 to check if f(rho) = base_rho * E[attempts(p(rho))] >= rho
    steps = 200
    max_scan = max(2.0, base_rho * (retry.max_retries + 1) + 1.0)
    for i in range(1, steps + 1):
        rho_cand = 1.02 + (max_scan - 1.02) * (i / steps)
        p = _effective_overload_fail_prob(rho_cand, service, retry)
        eff_att = _effective_attempts_with_budget(retry.max_retries, p, retry_budget)
        if base_rho * eff_att >= rho_cand:
            return True
    return False


def find_critical_base_utilization(
    service: ServiceConfig,
    retry: RetryPolicy,
    retry_budget: Optional[RetryBudgetConfig] = None,
    circuit_breaker: Optional[CircuitBreakerConfig] = None,
) -> Optional[float]:
    """Binary-search minimum base_rho in (0, 1] that permits a metastable trap."""
    if retry.max_retries == 0 or (circuit_breaker is not None and circuit_breaker.enabled):
        return None
    if not has_metastable_trap(1.0, service, retry, retry_budget, circuit_breaker):
        return None
    lo, hi = 0.01, 1.0
    for _ in range(30):
        mid = 0.5 * (lo + hi)
        if has_metastable_trap(mid, service, retry, retry_budget, circuit_breaker):
            hi = mid
        else:
            lo = mid
    return round(hi, 4)


def analyze_retry_storm(
    offered_rps: float,
    service: ServiceConfig,
    retry: RetryPolicy,
    retry_budget: Optional[RetryBudgetConfig] = None,
    circuit_breaker: Optional[CircuitBreakerConfig] = None,
) -> StormAnalysis:
    """Evaluate retry amplification risk, metastable collapse threshold, and mitigations."""
    cap = service_capacity_rps(service)
    base_rho = offered_rps / cap if cap > 0 else float("inf")

    att_healthy = _effective_attempts_with_budget(
        retry.max_retries, service.base_error_rate, retry_budget
    )
    att_brownout = _effective_attempts_with_budget(
        retry.max_retries, max(0.5, service.base_error_rate), retry_budget
    )
    rho_healthy = base_rho * att_healthy
    rho_brownout = base_rho * att_brownout
    max_amp = _effective_attempts_with_budget(retry.max_retries, 1.0, retry_budget)

    trap = has_metastable_trap(
        base_rho, service, retry, retry_budget, circuit_breaker
    )
    crit_rho = find_critical_base_utilization(
        service, retry, retry_budget, circuit_breaker
    )
    erlang = erlang_c_metrics(offered_rps, service.workers, service.mean_service_ms)

    recs: List[str] = []
    if retry.max_retries > 0 and retry.jitter == JitterMode.NONE:
        recs.append("Enable Full or Decorrelated Jitter to prevent synchronized retry waves.")
    if retry.max_retries >= 3 and (retry_budget is None or not retry_budget.enabled):
        recs.append("Add a Retry Budget (e.g. 20% token deposit) to cap fleet-wide retry amplification.")
    if max_amp >= 3.0 and (circuit_breaker is None or not circuit_breaker.enabled):
        recs.append("Enable a Circuit Breaker to fail fast during prolonged outages and avoid metastable traps.")
    if base_rho >= 0.85:
        recs.append(f"Base utilization is high ({base_rho:.2f}); add worker capacity or client rate/concurrency shedding.")
    if not recs:
        recs.append("Policy includes bounded amplification and jitter; verify tail latency under fault injection.")

    if base_rho >= 1.0 or (trap and rho_brownout >= 1.3):
        risk = "CRITICAL"
    elif trap or rho_brownout >= 1.05:
        risk = "HIGH"
    elif rho_healthy >= 0.8 or max_amp >= 3.0:
        risk = "MODERATE"
    else:
        risk = "LOW"

    return StormAnalysis(
        capacity_rps=cap,
        offered_rps=offered_rps,
        base_utilization=base_rho,
        expected_attempts_healthy=att_healthy,
        expected_attempts_brownout=att_brownout,
        effective_utilization_healthy=rho_healthy,
        effective_utilization_brownout=rho_brownout,
        max_amplification=max_amp,
        metastable_trap_possible=trap,
        critical_base_utilization=crit_rho,
        risk_level=risk,
        erlang_c=erlang,
        recommendations=tuple(recs),
    )
