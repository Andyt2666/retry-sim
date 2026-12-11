"""Tests for the discrete-event simulator engine, analytical convergence, and fault scenarios."""

import pytest

from retry_sim.analytics import erlang_c_metrics
from retry_sim.engine import simulate
from retry_sim.models import (
    BackoffStrategy,
    CircuitBreakerConfig,
    JitterMode,
    RetryBudgetConfig,
    RetryPolicy,
    ServiceConfig,
    ServiceTimeDistribution,
    SimulationConfig,
    TrafficProfile,
)
from retry_sim.scenarios import apply_policy_preset, get_scenario


def test_deterministic_reproducibility():
    cfg = apply_policy_preset(get_scenario("brownout-storm", seed=99), "budget-cb-jitter")
    r1 = simulate(cfg)
    r2 = simulate(cfg)
    assert r1.total_requests == r2.total_requests
    assert r1.succeeded_requests == r2.succeeded_requests
    assert r1.total_attempts == r2.total_attempts
    assert r1.latency_all.p99_ms == r2.latency_all.p99_ms


def test_mmc_analytical_convergence():
    # Pure M/M/4 queue: zero errors, no retries, no load degradation, large queue
    service = ServiceConfig(
        workers=4,
        queue_capacity=2000,
        mean_service_ms=40.0,
        distribution=ServiceTimeDistribution.EXPONENTIAL,
        base_error_rate=0.0,
        degradation_factor=0.0,
    )
    arrival_rps = 70.0  # capacity = 100 rps -> rho = 0.70
    ec = erlang_c_metrics(arrival_rps, workers=4, mean_service_ms=40.0)

    cfg = SimulationConfig(
        duration_ms=45000.0,
        warmup_ms=5000.0,
        seed=7,
        traffic=TrafficProfile(base_rps=arrival_rps),
        service=service,
        retry=RetryPolicy(max_retries=0, request_timeout_ms=5000.0, total_deadline_ms=10000.0),
    )
    res = simulate(cfg)
    assert res.availability == pytest.approx(1.0)
    assert res.mean_worker_utilization == pytest.approx(ec.utilization, abs=0.06)
    assert res.latency_all.mean_ms == pytest.approx(ec.mean_response_ms, rel=0.18)


def test_brownout_storm_mitigation_beats_naive_retries():
    base = get_scenario("brownout-storm", seed=42)
    naive = simulate(apply_policy_preset(base, "naive-immediate"))
    defended = simulate(apply_policy_preset(base, "budget-cb-jitter"))

    # Naive retries amplify load enormously during and after brownout
    assert naive.retry_amplification_ratio > defended.retry_amplification_ratio
    assert defended.availability > naive.availability
    assert defended.shed_by_circuit_breaker + defended.shed_by_retry_budget > 0


def test_hard_outage_circuit_breaker_opens_and_recovers():
    base = get_scenario("hard-outage-recovery", seed=11)
    res = simulate(apply_policy_preset(base, "budget-cb-jitter"))
    assert res.shed_by_circuit_breaker > 0
    assert len(res.transitions) >= 2
    # Final bucket (after outage ends at 11s) should recover high availability
    late_buckets = res.buckets[-5:]
    late_good = sum(b.succeeded for b in late_buckets)
    late_arr = sum(b.arrivals for b in late_buckets)
    assert late_good / max(1, late_arr) > 0.95


def test_hedged_requests_reduce_heavy_tail_latency():
    base = get_scenario("gray-failure-tail", seed=21)
    unhedged_cfg = SimulationConfig(
        duration_ms=base.duration_ms,
        warmup_ms=base.warmup_ms,
        seed=base.seed,
        traffic=base.traffic,
        service=base.service,
        retry=RetryPolicy(
            name="no-hedge",
            max_retries=2,
            base_delay_ms=50.0,
            jitter=JitterMode.FULL,
            request_timeout_ms=400.0,
            hedge_delay_ms=None,
            max_hedges=0,
        ),
    )
    unhedged = simulate(unhedged_cfg)
    hedged = simulate(base)
    assert hedged.hedge_attempts > 0
    assert hedged.latency_succeeded.p99_ms < unhedged.latency_succeeded.p99_ms
