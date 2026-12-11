"""Tests for analytical queuing theory (Erlang-C) and metastable retry-storm math."""

import pytest

from retry_sim.analytics import (
    analyze_retry_storm,
    erlang_c_metrics,
    expected_attempts,
    service_capacity_rps,
)
from retry_sim.models import (
    CircuitBreakerConfig,
    JitterMode,
    RetryBudgetConfig,
    RetryPolicy,
    ServiceConfig,
)


def test_expected_attempts_formula():
    assert expected_attempts(0, 0.5) == 1.0
    assert expected_attempts(3, 0.0) == 1.0
    assert expected_attempts(3, 1.0) == 4.0
    # 1 + 0.5 + 0.25 + 0.125 = 1.875
    assert expected_attempts(3, 0.5) == pytest.approx(1.875, rel=1e-6)


def test_erlang_c_mm1_equivalence():
    # For M/M/1 (workers=1): P_wait = rho, E[W_q] = rho / (mu * (1 - rho))
    ec = erlang_c_metrics(arrival_rps=15.0, workers=1, mean_service_ms=50.0)
    # mu = 20 rps, rho = 0.75
    assert ec.stable
    assert ec.utilization == pytest.approx(0.75)
    assert ec.prob_wait == pytest.approx(0.75)
    # E[W_q] = 0.75 / (20 * 0.25) = 0.15 s = 150 ms
    assert ec.mean_wait_ms == pytest.approx(150.0, rel=1e-6)
    assert ec.mean_response_ms == pytest.approx(200.0, rel=1e-6)


def test_erlang_c_unstable_when_overloaded():
    ec = erlang_c_metrics(arrival_rps=250.0, workers=8, mean_service_ms=40.0)
    assert not ec.stable
    assert ec.utilization > 1.0


def test_storm_analysis_detects_metastable_trap_and_mitigation():
    service = ServiceConfig(workers=8, mean_service_ms=40.0, base_error_rate=0.01)
    assert service_capacity_rps(service) == pytest.approx(200.0)

    naive = RetryPolicy(max_retries=4, jitter=JitterMode.NONE)
    bad = analyze_retry_storm(offered_rps=150.0, service=service, retry=naive)
    assert bad.metastable_trap_possible
    assert bad.critical_base_utilization is not None and bad.critical_base_utilization < 0.75
    assert bad.risk_level in ("HIGH", "CRITICAL")

    mitigated = analyze_retry_storm(
        offered_rps=150.0,
        service=service,
        retry=RetryPolicy(max_retries=3, jitter=JitterMode.FULL),
        retry_budget=RetryBudgetConfig(enabled=True, deposit_per_request=0.2),
        circuit_breaker=CircuitBreakerConfig(enabled=True),
    )
    assert not mitigated.metastable_trap_possible
    assert mitigated.max_amplification <= 1.2 + 1e-6
    assert mitigated.risk_level in ("LOW", "MODERATE")
