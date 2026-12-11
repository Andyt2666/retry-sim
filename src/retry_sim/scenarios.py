"""Built-in reproducible distributed failure scenarios and policy presets."""

from __future__ import annotations

from dataclasses import replace
from typing import Dict, Tuple

from retry_sim.models import (
    BackoffStrategy,
    CircuitBreakerConfig,
    ConcurrencyLimitConfig,
    FaultEvent,
    JitterMode,
    RetryBudgetConfig,
    RetryPolicy,
    ServiceConfig,
    ServiceTimeDistribution,
    SimulationConfig,
    TrafficProfile,
    TrafficSegment,
)


def build_policy_presets() -> Dict[str, dict]:
    """Return canonical resilience policy configurations for benchmarking."""
    return {
        "no-retry": {
            "description": "Fail fast on first error/timeout with no retries.",
            "retry": RetryPolicy(
                name="no-retry",
                max_retries=0,
                request_timeout_ms=350.0,
                total_deadline_ms=1000.0,
            ),
            "circuit_breaker": CircuitBreakerConfig(enabled=False),
            "retry_budget": RetryBudgetConfig(enabled=False),
            "concurrency_limiter": ConcurrencyLimitConfig(enabled=False),
        },
        "naive-immediate": {
            "description": "Anti-pattern: up to 4 immediate retries with zero backoff or jitter.",
            "retry": RetryPolicy(
                name="naive-immediate",
                max_retries=4,
                base_delay_ms=0.0,
                max_delay_ms=0.0,
                backoff=BackoffStrategy.CONSTANT,
                jitter=JitterMode.NONE,
                request_timeout_ms=350.0,
                total_deadline_ms=4000.0,
            ),
            "circuit_breaker": CircuitBreakerConfig(enabled=False),
            "retry_budget": RetryBudgetConfig(enabled=False),
            "concurrency_limiter": ConcurrencyLimitConfig(enabled=False),
        },
        "exp-no-jitter": {
            "description": "Exponential backoff without jitter (synchronized retry waves).",
            "retry": RetryPolicy(
                name="exp-no-jitter",
                max_retries=3,
                base_delay_ms=60.0,
                max_delay_ms=1500.0,
                backoff=BackoffStrategy.EXPONENTIAL,
                jitter=JitterMode.NONE,
                request_timeout_ms=350.0,
                total_deadline_ms=4000.0,
            ),
            "circuit_breaker": CircuitBreakerConfig(enabled=False),
            "retry_budget": RetryBudgetConfig(enabled=False),
            "concurrency_limiter": ConcurrencyLimitConfig(enabled=False),
        },
        "exp-full-jitter": {
            "description": "AWS-style exponential backoff with Full Jitter (up to 3 retries).",
            "retry": RetryPolicy(
                name="exp-full-jitter",
                max_retries=3,
                base_delay_ms=60.0,
                max_delay_ms=1500.0,
                backoff=BackoffStrategy.EXPONENTIAL,
                jitter=JitterMode.FULL,
                request_timeout_ms=350.0,
                total_deadline_ms=4000.0,
            ),
            "circuit_breaker": CircuitBreakerConfig(enabled=False),
            "retry_budget": RetryBudgetConfig(enabled=False),
            "concurrency_limiter": ConcurrencyLimitConfig(enabled=False),
        },
        "budget-cb-jitter": {
            "description": "Production grade: Full Jitter + 20% Retry Budget + Circuit Breaker.",
            "retry": RetryPolicy(
                name="budget-cb-jitter",
                max_retries=3,
                base_delay_ms=60.0,
                max_delay_ms=1500.0,
                backoff=BackoffStrategy.EXPONENTIAL,
                jitter=JitterMode.FULL,
                request_timeout_ms=350.0,
                total_deadline_ms=4000.0,
            ),
            "circuit_breaker": CircuitBreakerConfig(
                enabled=True,
                window_size=30,
                min_samples=15,
                failure_rate_threshold=0.55,
                reset_timeout_ms=2500.0,
                half_open_max_calls=4,
                half_open_success_threshold=3,
            ),
            "retry_budget": RetryBudgetConfig(
                enabled=True,
                capacity=25.0,
                deposit_per_request=0.2,
                min_retries_per_sec=2.0,
            ),
            "concurrency_limiter": ConcurrencyLimitConfig(enabled=False),
        },
        "aimd-budget-cb": {
            "description": "Full defense: AIMD adaptive concurrency + Retry Budget + Circuit Breaker + Full Jitter.",
            "retry": RetryPolicy(
                name="aimd-budget-cb",
                max_retries=3,
                base_delay_ms=60.0,
                max_delay_ms=1500.0,
                backoff=BackoffStrategy.EXPONENTIAL,
                jitter=JitterMode.FULL,
                request_timeout_ms=350.0,
                total_deadline_ms=4000.0,
            ),
            "circuit_breaker": CircuitBreakerConfig(
                enabled=True,
                window_size=30,
                min_samples=15,
                failure_rate_threshold=0.55,
                reset_timeout_ms=2500.0,
                half_open_max_calls=4,
                half_open_success_threshold=3,
            ),
            "retry_budget": RetryBudgetConfig(
                enabled=True,
                capacity=25.0,
                deposit_per_request=0.2,
                min_retries_per_sec=2.0,
            ),
            "concurrency_limiter": ConcurrencyLimitConfig(
                enabled=True,
                initial_limit=20.0,
                min_limit=4.0,
                max_limit=64.0,
                rtt_threshold_ms=150.0,
                additive_increment=1.0,
                backoff_ratio=0.8,
            ),
        },
    }


def list_scenarios() -> Tuple[str, ...]:
    """Return available built-in scenario identifiers."""
    return (
        "brownout-storm",
        "hard-outage-recovery",
        "thundering-herd",
        "gray-failure-tail",
        "steady-overload",
    )


def get_scenario(name: str, seed: int = 42) -> SimulationConfig:
    """Return a pre-configured SimulationConfig for a named failure scenario."""
    if name == "brownout-storm":
        # 8 workers @ 40ms -> 200 RPS capacity. Traffic = 135 RPS (~67.5% load).
        # A 4-second brownout (60% errors, 2.5x latency) triggers metastable collapse
        # under naive retries, whereas budget+CB recovers cleanly.
        return SimulationConfig(
            duration_ms=25000.0,
            warmup_ms=2000.0,
            bucket_ms=1000.0,
            seed=seed,
            traffic=TrafficProfile(base_rps=135.0),
            service=ServiceConfig(
                workers=8,
                queue_capacity=48,
                mean_service_ms=40.0,
                distribution=ServiceTimeDistribution.LOGNORMAL,
                lognormal_sigma=0.5,
                base_error_rate=0.01,
                degradation_factor=0.45,
                faults=(
                    FaultEvent(
                        start_ms=7000.0,
                        end_ms=11000.0,
                        error_rate=0.60,
                        latency_multiplier=2.5,
                        label="downstream-brownout",
                    ),
                ),
            ),
            retry=RetryPolicy(name="exp-full-jitter"),
        )

    if name == "hard-outage-recovery":
        # Complete 5-second dependency outage (100% failure), testing fail-fast + recovery.
        return SimulationConfig(
            duration_ms=25000.0,
            warmup_ms=2000.0,
            bucket_ms=1000.0,
            seed=seed,
            traffic=TrafficProfile(base_rps=120.0),
            service=ServiceConfig(
                workers=8,
                queue_capacity=40,
                mean_service_ms=35.0,
                distribution=ServiceTimeDistribution.LOGNORMAL,
                lognormal_sigma=0.45,
                base_error_rate=0.005,
                degradation_factor=0.35,
                faults=(
                    FaultEvent(
                        start_ms=6000.0,
                        end_ms=11000.0,
                        error_rate=1.0,
                        latency_multiplier=1.0,
                        label="hard-outage",
                    ),
                ),
            ),
            retry=RetryPolicy(name="exp-full-jitter"),
        )

    if name == "thundering-herd":
        # Traffic jumps 3.5x for 3 seconds (burst above capacity), then returns to baseline.
        return SimulationConfig(
            duration_ms=24000.0,
            warmup_ms=2000.0,
            bucket_ms=1000.0,
            seed=seed,
            traffic=TrafficProfile(
                base_rps=100.0,
                segments=(
                    TrafficSegment(start_ms=7000.0, end_ms=10000.0, rps=350.0),
                ),
            ),
            service=ServiceConfig(
                workers=10,
                queue_capacity=50,
                mean_service_ms=40.0,
                distribution=ServiceTimeDistribution.LOGNORMAL,
                lognormal_sigma=0.5,
                base_error_rate=0.01,
                degradation_factor=0.5,
            ),
            retry=RetryPolicy(name="exp-full-jitter"),
        )

    if name == "gray-failure-tail":
        # Heavy-tailed Pareto service times where hedging shines when budgeted.
        return SimulationConfig(
            duration_ms=22000.0,
            warmup_ms=2000.0,
            bucket_ms=1000.0,
            seed=seed,
            traffic=TrafficProfile(base_rps=90.0),
            service=ServiceConfig(
                workers=10,
                queue_capacity=60,
                mean_service_ms=40.0,
                distribution=ServiceTimeDistribution.PARETO,
                pareto_alpha=2.1,
                base_error_rate=0.02,
                degradation_factor=0.25,
            ),
            retry=RetryPolicy(
                name="hedged-jitter",
                max_retries=2,
                base_delay_ms=50.0,
                max_delay_ms=1000.0,
                jitter=JitterMode.FULL,
                request_timeout_ms=400.0,
                hedge_delay_ms=110.0,
                max_hedges=1,
            ),
        )

    if name == "steady-overload":
        # Sustained 115% offered load (230 RPS vs 200 RPS capacity).
        return SimulationConfig(
            duration_ms=20000.0,
            warmup_ms=2000.0,
            bucket_ms=1000.0,
            seed=seed,
            traffic=TrafficProfile(base_rps=230.0),
            service=ServiceConfig(
                workers=8,
                queue_capacity=48,
                mean_service_ms=40.0,
                distribution=ServiceTimeDistribution.LOGNORMAL,
                lognormal_sigma=0.45,
                base_error_rate=0.01,
                degradation_factor=0.4,
            ),
            retry=RetryPolicy(name="exp-full-jitter"),
        )

    raise ValueError(f"Unknown scenario '{name}'. Available: {', '.join(list_scenarios())}")


def apply_policy_preset(base_config: SimulationConfig, preset_name: str) -> SimulationConfig:
    """Return a copy of base_config with a named policy preset applied."""
    presets = build_policy_presets()
    if preset_name not in presets:
        raise ValueError(
            f"Unknown preset '{preset_name}'. Available: {', '.join(presets.keys())}"
        )
    p = presets[preset_name]
    return replace(
        base_config,
        retry=p["retry"],
        circuit_breaker=p["circuit_breaker"],
        retry_budget=p["retry_budget"],
        concurrency_limiter=p["concurrency_limiter"],
    )
