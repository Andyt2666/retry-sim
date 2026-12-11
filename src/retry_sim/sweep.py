"""Policy comparison, parameter grid sweep, and Pareto-frontier ranking."""

from __future__ import annotations

from dataclasses import dataclass, replace
from typing import Iterable, List, Optional, Sequence, Tuple

from retry_sim.engine import simulate
from retry_sim.models import (
    BackoffStrategy,
    CircuitBreakerConfig,
    JitterMode,
    RetryBudgetConfig,
    RetryPolicy,
    SimulationConfig,
    SimulationResult,
)
from retry_sim.scenarios import apply_policy_preset, build_policy_presets


@dataclass(frozen=True)
class SweepPoint:
    """Scored policy evaluation point in a comparison or parameter sweep."""

    label: str
    result: SimulationResult
    is_pareto_optimal: bool


def compare_presets(
    base_config: SimulationConfig,
    preset_names: Optional[Sequence[str]] = None,
) -> List[SweepPoint]:
    """Run base_config across multiple named policy presets and compute Pareto frontier."""
    names = list(preset_names) if preset_names is not None else list(build_policy_presets().keys())
    results: List[Tuple[str, SimulationResult]] = []
    for name in names:
        cfg = apply_policy_preset(base_config, name)
        res = simulate(cfg)
        results.append((name, res))
    return _tag_pareto(results)


def grid_sweep(
    base_config: SimulationConfig,
    max_retries_list: Iterable[int] = (0, 1, 2, 3),
    jitters: Iterable[JitterMode] = (JitterMode.NONE, JitterMode.FULL),
    budget_ratios: Iterable[Optional[float]] = (None, 0.2),
    cb_enabled_list: Iterable[bool] = (False, True),
) -> List[SweepPoint]:
    """Sweep retry, jitter, budget, and circuit-breaker parameter combinations."""
    results: List[Tuple[str, SimulationResult]] = []
    for mr in max_retries_list:
        for jit in jitters:
            # Skip jitter variations when max_retries == 0
            if mr == 0 and jit != JitterMode.NONE and JitterMode.NONE in jitters:
                continue
            for br in budget_ratios:
                if mr == 0 and br is not None:
                    continue
                for cb_on in cb_enabled_list:
                    label = (
                        f"r={mr},j={jit.value},"
                        f"b={'off' if br is None else f'{br:.1f}'},"
                        f"cb={'on' if cb_on else 'off'}"
                    )
                    retry = replace(
                        base_config.retry,
                        name=label,
                        max_retries=mr,
                        backoff=BackoffStrategy.EXPONENTIAL,
                        jitter=jit,
                    )
                    budget = (
                        RetryBudgetConfig(enabled=True, deposit_per_request=br, capacity=25.0)
                        if br is not None
                        else RetryBudgetConfig(enabled=False)
                    )
                    cb = (
                        CircuitBreakerConfig(
                            enabled=True,
                            window_size=30,
                            min_samples=15,
                            failure_rate_threshold=0.55,
                            reset_timeout_ms=2500.0,
                            half_open_max_calls=4,
                            half_open_success_threshold=3,
                        )
                        if cb_on
                        else CircuitBreakerConfig(enabled=False)
                    )
                    cfg = replace(
                        base_config,
                        retry=retry,
                        retry_budget=budget,
                        circuit_breaker=cb,
                    )
                    results.append((label, simulate(cfg)))
    return _tag_pareto(results)


def _dominates(a: SimulationResult, b: SimulationResult) -> bool:
    """Return True if result `a` Pareto-dominates `b` across availability, P99, and amplification."""
    better_or_eq = (
        a.availability >= b.availability - 1e-9
        and a.latency_all.p99_ms <= b.latency_all.p99_ms + 1e-9
        and a.retry_amplification_ratio <= b.retry_amplification_ratio + 1e-9
    )
    strictly_better = (
        a.availability > b.availability + 1e-6
        or a.latency_all.p99_ms < b.latency_all.p99_ms - 1e-3
        or a.retry_amplification_ratio < b.retry_amplification_ratio - 1e-4
    )
    return better_or_eq and strictly_better


def _tag_pareto(items: List[Tuple[str, SimulationResult]]) -> List[SweepPoint]:
    """Identify non-dominated Pareto-optimal points and sort by availability descending."""
    points: List[SweepPoint] = []
    for idx, (label, res) in enumerate(items):
        dominated = any(
            j != idx and _dominates(other_res, res)
            for j, (_, other_res) in enumerate(items)
        )
        points.append(
            SweepPoint(
                label=label,
                result=res,
                is_pareto_optimal=not dominated,
            )
        )
    points.sort(
        key=lambda p: (
            -round(p.result.availability, 4),
            p.result.latency_all.p99_ms,
            p.result.retry_amplification_ratio,
        )
    )
    return points
