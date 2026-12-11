"""Command-line interface for retry-sim."""

from __future__ import annotations

import argparse
import sys
from dataclasses import replace
from pathlib import Path
from typing import List, Optional, Sequence

from retry_sim.analytics import analyze_retry_storm
from retry_sim.engine import simulate
from retry_sim.models import (
    BackoffStrategy,
    CircuitBreakerConfig,
    JitterMode,
    RetryBudgetConfig,
    RetryPolicy,
    ServiceConfig,
    TrafficProfile,
)
from retry_sim.report import (
    comparison_to_json,
    format_comparison_markdown,
    format_result_markdown,
    format_storm_analysis_markdown,
    render_comparison_html,
    render_html_report,
    result_to_json,
)
from retry_sim.scenarios import (
    apply_policy_preset,
    build_policy_presets,
    get_scenario,
    list_scenarios,
)
from retry_sim.sweep import compare_presets, grid_sweep


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="retry-sim",
        description="Discrete-event simulator & analytical storm analyzer for distributed retry policies.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    # scenarios
    sub.add_parser("scenarios", help="List built-in failure scenarios and policy presets.")

    # run
    p_run = sub.add_parser("run", help="Run a single simulation scenario with a policy preset.")
    p_run.add_argument("--scenario", default="brownout-storm", choices=list_scenarios())
    p_run.add_argument("--preset", default="budget-cb-jitter", choices=list(build_policy_presets().keys()))
    p_run.add_argument("--seed", type=int, default=42)
    p_run.add_argument("--rps", type=float, default=None, help="Override base arrival RPS.")
    p_run.add_argument("--workers", type=int, default=None, help="Override server worker count.")
    p_run.add_argument("--format", default="markdown", choices=["markdown", "json", "html"])
    p_run.add_argument("--output", type=Path, default=None, help="Write report output to file.")

    # compare
    p_cmp = sub.add_parser("compare", help="Benchmark multiple policy presets side-by-side.")
    p_cmp.add_argument("--scenario", default="brownout-storm", choices=list_scenarios())
    p_cmp.add_argument(
        "--presets",
        nargs="+",
        default=None,
        choices=list(build_policy_presets().keys()),
        help="Subset of presets to compare (default: all).",
    )
    p_cmp.add_argument("--seed", type=int, default=42)
    p_cmp.add_argument("--format", default="markdown", choices=["markdown", "json", "html"])
    p_cmp.add_argument("--output", type=Path, default=None)

    # sweep
    p_swp = sub.add_parser("sweep", help="Grid-sweep retry parameters and extract the Pareto frontier.")
    p_swp.add_argument("--scenario", default="brownout-storm", choices=list_scenarios())
    p_swp.add_argument("--retries", type=int, nargs="+", default=[0, 1, 2, 3])
    p_swp.add_argument("--seed", type=int, default=42)
    p_swp.add_argument("--format", default="markdown", choices=["markdown", "json", "html"])
    p_swp.add_argument("--output", type=Path, default=None)

    # analyze
    p_ana = sub.add_parser("analyze", help="Analytical Erlang-C & metastable retry-storm risk assessment.")
    p_ana.add_argument("--rps", type=float, required=True, help="Offered arrival rate (req/s).")
    p_ana.add_argument("--workers", type=int, default=8)
    p_ana.add_argument("--mean-service-ms", type=float, default=40.0)
    p_ana.add_argument("--max-retries", type=int, default=3)
    p_ana.add_argument("--jitter", default="full", choices=[j.value for j in JitterMode])
    p_ana.add_argument("--base-error-rate", type=float, default=0.01)
    p_ana.add_argument("--budget-ratio", type=float, default=None, help="Enable retry budget with deposit ratio (e.g. 0.2).")
    p_ana.add_argument("--circuit-breaker", action="store_true", help="Assume circuit breaker is enabled.")

    return parser


def _emit(text: str, output: Optional[Path]) -> None:
    if output is not None:
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(text, encoding="utf-8")
        print(f"Wrote report to {output}")
    else:
        print(text)


def main(argv: Optional[Sequence[str]] = None) -> int:
    """CLI entrypoint returning exit status code."""
    parser = _build_parser()
    args = parser.parse_args(argv)

    if args.command == "scenarios":
        print("Built-in Scenarios:")
        for sc in list_scenarios():
            cfg = get_scenario(sc)
            print(
                f"  - {sc:<22} duration={cfg.duration_ms/1000:.0f}s "
                f"base_rps={cfg.traffic.base_rps:.0f} workers={cfg.service.workers} "
                f"faults={len(cfg.service.faults)}"
            )
        print("\nBuilt-in Policy Presets:")
        for name, info in build_policy_presets().items():
            print(f"  - {name:<22} {info['description']}")
        return 0

    if args.command == "run":
        cfg = get_scenario(args.scenario, seed=args.seed)
        if args.rps is not None:
            cfg = replace(cfg, traffic=TrafficProfile(base_rps=args.rps, segments=cfg.traffic.segments))
        if args.workers is not None:
            cfg = replace(cfg, service=replace(cfg.service, workers=args.workers))
        cfg = apply_policy_preset(cfg, args.preset)
        res = simulate(cfg)
        if args.format == "json":
            text = result_to_json(res)
        elif args.format == "html":
            text = render_html_report(res, title=f"retry-sim: {args.scenario}")
        else:
            text = format_result_markdown(res)
        _emit(text, args.output)
        return 0

    if args.command == "compare":
        cfg = get_scenario(args.scenario, seed=args.seed)
        pts = compare_presets(cfg, preset_names=args.presets)
        if args.format == "json":
            text = comparison_to_json(pts)
        elif args.format == "html":
            text = render_comparison_html(pts, title=f"retry-sim Compare: {args.scenario}")
        else:
            text = format_comparison_markdown(pts)
        _emit(text, args.output)
        return 0

    if args.command == "sweep":
        cfg = get_scenario(args.scenario, seed=args.seed)
        pts = grid_sweep(cfg, max_retries_list=args.retries)
        if args.format == "json":
            text = comparison_to_json(pts)
        elif args.format == "html":
            text = render_comparison_html(pts, title=f"retry-sim Sweep: {args.scenario}")
        else:
            text = format_comparison_markdown(pts)
        _emit(text, args.output)
        return 0

    if args.command == "analyze":
        service = ServiceConfig(
            workers=args.workers,
            mean_service_ms=args.mean_service_ms,
            base_error_rate=args.base_error_rate,
        )
        policy = RetryPolicy(
            max_retries=args.max_retries,
            backoff=BackoffStrategy.EXPONENTIAL,
            jitter=JitterMode(args.jitter),
        )
        budget = (
            RetryBudgetConfig(enabled=True, deposit_per_request=args.budget_ratio)
            if args.budget_ratio is not None
            else RetryBudgetConfig(enabled=False)
        )
        cb = CircuitBreakerConfig(enabled=bool(args.circuit_breaker))
        analysis = analyze_retry_storm(
            offered_rps=args.rps,
            service=service,
            retry=policy,
            retry_budget=budget,
            circuit_breaker=cb,
        )
        print(format_storm_analysis_markdown(analysis))
        return 0

    return 1


if __name__ == "__main__":
    sys.exit(main())
