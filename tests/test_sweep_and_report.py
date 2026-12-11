"""Tests for preset comparison, parameter sweep, Pareto frontier, and report outputs."""

import json

from retry_sim.analytics import analyze_retry_storm
from retry_sim.engine import simulate
from retry_sim.models import JitterMode, RetryPolicy, ServiceConfig
from retry_sim.report import (
    comparison_to_json,
    format_comparison_markdown,
    format_result_markdown,
    format_storm_analysis_markdown,
    render_comparison_html,
    render_html_report,
    result_to_json,
    sparkline,
)
from retry_sim.scenarios import apply_policy_preset, get_scenario
from retry_sim.sweep import compare_presets, grid_sweep


def test_sparkline_and_markdown_reports():
    assert sparkline([1, 2, 3, 4]) != ""
    assert sparkline([5, 5, 5]) == "▁▁▁"
    cfg = apply_policy_preset(get_scenario("hard-outage-recovery", seed=5), "budget-cb-jitter")
    res = simulate(cfg)
    md = format_result_markdown(res)
    assert "Availability" in md
    assert "Retry Amplification" in md

    parsed = json.loads(result_to_json(res))
    assert parsed["policy_name"] == "budget-cb-jitter"
    assert "outcomes" not in parsed

    html_doc = render_html_report(res)
    assert "<svg" in html_doc
    assert "Traffic, Retry Amplification" in html_doc


def test_compare_presets_and_grid_sweep():
    base = get_scenario("brownout-storm", seed=3)
    pts = compare_presets(base, preset_names=["no-retry", "naive-immediate", "budget-cb-jitter"])
    assert len(pts) == 3
    assert any(p.is_pareto_optimal for p in pts)

    md = format_comparison_markdown(pts)
    assert "budget-cb-jitter" in md
    parsed = json.loads(comparison_to_json(pts))
    assert len(parsed) == 3

    html_cmp = render_comparison_html(pts)
    assert "Availability (%) vs P99 Latency" in html_cmp

    sweep_pts = grid_sweep(
        base,
        max_retries_list=[0, 2],
        jitters=[JitterMode.NONE, JitterMode.FULL],
        budget_ratios=[None, 0.2],
        cb_enabled_list=[False, True],
    )
    assert len(sweep_pts) >= 5
    assert any(p.is_pareto_optimal for p in sweep_pts)


def test_storm_analysis_markdown():
    analysis = analyze_retry_storm(
        offered_rps=140.0,
        service=ServiceConfig(workers=8, mean_service_ms=40.0),
        retry=RetryPolicy(max_retries=3),
    )
    md = format_storm_analysis_markdown(analysis)
    assert "Analytical Retry-Storm Assessment" in md
    assert "Recommendations" in md
