"""End-to-end CLI subcommand tests."""

import json
from pathlib import Path

from retry_sim.cli import main


def test_cli_scenarios():
    assert main(["scenarios"]) == 0


def test_cli_run_json_and_html(tmp_path: Path):
    json_out = tmp_path / "run.json"
    html_out = tmp_path / "run.html"
    assert main([
        "run",
        "--scenario", "hard-outage-recovery",
        "--preset", "budget-cb-jitter",
        "--format", "json",
        "--output", str(json_out),
    ]) == 0
    data = json.loads(json_out.read_text(encoding="utf-8"))
    assert data["policy_name"] == "budget-cb-jitter"

    assert main([
        "run",
        "--scenario", "brownout-storm",
        "--preset", "exp-full-jitter",
        "--format", "html",
        "--output", str(html_out),
    ]) == 0
    assert "<svg" in html_out.read_text(encoding="utf-8")


def test_cli_compare_sweep_and_analyze(tmp_path: Path):
    cmp_out = tmp_path / "compare.html"
    assert main([
        "compare",
        "--scenario", "brownout-storm",
        "--presets", "no-retry", "naive-immediate", "budget-cb-jitter",
        "--format", "html",
        "--output", str(cmp_out),
    ]) == 0
    assert "Goodput Recovery Trajectory" in cmp_out.read_text(encoding="utf-8")

    assert main([
        "sweep",
        "--scenario", "steady-overload",
        "--retries", "0", "2",
    ]) == 0

    assert main([
        "analyze",
        "--rps", "140",
        "--workers", "8",
        "--max-retries", "4",
        "--budget-ratio", "0.2",
        "--circuit-breaker",
    ]) == 0
