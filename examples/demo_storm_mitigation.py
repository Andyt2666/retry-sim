"""Runnable example: reproducing a metastable retry storm and comparing mitigations."""

from pathlib import Path
import sys

_SRC_DIR = Path(__file__).resolve().parents[1] / "src"
if str(_SRC_DIR) not in sys.path:
    sys.path.insert(0, str(_SRC_DIR))

from retry_sim import (
    analyze_retry_storm,
    compare_presets,
    format_comparison_markdown,
    format_storm_analysis_markdown,
    get_scenario,
    render_comparison_html,
)


def main() -> None:
    scenario = get_scenario("brownout-storm", seed=42)

    # 1. Analytical risk check before running discrete-event simulation
    analysis = analyze_retry_storm(
        offered_rps=scenario.traffic.base_rps,
        service=scenario.service,
        retry=scenario.retry,
    )
    print(format_storm_analysis_markdown(analysis))
    print()

    # 2. Benchmark all built-in policy presets on the brownout-storm scenario
    results = compare_presets(scenario)
    print("## Discrete-Event Benchmark: brownout-storm\n")
    print(format_comparison_markdown(results))

    # 3. Export interactive HTML+SVG report
    out_dir = Path(__file__).resolve().parent / "out"
    out_dir.mkdir(exist_ok=True)
    report_path = out_dir / "brownout_comparison.html"
    report_path.write_text(
        render_comparison_html(results, title="Brownout Retry-Storm Mitigation Benchmark"),
        encoding="utf-8",
    )
    print(f"\nSaved HTML+SVG report to {report_path}")


if __name__ == "__main__":
    main()
