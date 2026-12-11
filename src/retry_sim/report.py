"""Terminal/Markdown, JSON, and self-contained HTML+SVG reporting for retry-sim."""

from __future__ import annotations

import html
import json
from dataclasses import asdict
from typing import Dict, List, Sequence, Tuple

from retry_sim.analytics import StormAnalysis
from retry_sim.models import SimulationResult
from retry_sim.sweep import SweepPoint


_SPARK_BARS = "▁▂▃▄▅▆▇█"


def sparkline(values: Sequence[float]) -> str:
    """Render a compact Unicode sparkline for terminal/Markdown summaries."""
    if not values:
        return ""
    lo = min(values)
    hi = max(values)
    if hi <= lo:
        return _SPARK_BARS[0] * len(values)
    chars: List[str] = []
    span = hi - lo
    for v in values:
        idx = int(((v - lo) / span) * (len(_SPARK_BARS) - 1))
        chars.append(_SPARK_BARS[max(0, min(len(_SPARK_BARS) - 1, idx))])
    return "".join(chars)


def format_result_markdown(result: SimulationResult) -> str:
    """Format a SimulationResult as a concise Markdown / terminal report."""
    lines = [
        f"## Policy: `{result.policy_name}`",
        "",
        "| Metric | Value |",
        "|---|---|",
        f"| Measured Requests | {result.total_requests:,} |",
        f"| Availability | {result.availability * 100:.2f}% ({result.succeeded_requests:,} ok / {result.failed_requests:,} fail) |",
        f"| Goodput | {result.goodput_rps:.2f} req/s |",
        f"| Outbound Attempt Rate | {result.attempt_rps:.2f} att/s |",
        f"| Retry Amplification | {result.retry_amplification_ratio:.2f}x ({result.total_attempts:,} attempts, {result.hedge_attempts:,} hedges) |",
        f"| Latency (All) | mean={result.latency_all.mean_ms:.1f}ms, P50={result.latency_all.p50_ms:.1f}ms, P95={result.latency_all.p95_ms:.1f}ms, P99={result.latency_all.p99_ms:.1f}ms |",
        f"| Latency (Succeeded) | mean={result.latency_succeeded.mean_ms:.1f}ms, P95={result.latency_succeeded.p95_ms:.1f}ms, P99={result.latency_succeeded.p99_ms:.1f}ms |",
        f"| Peak Queue / Mean Util | {result.peak_queue_depth} / {result.mean_worker_utilization * 100:.1f}% |",
        f"| Shedding (CB / Budget / Rate / AIMD) | {result.shed_by_circuit_breaker} / {result.shed_by_retry_budget} / {result.shed_by_rate_limiter} / {result.shed_by_concurrency_limit} |",
        f"| Circuit Open % / Transitions | {result.circuit_open_pct:.1f}% / {len(result.transitions)} |",
    ]
    if result.buckets:
        good_series = [b.goodput_rps for b in result.buckets]
        att_series = [b.attempt_rps for b in result.buckets]
        lines.extend(
            [
                "",
                f"- Goodput sparkline : `{sparkline(good_series)}` (peak {max(good_series):.1f} req/s)",
                f"- Attempts sparkline: `{sparkline(att_series)}` (peak {max(att_series):.1f} att/s)",
            ]
        )
    if result.failure_breakdown:
        breakdown = ", ".join(f"{k}={v}" for k, v in sorted(result.failure_breakdown.items()))
        lines.append(f"- Failure breakdown : {breakdown}")
    return "\n".join(lines)


def format_comparison_markdown(points: Sequence[SweepPoint]) -> str:
    """Format a comparison / sweep table in Markdown."""
    lines = [
        "| Policy | Pareto | Availability | Goodput (req/s) | Retry Amp | P50 (ms) | P95 (ms) | P99 (ms) | Peak Q | CB Shed | Budget Shed |",
        "|---|:---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for p in points:
        r = p.result
        star = "★" if p.is_pareto_optimal else ""
        lines.append(
            f"| `{p.label}` | {star} | {r.availability * 100:.2f}% | {r.goodput_rps:.1f} | "
            f"{r.retry_amplification_ratio:.2f}x | {r.latency_all.p50_ms:.1f} | "
            f"{r.latency_all.p95_ms:.1f} | {r.latency_all.p99_ms:.1f} | "
            f"{r.peak_queue_depth} | {r.shed_by_circuit_breaker} | {r.shed_by_retry_budget} |"
        )
    return "\n".join(lines)


def format_storm_analysis_markdown(analysis: StormAnalysis) -> str:
    """Format analytical StormAnalysis scorecard as Markdown."""
    crit = (
        f"{analysis.critical_base_utilization * 100:.1f}%"
        if analysis.critical_base_utilization is not None
        else "None (bounded)"
    )
    ec = analysis.erlang_c
    wait_str = f"{ec.mean_wait_ms:.2f} ms (P_wait={ec.prob_wait * 100:.1f}%)" if ec.stable else "UNSTABLE (rho >= 1)"
    lines = [
        "## Analytical Retry-Storm Assessment",
        "",
        f"- **Risk Level**: **{analysis.risk_level}**",
        f"- **Service Capacity**: {analysis.capacity_rps:.1f} req/s (offered={analysis.offered_rps:.1f} req/s, base rho={analysis.base_utilization:.3f})",
        f"- **Expected Attempts**: healthy={analysis.expected_attempts_healthy:.3f}x, brownout(50% fail)={analysis.expected_attempts_brownout:.3f}x, worst-case={analysis.max_amplification:.2f}x",
        f"- **Effective Utilization**: healthy={analysis.effective_utilization_healthy:.3f}, brownout={analysis.effective_utilization_brownout:.3f}",
        f"- **Metastable Trap Possible**: {'YES' if analysis.metastable_trap_possible else 'NO'} (critical base rho: {crit})",
        f"- **M/M/c Analytical Baseline**: {wait_str}",
        "",
        "### Recommendations",
    ]
    for rec in analysis.recommendations:
        lines.append(f"- {rec}")
    return "\n".join(lines)


def result_to_json(result: SimulationResult, include_outcomes: bool = False) -> str:
    """Serialize a SimulationResult to formatted JSON."""
    payload = asdict(result)
    if not include_outcomes:
        payload.pop("outcomes", None)
    return json.dumps(payload, indent=2)


def comparison_to_json(points: Sequence[SweepPoint]) -> str:
    """Serialize SweepPoint results to formatted JSON."""
    items = []
    for pt in points:
        d = asdict(pt.result)
        d.pop("outcomes", None)
        items.append(
            {
                "label": pt.label,
                "is_pareto_optimal": pt.is_pareto_optimal,
                "result": d,
            }
        )
    return json.dumps(items, indent=2)


def _svg_line_chart(
    width: int,
    height: int,
    series: Sequence[Tuple[str, str, Sequence[Tuple[float, float]]]],
    x_label: str,
    y_label: str,
    title: str,
    shaded_spans: Sequence[Tuple[float, float, str, str]] = (),
) -> str:
    """Render a responsive self-contained SVG multi-line chart."""
    pad_l, pad_r, pad_t, pad_b = 58, 22, 34, 38
    plot_w = width - pad_l - pad_r
    plot_h = height - pad_t - pad_b

    all_x = [x for _, _, pts in series for x, _ in pts]
    all_y = [y for _, _, pts in series for _, y in pts]
    x_min = min(all_x) if all_x else 0.0
    x_max = max(all_x) if all_x else 1.0
    if x_max <= x_min:
        x_max = x_min + 1.0
    y_min = 0.0
    y_max = max(all_y) * 1.12 if all_y and max(all_y) > 0 else 1.0

    def sx(x: float) -> float:
        return pad_l + ((x - x_min) / (x_max - x_min)) * plot_w

    def sy(y: float) -> float:
        return pad_t + plot_h - ((y - y_min) / (y_max - y_min)) * plot_h

    parts: List[str] = [
        f'<svg viewBox="0 0 {width} {height}" class="chart-svg" role="img" aria-label="{html.escape(title)}">',
        f'<rect x="0" y="0" width="{width}" height="{height}" rx="10" fill="#0f172a"/>',
        f'<text x="{pad_l}" y="21" fill="#e2e8f0" font-size="13" font-weight="600">{html.escape(title)}</text>',
    ]

    # Shaded fault / CB spans
    for s0, s1, color, span_lbl in shaded_spans:
        cx0 = max(pad_l, sx(s0))
        cx1 = min(pad_l + plot_w, sx(s1))
        if cx1 > cx0:
            parts.append(
                f'<rect x="{cx0:.1f}" y="{pad_t}" width="{cx1 - cx0:.1f}" height="{plot_h}" fill="{color}" opacity="0.20"/>'
            )
            if span_lbl:
                parts.append(
                    f'<text x="{cx0 + 4:.1f}" y="{pad_t + 13}" fill="#fda4af" font-size="10">{html.escape(span_lbl)}</text>'
                )

    # Horizontal grid lines & Y labels
    for step in range(5):
        frac = step / 4.0
        yv = y_min + frac * (y_max - y_min)
        yp = sy(yv)
        parts.append(
            f'<line x1="{pad_l}" y1="{yp:.1f}" x2="{pad_l + plot_w}" y2="{yp:.1f}" stroke="#1e293b" stroke-width="1"/>'
        )
        parts.append(
            f'<text x="{pad_l - 8}" y="{yp + 4:.1f}" fill="#94a3b8" font-size="10" text-anchor="end">{yv:.0f}</text>'
        )

    # X axis ticks
    for step in range(6):
        frac = step / 5.0
        xv = x_min + frac * (x_max - x_min)
        xp = sx(xv)
        parts.append(
            f'<text x="{xp:.1f}" y="{pad_t + plot_h + 16}" fill="#94a3b8" font-size="10" text-anchor="middle">{xv:.1f}</text>'
        )

    parts.append(
        f'<text x="{pad_l + plot_w / 2:.1f}" y="{height - 6}" fill="#94a3b8" font-size="11" text-anchor="middle">{html.escape(x_label)}</text>'
    )
    parts.append(
        f'<text x="14" y="{pad_t + plot_h / 2:.1f}" fill="#94a3b8" font-size="11" text-anchor="middle" transform="rotate(-90 14 {pad_t + plot_h / 2:.1f})">{html.escape(y_label)}</text>'
    )

    # Series paths + legend
    leg_x = pad_l + plot_w - 10
    for idx, (label, color, pts) in enumerate(series):
        if not pts:
            continue
        d = " ".join(
            f"{'M' if i == 0 else 'L'} {sx(x):.1f},{sy(y):.1f}"
            for i, (x, y) in enumerate(pts)
        )
        parts.append(f'<path d="{d}" fill="none" stroke="{color}" stroke-width="2.2" stroke-linejoin="round"/>')
        ly = 18 + idx * 14
        parts.append(f'<line x1="{leg_x - 110}" y1="{ly - 4}" x2="{leg_x - 94}" y2="{ly - 4}" stroke="{color}" stroke-width="2.5"/>')
        parts.append(f'<text x="{leg_x - 88}" y="{ly}" fill="#cbd5e1" font-size="10">{html.escape(label)}</text>')

    parts.append("</svg>")
    return "\n".join(parts)


def _svg_pareto_scatter(points: Sequence[SweepPoint], width: int = 720, height: int = 320) -> str:
    """Render Goodput vs P99 Latency Pareto scatter SVG."""
    pad_l, pad_r, pad_t, pad_b = 64, 28, 36, 42
    plot_w = width - pad_l - pad_r
    plot_h = height - pad_t - pad_b

    xs = [p.result.latency_all.p99_ms for p in points]
    ys = [p.result.availability * 100.0 for p in points]
    x_max = max(xs) * 1.12 if xs and max(xs) > 0 else 100.0
    y_min = max(0.0, min(ys) - 5.0) if ys else 0.0
    y_max = 101.0

    def sx(x: float) -> float:
        return pad_l + (x / x_max) * plot_w

    def sy(y: float) -> float:
        span = max(1.0, y_max - y_min)
        return pad_t + plot_h - ((y - y_min) / span) * plot_h

    parts: List[str] = [
        f'<svg viewBox="0 0 {width} {height}" class="chart-svg" role="img" aria-label="Availability vs P99 Latency Pareto Frontier">',
        f'<rect x="0" y="0" width="{width}" height="{height}" rx="10" fill="#0f172a"/>',
        f'<text x="{pad_l}" y="22" fill="#e2e8f0" font-size="13" font-weight="600">Availability (%) vs P99 Latency (ms) — Top-Left is Better</text>',
    ]
    for step in range(5):
        yv = y_min + (step / 4.0) * (y_max - y_min)
        yp = sy(yv)
        parts.append(f'<line x1="{pad_l}" y1="{yp:.1f}" x2="{pad_l + plot_w}" y2="{yp:.1f}" stroke="#1e293b" stroke-width="1"/>')
        parts.append(f'<text x="{pad_l - 8}" y="{yp + 4:.1f}" fill="#94a3b8" font-size="10" text-anchor="end">{yv:.1f}%</text>')
    for step in range(5):
        xv = (step / 4.0) * x_max
        xp = sx(xv)
        parts.append(f'<text x="{xp:.1f}" y="{pad_t + plot_h + 16}" fill="#94a3b8" font-size="10" text-anchor="middle">{xv:.0f}</text>')

    parts.append(f'<text x="{pad_l + plot_w / 2:.1f}" y="{height - 8}" fill="#94a3b8" font-size="11" text-anchor="middle">P99 Latency (ms)</text>')

    for pt in points:
        cx = sx(pt.result.latency_all.p99_ms)
        cy = sy(pt.result.availability * 100.0)
        color = "#22d3ee" if pt.is_pareto_optimal else "#64748b"
        rad = 6.5 if pt.is_pareto_optimal else 4.5
        parts.append(f'<circle cx="{cx:.1f}" cy="{cy:.1f}" r="{rad}" fill="{color}" stroke="#0f172a" stroke-width="1.5"/>')
        parts.append(f'<text x="{cx + 8:.1f}" y="{cy + 3:.1f}" fill="#e2e8f0" font-size="10">{html.escape(pt.label)}</text>')

    parts.append("</svg>")
    return "\n".join(parts)


_HTML_CSS = """
body { font-family: system-ui, -apple-system, Segoe UI, Roboto, sans-serif; background: #020617; color: #e2e8f0; margin: 0; padding: 24px; }
.wrap { max-width: 1120px; margin: 0 auto; }
h1, h2 { color: #f8fafc; margin-top: 0; }
.subtitle { color: #94a3b8; margin-bottom: 20px; }
.grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(190px, 1fr)); gap: 12px; margin-bottom: 20px; }
.card { background: #0f172a; border: 1px solid #1e293b; border-radius: 10px; padding: 14px; }
.card .k { font-size: 12px; color: #94a3b8; text-transform: uppercase; letter-spacing: .04em; }
.card .v { font-size: 22px; font-weight: 700; color: #38bdf8; margin-top: 6px; }
.card .s { font-size: 12px; color: #cbd5e1; margin-top: 4px; }
.chart-svg { width: 100%; height: auto; display: block; margin-bottom: 18px; border: 1px solid #1e293b; border-radius: 10px; }
table { width: 100%; border-collapse: collapse; background: #0f172a; border-radius: 10px; overflow: hidden; margin-bottom: 20px; font-size: 13px; }
th, td { padding: 10px 12px; border-bottom: 1px solid #1e293b; text-align: right; }
th:first-child, td:first-child { text-align: left; }
th { background: #1e293b; color: #f8fafc; font-weight: 600; }
.badge { display: inline-block; padding: 2px 8px; border-radius: 999px; font-size: 11px; background: #0e7490; color: #ecfeff; font-weight: 600; }
"""


def render_html_report(result: SimulationResult, title: str = "retry-sim Simulation Report") -> str:
    """Render a self-contained interactive HTML+SVG dashboard for one simulation run."""
    xs = [((b.start_ms + b.end_ms) * 0.5) / 1000.0 for b in result.buckets]
    arr_pts = list(zip(xs, [b.arrival_rps for b in result.buckets]))
    good_pts = list(zip(xs, [b.goodput_rps for b in result.buckets]))
    att_pts = list(zip(xs, [b.attempt_rps for b in result.buckets]))
    q_pts = list(zip(xs, [float(b.peak_queue_depth) for b in result.buckets]))
    p95_pts = list(zip(xs, [b.p95_latency_ms for b in result.buckets]))

    fault_spans = [
        (f.start_ms / 1000.0, f.end_ms / 1000.0, "#f43f5e", f.label)
        for f in result.config.service.faults
    ]

    svg_rps = _svg_line_chart(
        width=980,
        height=300,
        series=[
            ("Arrival RPS", "#94a3b8", arr_pts),
            ("Attempt RPS", "#f59e0b", att_pts),
            ("Goodput RPS", "#22d3ee", good_pts),
        ],
        x_label="Time (s)",
        y_label="Req / s",
        title="Traffic, Retry Amplification & Goodput Over Time",
        shaded_spans=fault_spans,
    )
    svg_lat = _svg_line_chart(
        width=980,
        height=270,
        series=[
            ("P95 Latency (ms)", "#a78bfa", p95_pts),
            ("Peak Queue Depth", "#34d399", q_pts),
        ],
        x_label="Time (s)",
        y_label="ms / queue",
        title="P95 Tail Latency & Queue Saturation",
        shaded_spans=fault_spans,
    )

    transitions_html = ""
    if result.transitions:
        rows = "".join(
            f"<tr><td>{t.time_ms / 1000.0:.2f}s</td><td>{html.escape(t.from_state.value)}</td>"
            f"<td>{html.escape(t.to_state.value)}</td><td>{html.escape(t.reason)}</td></tr>"
            for t in result.transitions
        )
        transitions_html = (
            "<h2>Circuit Breaker Transitions</h2>"
            "<table><thead><tr><th>Time</th><th>From</th><th>To</th><th>Reason</th></tr></thead>"
            f"<tbody>{rows}</tbody></table>"
        )

    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8"/>
<title>{html.escape(title)} — {html.escape(result.policy_name)}</title>
<style>{_HTML_CSS}</style>
</head>
<body>
<div class="wrap">
  <h1>{html.escape(title)}</h1>
  <div class="subtitle">Policy: <strong>{html.escape(result.policy_name)}</strong> · Duration: {result.config.duration_ms / 1000.0:.1f}s · Workers: {result.config.service.workers}</div>
  <div class="grid">
    <div class="card"><div class="k">Availability</div><div class="v">{result.availability * 100:.2f}%</div><div class="s">{result.succeeded_requests:,} / {result.total_requests:,} ok</div></div>
    <div class="card"><div class="k">Goodput</div><div class="v">{result.goodput_rps:.1f} rps</div><div class="s">Attempts: {result.attempt_rps:.1f} /s</div></div>
    <div class="card"><div class="k">Retry Amplification</div><div class="v">{result.retry_amplification_ratio:.2f}x</div><div class="s">Hedges: {result.hedge_attempts:,}</div></div>
    <div class="card"><div class="k">P95 / P99 Latency</div><div class="v">{result.latency_all.p95_ms:.0f} / {result.latency_all.p99_ms:.0f} ms</div><div class="s">P50: {result.latency_all.p50_ms:.1f} ms</div></div>
    <div class="card"><div class="k">Peak Queue / Util</div><div class="v">{result.peak_queue_depth}</div><div class="s">Util: {result.mean_worker_utilization * 100:.1f}%</div></div>
    <div class="card"><div class="k">Shed (CB / Budget)</div><div class="v">{result.shed_by_circuit_breaker} / {result.shed_by_retry_budget}</div><div class="s">CB Open: {result.circuit_open_pct:.1f}%</div></div>
  </div>
  {svg_rps}
  {svg_lat}
  {transitions_html}
</div>
</body>
</html>"""


def render_comparison_html(
    points: Sequence[SweepPoint],
    title: str = "retry-sim Policy Comparison",
) -> str:
    """Render a self-contained HTML+SVG comparison report across multiple policies."""
    palette = ["#22d3ee", "#f59e0b", "#34d399", "#f43f5e", "#a78bfa", "#38bdf8"]
    good_series: List[Tuple[str, str, List[Tuple[float, float]]]] = []
    for idx, pt in enumerate(points[:6]):
        xs = [((b.start_ms + b.end_ms) * 0.5) / 1000.0 for b in pt.result.buckets]
        ys = [b.goodput_rps for b in pt.result.buckets]
        good_series.append((pt.label, palette[idx % len(palette)], list(zip(xs, ys))))

    svg_pareto = _svg_pareto_scatter(points, width=980, height=320)
    svg_good = _svg_line_chart(
        width=980,
        height=300,
        series=good_series,
        x_label="Time (s)",
        y_label="Goodput (req/s)",
        title="Goodput Recovery Trajectory Across Policies",
    )

    rows_html = []
    for pt in points:
        r = pt.result
        badge = '<span class="badge">Pareto</span>' if pt.is_pareto_optimal else ""
        rows_html.append(
            f"<tr><td>{html.escape(pt.label)} {badge}</td>"
            f"<td>{r.availability * 100:.2f}%</td>"
            f"<td>{r.goodput_rps:.1f}</td>"
            f"<td>{r.retry_amplification_ratio:.2f}x</td>"
            f"<td>{r.latency_all.p50_ms:.1f}</td>"
            f"<td>{r.latency_all.p95_ms:.1f}</td>"
            f"<td>{r.latency_all.p99_ms:.1f}</td>"
            f"<td>{r.peak_queue_depth}</td>"
            f"<td>{r.shed_by_circuit_breaker}</td>"
            f"<td>{r.shed_by_retry_budget}</td></tr>"
        )

    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8"/>
<title>{html.escape(title)}</title>
<style>{_HTML_CSS}</style>
</head>
<body>
<div class="wrap">
  <h1>{html.escape(title)}</h1>
  <div class="subtitle">Compared {len(points)} policy configurations with identical traffic, fault schedule, and PRNG seed.</div>
  <table>
    <thead>
      <tr>
        <th>Policy</th><th>Availability</th><th>Goodput (rps)</th><th>Retry Amp</th>
        <th>P50 (ms)</th><th>P95 (ms)</th><th>P99 (ms)</th>
        <th>Peak Q</th><th>CB Shed</th><th>Budget Shed</th>
      </tr>
    </thead>
    <tbody>{"".join(rows_html)}</tbody>
  </table>
  {svg_pareto}
  {svg_good}
</div>
</body>
</html>"""
