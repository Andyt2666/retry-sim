# retry-sim

[![Python 3.10+](https://img.shields.io/badge/python-3.10%2B-blue.svg)](https://www.python.org/downloads/)
[![Zero Dependencies](https://img.shields.io/badge/dependencies-zero%20(stdlib)-brightgreen.svg)](#installation--quick-start)
[![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)

**Zero-dependency discrete-event simulator & analytical storm analyzer for distributed retry, jitter, circuit breaker, retry-budget, hedging, and adaptive concurrency policies.**

**零依赖分布式重试风暴离散事件仿真器与排队论分析工具**：用于量化评估退避/抖动（Backoff & Jitter）、熔断器（Circuit Breaker）、重试预算（Retry Budget）、对冲请求（Hedged Requests）与自适应并发限流（AIMD）在故障注入下的可用性、尾部延迟与亚稳态崩溃（Metastable Failure）风险。

---

## Why `retry-sim`? / 项目动机

In microservice and RPC systems, retries are meant to mask transient faults—yet naive retries frequently trigger **metastable retry storms**:
1. A brief downstream brownout or latency spike fills the server queue and triggers client timeouts.
2. Retries amplify offered load (`2x–5x`), driving queue wait times and GC/lock contention even higher.
3. Even **after** the original fault heals, self-sustaining retry traffic traps the service in collapsed goodput (`~20%` availability, `>1000ms` P99) until load is shed.

`retry-sim` combines **exact analytical queuing/fixed-point theory** with a **deterministic `heapq` discrete-event simulator** so you can verify resilience policies mathematically and visually before deploying them to production.

在分布式微服务架构中，重试原本用于屏蔽瞬时故障，但缺乏约束的重试往往会诱发**亚稳态重试风暴**：短暂的下游抖动或超时会引发数倍放大流量，使服务端在故障恢复后仍被持续的重试队列锁死。`retry-sim` 基于 Python 标准库构建，零外部运行时依赖，同时提供**理论解析诊断（Erlang-C 与亚稳态不动点检测）**与**高精度离散事件仿真**，帮助工程团队在上线前找出最优韧性配置帕累托前沿。

---

## Key Features / 核心特性

- **Deterministic Discrete-Event Engine (`engine.py`)**:
  - `heapq`-driven event loop with Lewis–Shedler inhomogeneous Poisson thinning arrivals (`TrafficProfile`, step bursts/thundering herds).
  - Configurable multi-worker `M/G/c` bounded FIFO server queue with `constant`, `exponential`, `lognormal`, and heavy-tailed `pareto` service times.
  - Load-dependent latency degradation (`degradation_factor`), zombie work modeling on client timeout (with optional `cancel_on_timeout`), and time-windowed `FaultEvent` injection (hard outages, brownouts, worker scaling loss).
  - Exact continuous-time worker utilization & circuit-open integration and full latency percentiles (`P50`, `P90`, `P95`, `P99`, `P99.9`).
- **Backoff, Jitter & Hedging (`backoff.py`, `models.py`)**:
  - Strategies: `constant`, `linear`, `exponential`, `fibonacci`.
  - Jitter modes: `none`, `full`, `equal`, `decorrelated` (AWS Architecture Blog formulations).
  - Hedged requests (`hedge_delay_ms`, `max_hedges`) to cut heavy-tail latency while accounting for extra downstream load.
- **Stateful Resilience Primitives (`resilience.py`)**:
  - `CircuitBreaker`: sliding count window, failure-rate & slow-call-rate tripping, `CLOSED -> OPEN -> HALF_OPEN` probing with full transition logs.
  - `RetryBudget`: Google SRE / Finagle style token-bucket ratio budget (`deposit_per_request` + `min_retries_per_sec` floor).
  - `TokenBucketRateLimiter` & `AIMDConcurrencyLimiter` (RTT-aware additive increase / multiplicative decrease).
- **Analytical Storm & Queuing Theory (`analytics.py`)**:
  - Overflow-safe **Erlang-C** steady-state metrics (`P_wait`, `E[W_q]`, `E[T]`).
  - Retry branching amplification `E[attempts]` and **metastable collapse fixed-point solver** (`critical_base_utilization`) with actionable recommendations.
- **Policy Sweep, Pareto Frontier & Self-Contained HTML/SVG Reports (`sweep.py`, `report.py`)**:
  - Multi-preset benchmarking (`compare`), parameter grid sweeps (`sweep`), and non-dominated Pareto extraction.
  - Outputs Markdown tables with Unicode sparklines, JSON, and zero-CDN interactive **HTML + inline SVG** dashboards.

---

## Project Structure / 目录结构

```text
retry-sim/
├── src/retry_sim/
│   ├── __init__.py       # Public Python API exports
│   ├── __main__.py       # `python -m retry_sim` entrypoint
│   ├── models.py         # Frozen config/telemetry dataclasses & enums
│   ├── backoff.py        # Backoff curves and jitter algorithms
│   ├── resilience.py     # CircuitBreaker, RetryBudget, RateLimiter, AIMDConcurrencyLimiter
│   ├── analytics.py      # Erlang-C queuing metrics & metastable storm solver
│   ├── scenarios.py      # Built-in scenarios & policy presets
│   ├── engine.py         # Heapq discrete-event simulation engine
│   ├── sweep.py          # Preset comparator, grid sweep, and Pareto ranking
│   ├── report.py         # Markdown/terminal, JSON, and HTML+SVG report generators
│   └── cli.py            # CLI subcommands (scenarios, run, compare, sweep, analyze)
├── tests/                # Pytest suite (backoff, resilience, analytics, engine, CLI)
├── examples/             # Runnable storm reproduction & mitigation benchmark
├── environment.yml       # Conda environment specification
├── pyproject.toml        # PEP 621 package metadata (zero runtime dependencies)
├── LICENSE               # MIT License
└── README.md
```

---

## Installation & Quick Start / 安装与快速上手

### Option 1: Conda Environment (Recommended)

```bash
conda env create -f environment.yml
conda activate retry-sim
```

Or install directly into an existing Python `>=3.10` / Conda environment in editable mode:

```bash
pip install -e ".[dev]"
```

### Option 2: Run Without Installing (Pure Stdlib)

```bash
PYTHONPATH=src python -m retry_sim scenarios
```

---

## Usage Examples / 使用示例

### 1. CLI: List Built-In Scenarios & Policy Presets

```bash
retry-sim scenarios
```

Built-in scenarios:
- `brownout-storm`: 4s partial outage (`60%` errors, `2.5x` latency) at `67.5%` base load — reproduces metastable collapse under naive retries.
- `hard-outage-recovery`: 5s total outage (`100%` failure) testing circuit-breaker fail-fast and half-open recovery.
- `thundering-herd`: 3.5x traffic burst spike above server capacity.
- `gray-failure-tail`: Heavy-tailed Pareto service times demonstrating hedged request P99 reductions.
- `steady-overload`: Sustained `115%` offered load above capacity.

### 2. CLI: Analytical Storm Risk Assessment

```bash
retry-sim analyze --rps 150 --workers 8 --mean-service-ms 40 --max-retries 4
retry-sim analyze --rps 150 --workers 8 --mean-service-ms 40 --max-retries 3 --budget-ratio 0.2 --circuit-breaker
```

### 3. CLI: Compare Resilience Policies & Export HTML+SVG Dashboard

```bash
retry-sim compare --scenario brownout-storm --format markdown
retry-sim compare --scenario brownout-storm --format html --output report_compare.html
retry-sim run --scenario hard-outage-recovery --preset budget-cb-jitter --format html --output report_run.html
retry-sim sweep --scenario brownout-storm --retries 0 1 2 3 --format markdown
```

### 4. Sample Observed Output (`examples/demo_storm_mitigation.py`)

Running `python examples/demo_storm_mitigation.py` on `brownout-storm` (`200 req/s` capacity, `135 req/s` traffic, 4s brownout):

| Policy | Pareto | Availability | Goodput (req/s) | Retry Amp | P50 (ms) | P95 (ms) | P99 (ms) | Peak Q | CB Shed |
|---|:---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `budget-cb-jitter` | ★ | 76.41% | 101.3 | 0.78x | 31.4 | 92.9 | 175.4 | 18 | 718 |
| `aimd-budget-cb` | ★ | 75.79% | 100.4 | 0.77x | 31.1 | 96.2 | 146.3 | 14 | 704 |
| `no-retry` |  | 22.11% | 29.3 | 1.00x | 25.9 | 350.0 | 350.0 | 48 | 0 |
| `exp-full-jitter` |  | 21.92% | 29.0 | 3.35x | 234.5 | 735.6 | 1032.0 | 48 | 0 |
| `naive-immediate` |  | 21.88% | 29.0 | 4.14x | 10.0 | 706.0 | 1054.0 | 48 | 0 |
| `exp-no-jitter` |  | 21.75% | 28.8 | 3.35x | 428.0 | 871.1 | 1124.0 | 48 | 0 |

### 5. Python Library API

```python
from retry_sim import (
    CircuitBreakerConfig,
    FaultEvent,
    JitterMode,
    RetryBudgetConfig,
    RetryPolicy,
    ServiceConfig,
    SimulationConfig,
    TrafficProfile,
    analyze_retry_storm,
    simulate,
)

service = ServiceConfig(
    workers=8,
    queue_capacity=48,
    mean_service_ms=40.0,
    faults=(FaultEvent(start_ms=7000.0, end_ms=11000.0, error_rate=0.6, latency_multiplier=2.5),),
)
retry = RetryPolicy(name="safe", max_retries=3, base_delay_ms=60.0, jitter=JitterMode.FULL)
budget = RetryBudgetConfig(enabled=True, deposit_per_request=0.2)
cb = CircuitBreakerConfig(enabled=True, window_size=30, min_samples=15, failure_rate_threshold=0.55)

analysis = analyze_retry_storm(135.0, service, retry, retry_budget=budget, circuit_breaker=cb)
print("Risk:", analysis.risk_level, "Metastable trap:", analysis.metastable_trap_possible)

result = simulate(
    SimulationConfig(
        duration_ms=25000.0,
        warmup_ms=2000.0,
        traffic=TrafficProfile(base_rps=135.0),
        service=service,
        retry=retry,
        retry_budget=budget,
        circuit_breaker=cb,
    )
)
print(f"Availability={result.availability:.2%}, Goodput={result.goodput_rps:.1f} rps, P99={result.latency_all.p99_ms:.1f}ms")
```

---

## Testing / 运行测试

```bash
pytest
```

All unit, analytical convergence (M/M/c Erlang-C), fault-recovery, Pareto sweep, and CLI tests run deterministically with zero external network or service dependencies.

---

## License / 开源协议

[MIT License](LICENSE) © 2026 [Andyt2666](https://github.com/Andyt2666)
