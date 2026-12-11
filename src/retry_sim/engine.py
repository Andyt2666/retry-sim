"""Heapq-based discrete-event simulation engine for distributed retry dynamics."""

from __future__ import annotations

import heapq
import math
import random
from collections import Counter, deque
from dataclasses import dataclass, field
from typing import Deque, Dict, List, Optional, Set, Tuple

from retry_sim.backoff import compute_backoff_delay_ms
from retry_sim.models import (
    CircuitState,
    FaultEvent,
    LatencyStats,
    RequestOutcome,
    ServiceConfig,
    ServiceTimeDistribution,
    SimulationConfig,
    SimulationResult,
    TimeBucket,
)
from retry_sim.resilience import (
    AIMDConcurrencyLimiter,
    CircuitBreaker,
    RetryBudget,
    TokenBucketRateLimiter,
)


# Event type constants (ordered deterministically on equal timestamps via seq_id)
_EVT_ARRIVAL = "arrival"
_EVT_RETRY_DISPATCH = "retry_dispatch"
_EVT_HEDGE_TRIGGER = "hedge_trigger"
_EVT_SERVER_FINISH = "server_finish"
_EVT_CLIENT_RESPONSE = "client_response"
_EVT_ATTEMPT_TIMEOUT = "attempt_timeout"


@dataclass
class _AttemptState:
    attempt_id: int
    req_id: int
    send_ms: float
    is_hedge: bool
    timed_out: bool = False
    completed: bool = False
    slot_released: bool = False
    cb_recorded: bool = False
    cancelled: bool = False


@dataclass
class _RequestState:
    req_id: int
    arrival_ms: float
    deadline_ms: Optional[float]
    resolved: bool = False
    attempts_sent: int = 0
    retries_used: int = 0
    hedges_sent: int = 0
    prev_delay_ms: Optional[float] = None
    active_attempts: Set[int] = field(default_factory=set)
    last_failure_reason: str = "unknown"


@dataclass
class _BucketAccumulator:
    arrivals: int = 0
    succeeded: int = 0
    failed: int = 0
    attempts_sent: int = 0
    shed_count: int = 0
    server_rejected: int = 0
    latencies: List[float] = field(default_factory=list)
    peak_queue_depth: int = 0
    utilization_ms: float = 0.0
    circuit_open_ms: float = 0.0


def _percentile(sorted_vals: List[float], q: float) -> float:
    """Compute linear-interpolated percentile q in [0, 100] from sorted list."""
    if not sorted_vals:
        return 0.0
    if len(sorted_vals) == 1:
        return sorted_vals[0]
    pos = (q / 100.0) * (len(sorted_vals) - 1)
    lo = int(math.floor(pos))
    hi = int(math.ceil(pos))
    if lo == hi:
        return sorted_vals[lo]
    frac = pos - lo
    return sorted_vals[lo] * (1.0 - frac) + sorted_vals[hi] * frac


def compute_latency_stats(values: List[float]) -> LatencyStats:
    """Compute summary statistics and percentiles for latency observations."""
    if not values:
        return LatencyStats(
            count=0,
            mean_ms=0.0,
            min_ms=0.0,
            p50_ms=0.0,
            p90_ms=0.0,
            p95_ms=0.0,
            p99_ms=0.0,
            p999_ms=0.0,
            max_ms=0.0,
        )
    s = sorted(values)
    return LatencyStats(
        count=len(s),
        mean_ms=sum(s) / len(s),
        min_ms=s[0],
        p50_ms=_percentile(s, 50.0),
        p90_ms=_percentile(s, 90.0),
        p95_ms=_percentile(s, 95.0),
        p99_ms=_percentile(s, 99.0),
        p999_ms=_percentile(s, 99.9),
        max_ms=s[-1],
    )


def _sample_service_time_ms(service: ServiceConfig, rng: random.Random) -> float:
    """Sample raw service duration in ms with target mean = service.mean_service_ms."""
    mean = service.mean_service_ms
    dist = service.distribution
    if dist == ServiceTimeDistribution.CONSTANT:
        return mean
    if dist == ServiceTimeDistribution.EXPONENTIAL:
        return rng.expovariate(1.0 / mean)
    if dist == ServiceTimeDistribution.LOGNORMAL:
        sigma = service.lognormal_sigma
        mu = math.log(mean) - 0.5 * sigma * sigma
        return rng.lognormvariate(mu, sigma)
    if dist == ServiceTimeDistribution.PARETO:
        alpha = max(1.05, service.pareto_alpha)
        xm = mean * (alpha - 1.0) / alpha
        return xm * rng.paretovariate(alpha)
    raise ValueError(f"Unsupported distribution: {dist}")


def _active_fault_params(
    service: ServiceConfig, now_ms: float
) -> Tuple[float, float, int]:
    """Return (error_rate, latency_multiplier, effective_workers) at now_ms."""
    survive_prob = 1.0 - service.base_error_rate
    lat_mult = 1.0
    worker_scale = 1.0
    for fault in service.faults:
        if fault.start_ms <= now_ms < fault.end_ms:
            survive_prob *= 1.0 - fault.error_rate
            lat_mult *= fault.latency_multiplier
            worker_scale = min(worker_scale, fault.worker_scale)
    effective_workers = max(1, int(round(service.workers * worker_scale)))
    return 1.0 - survive_prob, lat_mult, effective_workers


class DiscreteEventSimulator:
    """Deterministic discrete-event simulator for retry & resilience policies."""

    def __init__(self, config: SimulationConfig) -> None:
        self.config = config
        self.rng = random.Random(config.seed)
        self.circuit_breaker = CircuitBreaker(config.circuit_breaker)
        self.retry_budget = RetryBudget(config.retry_budget)
        self.rate_limiter = TokenBucketRateLimiter(config.rate_limiter)
        self.concurrency_limiter = AIMDConcurrencyLimiter(config.concurrency_limiter)

        self._heap: List[Tuple[float, int, str, object]] = []
        self._seq: int = 0
        self._next_req_id: int = 1
        self._next_attempt_id: int = 1

        self._requests: Dict[int, _RequestState] = {}
        self._attempts: Dict[int, _AttemptState] = {}
        self._outcomes: List[RequestOutcome] = []

        self._server_busy: int = 0
        self._server_queue: Deque[_AttemptState] = deque()
        self._peak_queue_depth: int = 0

        # Telemetry counters (for arrivals >= warmup_ms)
        self._total_requests: int = 0
        self._succeeded_requests: int = 0
        self._failed_requests: int = 0
        self._total_attempts: int = 0
        self._hedge_attempts: int = 0
        self._shed_cb: int = 0
        self._shed_budget: int = 0
        self._shed_rate: int = 0
        self._shed_conc: int = 0
        self._server_rejected: int = 0
        self._server_errors: int = 0
        self._client_timeouts: int = 0
        self._failure_reasons: Counter[str] = Counter()

        num_buckets = max(1, int(math.ceil(config.duration_ms / config.bucket_ms)))
        self._buckets: List[_BucketAccumulator] = [_BucketAccumulator() for _ in range(num_buckets)]
        self._last_clock_ms: float = 0.0
        self._total_util_ms: float = 0.0
        self._total_cb_open_ms: float = 0.0

    def _schedule(self, time_ms: float, evt_type: str, payload: object) -> None:
        self._seq += 1
        heapq.heappush(self._heap, (time_ms, self._seq, evt_type, payload))

    def _bucket_index(self, time_ms: float) -> Optional[int]:
        if time_ms < 0 or time_ms >= self.config.duration_ms:
            return None
        idx = int(time_ms // self.config.bucket_ms)
        if 0 <= idx < len(self._buckets):
            return idx
        return None

    def _is_measured(self, req: _RequestState) -> bool:
        return self.config.warmup_ms <= req.arrival_ms < self.config.duration_ms

    def _advance_clock(self, now_ms: float) -> None:
        """Integrate worker utilization and circuit-open time over [last_clock_ms, now_ms]."""
        t0 = self._last_clock_ms
        t1 = min(now_ms, self.config.duration_ms)
        if t1 <= t0:
            self._last_clock_ms = max(self._last_clock_ms, now_ms)
            return

        _, _, eff_workers = _active_fault_params(self.config.service, t0)
        util = min(1.0, self._server_busy / max(1, eff_workers))
        cb_open = 1.0 if self.circuit_breaker.state == CircuitState.OPEN else 0.0

        cursor = t0
        b_ms = self.config.bucket_ms
        while cursor < t1:
            idx = int(cursor // b_ms)
            if idx >= len(self._buckets):
                break
            b_end = min(t1, (idx + 1) * b_ms)
            dt = b_end - cursor
            bucket = self._buckets[idx]
            bucket.utilization_ms += util * dt
            bucket.circuit_open_ms += cb_open * dt
            if len(self._server_queue) > bucket.peak_queue_depth:
                bucket.peak_queue_depth = len(self._server_queue)
            if b_end > self.config.warmup_ms:
                eff_dt = b_end - max(cursor, self.config.warmup_ms)
                self._total_util_ms += util * eff_dt
                self._total_cb_open_ms += cb_open * eff_dt
            cursor = b_end

        self._last_clock_ms = max(self._last_clock_ms, now_ms)

    def _generate_arrivals(self) -> None:
        """Populate inhomogeneous Poisson arrivals in [0, duration_ms) via thinning."""
        peak_rps = self.config.traffic.max_rps()
        if peak_rps <= 0:
            return
        rate_per_ms = peak_rps / 1000.0
        t = 0.0
        while True:
            t += self.rng.expovariate(rate_per_ms)
            if t >= self.config.duration_ms:
                break
            inst_rps = self.config.traffic.rate_at(t)
            if inst_rps >= peak_rps or self.rng.random() < (inst_rps / peak_rps):
                self._schedule(t, _EVT_ARRIVAL, None)

    def _resolve_request(
        self, req: _RequestState, now_ms: float, succeeded: bool, reason: Optional[str]
    ) -> None:
        if req.resolved:
            return
        req.resolved = True
        latency_ms = max(0.0, now_ms - req.arrival_ms)

        if self._is_measured(req):
            self._outcomes.append(
                RequestOutcome(
                    request_id=req.req_id,
                    arrival_ms=req.arrival_ms,
                    finish_ms=now_ms,
                    latency_ms=latency_ms,
                    succeeded=succeeded,
                    attempts=req.attempts_sent,
                    hedges_sent=req.hedges_sent,
                    failure_reason=None if succeeded else (reason or req.last_failure_reason),
                )
            )
            if succeeded:
                self._succeeded_requests += 1
            else:
                self._failed_requests += 1
                self._failure_reasons[reason or req.last_failure_reason] += 1

            b_idx = self._bucket_index(req.arrival_ms)
            if b_idx is not None:
                bucket = self._buckets[b_idx]
                if succeeded:
                    bucket.succeeded += 1
                else:
                    bucket.failed += 1
                bucket.latencies.append(latency_ms)

    def _release_attempt_controls(
        self, attempt: _AttemptState, now_ms: float, success: bool, rtt_ms: float
    ) -> None:
        if not attempt.slot_released:
            attempt.slot_released = True
            self.concurrency_limiter.release(success=success, rtt_ms=rtt_ms)
        if not attempt.cb_recorded:
            attempt.cb_recorded = True
            self.circuit_breaker.record_outcome(now_ms=now_ms, success=success, latency_ms=rtt_ms)

    def _dispatch_attempt(
        self, req: _RequestState, now_ms: float, is_hedge: bool
    ) -> None:
        if req.resolved:
            return
        if req.deadline_ms is not None and now_ms >= req.deadline_ms:
            if not req.active_attempts:
                self._resolve_request(req, now_ms, False, "deadline_exceeded")
            return

        measured = self._is_measured(req)
        b_idx = self._bucket_index(now_ms)

        # 1. Circuit breaker gate
        if not self.circuit_breaker.allow_request(now_ms):
            if measured:
                self._shed_cb += 1
            if b_idx is not None:
                self._buckets[b_idx].shed_count += 1
            req.last_failure_reason = "circuit_open"
            if not req.active_attempts:
                self._resolve_request(req, now_ms, False, "circuit_open")
            return

        # 2. Client rate limiter gate
        if not self.rate_limiter.allow(now_ms):
            if measured:
                self._shed_rate += 1
            if b_idx is not None:
                self._buckets[b_idx].shed_count += 1
            req.last_failure_reason = "rate_limited"
            if not req.active_attempts:
                self._resolve_request(req, now_ms, False, "rate_limited")
            return

        # 3. Adaptive concurrency limiter gate
        if not self.concurrency_limiter.try_acquire():
            if measured:
                self._shed_conc += 1
            if b_idx is not None:
                self._buckets[b_idx].shed_count += 1
            req.last_failure_reason = "concurrency_limited"
            if not req.active_attempts:
                self._resolve_request(req, now_ms, False, "concurrency_limited")
            return

        # Admitted
        attempt_id = self._next_attempt_id
        self._next_attempt_id += 1
        attempt = _AttemptState(
            attempt_id=attempt_id,
            req_id=req.req_id,
            send_ms=now_ms,
            is_hedge=is_hedge,
        )
        self._attempts[attempt_id] = attempt
        req.attempts_sent += 1
        req.active_attempts.add(attempt_id)
        if is_hedge:
            req.hedges_sent += 1

        if measured:
            self._total_attempts += 1
            if is_hedge:
                self._hedge_attempts += 1
        if b_idx is not None:
            self._buckets[b_idx].attempts_sent += 1

        # Schedule per-attempt timeout
        policy = self.config.retry
        if policy.request_timeout_ms is not None:
            self._schedule(
                now_ms + policy.request_timeout_ms,
                _EVT_ATTEMPT_TIMEOUT,
                attempt_id,
            )

        # Schedule hedge if primary attempt
        if (
            not is_hedge
            and req.attempts_sent == 1
            and policy.hedge_delay_ms is not None
            and policy.max_hedges > 0
        ):
            self._schedule(now_ms + policy.hedge_delay_ms, _EVT_HEDGE_TRIGGER, req.req_id)

        # Server admission
        _, _, eff_workers = _active_fault_params(self.config.service, now_ms)
        if self._server_busy < eff_workers:
            self._start_server_processing(attempt, now_ms)
        elif len(self._server_queue) < self.config.service.queue_capacity:
            self._server_queue.append(attempt)
            q_len = len(self._server_queue)
            if q_len > self._peak_queue_depth:
                self._peak_queue_depth = q_len
            if b_idx is not None and q_len > self._buckets[b_idx].peak_queue_depth:
                self._buckets[b_idx].peak_queue_depth = q_len
        else:
            if measured:
                self._server_rejected += 1
            if b_idx is not None:
                self._buckets[b_idx].server_rejected += 1
            self._schedule(
                now_ms + self.config.service.reject_latency_ms,
                _EVT_CLIENT_RESPONSE,
                (attempt_id, False, "server_overload"),
            )

    def _start_server_processing(self, attempt: _AttemptState, now_ms: float) -> None:
        self._server_busy += 1
        service = self.config.service
        err_rate, lat_mult, eff_workers = _active_fault_params(service, now_ms)

        s_ms = _sample_service_time_ms(service, self.rng)
        load_ratio = (self._server_busy + len(self._server_queue)) / max(1, eff_workers)
        if load_ratio > 1.0 and service.degradation_factor > 0.0:
            s_ms *= 1.0 + service.degradation_factor * (load_ratio - 1.0)
        s_ms *= lat_mult

        is_error = self.rng.random() < err_rate
        if is_error:
            s_ms *= service.error_latency_factor

        self._schedule(
            now_ms + max(0.05, s_ms),
            _EVT_SERVER_FINISH,
            (attempt.attempt_id, not is_error, "server_error" if is_error else None),
        )

    def _schedule_retry_or_fail(
        self, req: _RequestState, now_ms: float, reason: str
    ) -> None:
        if req.resolved:
            return
        req.last_failure_reason = reason

        # Wait if another hedged attempt is still active
        if req.active_attempts:
            return

        policy = self.config.retry
        retryable = (
            (reason == "timeout" and policy.retry_on_timeout)
            or (reason == "server_overload" and policy.retry_on_overload)
            or (reason == "server_error")
        )
        if not retryable or req.retries_used >= policy.max_retries:
            self._resolve_request(req, now_ms, False, reason)
            return

        delay_ms = compute_backoff_delay_ms(
            attempt=req.retries_used + 1,
            policy=policy,
            rng=self.rng,
            prev_delay_ms=req.prev_delay_ms,
        )
        if req.deadline_ms is not None and now_ms + delay_ms >= req.deadline_ms:
            self._resolve_request(req, now_ms, False, "deadline_exceeded")
            return

        if not self.retry_budget.try_consume_retry(now_ms):
            if self._is_measured(req):
                self._shed_budget += 1
            b_idx = self._bucket_index(now_ms)
            if b_idx is not None:
                self._buckets[b_idx].shed_count += 1
            self._resolve_request(req, now_ms, False, "retry_budget_exhausted")
            return

        req.retries_used += 1
        req.prev_delay_ms = delay_ms
        self._schedule(now_ms + delay_ms, _EVT_RETRY_DISPATCH, req.req_id)

    def run(self) -> SimulationResult:
        """Execute the discrete-event simulation and return full metrics."""
        self._generate_arrivals()
        policy = self.config.retry
        drain_limit_ms = self.config.duration_ms + max(
            10000.0, (policy.total_deadline_ms or 5000.0) * 2.0
        )

        while self._heap:
            now_ms, _, evt_type, payload = heapq.heappop(self._heap)
            if now_ms > drain_limit_ms:
                break

            self._advance_clock(now_ms)

            if evt_type == _EVT_ARRIVAL:
                req_id = self._next_req_id
                self._next_req_id += 1
                deadline = (
                    now_ms + policy.total_deadline_ms
                    if policy.total_deadline_ms is not None
                    else None
                )
                req = _RequestState(
                    req_id=req_id,
                    arrival_ms=now_ms,
                    deadline_ms=deadline,
                )
                self._requests[req_id] = req
                if self._is_measured(req):
                    self._total_requests += 1
                b_idx = self._bucket_index(now_ms)
                if b_idx is not None:
                    self._buckets[b_idx].arrivals += 1

                self.retry_budget.deposit_request(now_ms)
                self._dispatch_attempt(req, now_ms, is_hedge=False)

            elif evt_type == _EVT_RETRY_DISPATCH:
                req = self._requests[int(payload)]
                self._dispatch_attempt(req, now_ms, is_hedge=False)

            elif evt_type == _EVT_HEDGE_TRIGGER:
                req = self._requests[int(payload)]
                if (
                    not req.resolved
                    and req.active_attempts
                    and req.hedges_sent < policy.max_hedges
                ):
                    self._dispatch_attempt(req, now_ms, is_hedge=True)

            elif evt_type == _EVT_SERVER_FINISH:
                attempt_id, success, reason = payload  # type: ignore[misc]
                self._server_busy = max(0, self._server_busy - 1)

                # Dispatch queued work if workers are within effective capacity
                _, _, eff_workers = _active_fault_params(self.config.service, now_ms)
                while self._server_queue and self._server_busy < eff_workers:
                    queued_attempt = self._server_queue.popleft()
                    if queued_attempt.cancelled:
                        continue
                    self._start_server_processing(queued_attempt, now_ms)

                attempt = self._attempts[attempt_id]
                if not attempt.cancelled:
                    self._schedule(
                        now_ms,
                        _EVT_CLIENT_RESPONSE,
                        (attempt_id, success, reason),
                    )

            elif evt_type == _EVT_ATTEMPT_TIMEOUT:
                attempt_id = int(payload)
                attempt = self._attempts[attempt_id]
                if attempt.completed:
                    continue
                attempt.timed_out = True
                if policy.cancel_on_timeout:
                    attempt.cancelled = True
                rtt_ms = now_ms - attempt.send_ms
                self._release_attempt_controls(attempt, now_ms, success=False, rtt_ms=rtt_ms)

                req = self._requests[attempt.req_id]
                req.active_attempts.discard(attempt_id)
                if self._is_measured(req) and not req.resolved:
                    self._client_timeouts += 1
                self._schedule_retry_or_fail(req, now_ms, "timeout")

            elif evt_type == _EVT_CLIENT_RESPONSE:
                attempt_id, success, reason = payload  # type: ignore[misc]
                attempt = self._attempts[attempt_id]
                attempt.completed = True
                rtt_ms = now_ms - attempt.send_ms
                self._release_attempt_controls(attempt, now_ms, success=success, rtt_ms=rtt_ms)

                req = self._requests[attempt.req_id]
                req.active_attempts.discard(attempt_id)

                if attempt.timed_out or req.resolved:
                    continue

                if success:
                    self._resolve_request(req, now_ms, True, None)
                else:
                    if self._is_measured(req) and reason == "server_error":
                        self._server_errors += 1
                    self._schedule_retry_or_fail(req, now_ms, str(reason or "server_error"))

        # Force-resolve any leftover requests past drain limit
        for req in self._requests.values():
            if not req.resolved:
                self._resolve_request(req, drain_limit_ms, False, "drain_timeout")

        self._advance_clock(self.config.duration_ms)
        return self._build_result()

    def _build_result(self) -> SimulationResult:
        measured_ms = self.config.duration_ms - self.config.warmup_ms
        measured_sec = max(1e-6, measured_ms / 1000.0)
        total = self._total_requests
        avail = (self._succeeded_requests / total) if total > 0 else 1.0
        amp = (self._total_attempts / total) if total > 0 else 1.0

        all_lats = [o.latency_ms for o in self._outcomes]
        succ_lats = [o.latency_ms for o in self._outcomes if o.succeeded]

        time_buckets: List[TimeBucket] = []
        b_ms = self.config.bucket_ms
        for idx, acc in enumerate(self._buckets):
            start = idx * b_ms
            end = min(self.config.duration_ms, (idx + 1) * b_ms)
            width = max(1e-6, end - start)
            l_stats = compute_latency_stats(acc.latencies)
            time_buckets.append(
                TimeBucket(
                    start_ms=start,
                    end_ms=end,
                    arrivals=acc.arrivals,
                    succeeded=acc.succeeded,
                    failed=acc.failed,
                    attempts_sent=acc.attempts_sent,
                    shed_count=acc.shed_count,
                    server_rejected=acc.server_rejected,
                    mean_latency_ms=l_stats.mean_ms,
                    p95_latency_ms=l_stats.p95_ms,
                    peak_queue_depth=acc.peak_queue_depth,
                    mean_utilization=acc.utilization_ms / width,
                    circuit_open_fraction=acc.circuit_open_ms / width,
                )
            )

        return SimulationResult(
            policy_name=self.config.retry.name,
            config=self.config,
            duration_measured_ms=measured_ms,
            total_requests=total,
            succeeded_requests=self._succeeded_requests,
            failed_requests=self._failed_requests,
            total_attempts=self._total_attempts,
            hedge_attempts=self._hedge_attempts,
            shed_by_circuit_breaker=self._shed_cb,
            shed_by_retry_budget=self._shed_budget,
            shed_by_rate_limiter=self._shed_rate,
            shed_by_concurrency_limit=self._shed_conc,
            server_rejected_overload=self._server_rejected,
            server_errors=self._server_errors,
            client_timeouts=self._client_timeouts,
            availability=avail,
            goodput_rps=self._succeeded_requests / measured_sec,
            attempt_rps=self._total_attempts / measured_sec,
            retry_amplification_ratio=amp,
            peak_queue_depth=self._peak_queue_depth,
            mean_worker_utilization=self._total_util_ms / measured_ms,
            circuit_open_pct=(self._total_cb_open_ms / measured_ms) * 100.0,
            latency_all=compute_latency_stats(all_lats),
            latency_succeeded=compute_latency_stats(succ_lats),
            buckets=tuple(time_buckets),
            transitions=tuple(self.circuit_breaker.transitions),
            failure_breakdown=dict(self._failure_reasons),
            outcomes=tuple(self._outcomes),
        )


def simulate(config: SimulationConfig) -> SimulationResult:
    """Run a single simulation configuration and return its SimulationResult."""
    return DiscreteEventSimulator(config).run()
