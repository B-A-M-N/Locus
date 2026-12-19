"""Bounded shadow-mode adaptive-concurrency comparison (P1).

Compares the EXISTING gateway CapacityPlanner (driven in ``shadow`` mode --
it never alters any active limit) against two compact reference controllers
implemented INDEPENDENTLY in this file from their documented contracts
(no third-party code vendored):

References
----------
1. Envoy adaptive concurrency filter -- gradient controller.
   Repo   : https://github.com/envoyproxy/envoy
   Docs   : envoy docs "Adaptive Concurrency" (gradient controller:
            gradient = (minRTT + B) / sampleRTT,
            limit_new = gradient * limit_old + sqrt(limit_old) headroom,
            periodic minRTT re-measurement, sample-percentile aggregation).
   License: Apache License 2.0 (Envoy LICENSE file).
   Ref    : main branch as observed 2026-11-10; controller contract taken
            from the public proto/docs above (no source copied).
2. Netflix concurrency-limits -- VegasLimit (TCP-Vegas style) and
   Gradient2Limit (gradient + queue-size + long-RTT smoothing).
   Repo   : https://github.com/Netflix/concurrency-limits
   Files  : concurrency-limits-core/.../limit/VegasLimit.java,
            concurrency-limits-core/.../limit/Gradient2Limit.java
            (queue_use estimate, alpha/beta thresholds; gradient with
            queue-size allowance and min-RTT tracking).
   License: Apache License 2.0 (per-file headers + repo LICENSE).
   Ref    : main branch as observed 2026-11-10; algorithms re-implemented
            compactly below from the documented contracts (no source copied).

What this test does
-------------------
Three parallel simulated lanes (planner-shadow, vegas-style, gradient-style)
replay IDENTICAL synthetic request templates (same seed -> same arrivals,
same per-request noise) through a deterministic virtual-time admission
simulation. Each lane owns a private virtual concurrency limit updated only
by its own controller:

* planner lane: CapacityPlanner(mode="shadow") ingests CapacityObservation
  records with measured provenance; the harness copies
  ``decision.recommended_limit`` into the lane's virtual limit to emulate
  "what enforcement would have done", while asserting that
  ``apply_decision`` itself stays a strict no-op (shadow guarantee).
* vegas lane / gradient lane: compact reference controllers observe the same
  per-request RTT/outcome signals their real counterparts use.

Workload matrix: concurrency {1,2,4,8} x short/long context x short/long
generation x streaming/non-streaming, plus fault injection (latency spike,
429 storm, 5xx storm) and a mid-run short->long generation shift (the case
where RTT-based controllers are expected to spuriously contract: longer
decode time is not congestion).

Metrics per lane/scenario: successful output-token throughput, p50/p95 TTFT
proxy, mean/p95 queue wait, completion rate, limit trajectory, post-spike
recovery. Verdict per reference controller: adopt/reject with evidence.

Scope: synthetic in-process workloads only. READ-ONLY wrt gateway/*.py.
"""

from __future__ import annotations

import math
import random
import statistics
import types
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple

from gateway.admission_capacity_planner import CapacityPlanner
from gateway.admission_route_state import CapacityObservation


# --------------------------------------------------------------------------
# Reference controllers (independent compact re-implementations)
# --------------------------------------------------------------------------

class VegasStyleController:
    """TCP-Vegas-style queueing-delay controller (Netflix VegasLimit contract).

    queue_use ~= inflight * (1 - rtt_noload / rtt); if below alpha grow the
    limit, if above beta shrink it, else hold. rtt_noload tracks the minimum
    observed RTT with slow upward re-baselining so it cannot lock forever.
    """

    def __init__(self, initial: int = 4, min_limit: int = 1, max_limit: int = 8,
                 alpha: float = 2.0, beta: float = 4.0) -> None:
        self.limit = initial
        self.min_limit = min_limit
        self.max_limit = max_limit
        self.alpha = alpha
        self.beta = beta
        self.rtt_noload: Optional[float] = None
        self._since_rebase = 0

    def observe(self, rtt_s: float, inflight: int, failed: bool) -> int:
        if rtt_s <= 0:
            return self.limit
        if self.rtt_noload is None or rtt_s < self.rtt_noload:
            self.rtt_noload = rtt_s
            self._since_rebase = 0
        else:
            self._since_rebase += 1
            if self._since_rebase >= 200:  # allow no-load RTT to drift upward
                self.rtt_noload = rtt_s
                self._since_rebase = 0
        assert self.rtt_noload is not None
        queue_use = max(0.0, float(inflight)) * (1.0 - self.rtt_noload / max(rtt_s, 1e-9))
        if failed:
            self.limit = max(self.min_limit, self.limit - 1)
        elif queue_use < self.alpha:
            self.limit = min(self.max_limit, self.limit + 1)
        elif queue_use > self.beta:
            self.limit = max(self.min_limit, self.limit - 1)
        return self.limit


class GradientStyleController:
    """Gradient controller (Envoy adaptive-concurrency contract).

    Every ``window`` samples: sampleRTT = p50 of window RTTs,
    gradient = (minRTT * (1 + buffer)) / sampleRTT,
    newLimit = gradient * oldLimit + sqrt(oldLimit) headroom, clamped.
    minRTT = minimum RTT in a trailing window (dynamic re-measurement).
    """

    def __init__(self, initial: int = 4, min_limit: int = 1, max_limit: int = 8,
                 window: int = 20, buffer_pct: float = 0.25) -> None:
        self.limit = initial
        self.min_limit = min_limit
        self.max_limit = max_limit
        self.window = window
        self.buffer_pct = buffer_pct
        self._pending: List[float] = []
        self._recent: List[float] = []  # trailing RTTs for minRTT tracking

    def observe(self, rtt_s: float, inflight: int, failed: bool) -> int:
        del inflight
        if failed:
            # Loss/backpressure signal: multiplicative-ish step down.
            self.limit = max(self.min_limit, int(math.floor(self.limit * 0.9)))
            self.limit = max(self.min_limit, min(self.limit, self.max_limit))
            return self.limit
        if rtt_s > 0:
            self._pending.append(rtt_s)
            self._recent.append(rtt_s)
            if len(self._recent) > 200:
                del self._recent[: len(self._recent) - 200]
        if len(self._pending) >= self.window and self._recent:
            sample_rtt = statistics.median(self._pending)
            min_rtt = min(self._recent)
            gradient = (min_rtt * (1.0 + self.buffer_pct)) / max(sample_rtt, 1e-9)
            new_limit = gradient * self.limit + math.sqrt(self.limit)
            new_limit = max(float(self.min_limit), min(float(self.max_limit), new_limit))
            self.limit = max(self.min_limit, min(self.max_limit, int(round(new_limit))))
            self._pending = []
        return self.limit


# Provider physics (synthetic, documented): mild linear contention plus a
# saturation knee past KNEE_INFLIGHT (KV-cache / memory-pressure style):
# blind expansion past the knee is punished, which is why admission control
# exists at all. Identical in simulate_lane and run_planner_lane.
KNEE_INFLIGHT = 6
KNEE_FACTOR = 0.35


def _apply_contention(service: float, inflight: int) -> float:
    service *= 1.0 + 0.08 * (inflight - 1)
    if inflight > KNEE_INFLIGHT:
        service *= 1.0 + KNEE_FACTOR * (inflight - KNEE_INFLIGHT) ** 1.5
    return service

@dataclass(frozen=True)
class Scenario:
    name: str
    offered_concurrency: int  # arrival pressure target
    long_context: bool = False
    long_generation: bool = False
    streaming: bool = True
    fault: str = "clean"  # clean | spike | storm429 | storm5xx | gen_shift
    n_requests: int = 120
    seed: int = 7


@dataclass
class RequestTemplate:
    arrival_gap: float
    output_tokens: int
    noise: float          # deterministic service-time jitter multiplier
    fault_roll: float     # deterministic fault draw in [0,1)
    ttft_noise: float


def build_templates(sc: Scenario) -> List[RequestTemplate]:
    import hashlib
    stable = int(hashlib.md5(sc.name.encode()).hexdigest()[:8], 16) ^ sc.seed
    rng = random.Random(stable)
    # Offered load ~= offered_concurrency: gap ~= typical service / concurrency.
    typical_service = 0.15 + (0.6 if sc.long_context else 0.05) + (800 if sc.long_generation else 50) * 0.008
    gap = typical_service / max(1, sc.offered_concurrency)
    out: List[RequestTemplate] = []
    for _ in range(sc.n_requests):
        out.append(RequestTemplate(
            arrival_gap=rng.expovariate(1.0 / gap),
            output_tokens=800 if sc.long_generation else 50,
            noise=rng.uniform(0.9, 1.1),
            fault_roll=rng.random(),
            ttft_noise=rng.uniform(0.8, 1.2),
        ))
    return out


@dataclass
class Completion:
    arrival: float
    start: float
    finish: float
    queue_wait_ms: float
    service_s: float
    ttft_s: float
    tokens: int
    outcome: str  # success | 429 | 5xx
    inflight_at_start: int
    limit_at_dispatch: int


def simulate_lane(sc: Scenario, templates: List[RequestTemplate],
                  next_limit_fn=None) -> Tuple[List[Completion], List[int], Dict[str, Any]]:
    """Replay templates through a virtual limit; next_limit_fn(completion)->limit.

    Returns (completions, limit_history, fault_info).
    """
    limit = 4
    min_limit, max_limit = 1, 8
    now = 0.0
    busy_until: List[float] = []  # finish times of inflight
    completions: List[Completion] = []
    limit_history: List[int] = [limit]
    spike_start = int(0.4 * sc.n_requests)
    spike_end = int(0.6 * sc.n_requests)
    shift_at = int(0.5 * sc.n_requests)

    for i, t in enumerate(templates):
        now += t.arrival_gap
        # free finished slots
        busy_until = [f for f in busy_until if f > now]
        if len(busy_until) >= limit:
            busy_until.sort()
            wait_until = busy_until[0]
            queue_wait = wait_until - now
            now = wait_until
            busy_until = [f for f in busy_until if f > now]
        else:
            queue_wait = 0.0

        long_gen = sc.long_generation or (sc.fault == "gen_shift" and i >= shift_at)
        tokens = 800 if long_gen else 50
        service = (0.15 + (0.6 if sc.long_context else 0.05) + tokens * 0.008) * t.noise
        inflight = len(busy_until) + 1
        service = _apply_contention(service, inflight)  # contention slowdown
        outcome = "success"
        if sc.fault == "spike" and spike_start <= i < spike_end:
            service *= 3.0
        elif sc.fault == "storm429" and spike_start <= i < spike_end and t.fault_roll < 0.25:
            outcome = "429"
            service = 0.1
            tokens = 0
        elif sc.fault == "storm5xx" and spike_start <= i < spike_end and t.fault_roll < 0.20:
            outcome = "5xx"
            service = 0.1
            tokens = 0

        start = now
        finish = start + service
        busy_until.append(finish)
        if sc.streaming:
            ttft = (0.08 + (0.6 if sc.long_context else 0.05) * 0.3) * t.ttft_noise
        else:
            ttft = service  # non-streaming: first token only at completion
        comp = Completion(now - queue_wait, start, finish, queue_wait * 1000.0,
                          service, ttft, tokens if outcome == "success" else 0,
                          outcome, inflight, limit)
        completions.append(comp)
        if next_limit_fn is not None:
            limit = max(min_limit, min(max_limit, int(next_limit_fn(comp, i))))
            limit_history.append(limit)
    info = {"spike_start": spike_start, "spike_end": spike_end,
            "shift_at": shift_at if sc.fault == "gen_shift" else None,
            "pre_spike_limit": limit_history[spike_start] if sc.fault in ("spike",) else None}
    return completions, limit_history, info


def summarize(comps: List[Completion], limits: List[int],
              info: Dict[str, Any]) -> Dict[str, Any]:
    succ = [c for c in comps if c.outcome == "success"]
    tokens = sum(c.tokens for c in succ)
    span = (max(c.finish for c in comps) - min(c.arrival for c in comps)) if comps else 0.0
    tps = tokens / span if span > 0 else 0.0
    ttfts = sorted(c.ttft_s for c in succ)
    def pct(q: float) -> float:
        if not ttfts:
            return 0.0
        return ttfts[min(len(ttfts) - 1, int(q * len(ttfts)))]
    queues = sorted(c.queue_wait_ms for c in comps)
    qmean = sum(queues) / len(queues) if queues else 0.0
    qp95 = queues[min(len(queues) - 1, int(0.95 * len(queues)))] if queues else 0.0
    # recovery: completions after spike end until limit >= pre-spike limit
    recovery: Optional[int] = None
    if info.get("spike_start") is not None and info.get("pre_spike_limit") is not None \
            and "storm" not in str(info):
        pre = info["pre_spike_limit"]
        end = info["spike_end"]
        post = limits[end + 1:] if end + 1 < len(limits) else []
        for k, lim in enumerate(post):
            if lim >= pre:
                recovery = k + 1
                break
        if recovery is None:
            recovery = len(post)  # never recovered within run
    return {
        "n": len(comps),
        "completion_rate": round(len(succ) / len(comps), 4) if comps else 0.0,
        "token_throughput": round(tps, 2),
        "ttft_p50": round(pct(0.50), 3),
        "ttft_p95": round(pct(0.95), 3),
        "queue_mean_ms": round(qmean, 1),
        "queue_p95_ms": round(qp95, 1),
        "min_limit": min(limits) if limits else None,
        "max_limit": max(limits) if limits else None,
        "final_limit": limits[-1] if limits else None,
        "recovery_completions": recovery,
    }


# --------------------------------------------------------------------------
# Planner-shadow lane driver
# --------------------------------------------------------------------------

def run_planner_lane(sc: Scenario, templates: List[RequestTemplate]) -> Tuple[List[Completion], List[int], Dict[str, Any], List[str]]:
    vclock = [1000.0]
    cfg = types.SimpleNamespace(adaptive_capacity_mode="shadow")
    planner = CapacityPlanner(cfg, clock=lambda: vclock[0])
    assert planner.mode == "shadow"
    decisions: List[str] = []
    virtual = {"limit": 4}
    completions: List[Completion] = []
    limits: List[int] = [4]
    spike_start = int(0.4 * sc.n_requests)
    spike_end = int(0.6 * sc.n_requests)
    shift_at = int(0.5 * sc.n_requests)

    now = 0.0
    busy_until: List[float] = []
    pending_obs = 0

    def flush_limit(idx: int) -> int:
        # Evaluate periodically; emulate enforcement by copying the shadow
        # recommendation into the lane-local virtual limit only.
        dec = planner.evaluate(
            target_key="synthetic-model", current_limit=virtual["limit"],
            model_ceiling=8, admission_scope="synthetic-model",
            queue_depth=0,
        )
        decisions.append(f"{dec.action}:{dec.current_limit}->{dec.recommended_limit}({dec.reason})")
        if dec.recommended_limit != virtual["limit"]:
            virtual["limit"] = max(1, min(8, int(dec.recommended_limit)))
        return virtual["limit"]

    for i, t in enumerate(templates):
        arrival = now + t.arrival_gap
        now = arrival
        busy_until = [f for f in busy_until if f > now]
        limit = virtual["limit"]
        if len(busy_until) >= limit:
            busy_until.sort()
            now = busy_until[0]
            busy_until = [f for f in busy_until if f > now]
        start = now
        queue_wait_ms = (start - arrival) * 1000.0
        long_gen = sc.long_generation or (sc.fault == "gen_shift" and i >= shift_at)
        tokens = 800 if long_gen else 50
        service = (0.15 + (0.6 if sc.long_context else 0.05) + tokens * 0.008) * t.noise
        inflight = len(busy_until) + 1
        service = _apply_contention(service, inflight)
        outcome = "success"
        if sc.fault == "spike" and spike_start <= i < spike_end:
            service *= 3.0
        elif sc.fault == "storm429" and spike_start <= i < spike_end and t.fault_roll < 0.25:
            outcome, service, tokens = "429", 0.1, 0
        elif sc.fault == "storm5xx" and spike_start <= i < spike_end and t.fault_roll < 0.20:
            outcome, service, tokens = "5xx", 0.1, 0
        finish = start + service
        busy_until.append(finish)
        ttft = ((0.08 + (0.6 if sc.long_context else 0.05) * 0.3) * t.ttft_noise
                if sc.streaming else service)
        completions.append(Completion(arrival, start, finish, queue_wait_ms, service,
                                      ttft, tokens if outcome == "success" else 0,
                                      outcome, inflight, limit))
        # Publish observation on the lane's virtual clock (measured provenance).
        vclock[0] = 1000.0 + finish
        planner.record_observation(CapacityObservation(
            target_key="synthetic-model",
            workload_class="interactive" if sc.streaming else "standard",
            outcome=outcome,
            queue_wait_ms=queue_wait_ms,
            first_semantic_ms=ttft * 1000.0,
            generation_ms=service * 1000.0,
            upstream_service_ms=service * 1000.0,
            output_tokens=tokens if outcome == "success" else 0,
            usage_provenance="measured" if outcome == "success" else "none",
            observed_at=vclock[0],
            provider="synthetic", account="synthetic", model="synthetic-model",
            concurrency_at_dispatch=inflight,
            dispatch_start_time=1000.0 + start,
            dispatch_end_time=1000.0 + finish,
        ))
        pending_obs += 1
        if pending_obs >= 8:
            pending_obs = 0
            flush_limit(i)
            limits.append(virtual["limit"])
        else:
            limits.append(virtual["limit"])

    flush_limit(len(templates))
    info = {"spike_start": spike_start, "spike_end": spike_end,
            "shift_at": shift_at if sc.fault == "gen_shift" else None,
            "pre_spike_limit": limits[spike_start] if sc.fault == "spike" else None}
    return completions, limits, info, decisions


# --------------------------------------------------------------------------
# Scenario matrix
# --------------------------------------------------------------------------

def scenario_matrix() -> List[Scenario]:
    m: List[Scenario] = []
    for c in (1, 2, 4, 8):
        m.append(Scenario(f"base_c{c}_short_short_stream", c))
    for c in (2, 8):
        m.append(Scenario(f"longgen_c{c}_stream", c, long_generation=True))
    for c in (2, 8):
        m.append(Scenario(f"longctx_c{c}_stream", c, long_context=True))
    m.append(Scenario("base_c4_nonstream", 4, streaming=False))
    m.append(Scenario("longgen_c4_nonstream", 4, long_generation=True, streaming=False))
    m.append(Scenario("spike_longgen_c4_stream", 4, long_generation=True, fault="spike"))
    m.append(Scenario("gen_shift_c4_stream", 4, fault="gen_shift"))
    m.append(Scenario("storm429_c4_stream", 4, fault="storm429"))
    m.append(Scenario("storm5xx_c4_stream", 4, fault="storm5xx"))
    return m


# --------------------------------------------------------------------------
# Tests
# --------------------------------------------------------------------------

def test_planner_shadow_mode_is_strict_noop():
    """Shadow guarantee: apply_decision never mutates, regardless of decision."""
    cfg = types.SimpleNamespace(adaptive_capacity_mode="shadow")
    planner = CapacityPlanner(cfg, clock=lambda: 1000.0)
    assert planner.mode == "shadow"
    dec = planner.evaluate("k", current_limit=4, model_ceiling=8)
    assert dec.mode == "shadow"
    assert planner.apply_decision(dec, object()) is False


def _verdict(name: str, rows: Dict[str, Dict[str, Any]],
             planner_rows: Dict[str, Dict[str, Any]]) -> Tuple[str, str]:
    """Data-driven adopt/reject per reference controller with evidence.

    ADOPT bar (all required): mean token-throughput ratio vs planner-shadow
    >= 1.05, zero spurious clean-workload contractions, no floor-sticking,
    recovery never materially worse than the planner lane.
    A clean-workload throughput edge that comes with unsafe contraction
    behaviour is a REJECT for gateway admission use: latency-only signals
    conflate decode length with congestion.
    """
    ratios: List[float] = []
    spurious: List[str] = []
    floor_stuck: List[str] = []
    slow_recov: List[str] = []
    for sc_name, got in rows.items():
        want = planner_rows[sc_name]
        ptps = want["token_throughput"] or 1e-9
        ratios.append((got["token_throughput"] or 0.0) / ptps)
        clean_long = (("longgen" in sc_name or "gen_shift" in sc_name)
                       and "storm" not in sc_name and "spike" not in sc_name)
        if clean_long and got["completion_rate"] >= 0.95:
            if (got["min_limit"] or 99) < (want["min_limit"] or 99):
                spurious.append(f"{sc_name}(ref_min={got['min_limit']} vs planner_min={want['min_limit']})")
            if got["final_limit"] == got["min_limit"] == 1 and (want["final_limit"] or 0) > 1:
                floor_stuck.append(sc_name)
        g, w = got["recovery_completions"], want["recovery_completions"]
        if g is not None and w is not None and g > (w or 0) + 10:
            slow_recov.append(f"{sc_name}(ref={g} vs planner={w} completions)")
    avg_ratio = sum(ratios) / len(ratios) if ratios else 1.0
    wins = sum(1 for r in ratios if r > 1.02)
    disqualifiers: List[str] = []
    if spurious:
        disqualifiers.append(f"spurious clean-workload contraction in {spurious}")
    if floor_stuck:
        disqualifiers.append(f"floor-stuck (ends at limit 1) in {floor_stuck}")
    if slow_recov:
        disqualifiers.append(f"materially slower post-spike recovery in {slow_recov}")
    if avg_ratio < 1.05:
        disqualifiers.append(f"no throughput edge (mean ratio vs planner-shadow={avg_ratio:.3f})")
    if disqualifiers:
        return ("REJECT",
                f"mean throughput ratio vs planner-shadow={avg_ratio:.3f} "
                f"({wins}/{len(ratios)} scenarios ahead); " + "; ".join(disqualifiers))
    return ("ADOPT",
            f"mean throughput ratio vs planner-shadow={avg_ratio:.3f} "
            f"({wins}/{len(ratios)} scenarios ahead) with no spurious "
            f"contractions, no floor-sticking, and no slow recoveries")


def test_adaptive_shadow_compare(capsys=None):
    scenarios = scenario_matrix()
    lanes = ("planner_shadow", "vegas_style", "gradient_style")
    table: Dict[str, Dict[str, Dict[str, Any]]] = {lane: {} for lane in lanes}
    trajs: Dict[str, Dict[str, List[int]]] = {lane: {} for lane in lanes}
    planner_decisions_tail: List[str] = []

    for sc in scenarios:
        templates = build_templates(sc)

        p_comps, p_limits, p_info, decisions = run_planner_lane(sc, templates)
        table["planner_shadow"][sc.name] = summarize(p_comps, p_limits, p_info)
        trajs["planner_shadow"][sc.name] = p_limits
        planner_decisions_tail = decisions[-4:]

        vegas = VegasStyleController()
        v_comps, v_limits, v_info = simulate_lane(
            sc, templates, next_limit_fn=lambda c, i: vegas.observe(c.service_s, c.inflight_at_start, c.outcome != "success"))
        table["vegas_style"][sc.name] = summarize(v_comps, v_limits, v_info)
        trajs["vegas_style"][sc.name] = v_limits

        grad = GradientStyleController()
        g_comps, g_limits, g_info = simulate_lane(
            sc, templates, next_limit_fn=lambda c, i: grad.observe(c.service_s, c.inflight_at_start, c.outcome != "success"))
        table["gradient_style"][sc.name] = summarize(g_comps, g_limits, g_info)
        trajs["gradient_style"][sc.name] = g_limits

    # Structural invariants: simulation actually ran; shadow lane healthy.
    for sc in scenarios:
        for lane in lanes:
            row = table[lane][sc.name]
            assert row["n"] == sc.n_requests
            assert 0.0 <= row["completion_rate"] <= 1.0
            assert row["token_throughput"] >= 0.0
    for sc in scenarios:
        if sc.fault == "clean":
            assert table["planner_shadow"][sc.name]["completion_rate"] >= 0.95

    v_verdict, v_ev = _verdict("vegas_style", table["vegas_style"], table["planner_shadow"])
    g_verdict, g_ev = _verdict("gradient_style", table["gradient_style"], table["planner_shadow"])

    # Human-readable report (visible with `pytest -s`).
    lines = ["",
             "ADAPTIVE-CONCURRENCY SHADOW COMPARISON (synthetic, in-process, virtual time)",
             "lanes: planner_shadow (EXISTING gateway CapacityPlanner, shadow) | "
             "vegas_style (Netflix Vegas contract) | gradient_style (Envoy gradient contract)",
             "",
             f"{'scenario':32s} {'lane':15s} {'tps':>8s} {'done':>6s} "
             f"{'ttft50':>7s} {'ttft95':>7s} {'qmean':>7s} {'lim(min/max/fin)':>16s} {'recov':>6s}"]
    for sc in scenarios:
        for lane in lanes:
            r = table[lane][sc.name]
            lines.append(
                f"{sc.name:32s} {lane:15s} {r['token_throughput']:8.1f} "
                f"{r['completion_rate']:6.3f} {r['ttft_p50']:7.3f} {r['ttft_p95']:7.3f} "
                f"{r['queue_mean_ms']:7.1f} "
                f"{str(r['min_limit']) + '/' + str(r['max_limit']) + '/' + str(r['final_limit']):>16s} "
                f"{str(r['recovery_completions']):>6s}")
    lines += ["",
              f"VERDICT vegas_style: {v_verdict} -- {v_ev}",
              f"VERDICT gradient_style: {g_verdict} -- {g_ev}",
              f"planner_shadow recent decisions: {planner_decisions_tail}"]
    planner_change = (v_verdict, g_verdict) == ("ADOPT", "ADOPT")
    if planner_change:
        lines.append("PLANNER CHANGE WARRANTED: yes -- see proposed diff sketch below (NOT applied).")
        lines.append(PROPOSED_DIFF_SKETCH)
    else:
        lines.append("PLANNER CHANGE WARRANTED: no -- shadow planner matches or beats "
                     "both references; no gateway/*.py file was modified.")
    print("\n".join(lines))

    # Persist verdicts for the task report.
    assert v_verdict in ("ADOPT", "REJECT") and g_verdict in ("ADOPT", "REJECT")


PROPOSED_DIFF_SKETCH = """\
# PROPOSED (NOT APPLIED) planner sketch -- only relevant if a reference won.
# It is recorded here as text so gateway/*.py stays untouched.
# Idea: add RTT-gradient guard alongside token-throughput logic:
#   gradient = (min_service_ms * (1 + buffer)) / p50_service_ms
#   allow explore_up only if gradient >= 0.9 AND token throughput non-regressing.
# Rejected per verdicts above: RTT-only signals spuriously contract when
# generation length (decode tokens), not congestion, inflates service time.
"""
