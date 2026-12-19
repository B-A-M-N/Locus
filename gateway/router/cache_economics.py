"""Joint cache, latency, and cost routing economics + economic stickiness (LOC-R29-C).

Operates ONLY on candidates that have already passed authorization, capability,
context-limit, budget, and health filtering. Never reduces worst-case billing
or physical capacity reservations based on predicted cache discounts.
"""
from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from typing import Mapping, Sequence


@dataclass(frozen=True)
class TargetPerformanceEstimate:
    """Measured per-target latency/throughput estimate from existing telemetry (LOC-R32-002)."""

    queue_wait_seconds: float | None = None
    cold_prefill_tokens_per_second: float | None = None
    warm_prefill_tokens_per_second: float | None = None
    decode_tokens_per_second: float | None = None
    sample_count: int = 0
    observed_at: float = 0.0
    confidence: float = 0.0


class SessionMigrationHistory:
    """Bounded per-session migration history for hysteresis & anti-thrashing (LOC-R32-003)."""

    def __init__(self, *, max_sessions: int = 2048, cooldown_seconds: float = 30.0) -> None:
        self._max_sessions = max(16, int(max_sessions))
        self._cooldown_seconds = max(0.0, float(cooldown_seconds))
        self._history: dict[str, tuple[str, float, int]] = {}  # key -> (last_target, last_at, count)

    def record_migration(self, session_key: str, target_id: str, now_monotonic: float) -> None:
        prev = self._history.get(session_key)
        count = (prev[2] + 1) if prev is not None else 1
        if len(self._history) >= self._max_sessions and session_key not in self._history:
            oldest = min(self._history, key=lambda k: self._history[k][1])
            self._history.pop(oldest, None)
        self._history[session_key] = (target_id, float(now_monotonic), count)

    def in_cooldown(self, session_key: str, now_monotonic: float) -> bool:
        prev = self._history.get(session_key)
        if prev is None:
            return False
        return (float(now_monotonic) - prev[1]) < self._cooldown_seconds

    def recent_count(self, session_key: str) -> int:
        prev = self._history.get(session_key)
        return prev[2] if prev is not None else 0


@dataclass(frozen=True)
class CachePricingRates:
    """Per-token Decimal rates (USD/token) for one eligible destination."""

    input_per_token: Decimal
    cache_read_per_token: Decimal
    output_per_token: Decimal
    cache_write_per_token: Decimal = Decimal("0")


@dataclass(frozen=True)
class CacheOptimizationPolicy:
    """Operator-configurable cache optimization rollout mode and objective."""

    mode: str = "observe"  # "disabled" | "observe" | "advisory" | "active"
    objective: str = "balanced"  # "throughput" | "latency" | "economy" | "balanced"
    latency_weight: float = 1.0
    cost_weight: float = 1.0
    minimum_migration_benefit: float = 0.10  # 10% hysteresis threshold

    def __post_init__(self) -> None:
        if self.mode not in {"disabled", "observe", "advisory", "active"}:
            raise ValueError(f"invalid cache optimization mode: {self.mode!r}")
        if self.objective not in {"throughput", "latency", "economy", "balanced"}:
            raise ValueError(f"invalid cache optimization objective: {self.objective!r}")


@dataclass(frozen=True)
class CandidateOptimization:
    """Joint latency, workload, and economic projection for one eligible destination."""

    target_id: str
    expected_cache_read_tokens: float
    expected_cold_input_tokens: float
    expected_queue_seconds: float
    expected_prefill_seconds: float
    expected_decode_seconds: float
    expected_inference_cost: Decimal | None
    expected_future_migration_cost: Decimal | None
    evidence_confidence: float

    @property
    def expected_completion_seconds(self) -> float:
        return (
            max(0.0, self.expected_queue_seconds)
            + max(0.0, self.expected_prefill_seconds)
            + max(0.0, self.expected_decode_seconds)
        )


@dataclass(frozen=True)
class MigrationDecision:
    """Explicit economic-stickiness decision with hysteresis (LOC-R29-05 / C03)."""

    current_target: str
    proposed_target: str
    estimated_state_loss_tokens: int
    expected_latency_improvement_ms: float
    evidence_confidence: float
    authorized: bool
    migrate: bool
    reason: str


def compute_expected_inference_cost(
    *,
    input_tokens: int,
    expected_cache_read_tokens: float,
    expected_cache_write_tokens: float = 0.0,
    expected_output_tokens: int = 0,
    rates: CachePricingRates | None = None,
) -> Decimal | None:
    """Compute ``C = p_i(I - R - W) + p_r*R + p_w*W + p_o*O`` without inventing prices."""
    if rates is None:
        return None
    total_in = max(0.0, float(input_tokens))
    r_tok = max(0.0, min(total_in, float(expected_cache_read_tokens)))
    w_tok = max(0.0, min(total_in - r_tok, float(expected_cache_write_tokens)))
    cold_tok = max(0.0, total_in - r_tok - w_tok)
    out_tok = max(0.0, float(expected_output_tokens))

    return (
        Decimal(str(round(cold_tok, 4))) * rates.input_per_token
        + Decimal(str(round(r_tok, 4))) * rates.cache_read_per_token
        + Decimal(str(round(w_tok, 4))) * rates.cache_write_per_token
        + Decimal(str(round(out_tok, 4))) * rates.output_per_token
    )


def evaluate_candidate_optimization(
    *,
    target_id: str,
    input_tokens: int,
    expected_output_tokens: int,
    expected_reusable_tokens: float,
    evidence_confidence: float,
    queue_seconds: float = 0.0,
    prefill_tokens_per_second: float = 4000.0,
    warm_prefill_tokens_per_second: float | None = None,
    decode_tokens_per_second: float = 60.0,
    rates: CachePricingRates | None = None,
    cache_write_tokens: float = 0.0,
    future_migration_cost: Decimal | None = None,
    perf: TargetPerformanceEstimate | None = None,
) -> CandidateOptimization:
    """Compute expected cold+warm prefill, completion time, and cost for one destination (LOC-R32-002)."""
    total_in = max(0, int(input_tokens))
    cached = max(0.0, min(float(total_in), float(expected_reusable_tokens)))
    cold = max(0.0, float(total_in) - cached)
    eff_queue = (
        float(perf.queue_wait_seconds)
        if (perf is not None and perf.queue_wait_seconds is not None)
        else float(queue_seconds)
    )
    eff_cold_tps = (
        float(perf.cold_prefill_tokens_per_second)
        if (perf is not None and perf.cold_prefill_tokens_per_second is not None and perf.cold_prefill_tokens_per_second > 0)
        else float(prefill_tokens_per_second)
    )
    eff_warm_tps = (
        float(perf.warm_prefill_tokens_per_second)
        if (perf is not None and perf.warm_prefill_tokens_per_second is not None and perf.warm_prefill_tokens_per_second > 0)
        else (
            float(warm_prefill_tokens_per_second)
            if (warm_prefill_tokens_per_second is not None and warm_prefill_tokens_per_second > 0)
            else None
        )
    )
    eff_decode_tps = (
        float(perf.decode_tokens_per_second)
        if (perf is not None and perf.decode_tokens_per_second is not None and perf.decode_tokens_per_second > 0)
        else float(decode_tokens_per_second)
    )
    cold_prefill_s = cold / max(1.0, eff_cold_tps)
    warm_prefill_s = (cached / max(1.0, eff_warm_tps)) if eff_warm_tps is not None else 0.0
    prefill_s = cold_prefill_s + warm_prefill_s
    decode_s = max(0.0, float(expected_output_tokens)) / max(1.0, eff_decode_tps)
    cost = compute_expected_inference_cost(
        input_tokens=total_in,
        expected_cache_read_tokens=cached,
        expected_cache_write_tokens=cache_write_tokens,
        expected_output_tokens=expected_output_tokens,
        rates=rates,
    )
    return CandidateOptimization(
        target_id=target_id,
        expected_cache_read_tokens=round(cached, 2),
        expected_cold_input_tokens=round(cold, 2),
        expected_queue_seconds=round(max(0.0, eff_queue), 4),
        expected_prefill_seconds=round(prefill_s, 4),
        expected_decode_seconds=round(decode_s, 4),
        expected_inference_cost=cost,
        expected_future_migration_cost=future_migration_cost,
        evidence_confidence=round(max(0.0, min(1.0, float(evidence_confidence))), 4),
    )


def score_candidate(
    cand: CandidateOptimization,
    *,
    policy: CacheOptimizationPolicy,
    ref_latency_s: float,
    ref_cost_usd: float | None,
) -> float:
    """Compute dimensionless lower-is-better score without double-counting prefill."""
    norm_latency = cand.expected_completion_seconds / max(0.001, ref_latency_s)
    if policy.objective == "latency":
        return norm_latency
    if policy.objective == "throughput":
        # Favor lower cold-prefill + queue burden (higher sustainable completed work).
        return norm_latency + (cand.expected_cold_input_tokens / 100_000.0) * 0.25

    total_cost = None
    if cand.expected_inference_cost is not None:
        total_cost = float(cand.expected_inference_cost)
        if cand.expected_future_migration_cost is not None:
            total_cost += float(cand.expected_future_migration_cost)

    if total_cost is None or ref_cost_usd is None or ref_cost_usd <= 0.0:
        # Unpriced / free routes: fall back cleanly to latency/work without inventing prices.
        return norm_latency

    norm_cost = total_cost / ref_cost_usd
    if policy.objective == "economy":
        return norm_cost
    # Balanced objective: normalized combination of latency and cost.
    return (policy.latency_weight * norm_latency) + (policy.cost_weight * norm_cost)


def rank_eligible_candidates(
    candidates: Sequence[CandidateOptimization],
    *,
    policy: CacheOptimizationPolicy,
) -> list[CandidateOptimization]:
    """Rank already-authorized, healthy, compatible candidates by objective."""
    if len(candidates) <= 1:
        return list(candidates)
    ref_latency = max(0.001, max(c.expected_completion_seconds for c in candidates))
    priced = [
        float(c.expected_inference_cost) + float(c.expected_future_migration_cost or 0)
        for c in candidates
        if c.expected_inference_cost is not None
    ]
    ref_cost = max(priced) if priced else None
    return sorted(
        candidates,
        key=lambda c: (
            score_candidate(c, policy=policy, ref_latency_s=ref_latency, ref_cost_usd=ref_cost),
            c.expected_completion_seconds,
            c.target_id,
        ),
    )


def evaluate_migration_decision(
    *,
    current: CandidateOptimization | None,
    proposed: CandidateOptimization,
    current_target_eligible: bool,
    policy: CacheOptimizationPolicy,
    authorized: bool = True,
) -> MigrationDecision:
    """Decide whether to retain warm affinity or migrate to an eligible alternative."""
    if not authorized:
        return MigrationDecision(
            current_target=current.target_id if current else "",
            proposed_target=proposed.target_id,
            estimated_state_loss_tokens=0,
            expected_latency_improvement_ms=0.0,
            evidence_confidence=proposed.evidence_confidence,
            authorized=False,
            migrate=False,
            reason="proposed destination is not authorized",
        )

    if current is None or not current_target_eligible:
        return MigrationDecision(
            current_target=current.target_id if current else "",
            proposed_target=proposed.target_id,
            estimated_state_loss_tokens=int(current.expected_cache_read_tokens) if current else 0,
            expected_latency_improvement_ms=0.0,
            evidence_confidence=proposed.evidence_confidence,
            authorized=True,
            migrate=True,
            reason="current destination unavailable or ineligible",
        )

    if current.target_id == proposed.target_id:
        return MigrationDecision(
            current_target=current.target_id,
            proposed_target=proposed.target_id,
            estimated_state_loss_tokens=0,
            expected_latency_improvement_ms=0.0,
            evidence_confidence=current.evidence_confidence,
            authorized=True,
            migrate=False,
            reason="current warm destination remains optimal",
        )

    ref_lat = max(0.001, current.expected_completion_seconds, proposed.expected_completion_seconds)
    priced = [
        float(c.expected_inference_cost) + float(c.expected_future_migration_cost or 0)
        for c in (current, proposed)
        if c.expected_inference_cost is not None
    ]
    ref_cost = max(priced) if priced else None
    cur_score = score_candidate(current, policy=policy, ref_latency_s=ref_lat, ref_cost_usd=ref_cost)
    prop_score = score_candidate(proposed, policy=policy, ref_latency_s=ref_lat, ref_cost_usd=ref_cost)
    improvement_ratio = (cur_score - prop_score) / max(1e-6, cur_score)
    latency_diff_ms = (current.expected_completion_seconds - proposed.expected_completion_seconds) * 1000.0
    state_loss = max(0, int(current.expected_cache_read_tokens - proposed.expected_cache_read_tokens))

    if improvement_ratio > policy.minimum_migration_benefit:
        return MigrationDecision(
            current_target=current.target_id,
            proposed_target=proposed.target_id,
            estimated_state_loss_tokens=state_loss,
            expected_latency_improvement_ms=round(latency_diff_ms, 2),
            evidence_confidence=current.evidence_confidence,
            authorized=True,
            migrate=True,
            reason=(
                f"alternative improves objective by {improvement_ratio:.1%} "
                f"(exceeds hysteresis threshold {policy.minimum_migration_benefit:.1%})"
            ),
        )

    return MigrationDecision(
        current_target=current.target_id,
        proposed_target=proposed.target_id,
        estimated_state_loss_tokens=state_loss,
        expected_latency_improvement_ms=round(latency_diff_ms, 2),
        evidence_confidence=current.evidence_confidence,
        authorized=True,
        migrate=False,
        reason=(
            f"retaining warm destination: improvement {improvement_ratio:.1%} "
            f"below hysteresis threshold {policy.minimum_migration_benefit:.1%}"
        ),
    )


__all__ = [
    "CacheOptimizationPolicy",
    "CachePricingRates",
    "CandidateOptimization",
    "MigrationDecision",
    "SessionMigrationHistory",
    "TargetPerformanceEstimate",
    "compute_expected_inference_cost",
    "evaluate_candidate_optimization",
    "evaluate_migration_decision",
    "rank_eligible_candidates",
    "score_candidate",
]
