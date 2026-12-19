"""Model-specific adaptive operating envelopes and signal separation (LOC-R27).

Extends the existing ``CapacityPlanner`` decision owner with:
- Typed provider/account/model operating envelopes (``AdaptiveTargetProfile``).
- Signal separation distinguishing provider 429s, local admission 429s,
  transport failures, provider outages, client cancellations, cache hits,
  model-specific TTFT expectations, and decode throughput.
- Conservative AIMD transitions with hysteresis, cooldown, minimum evidence,
  operator override precedence, and account-wide cap reconciliation.
"""
from __future__ import annotations

from dataclasses import dataclass
import math
from typing import Mapping


@dataclass(frozen=True)
class AdaptiveTargetProfile:
    """Operator-approved operating envelope for one (provider, account, model)."""

    provider: str
    account: str
    model: str
    minimum_concurrency: int
    maximum_concurrency: int
    increase_step: int = 1
    decrease_factor: float = 0.5
    minimum_samples: int = 6
    evaluation_window_seconds: float = 60.0
    recovery_cooldown_seconds: float = 15.0
    expected_ttft_ms: float | None = None

    def __post_init__(self) -> None:
        if not self.provider or not self.account or not self.model:
            raise ValueError("provider, account, and model are required")
        if self.minimum_concurrency < 1:
            raise ValueError("minimum_concurrency must be >= 1")
        if self.maximum_concurrency < self.minimum_concurrency:
            raise ValueError("maximum_concurrency must be >= minimum_concurrency")
        if self.increase_step < 1:
            raise ValueError("increase_step must be >= 1")
        if not (0.0 < self.decrease_factor < 1.0):
            raise ValueError("decrease_factor must be strictly between 0 and 1")
        if self.minimum_samples < 1:
            raise ValueError("minimum_samples must be >= 1")
        if self.evaluation_window_seconds <= 0 or self.recovery_cooldown_seconds < 0:
            raise ValueError("window/cooldown durations must be valid")


@dataclass(frozen=True)
class WorkloadPressure:
    """Cache-aware prefill and decode workload pressure (LOC-R29-G01).

    Allows the adaptive planner to distinguish a 200K-token cold-prefill
    request from a 196K-cached / 4K-uncached warm request without creating a
    second token-weighted admission authority outside concurrencyd.
    """

    active_requests: int
    queued_requests: int
    estimated_pending_cold_tokens: int
    observed_prefill_tokens_per_second: float | None = None
    observed_decode_tokens_per_second: float | None = None
    prediction_confidence: float = 0.0

    def estimated_prefill_backlog_seconds(self, default_prefill_tps: float = 4000.0) -> float:
        tps = (
            self.observed_prefill_tokens_per_second
            if (self.observed_prefill_tokens_per_second is not None and self.observed_prefill_tokens_per_second > 0)
            else default_prefill_tps
        )
        return round(max(0, int(self.estimated_pending_cold_tokens)) / max(1.0, float(tps)), 4)

    def workload_class(self) -> str:
        per_req_cold = self.estimated_pending_cold_tokens / max(1, self.active_requests)
        if per_req_cold >= 32_000:
            return "cold_prefill_heavy"
        if per_req_cold <= 4_000 and self.active_requests > 0:
            return "warm_cache_heavy"
        if (
            self.observed_decode_tokens_per_second is not None
            and self.observed_decode_tokens_per_second > 0
            and self.observed_decode_tokens_per_second < 25.0
        ):
            return "decode_heavy"
        return "balanced"


@dataclass(frozen=True)
class AdaptiveSignalSummary:
    """Separated telemetry signals for one adaptive evaluation window."""

    sample_count: int
    admission_wait_p95_ms: float = 0.0
    provider_429_rate: float = 0.0
    local_429_rate: float = 0.0
    ttft_p95_ms: float = 0.0
    decode_tps_avg: float = 0.0
    transport_failure_rate: float = 0.0
    provider_outage_rate: float = 0.0
    client_cancellation_rate: float = 0.0
    cache_hit_rate: float = 0.0


@dataclass(frozen=True)
class AdaptiveTransitionDecision:
    """Bounded AIMD recommendation produced for one target profile."""

    current_limit: int
    proposed_limit: int
    action: str  # "hold" | "contract" | "increase" | "override_pinned"
    reason: str
    provider_pressure: bool = False
    healthy_throughput: bool = False


def evaluate_profile_transition(
    profile: AdaptiveTargetProfile,
    signals: AdaptiveSignalSummary,
    *,
    current_limit: int,
    seconds_since_last_change: float,
    operator_override_cap: int | None = None,
    provider_429_threshold: float = 0.05,
    outage_threshold: float = 0.20,
) -> AdaptiveTransitionDecision:
    """Evaluate a conservative AIMD transition for one model/account profile.

    Key invariants (LOC-R27-03, R27-04):
    - Operator override retains strict precedence.
    - Local 429s, client cancellations, and isolated transport errors do NOT
      masquerade as sustained provider rate-limit pressure.
    - Slow reasoning models are judged against ``profile.expected_ttft_ms``
      (when configured) rather than a global small-model latency threshold.
    """
    bounded_current = max(
        profile.minimum_concurrency,
        min(profile.maximum_concurrency, int(current_limit)),
    )

    if operator_override_cap is not None:
        pinned = max(1, int(operator_override_cap))
        return AdaptiveTransitionDecision(
            current_limit=bounded_current,
            proposed_limit=pinned,
            action="override_pinned",
            reason="operator override retains precedence over adaptive transitions",
        )

    if signals.sample_count < profile.minimum_samples:
        return AdaptiveTransitionDecision(
            current_limit=bounded_current,
            proposed_limit=bounded_current,
            action="hold",
            reason=f"insufficient samples ({signals.sample_count} < {profile.minimum_samples})",
        )

    # Separate sustained provider pressure from local 429s, transport errors,
    # and client cancellations.
    ttft_overloaded = (
        profile.expected_ttft_ms is not None
        and profile.expected_ttft_ms > 0
        and signals.ttft_p95_ms > (profile.expected_ttft_ms * 2.5)
    )
    sustained_provider_pressure = (
        signals.provider_429_rate >= provider_429_threshold
        or signals.provider_outage_rate >= outage_threshold
        or ttft_overloaded
    )

    if sustained_provider_pressure:
        proposed = max(
            profile.minimum_concurrency,
            int(math.floor(bounded_current * profile.decrease_factor)),
        )
        action = "contract" if proposed < bounded_current else "hold"
        return AdaptiveTransitionDecision(
            current_limit=bounded_current,
            proposed_limit=proposed,
            action=action,
            reason=(
                "sustained provider pressure detected "
                f"(provider_429={signals.provider_429_rate:.3f}, "
                f"outage={signals.provider_outage_rate:.3f}, "
                f"ttft_overloaded={ttft_overloaded})"
            ),
            provider_pressure=True,
            healthy_throughput=False,
        )

    # Transport failures alone do not expand concurrency, nor do they trigger
    # multiplicative contraction like provider 429s.
    if signals.transport_failure_rate >= 0.10:
        return AdaptiveTransitionDecision(
            current_limit=bounded_current,
            proposed_limit=bounded_current,
            action="hold",
            reason=(
                f"transport failures ({signals.transport_failure_rate:.3f}) "
                "hold concurrency steady without misclassifying as provider 429"
            ),
        )

    # Cooldown / hysteresis prevents oscillation on recovery.
    if seconds_since_last_change < profile.recovery_cooldown_seconds:
        return AdaptiveTransitionDecision(
            current_limit=bounded_current,
            proposed_limit=bounded_current,
            action="hold",
            reason=(
                f"recovery cooldown active ({seconds_since_last_change:.1f}s "
                f"< {profile.recovery_cooldown_seconds:.1f}s)"
            ),
        )

    sustained_healthy = (
        signals.provider_429_rate == 0.0
        and signals.provider_outage_rate == 0.0
        and signals.decode_tps_avg > 0.0
    )
    if sustained_healthy and bounded_current < profile.maximum_concurrency:
        proposed = min(
            profile.maximum_concurrency,
            bounded_current + profile.increase_step,
        )
        return AdaptiveTransitionDecision(
            current_limit=bounded_current,
            proposed_limit=proposed,
            action="increase",
            reason="sustained healthy throughput with sufficient samples",
            provider_pressure=False,
            healthy_throughput=True,
        )

    return AdaptiveTransitionDecision(
        current_limit=bounded_current,
        proposed_limit=bounded_current,
        action="hold",
        reason="operating within stable envelope",
        healthy_throughput=sustained_healthy,
    )


def reconcile_account_allocations(
    proposed_by_target: Mapping[str, int],
    *,
    account_cap: int,
    minimum_by_target: Mapping[str, int] | None = None,
) -> dict[str, int]:
    """Reconcile per-model proposals so their sum never exceeds ``account_cap``.

    Prevents N models sharing one upstream account from independently expanding
    beyond the account's approved physical concurrency ceiling.
    """
    cap = max(1, int(account_cap))
    mins = {k: max(1, int(v)) for k, v in (minimum_by_target or {}).items()}
    alloc = {k: max(mins.get(k, 1), int(v)) for k, v in proposed_by_target.items()}
    total = sum(alloc.values())
    if total <= cap or not alloc:
        return alloc

    # Proportionally scale down excess above minimums, then trim highest targets.
    ordered_keys = sorted(alloc.keys(), key=lambda k: (-alloc[k], k))
    while sum(alloc.values()) > cap:
        reduced = False
        for k in ordered_keys:
            if sum(alloc.values()) <= cap:
                break
            floor_k = mins.get(k, 1)
            if alloc[k] > floor_k:
                alloc[k] -= 1
                reduced = True
        if not reduced:
            # Even sum of minimums exceeds account_cap; cap deterministically.
            for k in ordered_keys:
                if sum(alloc.values()) <= cap:
                    break
                if alloc[k] > 1:
                    alloc[k] -= 1
            break
    return alloc


__all__ = [
    "AdaptiveSignalSummary",
    "AdaptiveTargetProfile",
    "AdaptiveTransitionDecision",
    "WorkloadPressure",
    "evaluate_profile_transition",
    "reconcile_account_allocations",
]
