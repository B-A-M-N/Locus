"""Predictive cache-aware compaction economics and advice (LOC-R29-E).

Returns explicit ``CompactionAdvice`` comparing ``C_keep`` vs ``C_compact``
while enforcing hard context-window safety (next turn input + reserved output).
Never automatically rewrites client conversation history.
"""
from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from enum import Enum

from gateway.router.cache_economics import CachePricingRates


class CompactionAction(str, Enum):
    RETAIN = "retain"
    COMPACT_SOFT = "compact_soft"
    COMPACT_REQUIRED = "compact_required"
    INSUFFICIENT_EVIDENCE = "insufficient_evidence"


@dataclass(frozen=True)
class ContextForecast:
    """Forecast inputs for comparing keep-cache vs compact-and-rebuild economics."""

    current_tokens: int
    context_limit: int
    expected_next_turn_growth: float
    expected_remaining_turns: float
    expected_cache_survival: float
    estimated_compacted_tokens: int
    reserved_output_tokens: int = 2048
    hard_utilization_threshold: float = 0.90


@dataclass(frozen=True)
class CompactionAdvice:
    """Advisory compaction recommendation for a cooperative client."""

    action: CompactionAction
    keep_expected_cost_usd: Decimal | None
    compact_expected_cost_usd: Decimal | None
    expected_savings_usd: Decimal | None
    context_safety_required: bool
    reason: str


def evaluate_compaction_advice(
    forecast: ContextForecast,
    *,
    rates: CachePricingRates | None = None,
    compaction_operation_cost_usd: Decimal = Decimal("0"),
    expected_output_tokens_per_turn: int = 300,
    minimum_economic_savings_ratio: float = 0.05,
) -> CompactionAdvice:
    """Evaluate keep vs compact economics with hard context-safety protection."""
    if forecast.context_limit <= 0 or forecast.current_tokens < 0:
        return CompactionAdvice(
            action=CompactionAction.INSUFFICIENT_EVIDENCE,
            keep_expected_cost_usd=None,
            compact_expected_cost_usd=None,
            expected_savings_usd=None,
            context_safety_required=False,
            reason="invalid context_limit or current_tokens",
        )

    projected_next = (
        float(forecast.current_tokens)
        + max(0.0, float(forecast.expected_next_turn_growth))
        + max(0, int(forecast.reserved_output_tokens))
    )
    utilization = projected_next / float(forecast.context_limit)
    if projected_next >= forecast.context_limit or utilization >= forecast.hard_utilization_threshold:
        return CompactionAdvice(
            action=CompactionAction.COMPACT_REQUIRED,
            keep_expected_cost_usd=None,
            compact_expected_cost_usd=None,
            expected_savings_usd=None,
            context_safety_required=True,
            reason=(
                f"projected next turn ({int(projected_next)} tokens, {utilization:.1%}) "
                f"meets or exceeds safety threshold ({forecast.hard_utilization_threshold:.0%})"
            ),
        )

    turns = max(0, int(round(forecast.expected_remaining_turns)))
    if rates is None or turns < 1:
        return CompactionAdvice(
            action=CompactionAction.INSUFFICIENT_EVIDENCE,
            keep_expected_cost_usd=None,
            compact_expected_cost_usd=None,
            expected_savings_usd=None,
            context_safety_required=False,
            reason="pricing rates or remaining-turn forecast unavailable",
        )

    surv = max(0.0, min(1.0, float(forecast.expected_cache_survival)))
    growth = max(0.0, float(forecast.expected_next_turn_growth))
    out_cost_per_turn = Decimal(max(0, int(expected_output_tokens_per_turn))) * rates.output_per_token

    # C_keep: existing context starts warm (weighted by expected_cache_survival) and grows each turn.
    keep_cost = Decimal("0")
    cur_keep = float(forecast.current_tokens)
    for _k in range(turns):
        cached = cur_keep * surv
        uncached = (cur_keep - cached) + growth
        keep_cost += (
            Decimal(str(round(cached, 2))) * rates.cache_read_per_token
            + Decimal(str(round(uncached, 2))) * rates.input_per_token
            + out_cost_per_turn
        )
        cur_keep += growth

    # C_compact: compaction operation + cold rebuild on turn 1 + smaller cached reads on turns 2..N.
    compact_cost = compaction_operation_cost_usd
    cur_comp = float(max(0, int(forecast.estimated_compacted_tokens)))
    for k in range(turns):
        if k == 0:
            # First turn after compaction rebuilds the prefix cold (+ optional cache write).
            rebuild = cur_comp + growth
            compact_cost += (
                Decimal(str(round(rebuild, 2))) * rates.input_per_token
                + Decimal(str(round(cur_comp, 2))) * rates.cache_write_per_token
                + out_cost_per_turn
            )
        else:
            cached = cur_comp * surv
            uncached = (cur_comp - cached) + growth
            compact_cost += (
                Decimal(str(round(cached, 2))) * rates.cache_read_per_token
                + Decimal(str(round(uncached, 2))) * rates.input_per_token
                + out_cost_per_turn
            )
        cur_comp += growth

    savings = keep_cost - compact_cost
    savings_ratio = float(savings / keep_cost) if keep_cost > 0 else 0.0
    if savings > 0 and savings_ratio >= minimum_economic_savings_ratio:
        return CompactionAdvice(
            action=CompactionAction.COMPACT_SOFT,
            keep_expected_cost_usd=keep_cost.quantize(Decimal("0.000001")),
            compact_expected_cost_usd=compact_cost.quantize(Decimal("0.000001")),
            expected_savings_usd=savings.quantize(Decimal("0.000001")),
            context_safety_required=False,
            reason=(
                f"compaction saves {savings_ratio:.1%} over {turns} expected turns "
                f"(keep=${keep_cost:.4f} vs compact=${compact_cost:.4f})"
            ),
        )

    return CompactionAdvice(
        action=CompactionAction.RETAIN,
        keep_expected_cost_usd=keep_cost.quantize(Decimal("0.000001")),
        compact_expected_cost_usd=compact_cost.quantize(Decimal("0.000001")),
        expected_savings_usd=savings.quantize(Decimal("0.000001")),
        context_safety_required=False,
        reason=(
            f"preserving existing warm cache is economically favorable "
            f"(keep=${keep_cost:.4f} vs compact=${compact_cost:.4f})"
        ),
    )


__all__ = [
    "CompactionAction",
    "CompactionAdvice",
    "ContextForecast",
    "evaluate_compaction_advice",
]
