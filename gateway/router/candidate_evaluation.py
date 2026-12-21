"""Ordered eligibility checks for one router candidate."""

from __future__ import annotations

import math
from typing import Any, Callable, FrozenSet, Optional, Sequence

from gateway.router.rejections import (
    REJECT_BUDGET,
    REJECT_CAPABILITY,
    REJECT_CONTEXT,
    REJECT_HEALTH,
    REJECT_PERMISSION,
    Rejection,
)


def _finite_nonnegative_amount(value: Any) -> Optional[float]:
    """Parse a cost amount strictly: numeric or numeric string, finite, >= 0.

    Booleans, NaN, infinity, negatives, and non-numeric values are rejected.
    """
    if isinstance(value, bool) or isinstance(value, (bytes, bytearray)):
        return None
    if isinstance(value, (int, float)):
        amount = float(value)
    elif isinstance(value, str):
        try:
            amount = float(value.strip())
        except ValueError:
            return None
    else:
        return None
    if not math.isfinite(amount) or amount < 0:
        return None
    return amount


def evaluate_candidate(
    *,
    spec: Any,
    target: Any,
    policy: Any,
    permissions: Any,
    permissions_allow: Callable[[Any, Any], bool],
    required_features: Sequence[str],
    context_tokens: Optional[int],
    max_cost: Optional[float],
    adapter_features_for: Callable[[str, str], FrozenSet[str]] | None = None,
) -> Optional[Rejection]:
    """Return the first failed eligibility stage, preserving router order."""
    if not permissions_allow(permissions, spec):
        return Rejection(
            model_id=spec.model_id,
            provider=spec.provider,
            account=spec.account,
            reason=REJECT_PERMISSION,
            detail=(
                f"principal not scoped for provider={spec.provider!r} "
                f"account={spec.account!r} model={spec.model_id!r}"
            ),
        )

    if adapter_features_for is None:
        missing = [
            feature
            for feature in policy.required_features
            if not spec.capabilities.has_feature(feature)
        ]
        missing += [
            feature
            for feature in required_features
            if not spec.capabilities.has_feature(feature) and feature not in missing
        ]
    else:
        def _satisfied(feature: str) -> bool:
            status = spec.capabilities.support_status(feature)
            if status == "supported":
                return True
            if status == "unsupported":
                return False
            try:
                provided = adapter_features_for(
                    spec.provider,
                    getattr(target, "environment", "") or "",
                )
            except Exception:
                return False
            try:
                return feature in provided
            except TypeError:
                return False

        missing = [
            feature
            for feature in policy.required_features
            if not _satisfied(feature)
        ]
        missing += [
            feature
            for feature in required_features
            if not _satisfied(feature) and feature not in missing
        ]
    if missing:
        return Rejection(
            model_id=spec.model_id,
            provider=spec.provider,
            account=spec.account,
            reason=REJECT_CAPABILITY,
            detail=f"target lacks required features: {sorted(missing)}",
        )

    if not spec.capabilities.supports_context(context_tokens):
        return Rejection(
            model_id=spec.model_id,
            provider=spec.provider,
            account=spec.account,
            reason=REJECT_CONTEXT,
            detail=(
                f"required context {context_tokens} exceeds "
                f"target window {spec.capabilities.context_window}"
            ),
        )
    # Direct comparison: the request need exceeds the policy window.
    # (The previous form reused supports_context with the operands
    # swapped, rejecting small requests under a large window while
    # passing oversized ones. None on either side means no constraint.)
    if (
        policy.context_tokens is not None
        and context_tokens is not None
        and context_tokens > policy.context_tokens
    ):
        return Rejection(
            model_id=spec.model_id,
            provider=spec.provider,
            account=spec.account,
            reason=REJECT_CONTEXT,
            detail=(
                f"required context {context_tokens} exceeds "
                f"policy window {policy.context_tokens}"
            ),
        )

    # Cost-budget enforcement (LOC-R35 finding 09). A policy cap is HARD:
    # the applicable ceiling is the strictest of the policy cap, any target
    # metadata cap, and the request limit. Under a hard policy cap, a
    # missing, malformed, or non-finite cost estimate makes the candidate
    # ineligible; the estimate must be parsed, never trusted. Without a
    # policy cap, metadata stays advisory and the prior behavior holds.
    # Invalid PRESENT caps are a configuration/contract error, not "no
    # limit" (review finding: direct Python calls with NaN policy or
    # request caps still admitted the candidate). Absence (None) means no
    # constraint; a present value that does not parse to a finite
    # non-negative amount must be REJECTED before the strictest cap is
    # selected — otherwise NaN silently poisons min() comparisons or
    # disables the budget.
    for cap_label, cap_value in (
        ("policy max_cost_budget", getattr(policy, "max_cost_budget", None)),
        ("request max_cost", max_cost),
    ):
        if cap_value is not None and _finite_nonnegative_amount(cap_value) is None:
            return Rejection(
                model_id=spec.model_id,
                provider=spec.provider,
                account=spec.account,
                reason=REJECT_BUDGET,
                detail=f"invalid {cap_label} {cap_value!r}: must be a finite non-negative amount",
            )
    policy_cap = _finite_nonnegative_amount(policy.max_cost_budget)
    hard_cap = policy.max_cost_budget is not None
    meta_cap_raw = spec.capabilities.metadata.get("max_cost_budget")
    meta_cap = _finite_nonnegative_amount(meta_cap_raw)
    if hard_cap and meta_cap_raw is not None and meta_cap is None:
        # Malformed metadata cap under a hard policy cannot widen the limit.
        return Rejection(
            model_id=spec.model_id,
            provider=spec.provider,
            account=spec.account,
            reason=REJECT_BUDGET,
            detail=f"malformed target max_cost_budget {meta_cap_raw!r} under hard policy cap",
        )
    applicable_caps = [cap for cap in (policy_cap, meta_cap) if cap is not None]
    effective_budget = min(applicable_caps) if applicable_caps else None
    target_cost_raw = spec.capabilities.metadata.get("cost")
    target_cost = _finite_nonnegative_amount(target_cost_raw)
    if hard_cap and target_cost_raw is not None and target_cost is None:
        return Rejection(
            model_id=spec.model_id,
            provider=spec.provider,
            account=spec.account,
            reason=REJECT_BUDGET,
            detail=f"malformed target cost estimate {target_cost_raw!r} under hard policy cap",
        )
    if hard_cap and target_cost is None:
        return Rejection(
            model_id=spec.model_id,
            provider=spec.provider,
            account=spec.account,
            reason=REJECT_BUDGET,
            detail="missing target cost estimate under hard policy cap",
        )
    if target_cost is not None:
        if effective_budget is not None and target_cost > effective_budget:
            return Rejection(
                model_id=spec.model_id,
                provider=spec.provider,
                account=spec.account,
                reason=REJECT_BUDGET,
                detail=f"target cost {target_cost} exceeds budget {effective_budget}",
            )
        if max_cost is not None and target_cost > max_cost:
            return Rejection(
                model_id=spec.model_id,
                provider=spec.provider,
                account=spec.account,
                reason=REJECT_BUDGET,
                detail=f"target cost {target_cost} exceeds request limit {max_cost}",
            )

    if (
        max_cost is not None
        and effective_budget is not None
        and max_cost > effective_budget
    ):
        return Rejection(
            model_id=spec.model_id,
            provider=spec.provider,
            account=spec.account,
            reason=REJECT_BUDGET,
            detail=f"cost {max_cost} exceeds budget {effective_budget}",
        )

    if not policy.is_healthy(target):
        return Rejection(
            model_id=spec.model_id,
            provider=spec.provider,
            account=spec.account,
            reason=REJECT_HEALTH,
            detail="target reported unhealthy",
        )
    return None
