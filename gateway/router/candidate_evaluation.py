"""Ordered eligibility checks for one router candidate."""

from __future__ import annotations

from typing import Any, Callable, FrozenSet, Optional, Sequence

from gateway.router.rejections import (
    REJECT_BUDGET,
    REJECT_CAPABILITY,
    REJECT_CONTEXT,
    REJECT_HEALTH,
    REJECT_PERMISSION,
    Rejection,
)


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

    effective_budget = spec.capabilities.metadata.get(
        "max_cost_budget", policy.max_cost_budget
    )
    target_cost = spec.capabilities.metadata.get("cost")
    if target_cost is not None:
        try:
            target_cost = float(target_cost)
        except (ValueError, TypeError):
            target_cost = None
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
