"""CONSERVATIVE fallback (Phase 3b: routing).

Audit rule: "an explicit model request should not silently turn into a
different model with different reasoning, tool-use, price or data-handling
properties... returning a clear failure is preferable to an undetected model
substitution."

Rules enforced here:
  * fallback only to targets explicitly declared as permitted fallbacks
    (``RoutingPolicy.permitted_fallbacks``);
  * when the client named an EXPLICIT model (not an alias), falling back to a
    DIFFERENT model is forbidden by default — the primary error is re-raised;
  * a declared ``equivalent_group`` / ``model_family`` on the specs is the only
    mechanism by which substitution is allowed;
  * the decision records whether the served model differs from the requested
    one (``FallbackDecision.substituted``).
"""

from __future__ import annotations

import dataclasses
from dataclasses import dataclass
from typing import Any, List, Optional, Sequence

from gateway.models.aliases import AliasTable
from gateway.models.registry import ModelRegistry
from gateway.router.errors import NotPermittedError, RoutingError, UnknownRequestModelError
from gateway.router.policy import RouteTarget, RoutingPolicy

__all__ = ["FallbackDecision", "FallbackDeniedError", "conservative_fallback"]


class FallbackDeniedError(RoutingError):
    """Fallback to a different explicit model is forbidden and was refused."""


@dataclass(frozen=True)
class FallbackDecision:
    """Record of a conservative fallback event."""

    requested_model: str
    served_model: str
    target: RouteTarget
    substituted: bool
    basis: str  # "equivalent_group" | "declared_fallback"
    declared_fallbacks: tuple = ()

    def as_dict(self) -> dict:
        return {
            "requested_model": self.requested_model,
            "served_model": self.served_model,
            "target": self.target.as_dict(),
            "substituted": self.substituted,
            "basis": self.basis,
            "declared_fallbacks": list(self.declared_fallbacks),
        }


def _is_equivalent(spec_a, spec_b) -> bool:
    if not spec_a or not spec_b:
        return False
    group_a = spec_a.equivalent_group or spec_a.model_family
    group_b = spec_b.equivalent_group or spec_b.model_family
    return bool(group_a) and group_a == group_b


def conservative_fallback(
    *,
    router: Any,
    requested_model: str,
    primary_error: RoutingError,
    permissions=None,
    required_features: Sequence[str] = (),
    context_tokens: Optional[int] = None,
    max_cost: Optional[float] = None,
) -> Optional[FallbackDecision]:
    """Attempt a conservative fallback after ``primary_error``.

    Returns a :class:`FallbackDecision` when a permitted, equivalent fallback
    exists and is eligible; otherwise re-raises the primary error (or
    :class:`FallbackDeniedError` when an explicit-model substitution was
    attempted but forbidden).
    """
    registry: ModelRegistry = router._registry
    policy: RoutingPolicy = router._policy
    aliases: AliasTable = router._aliases

    is_alias = aliases.has(requested_model)
    try:
        requested_spec = registry.get(
            requested_model if not is_alias else aliases.resolve(requested_model, registry.has)
        )
    except Exception:
        requested_spec = None

    # Declared fallbacks come from the requested target's own entry.
    anchor_id = requested_spec.model_id if requested_spec else requested_model
    declared = policy.fallbacks_for(anchor_id)

    # A principal-scoped view of eligibility: delegate the full filter chain
    # to the router's resolve() for each declared fallback candidate.
    allowed_specs = []
    for candidate in declared:
        try:
            spec = registry.get(candidate)
        except Exception:
            continue
        allowed_specs.append(spec)

    if not allowed_specs:
        if not is_alias and declared:
            # An explicit model was named and the only declared fallbacks are
            # not equivalent — substitution is forbidden by default.
            non_equivalent = [
                s.model_id
                for s in allowed_specs
                if requested_spec and not _is_equivalent(requested_spec, s)
            ]
            if non_equivalent or declared:
                raise FallbackDeniedError(
                    f"explicit model {requested_model!r} may not be substituted; "
                    f"declared fallbacks {list(declared)} are not equivalent and "
                    "silent model substitution is forbidden"
                )
        raise primary_error

    # Enforce equivalence: explicit model (not alias) must stay in-family.
    if not is_alias and requested_spec is not None:
        equivalent = [s for s in allowed_specs if _is_equivalent(requested_spec, s)]
        if not equivalent:
            raise FallbackDeniedError(
                f"explicit model {requested_model!r} may not be substituted with "
                f"{[s.model_id for s in allowed_specs]}; none share its "
                "equivalent_group/model_family and silent model substitution "
                "is forbidden"
            )
        allowed_specs = equivalent

    for spec in allowed_specs:
        try:
            decision = router.resolve(
                spec.model_id,
                permissions=permissions,
                required_features=required_features,
                context_tokens=context_tokens,
                max_cost=max_cost,
            )
        except UnknownRequestModelError:
            raise
        except (NotPermittedError, RoutingError):
            continue
        substituted = decision.served_model != requested_model
        fallback = FallbackDecision(
            requested_model=requested_model,
            served_model=decision.served_model,
            target=decision.target,
            substituted=substituted,
            basis="declared_fallback",
            declared_fallbacks=tuple(declared),
        )
        return dataclasses.replace(
            decision,
            requested_model=requested_model,
            fallback=fallback,
        )
    raise primary_error
