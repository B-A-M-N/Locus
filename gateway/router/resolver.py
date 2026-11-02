"""Router / resolve(): permission -> capability -> context -> budget -> health.

Produces a :class:`RoutingDecision` recording why the winning target won and
why every rejected candidate was rejected. Failure reasons are distinct typed
errors so the gateway can map them to different client-facing statuses
(403 / 400 / 503).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, List, Optional, Sequence, Tuple

from gateway.models.capabilities import (
    FEATURE_STREAMING,
    FEATURE_STRUCTURED_OUTPUT,
    FEATURE_TOOLS,
)
from gateway.models.aliases import AliasError, AliasResolutionError, AliasTable
from gateway.security.authorization import authorize_scope
from gateway.models.registry import ModelRegistry, ModelSpec
from gateway.router.errors import (
    AllUnhealthyError,
    NoCapabilityMatchError,
    NotPermittedError,
    RoutingError,
    UnknownRequestModelError,
)
from gateway.router.fallback import FallbackDecision, conservative_fallback
from gateway.router.policy import RouteTarget, RoutingPolicy
from gateway.router.rejections import (
    REJECT_BUDGET,
    REJECT_CAPABILITY,
    REJECT_CONTEXT,
    REJECT_HEALTH,
    REJECT_PERMISSION,
    Rejection,
)

__all__ = [
    "RoutingError",
    "UnknownRequestModelError",
    "NotPermittedError",
    "NoCapabilityMatchError",
    "AllUnhealthyError",
    "RoutingDecision",
    "Router",
    "REJECT_PERMISSION",
    "REJECT_CAPABILITY",
    "REJECT_CONTEXT",
    "REJECT_BUDGET",
    "REJECT_HEALTH",
]

@dataclass(frozen=True)
class RoutingDecision:
    """The outcome of resolve(): winner + full rejection audit trail.

    ``requested_model`` is what the client asked for; ``served_model`` is what
    will actually run. They differ only when a conservative fallback fired.
    """

    requested_model: str
    served_model: str
    target: RouteTarget
    reason: str
    candidates_considered: Tuple[Rejection, ...] = ()
    fallback: Optional[FallbackDecision] = None
    via_alias: Optional[str] = None
    context_capacity: str = "unknown"

    def rejections(self) -> Tuple[Rejection, ...]:
        return self.candidates_considered

    def rejections_by_reason(self, reason: str) -> Tuple[Rejection, ...]:
        return tuple(r for r in self.candidates_considered if r.reason == reason)

    def as_dict(self) -> dict:
        return {
            "requested_model": self.requested_model,
            "served_model": self.served_model,
            "reason": self.reason,
            "via_alias": self.via_alias,
            "context_capacity": self.context_capacity,
            "target": self.target.as_dict(),
            "candidates_considered": [r.as_dict() for r in self.candidates_considered],
            "fallback": self.fallback.as_dict() if self.fallback else None,
        }


class Router:
    """Resolve a requested model (alias or concrete id) to a RouteTarget.

    Candidate filter order — each stage's failures are recorded:
      1. permission (principal's PermissionSet scopes provider/account/model)
      2. capability (required features)
      3. context window
      4. budget
      5. health
    """

    def __init__(
        self,
        registry: ModelRegistry,
        policy: RoutingPolicy,
        aliases: Optional[AliasTable] = None,
    ) -> None:
        self._registry = registry
        self._policy = policy
        self._aliases = aliases if aliases is not None else registry.alias_table()

    def catalog(self) -> List[ModelSpec]:
        """Return the deterministic registry snapshot used for discovery.

        Callers still have to apply principal permissions, environment
        boundaries, and current health before exposing a model. Returning the
        immutable specs keeps discovery tied to the same registry that routes
        inference instead of maintaining a second catalog.
        """
        return [
            self._registry.get(model_id)
            for model_id in sorted(self._registry.all_ids())
        ]

    # -- helpers -----------------------------------------------------------

    def _permissions_allow(self, permissions, spec: ModelSpec) -> bool:
        """Whether this principal may use this candidate.

        The decision is delegated to the ONE shared scope policy
        (``gateway.security.authorization.authorize_scope``), which is the
        same policy the live request path applies. The previous local rule
        required provider, account AND model to match SIMULTANEOUSLY, which
        disagreed with the gateway's own semantics: a scope family with NO
        grants is UNRESTRICTED, so a principal granted only
        ``traffic:use,model:allowed-model`` must not be rejected here for
        lacking provider or account tokens it was never required to hold.
        """
        if permissions is None:
            return True
        return authorize_scope(
            permissions,
            provider=spec.provider,
            account=spec.account,
            model=spec.model_id,
            # The environment is an accepted alternative spelling of the
            # account (the environment owns the upstream credential and the
            # rate-limit budget), and the registry model id is an accepted
            # alternative spelling of the upstream model id.
            account_aliases=(spec.environment,),
            model_aliases=(spec.upstream_model_id,),
        )

    def _target_for(self, spec: ModelSpec) -> RouteTarget:
        return RouteTarget(
            provider=spec.provider,
            account=spec.account,
            model_id=spec.upstream_model_id,
            environment=spec.environment,
            upstream_root=spec.upstream_root,
            forwarded_path=spec.forwarded_path,
            credential_id=spec.credential_id,
            registry_model=spec.model_id,
        )

    def _candidate_ids(self, requested: str, via_alias: Optional[str]) -> List[str]:
        """Ordered candidate registry ids for the request.

        Alias candidates are exactly the alias's declared candidates (never
        silently expanded), re-ordered by the policy's preferred_targets
        priority; candidates absent from the policy keep alias order.
        """
        if via_alias is not None:
            candidates = list(self._aliases.candidates(via_alias))
            priority = [
                t for t in self._policy.preferred_targets if t in candidates
            ]
            rest = [c for c in candidates if c not in priority]
            return priority + rest
        return [requested]

    # -- resolve ------------------------------------------------------------

    def resolve(
        self,
        requested_model: str,
        permissions=None,
        required_features: Sequence[str] = (),
        context_tokens: Optional[int] = None,
        max_cost: Optional[float] = None,
        allow_model_substitution: bool = False,
    ) -> RoutingDecision:
        policy = self._policy

        # 1. Identify the request: alias or concrete model id.
        via_alias: Optional[str] = None
        if self._aliases.has(requested_model):
            via_alias = requested_model
            try:
                requested_model = self._aliases.resolve(via_alias, self._registry.has)
            except AliasResolutionError as exc:
                # Typed-error contract: every resolver failure is a
                # RoutingError subclass so the coordinator's status mapping
                # (404 model_not_routed) applies. An AliasResolutionError is
                # not, and escaped to callers as an untyped failure.
                raise UnknownRequestModelError(str(exc)) from exc
        elif not self._registry.has(requested_model):
            raise UnknownRequestModelError(
                f"unknown model or alias: {requested_model!r}"
            )

        candidates = self._candidate_ids(requested_model, via_alias)
        rejections: List[Rejection] = []

        from gateway.router.candidate_evaluation import evaluate_candidate

        for model_id in candidates:
            spec = self._registry.get_or_none(model_id)
            if spec is None:
                continue
            target = self._target_for(spec)
            rejection = evaluate_candidate(
                spec=spec,
                target=target,
                policy=policy,
                permissions=permissions,
                permissions_allow=self._permissions_allow,
                required_features=required_features,
                context_tokens=context_tokens,
                max_cost=max_cost,
            )
            if rejection is not None:
                rejections.append(rejection)
                continue
            return RoutingDecision(
                requested_model=self._original_request(requested_model, via_alias),
                served_model=spec.model_id,
                target=target,
                reason="primary_candidate",
                candidates_considered=tuple(rejections),
                via_alias=via_alias,
                context_capacity=(
                    "not_checked" if context_tokens is None else
                    ("unknown" if spec.capabilities.context_window is None
                     else "verified")
                ),
            )

        # Nothing eligible from the primary candidates: distinct typed errors.
        self._raise_stage_failure(rejections, requested_model, via_alias)

    def _original_request(self, resolved_model: str, via_alias: Optional[str]) -> str:
        return via_alias if via_alias is not None else resolved_model

    def _raise_stage_failure(
        self,
        rejections: List[Rejection],
        requested_model: str,
        via_alias: Optional[str],
    ) -> None:
        reasons = {r.reason for r in rejections}
        if not rejections:
            raise UnknownRequestModelError(
                f"unknown model or alias: {requested_model!r}"
            )
        if REJECT_PERMISSION in reasons and reasons == {REJECT_PERMISSION}:
            raise NotPermittedError(
                f"no candidate for {requested_model!r} is permitted for this principal"
            )
        if reasons == {REJECT_HEALTH}:
            raise AllUnhealthyError(
                f"all candidates for {requested_model!r} are unhealthy"
            )
        if reasons <= {REJECT_CAPABILITY, REJECT_CONTEXT, REJECT_BUDGET}:
            raise NoCapabilityMatchError(
                f"no candidate for {requested_model!r} satisfies the request requirements"
            )
        if REJECT_PERMISSION in reasons:
            # Permission filtered everything out of some stage — permit wins.
            raise NotPermittedError(
                f"no candidate for {requested_model!r} is permitted for this principal"
            )
        raise AllUnhealthyError(
            f"no eligible target for {requested_model!r}"
        )

    # -- fallback ------------------------------------------------------------

    def resolve_with_fallback(
        self,
        requested_model: str,
        permissions=None,
        required_features: Sequence[str] = (),
        context_tokens: Optional[int] = None,
        max_cost: Optional[float] = None,
    ) -> RoutingDecision:
        """Resolve, then apply CONSERVATIVE fallback when the primary fails.

        Delegates to :mod:`gateway.router.fallback`; an explicit model is never
        silently substituted with a different model unless an equivalent group
        explicitly allows it.
        """
        try:
            return self.resolve(
                requested_model,
                permissions=permissions,
                required_features=required_features,
                context_tokens=context_tokens,
                max_cost=max_cost,
            )
        except RoutingError as primary_error:
            decision = conservative_fallback(
                router=self,
                requested_model=requested_model,
                primary_error=primary_error,
                permissions=permissions,
                required_features=required_features,
                context_tokens=context_tokens,
                max_cost=max_cost,
            )
            if decision is None:
                raise
            return decision


# Re-exported so callers can build decisions without importing fallback twice.
from gateway.router.fallback import FallbackDecision  # noqa: E402  (circular-safe)
