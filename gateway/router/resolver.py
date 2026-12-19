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
from gateway.router.candidate_evaluation import evaluate_candidate
from gateway.accounting.pricing import lookup_exact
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

    ``affinity_action`` records the cache-affinity outcome for observability
    (never authorization): ``"applied"`` when the remembered route won,
    ``"not_applied"`` when a hint was supplied but the winner differs (the
    reason is in ``affinity_detail``), or ``""`` when no hint was supplied.
    """

    requested_model: str
    served_model: str
    target: RouteTarget
    reason: str
    candidates_considered: Tuple[Rejection, ...] = ()
    fallback: Optional[FallbackDecision] = None
    via_alias: Optional[str] = None
    context_capacity: str = "unknown"
    affinity_action: str = ""
    affinity_detail: str = ""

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
            "affinity_action": self.affinity_action,
            "affinity_detail": self.affinity_detail,
            "target": self.target.as_dict(),
            "candidates_considered": [r.as_dict() for r in self.candidates_considered],
            "fallback": self.fallback.as_dict() if self.fallback else None,
        }


DECLARED_FREE_PROVIDERS = frozenset({
    "freeinference",
    "free_inference",
    "loopback_free",
})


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
        price_table: Optional[Any] = None,
        direct_model_mode: str = "strict",
    ) -> None:
        if direct_model_mode not in {"strict", "provider_passthrough"}:
            raise ValueError(
                f"direct_model_mode must be 'strict' or 'provider_passthrough', got {direct_model_mode!r}"
            )
        self._registry = registry
        self._policy = policy
        self._aliases = aliases if aliases is not None else registry.alias_table()
        self._price_table = price_table or getattr(policy, "price_table", None)
        self.direct_model_mode = direct_model_mode

    def is_alias(self, name: str) -> bool:
        try:
            return bool(self._aliases.has(name))
        except Exception as exc:
            # Fail closed: an indeterminate alias table must never be
            # read as "not an alias", which would misroute an alias
            # request down the direct-model path in passthrough mode.
            raise RoutingError(
                f"alias membership indeterminate for {name!r}: "
                f"{type(exc).__name__}"
            ) from exc

    def is_registered_model(self, model_id: str) -> bool:
        """Whether the registry declares a concrete model identifier.

        Request binding uses this public predicate to distinguish an
        undeclared direct-model request from a configured target. Registry
        failures are typed and fail closed; callers must not inspect the
        router's private registry or treat an indeterminate answer as absent.
        """
        try:
            return bool(self._registry.has(model_id))
        except Exception as exc:
            raise RoutingError(
                f"registry membership indeterminate for {model_id!r}: "
                f"{type(exc).__name__}"
            ) from exc

    @property
    def policy_context_limit(self) -> Optional[int]:
        """The route-policy context ceiling, if the operator configured one."""
        try:
            return self._policy.context_tokens
        except Exception:
            return None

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
            environment=spec.environment,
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

    def _candidate_cost_rank(self, candidate_id: str) -> Tuple[int, float]:
        """Compute secondary cost preference rank.

        Tier 0: Known free provider or $0.00 pricing.
        Tier 1: Known priced provider, ordered by total (input + output) cost per token.
        Tier 2: Unknown / unpriced provider.
        """
        try:
            spec = self._registry.get(candidate_id)
        except Exception:
            return (2, 0.0)

        # 1. Authoritative price table lookup (highest authority)
        if self._price_table is not None:
            price = None
            model_key = spec.upstream_model_id or spec.model_id
            # Exact (provider, model) lookup: never cross-provider (LOC-R35-009).
            res = lookup_exact(self._price_table, spec.provider, model_key)
            if res is not None:
                if getattr(res, "priced", False) and hasattr(res, "price"):
                    price = res.price
                elif hasattr(res, "input_rate") and hasattr(res, "output_rate"):
                    price = res
            elif hasattr(self._price_table, "get"):
                price = self._price_table.get(model_key)

            if price is not None:
                in_cost = float(getattr(price, "input_rate", getattr(price, "input_cost_per_token", 0.0)) or 0.0)
                out_cost = float(getattr(price, "output_rate", getattr(price, "output_cost_per_token", 0.0)) or 0.0)
                total_cost = in_cost + out_cost
                if total_cost <= 0.0:
                    return (0, 0.0)
                return (1, total_cost)

        # 2. Exact declared free-provider identities (exact match only, never substring)
        declared = set(DECLARED_FREE_PROVIDERS)
        policy_free = getattr(self._policy, "free_providers", None)
        if policy_free:
            declared.update(policy_free)
        if spec.provider in declared:
            return (0, 0.0)

        # 3. Unpriced / unknown cost targets
        return (2, 0.0)

    def _candidate_ids(self, requested: str, via_alias: Optional[str],
                       affinity_hint=None,
                       cache_scores=None) -> List[str]:
        """Ordered candidate registry ids for the request.

        Alias candidates are exactly the alias's declared candidates (never
        silently expanded), re-ordered by the policy's preferred_targets
        priority; candidates absent from the policy keep alias order.

        ``affinity_hint`` (``(provider, account, registry_model)``) is a
        cache-affinity preference only: when it names one of the candidates
        and that candidate still passes the full eligibility pipeline, it is
        tried after explicit operator preferred-target ordering and before
        cost-ranked candidates. ``cache_scores`` (optional mapping of
        registry_model -> lower-is-better normalized score from
        ``cache_economics``) ranks remaining candidates after operator
        preferred_targets and before fallback cost order. Neither ever grants
        permission, bypasses health, or expands the candidate set.
        """
        if via_alias is not None:
            candidates = list(self._aliases.candidates(via_alias))
        else:
            candidates = [requested]
        if via_alias is None:
            return candidates
        priority = [
            target for target in self._policy.preferred_targets
            if target in candidates
        ]
        remaining = [candidate for candidate in candidates
                     if candidate not in priority]
        if isinstance(cache_scores, dict) and cache_scores:
            remaining.sort(
                key=lambda c: (
                    float(cache_scores.get(c, float("inf"))),
                    self._candidate_cost_rank(c),
                )
            )
            return priority + remaining
        # Operator priority is authoritative. Eligible successful-session
        # affinity ranks next, then the ordinary cost ordering.
        hint_model = ""
        if affinity_hint is not None:
            try:
                _p, _a, _m = affinity_hint
            except (TypeError, ValueError):
                _m = ""
            hint_model = _m
        if hint_model and hint_model in remaining:
            remaining.remove(hint_model)
            remaining.sort(key=self._candidate_cost_rank)
            return priority + [hint_model] + remaining
        remaining.sort(key=self._candidate_cost_rank)
        return priority + remaining

    # -- resolve ------------------------------------------------------------

    def resolve(
        self,
        requested_model: str,
        permissions=None,
        required_features: Sequence[str] = (),
        context_tokens: Optional[int] = None,
        max_cost: Optional[float] = None,
        allow_model_substitution: bool = False,
        affinity_hint=None,
        adapter_features_for=None,
        cache_scores=None,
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
                unknown = UnknownRequestModelError(str(exc))
                unknown.rejections = ()  # type: ignore[attr-defined]
                raise unknown from exc
        elif not self._registry.has(requested_model):
            unknown = UnknownRequestModelError(
                f"unknown model or alias: {requested_model!r}"
            )
            unknown.rejections = ()  # type: ignore[attr-defined]
            raise unknown

        candidates = self._candidate_ids(
            requested_model, via_alias, affinity_hint, cache_scores=cache_scores)
        rejections: List[Rejection] = []

        from gateway.router.candidate_evaluation import evaluate_candidate

        hint_model = ""
        if affinity_hint is not None:
            try:
                _hp, _ha, hint_model = affinity_hint
            except (TypeError, ValueError):
                hint_model = ""
        hint_rejection: Optional[Rejection] = None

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
                adapter_features_for=adapter_features_for,
            )
            if rejection is not None:
                rejections.append(rejection)
                if hint_model and model_id == hint_model:
                    hint_rejection = rejection
                continue
            # Winner: record whether affinity was honored or why not.
            affinity_action = ""
            affinity_detail = ""
            if hint_model:
                if model_id == hint_model:
                    affinity_action = "applied"
                    affinity_detail = "cache_affinity_route_preserved"
                else:
                    affinity_action = "not_applied"
                    if hint_rejection is not None:
                        affinity_detail = (
                            "cache_affinity_target_ineligible:"
                            + hint_rejection.reason
                        )
                    elif hint_model not in candidates:
                        affinity_detail = "cache_affinity_model_not_requested"
                    else:
                        affinity_detail = "cache_affinity_route_not_selected"
            return RoutingDecision(
                requested_model=self._original_request(requested_model, via_alias),
                served_model=spec.model_id,
                target=target,
                reason=(
                    "cache_affinity"
                    if affinity_action == "applied"
                    else "primary_candidate"
                ),
                candidates_considered=tuple(rejections),
                via_alias=via_alias,
                context_capacity=(
                    "not_checked" if context_tokens is None else
                    ("unknown" if spec.capabilities.context_window is None
                     else "verified")
                ),
                affinity_action=affinity_action,
                affinity_detail=affinity_detail,
            )

        # Nothing eligible from the primary candidates: distinct typed errors.
        self._raise_stage_failure(rejections, requested_model, via_alias)

    def eligible_candidate_ids(
        self,
        requested_model: str,
        *,
        permissions=None,
        required_features: Sequence[str] = (),
        context_tokens: Optional[int] = None,
        max_cost: Optional[float] = None,
        adapter_features_for=None,
    ) -> List[str]:
        """Return candidate model IDs that pass the full resolver eligibility pipeline (LOC-R32-003).

        Reuses ``_evaluate_candidate`` directly so economic ranking and migration
        hysteresis operate strictly over already-authorized, healthy, compatible
        destinations without duplicating or weakening the resolver.
        """
        via_alias: Optional[str] = None
        if self._aliases.has(requested_model):
            via_alias = requested_model
            candidates = list(self._aliases.candidates(via_alias))
        else:
            candidates = [requested_model]
        eligible: List[str] = []
        for model_id in candidates:
            spec = self._registry.get_or_none(model_id)
            if spec is None:
                continue
            target = self._target_for(spec)
            rejection = evaluate_candidate(
                spec=spec,
                target=target,
                policy=self._policy,
                permissions=permissions,
                permissions_allow=self._permissions_allow,
                required_features=required_features,
                context_tokens=context_tokens,
                max_cost=max_cost,
                adapter_features_for=adapter_features_for,
            )
            if rejection is None:
                eligible.append(model_id)
        return eligible

    def _original_request(self, resolved_model: str, via_alias: Optional[str]) -> str:
        return via_alias if via_alias is not None else resolved_model

    def _raise_stage_failure(
        self,
        rejections: List[Rejection],
        requested_model: str,
        via_alias: Optional[str],
    ) -> None:
        reasons = {r.reason for r in rejections}
        suffix = (
            f" (reasons: {', '.join(sorted(reasons))})" if reasons else ""
        )

        def _raise(exc: RoutingError) -> None:
            exc.rejections = tuple(rejections)  # type: ignore[attr-defined]
            raise exc

        if not rejections:
            exc = UnknownRequestModelError(
                f"unknown model or alias: {requested_model!r}"
            )
            exc.rejections = ()  # type: ignore[attr-defined]
            raise exc
        if REJECT_PERMISSION in reasons and reasons == {REJECT_PERMISSION}:
            _raise(
                NotPermittedError(
                    f"no candidate for {requested_model!r} is permitted for this principal{suffix}"
                )
            )
        if reasons == {REJECT_HEALTH}:
            _raise(
                AllUnhealthyError(
                    f"all candidates for {requested_model!r} are unhealthy{suffix}"
                )
            )
        if reasons <= {REJECT_CAPABILITY, REJECT_CONTEXT, REJECT_BUDGET}:
            _raise(
                NoCapabilityMatchError(
                    f"no candidate for {requested_model!r} satisfies the request requirements{suffix}"
                )
            )
        if REJECT_PERMISSION in reasons:
            # Permission filtered everything out of some stage — permit wins.
            _raise(
                NotPermittedError(
                    f"no candidate for {requested_model!r} is permitted for this principal{suffix}"
                )
            )
        _raise(
            AllUnhealthyError(
                f"no eligible target for {requested_model!r}{suffix}"
            )
        )

    # -- fallback ------------------------------------------------------------

    def resolve_with_fallback(
        self,
        requested_model: str,
        permissions=None,
        required_features: Sequence[str] = (),
        context_tokens: Optional[int] = None,
        max_cost: Optional[float] = None,
        affinity_hint=None,
        adapter_features_for=None,
        cache_scores=None,
    ) -> RoutingDecision:
        """Resolve, then apply CONSERVATIVE fallback when the primary fails.

        Delegates to :mod:`gateway.router.fallback`; an explicit model is never
        silently substituted with a different model unless an equivalent group
        explicitly allows it. ``affinity_hint`` is forwarded to the primary
        resolve only; conservative fallback remains unchanged.
        """
        try:
            return self.resolve(
                requested_model,
                permissions=permissions,
                required_features=required_features,
                context_tokens=context_tokens,
                max_cost=max_cost,
                affinity_hint=affinity_hint,
                adapter_features_for=adapter_features_for,
                cache_scores=cache_scores,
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
