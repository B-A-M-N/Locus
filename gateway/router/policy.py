"""Routing policy as data, plus RouteTarget (Phase 3b: routing).

A :class:`RoutingPolicy` is constructible from plain dicts so a later config
file can populate it. Health is supplied by a callable or a simple health
object — this package deliberately does NOT depend on ``gateway.admission``.

``RouteTarget`` is the explicit executable destination; it is distinct from
``gateway.config.RouteContext`` (environment/upstream/path) and converts to it.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Tuple

__all__ = ["RouteTarget", "HealthSource", "RoutingPolicy"]


@dataclass(frozen=True)
class RouteTarget:
    """Explicit, executable route destination.

    The five identities are all present and distinct:
      provider (service implementation), account (billing/rate-limit owner),
      credential_id (a REFERENCE to one upstream key generation — never a
      secret), model_id (the upstream model id), and environment /
      forwarded_path, which together with the upstream root form the
      executable path.
    """

    provider: str
    account: str
    model_id: str
    environment: str = ""
    upstream_root: str = ""
    forwarded_path: str = ""
    credential_id: str = ""
    registry_model: str = ""

    def to_route_context(self):
        """Convert to ``gateway.config.RouteContext`` (lazy import).

        Preserves the environment/upstream/path triple exactly; the endpoint
        identity is derived by RouteContext itself.
        """
        from gateway.config import RouteContext

        return RouteContext(
            environment=self.environment,
            upstream_root=self.upstream_root,
            forwarded_path=self.forwarded_path,
        )

    def as_dict(self) -> dict:
        return {
            "provider": self.provider,
            "account": self.account,
            "model_id": self.model_id,
            "environment": self.environment,
            "upstream_root": self.upstream_root,
            "forwarded_path": self.forwarded_path,
            "credential_id": self.credential_id,
            "registry_model": self.registry_model,
        }


@dataclass(frozen=True)
class HealthSource:
    """Simple immutable health snapshot usable as a policy health source."""

    statuses: Mapping[str, bool] = field(default_factory=dict)

    def is_healthy(self, key: str) -> bool:
        return bool(self.statuses.get(key, True))


def _make_health_fn(health) -> Callable[[str], bool]:
    if callable(health) and not isinstance(health, Mapping):
        return health
    if isinstance(health, Mapping):
        source = HealthSource(health)
    else:
        source = health
    return source.is_healthy


class RoutingPolicy:
    """Routing policy as data.

    Fields:
      preferred_targets: priority-ordered list of registry model ids.
      permitted_fallbacks: {model_id: [fallback model ids]} — opt-in per target.
      required_features: feature names the request requires.
      context_tokens: request's context-window requirement (None = unknown).
      max_cost_budget: optional budget ceiling per target.
      health: callable(key)->bool, a Mapping, or a health object.

    Health keys are registry model ids by default.
    """

    def __init__(
        self,
        preferred_targets: Sequence[str] = (),
        permitted_fallbacks: Optional[Mapping[str, Sequence[str]]] = None,
        required_features: Sequence[str] = (),
        context_tokens: Optional[int] = None,
        max_cost_budget: Optional[float] = None,
        health: Any = None,
        health_key: Callable[[Any], str] = lambda target: target.registry_model or target.model_id,
    ) -> None:
        self.preferred_targets: Tuple[str, ...] = tuple(preferred_targets)
        self.permitted_fallbacks: Dict[str, Tuple[str, ...]] = {
            str(k): tuple(v) for k, v in (permitted_fallbacks or {}).items()
        }
        self.required_features: Tuple[str, ...] = tuple(required_features)
        self.context_tokens: Optional[int] = context_tokens
        self.max_cost_budget: Optional[float] = max_cost_budget
        self._health = _make_health_fn(health if health is not None else {})
        self._health_key = health_key

    # -- from plain data ---------------------------------------------------

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "RoutingPolicy":
        return cls(
            preferred_targets=raw.get("preferred_targets", ()),
            permitted_fallbacks=raw.get("permitted_fallbacks"),
            required_features=raw.get("required_features", ()),
            context_tokens=raw.get("context_tokens"),
            max_cost_budget=raw.get("max_cost_budget"),
            health=raw.get("health"),
        )

    # -- queries -----------------------------------------------------------

    def is_healthy(self, target: RouteTarget) -> bool:
        return bool(self._health(self._health_key(target)))

    def fallbacks_for(self, model_id: str) -> Tuple[str, ...]:
        """Explicitly permitted fallbacks for a target; empty unless declared."""
        return self.permitted_fallbacks.get(model_id, ())

    def target_budget(self, target_cost: Optional[float]) -> bool:
        """True when ``target_cost`` fits the policy budget (None cost passes)."""
        if self.max_cost_budget is None or target_cost is None:
            return True
        return target_cost <= self.max_cost_budget
