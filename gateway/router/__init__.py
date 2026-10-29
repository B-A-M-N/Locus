"""Router package: policy-as-data, resolver, conservative fallback (Phase 3b)."""

from gateway.router.errors import (
    AllUnhealthyError,
    CrossEnvironmentFallbackDenied,
    NoCapabilityMatchError,
    NotPermittedError,
    RoutingError,
    UnknownRequestModelError,
)
from gateway.router.fallback import FallbackDecision, FallbackDeniedError, conservative_fallback
from gateway.router.policy import HealthSource, RouteTarget, RoutingPolicy
from gateway.router.resolver import (
    REJECT_BUDGET,
    REJECT_CAPABILITY,
    REJECT_CONTEXT,
    REJECT_HEALTH,
    REJECT_PERMISSION,
    Rejection,
    Router,
    RoutingDecision,
)

__all__ = [
    "AllUnhealthyError",
    "CrossEnvironmentFallbackDenied",
    "FallbackDeniedError",
    "FallbackDecision",
    "HealthSource",
    "NoCapabilityMatchError",
    "NotPermittedError",
    "REJECT_BUDGET",
    "REJECT_CAPABILITY",
    "REJECT_CONTEXT",
    "REJECT_HEALTH",
    "REJECT_PERMISSION",
    "Rejection",
    "RouteTarget",
    "Router",
    "RoutingDecision",
    "RoutingError",
    "RoutingPolicy",
    "UnknownRequestModelError",
    "conservative_fallback",
]
