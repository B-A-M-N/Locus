"""Typed routing errors distinguishing permission / capability / health."""

from __future__ import annotations

__all__ = [
    "RoutingError",
    "NotPermittedError",
    "NoCapabilityMatchError",
    "AllUnhealthyError",
    "UnknownRequestModelError",
]


class RoutingError(Exception):
    """Base class for routing failures. Maps to a client-facing 400."""


class UnknownRequestModelError(RoutingError):
    """The requested model/alias does not exist. Maps to 400."""


class NotPermittedError(RoutingError):
    """The principal lacks permission for every candidate. Maps to 403."""


class NoCapabilityMatchError(RoutingError):
    """No candidate satisfies the request's capability requirements. Maps to 400."""


class AllUnhealthyError(RoutingError):
    """Eligible candidates exist but all are unhealthy. Maps to 503."""


class CrossEnvironmentFallbackDenied(RoutingError):
    """A routing target escapes the inbound environment without authorization.

    Model equivalence alone never authorizes changing credential accounts
    or security domains: a request accepted into one environment must not
    execute in another unless an explicit fallback policy permits it.
    Maps to 403, and the request must make zero upstream calls.
    """
