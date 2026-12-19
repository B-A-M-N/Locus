"""Validated, immutable inputs for runtime generation publication."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any, FrozenSet


@dataclass(frozen=True)
class GenerationPublicationPlan:
    """Complete candidate effects resolved before generation installation.

    The plan carries already-resolved owners and policy snapshots. Preparing
    it is side-effect free; the publication coordinator applies its effects
    only after the candidate generation has been installed.
    """

    go_policy_required: bool
    previous_controllers: Mapping[str, Any]
    external_credentials: Mapping[str, Any]
    activate_health: Callable[[], Any]
    route_state: Any
    known_routes: FrozenSet[str]
    batch_provider_profiles: Mapping[str, Any]

    def __post_init__(self) -> None:
        if type(self.go_policy_required) is not bool:
            raise TypeError("go_policy_required must be a boolean")
        for field_name in (
                "previous_controllers", "external_credentials",
                "batch_provider_profiles"):
            value = getattr(self, field_name)
            if not isinstance(value, Mapping):
                raise TypeError("%s must be a mapping" % field_name)
            object.__setattr__(
                self, field_name, MappingProxyType(dict(value)))
        if not callable(self.activate_health):
            raise TypeError("activate_health must be callable")
        if not callable(getattr(self.route_state, "sync_known_environments", None)):
            raise TypeError("route_state must support route synchronization")
        if not callable(getattr(self.route_state, "known_environments", None)):
            raise TypeError("route_state must expose known routes")
        routes = frozenset(self.known_routes)
        if any(not isinstance(route, str) or not route for route in routes):
            raise ValueError("known_routes must contain non-empty strings")
        object.__setattr__(self, "known_routes", routes)
