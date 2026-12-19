"""Dashboard HTTP proxy operations for runtime route controls."""
from __future__ import annotations

import json
from typing import Any, Callable

class DashboardRouteController:
    """Validate and proxy a route mutation after dashboard security gates."""

    def __init__(self, *, proxy: Callable[..., Any], audit: Callable[..., None],
                 actor: str) -> None:
        self._proxy = proxy
        self._audit = audit
        self._actor = actor

    def post(self, data: dict[str, Any]) -> tuple[int, bytes]:
        if (set(data) - {"action", "environment", "reason"}
                or data.get("action") not in ("enable", "disable")
                or not isinstance(data.get("environment"), str)
                or not data["environment"] or len(data["environment"]) > 96
                or ("reason" in data and not isinstance(data["reason"], str))):
            raise ValueError("invalid route action")

        status, body = self._proxy(
            "POST", "/__locus_gateway_route",
            json.dumps(data, separators=(",", ":")).encode())
        self._audit(
            "route_change", actor=self._actor,
            outcome="success" if status < 400 else "failure",
            target=data["environment"])
        return status, body


__all__ = ["DashboardRouteController"]
