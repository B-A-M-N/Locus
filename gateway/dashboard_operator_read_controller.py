"""Dashboard projections of gateway-owned operator status and policy data."""
from __future__ import annotations

import json
from typing import Any, Callable


class DashboardOperatorReadController:
    """Project authenticated gateway read models without owning their state."""

    def __init__(self, *, proxy: Callable[..., Any],
                 source_identity: Callable[[Any], Any],
                 max_response_bytes: int = 65536) -> None:
        self._proxy = proxy
        self._source_identity = source_identity
        self._max_response_bytes = max_response_bytes

    @staticmethod
    def _compact(payload: Any) -> bytes:
        return json.dumps(payload, separators=(",", ":"),
                          ensure_ascii=True).encode()

    def _projected_response(self, payload: Any) -> tuple[int, bytes]:
        body = self._compact(payload)
        if len(body) > self._max_response_bytes:
            body = self._compact({
                "error": {
                    "code": "dashboard_response_too_large",
                    "message": "Dashboard response exceeds its size limit.",
                    "status": 500,
                },
            })
            return 500, body
        return 200, body

    def get(self, path: str) -> tuple[int, bytes]:
        if path == "/api/status":
            return self._proxy("GET", "/__locus_gateway_status")
        if path == "/api/capacity":
            status, body = self._proxy("GET", "/__locus_gateway_capacity")
            if status == 200:
                try:
                    payload = json.loads(body)
                    payload["schema_version"] = 1
                    body = self._compact(payload)
                except (TypeError, ValueError):
                    pass
            return status, body
        if path not in ("/api/policies", "/api/settings"):
            raise ValueError("unsupported dashboard operator read path")

        status, body = self._proxy("GET", "/__locus_gateway_status")
        if status != 200:
            return status, body
        try:
            payload = json.loads(body)
            if path == "/api/policies":
                projection = {
                    "schema_version": 1,
                    "generation": payload.get("generation"),
                    "settings": payload.get("settings", {}),
                    "setting_mutability": payload.get(
                        "setting_mutability", {}),
                    "restart_required_settings": payload.get(
                        "restart_required_settings", []),
                    "routes": payload.get("route_environments", []),
                    "disabled_routes": payload.get("disabled_routes", {}),
                    "route_policies": payload.get("route_policies", {}),
                    "batch_policy": payload.get("batch_policy", {}),
                }
                if "feature_status" in payload:
                    projection["feature_status"] = payload.get("feature_status", {})
            else:
                projection = {
                    "schema_version": 1,
                    "generation": payload.get("generation"),
                    "settings": payload.get("settings") or {},
                    "setting_mutability": payload.get(
                        "setting_mutability") or {},
                    "restart_required_settings": payload.get(
                        "restart_required_settings", []),
                    "source_identity": self._source_identity(
                        payload.get("deployment")),
                    "deployment": payload.get("deployment") or {},
                }
            return self._projected_response(projection)
        except (TypeError, ValueError):
            return status, body


__all__ = ["DashboardOperatorReadController"]
