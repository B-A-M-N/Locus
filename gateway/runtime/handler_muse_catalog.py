"""Muse origin-root model catalog compatibility endpoint."""
from __future__ import annotations

import json
from collections.abc import Mapping


class GatewayMuseCatalogMixin:
    """Serve the Muse catalog using the normal request coordinator."""

    def _handle_muse_catalog(self) -> None:
        """Expose only registered models visible to this principal and route.

        Muse metadata comes from verified capability metadata. Authentication,
        environment selection, provider/account authorization, and rate limits
        remain owned by the shared request coordinator.
        """
        from gateway.runtime.coordinator import RequestCoordinator
        from gateway.router.errors import RoutingError
        from gateway.security.auth import PrincipalError

        coordinator = RequestCoordinator(self)
        generation = coordinator.prepare_request()
        # The catalog is deliberately at the origin root, outside /v1. Bind
        # it to the primary models route while shared auth runs.
        original_path = self.path
        self.path = "/v1/models"
        try:
            plan = coordinator.resolve_plan(generation)
        finally:
            self.path = original_path
        if isinstance(plan, tuple):
            if plan[0] == "route_error":
                self._send_route_error()
            else:
                _, status, code, message = plan
                self._send_client_error(status, code, message)
            return

        router = getattr(generation, "model_router", None)
        if router is None:
            self._send_client_error(
                503, "gateway_model_catalog_unavailable",
                "Muse model discovery requires a configured model registry.",
            )
            return

        permissions = plan.principal.permissions
        scoped = any(
            token.startswith(("provider:", "account:", "model:"))
            for token in permissions
        )
        if not scoped:
            permissions = None

        data = []
        for spec in router.catalog():
            try:
                decision = router.resolve(
                    spec.model_id, permissions=permissions)
            except (RoutingError, PrincipalError):
                # Unknown, unhealthy, or forbidden entries stay invisible.
                continue
            target = decision.target
            if (target.environment
                    and target.environment != plan.route.environment):
                continue
            try:
                self._authorize_model(
                    plan.principal, "", spec.model_id, "GET")
            except PrincipalError:
                continue

            registered = spec.capabilities.metadata
            muse = registered.get("muse-code", {})
            muse = dict(muse) if isinstance(muse, Mapping) else {}
            if muse.get("is_hidden", registered.get("is_hidden", False)):
                continue
            if ("release_date" not in muse
                    and isinstance(registered.get("release_date"), str)):
                muse["release_date"] = registered["release_date"]
            limits = muse.get("limit", {})
            limits = dict(limits) if isinstance(limits, Mapping) else {}
            if spec.capabilities.context_window is not None:
                limits.setdefault("context", spec.capabilities.context_window)
            for key in ("output", "max_output_tokens", "output_limit"):
                value = registered.get(key)
                if (isinstance(value, int) and not isinstance(value, bool)
                        and value > 0):
                    limits.setdefault("output", value)
            if limits:
                muse["limit"] = limits
            muse["is_hidden"] = False
            data.append({
                "id": spec.model_id,
                "object": "model",
                "metadata": {"muse-code": muse},
            })

        body = json.dumps(
            {"object": "list", "data": data}, separators=(",", ":")
        ).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(body)


__all__ = ["GatewayMuseCatalogMixin"]
