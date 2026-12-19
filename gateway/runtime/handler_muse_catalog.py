"""Muse origin-root model catalog compatibility endpoint."""
from __future__ import annotations

import json
import os
from collections.abc import Mapping


class GatewayMuseCatalogMixin:
    """Serve the Muse catalog using the normal request coordinator."""

    def _catalog_context(self, *, path_override: str | None = None):
        from gateway.security.auth import PrincipalError

        coordinator = self._new_request_coordinator()
        generation = coordinator.prepare_request()
        original_path = self.path
        if path_override is not None:
            self.path = path_override
        try:
            plan = coordinator.resolve_plan(generation, method="GET")
        finally:
            self.path = original_path
        if isinstance(plan, tuple):
            if plan[0] == "route_error":
                self._send_route_error()
            else:
                _, status, code, message = plan
                self._send_client_error(status, code, message)
            return None
        return coordinator, generation, plan

    def _visible_catalog_models(self, generation, plan, *, muse: bool = False):
        from gateway.router.errors import RoutingError
        from gateway.security.auth import PrincipalError
        from dataclasses import replace
        from gateway.security.authorization import (
            EffectiveAccessPolicy, PermissionSet,
        )

        router = getattr(generation, "model_router", None)
        if router is None:
            return None
        permissions = getattr(plan, "access_policy", None)
        if permissions is None:
            permissions = plan.principal.permissions
        if not isinstance(permissions, EffectiveAccessPolicy):
            scoped = any(
                token.startswith(("provider:", "account:", "model:"))
                for token in permissions
            )
            if not scoped:
                permissions = None

        credential_manager = getattr(generation, "credential_manager", None)
        credential_eligible = getattr(credential_manager,
                                      "credential_eligible", None)
        visible = []
        seen_ids = set()
        for spec in router.catalog():
            for model_id in (spec.model_id, *spec.aliases):
                if model_id in seen_ids:
                    continue
                if isinstance(permissions, EffectiveAccessPolicy):
                    candidate_permissions = replace(
                        permissions, requested_models=(model_id,))
                else:
                    candidate_permissions = EffectiveAccessPolicy(
                        principal_permissions=(permissions or PermissionSet()),
                        requested_models=(model_id,),
                    )
                try:
                    decision = router.resolve(
                        model_id, permissions=candidate_permissions)
                except (RoutingError, PrincipalError):
                    continue
                target = decision.target
                if (target.environment
                        and target.environment != plan.route.environment
                        and not self._is_neutral_unified_ingress(
                            plan.route)):
                    continue
                if callable(credential_eligible):
                    declared_id = str(
                        getattr(target, "credential_id", "") or "")
                    if not credential_eligible(
                            target.provider, target.account,
                            credential_id=declared_id):
                        continue
                try:
                    self._authorize_model(
                        plan.principal, model_id, model_id, "GET")
                except PrincipalError:
                    continue
                registered = spec.capabilities.metadata
                model_metadata = registered.get("muse-code", {})
                model_metadata = (dict(model_metadata)
                                  if isinstance(model_metadata, Mapping) else {})
                if muse and model_metadata.get(
                        "is_hidden", registered.get("is_hidden", False)):
                    continue
                visible.append((model_id, spec, target, model_metadata))
                seen_ids.add(model_id)
        return visible

    def _handle_scoped_provider_model_catalog(self) -> bool:
        """Serve a filtered registry catalog for scope-limited identities.

        Unscoped compatibility callers keep the provider's native listing.
        Scoped callers get only declared targets that pass the same router
        authorization used by inference.
        """
        # Preserve one request plan for native provider listings that remain
        # upstream passthroughs. Resolving identity twice would double-count
        # request-rate quotas.
        import time
        self._proxy_entry_monotonic = time.monotonic()
        self._proxy_entry_to_admission_ms = None
        self._proxy_admission_return_monotonic = 0.0
        context = self._catalog_context()
        if context is None:
            return True
        coordinator, generation, plan = context
        from gateway.security.authorization import EffectiveAccessPolicy

        policy = getattr(plan, "access_policy", None)
        principal_permissions = plan.principal.permissions
        scoped = (isinstance(policy, EffectiveAccessPolicy)
                  and policy.application_key) or any(
            token.startswith(("provider:", "account:", "model:"))
            for token in principal_permissions
        )
        if not scoped:
            return coordinator, generation, plan

        visible = self._visible_catalog_models(generation, plan)
        if visible is None:
            self._send_client_error(
                503, "gateway_model_catalog_unavailable",
                self._catalog_unavailable_message(),
            )
            return True

        route_path = getattr(plan.route, "forwarded_path", "")
        anthropic = route_path == "/anthropic/v1/models"
        if anthropic:
            data = [{
                "id": model_id,
                "type": "model",
                "display_name": model_id,
            } for model_id, _spec, _target, _metadata in visible]
            payload = {
                "data": data,
                "has_more": False,
                "first_id": data[0]["id"] if data else None,
                "last_id": data[-1]["id"] if data else None,
            }
        else:
            payload = {"object": "list", "data": [{
            "id": model_id,
                "object": "model",
                "owned_by": target.provider,
        } for model_id, _spec, target, _metadata in visible]}
        body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(body)
        return True

    def _catalog_unavailable_message(self) -> str:
        """Typed diagnostic for a generation with no model registry.

        Names the missing registry and the mechanism that builds it, so an
        operator hitting the 503 can fix discovery without reading source.
        The startup config source (recorded by run_gateway_cli via
        record_startup_source) is included when available; only the
        basename of its path is reported, never an absolute path.
        """
        application = getattr(
            getattr(self, "server", None), "application", None)
        if application is not None:
            runtime = getattr(application, "runtime", None)
            source = getattr(runtime, "startup_source", None)
        else:
            source = getattr(self, "startup_config_source", None)
        detail = ""
        if isinstance(source, Mapping):
            kind = source.get("kind")
            if isinstance(kind, str) and kind.strip():
                detail = f" Startup configuration: {kind.strip()}"
                path = source.get("path")
                if isinstance(path, str) and path.strip():
                    detail += f" ({os.path.basename(path)})"
        return (
            "Muse model discovery requires a configured model registry, and "
            "the active generation has no model_router. The model registry "
            "is built only from [[models]] declarations in a TOML config "
            "file; pass --config FILE to the launcher or set "
            "LOCUS_CONFIG_FILE to provide one." + detail
        )

    def _handle_muse_catalog(self) -> None:
        """Expose only registered models visible to this principal and route.

        Muse metadata comes from verified capability metadata. Authentication,
        environment selection, provider/account authorization, and rate limits
        remain owned by the shared request coordinator.
        """
        # The catalog is deliberately at the origin root, outside /v1. Bind
        # it to the primary models route while shared auth runs.
        context = self._catalog_context(path_override="/v1/models")
        if context is None:
            return
        _coordinator, generation, plan = context
        visible = self._visible_catalog_models(generation, plan, muse=True)
        if visible is None:
            self._send_client_error(
                503, "gateway_model_catalog_unavailable",
                self._catalog_unavailable_message(),
            )
            return

        data = []
        for model_id, spec, _target, muse in visible:
            registered = spec.capabilities.metadata
            if muse.get("is_hidden", registered.get("is_hidden", False)):
                # This branch is defensive; hidden entries were filtered in
                # the shared visibility projection above.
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
                "id": model_id,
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
