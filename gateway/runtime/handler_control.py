"""Control-plane HTTP handlers for gateway operations."""
from __future__ import annotations

import json
import time
from typing import Any

from gateway.runtime.capacity_report import capacity_report
from gateway.runtime.control_auth import authorize_control_request
from gateway.runtime.operator_status import (
    build_control_status,
    bounded_environment_status,
)
from gateway.runtime.serving_readiness import compose_serving_readiness
from gateway.runtime.composition import (
    RESTART_REQUIRED_FIELDS,
)
from gateway.observability.logging import (
    request_log_sink_for_handler,
    telemetry_logging_degraded,
)

# Kept for existing operator-projection tests and compatibility imports; the
# implementation and projection contract live in operator_status.py.
_bounded_environment_status = bounded_environment_status


def _generation_service(handler, name):
    """Resolve a service from the serving generation, with fixture fallback."""
    application = getattr(getattr(handler, "server", None), "application", None)
    generation = getattr(application, "generation", None)
    if generation is not None:
        return getattr(generation, name, None)
    return getattr(handler, name, None)


def _unique_control_json(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON property")
        result[key] = value
    return result


class GatewayControlMixin:
    def _handle_status(self):
        """Diagnostics for every environment, not only the primary one.

        The primary environment's fields stay at the top level so existing
        consumers keep working; ``environments`` adds the per-environment view,
        so a staging 429, degraded streak, or open circuit is diagnosable
        without changing production's numbers.
        """
        # Detailed status (per-client activity, quotas, deployment
        # metadata, per-environment diagnostics) ALWAYS requires the
        # status credential, regardless of the ordinary client-identity
        # mode: loopback binding is not authentication. Trivial
        # liveness/readiness probes stay open on their own endpoints
        # (/__locus_gateway_health, /__locus_gateway_liveness,
        # /__locus_gateway_readiness).
        if not self._authorize_control_endpoint():
            self._send_client_error(401, "gateway_authentication_required",
                                    "A valid status credential is required.")
            return
        application = getattr(
            getattr(self, "server", None), "application", None)
        active_generation = getattr(application, "generation", None)
        if active_generation is None:
            # Keep legacy direct-handler fixtures working; production status
            # uses the serving application attached by serve_gateway().
            active_generation = getattr(self, "generation", None)
        active_config = (
            getattr(active_generation, "config", None)
            or self._active_config())
        active_controllers = getattr(
            active_generation, "controllers", None)
        if active_generation is None:
            # Compatibility for direct-handler fixtures without a published
            # RuntimeGeneration.
            active_controllers = (
                getattr(self, "admission_controllers", None) or {})
            primary_controller = getattr(self, "admission_controller", None)
        else:
            active_controllers = dict(active_controllers or {})
            primary_controller = active_controllers.get(
                getattr(active_config, "provider_id", ""))
        from gateway.runtime.batch_runtime_owner import runtime_owner
        status_runtime = getattr(application, "runtime", None) or getattr(
            self, "runtime", None)
        batch_owner = runtime_owner(status_runtime, type(self))
        if status_runtime is None:
            batch_service = (batch_owner.service
                             or getattr(self, "_batch_service", None))
        else:
            batch_service = batch_owner.service
        try:
            _receipt = dict(
                getattr(self, "deployment_receipt", None)
                or getattr(type(self), "deployment_receipt", None)
                or {})
        except Exception:
            _receipt = {}
        status = build_control_status(
            (primary_controller.get_status()
             if primary_controller is not None else {}),
            active_config=active_config,
            active_generation=active_generation,
            runtime=status_runtime,
            application=application,
            admission_controllers=active_controllers,
            server=getattr(self, "server", None),
            batch_service=batch_service,
            restart_required_fields=RESTART_REQUIRED_FIELDS,
            health_service=(
                getattr(active_generation, "health_service", None)
                if active_generation is not None else
                getattr(self, "health_service", None)),
            operational_views=(
                getattr(active_generation, "operational_views", None)
                if active_generation is not None else
                getattr(self, "operational_views", None)),
            log_degraded=telemetry_logging_degraded(
                request_log_sink_for_handler(self),
                fallback=bool(getattr(self, "log_degraded", False))),
            deployment_receipt=_receipt,
        )
        body = json.dumps(status, indent=2).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(body)


    def _handle_capacity(self):
        """The per-target capacity report (READ-ONLY).

        The report says which limit is in force for every provider
        target and WHY: the configured ceiling, the qualified ceiling,
        the learned target and the effective limit, each with the owner
        that declared it, plus the adjustment reason and the recovery
        state.

        It is a projection: it decides no limit, publishes no policy and
        never contacts a provider. The report is assembled by
        ``gateway.runtime.capacity_report`` -- the same owner the
        operator control socket reads -- so this surface and the control
        surface report the same limits from the same read.

        It requires the status credential like every other diagnostic
        endpoint: loopback binding is not authentication.
        """
        if not self._authorize_control_endpoint():
            self._send_client_error(401, "gateway_authentication_required",
                                    "A valid status credential is required.")
            return
        try:
            report = capacity_report(self)
        except Exception as exc:
            self._send_client_error(503, "capacity_report_unavailable",
                                    "The capacity report is unavailable: %s"
                                    % (exc,))
            return
        body = json.dumps(report, indent=2).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(body)

    def _handle_health(self):
        self.send_response(200)
        self.send_header("Content-Type", "text/plain")
        self.send_header("Content-Length", str(len(b"ok")))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(b"ok")


    def _authorize_control_endpoint(self) -> bool:
        """The status credential gate, shared by the new control endpoints.

        UNCONDITIONALLY authenticated, like _handle_status: a mutating or
        diagnostic control endpoint must never be answerable without the
        credential, whatever the identity mode.
        """
        return authorize_control_request(self)


    def _handle_liveness(self):
        """Distinct PROCESS-liveness probe (OPT-IN health service).

        Plain-text "ok"/"unready" so probe scripts stay trivial; a dead
        upstream says nothing about process liveness.
        """
        health = _generation_service(self, "health_service")
        if health is not None:
            payload = health.liveness()
        else:
            stopping = bool(getattr(self.server, "_stopping", None)
                            and self.server._stopping.is_set())
            payload = {"status": "unready" if stopping else "healthy",
                       "process_alive": not stopping}
        body = str(payload.get("status", "healthy")).encode("ascii")
        self.send_response(200 if payload.get("process_alive", True) else 503)
        self.send_header("Content-Type", "text/plain")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(body)


    def _handle_readiness(self):
        """Distinct SERVING-readiness probe (OPT-IN health service).

        Per-provider-degradable: one failed OPTIONAL provider degrades only
        its route; the gateway is unready only when no CORE provider is
        usable. Unconfigured, reports structurally-derived defaults from the
        live admission controllers without inventing provider health.
        """
        health = _generation_service(self, "health_service")
        runtime = getattr(
            getattr(getattr(self, "server", None), "application", None),
            "runtime", None)
        if runtime is None:
            runtime = getattr(self, "runtime", None)
        application = getattr(getattr(self, "server", None), "application", None)
        generation = getattr(application, "generation", None)
        controllers = getattr(generation, "controllers", None)
        if controllers is None:
            # Directly constructed legacy handlers have no published
            # generation. A real generation's map, including an empty one,
            # is authoritative and must not be mixed with handler mirrors.
            controllers = getattr(self, "admission_controllers", None)
        payload, status_code = compose_serving_readiness(
            health, controllers, runtime)
        body = json.dumps(payload, indent=2).encode("utf-8")
        self.send_response(status_code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(body)


    def _handle_reload(self):
        """Delegate authenticated config reload to its HTTP controller."""
        from gateway.runtime.reload_controller import handle_reload
        return handle_reload(self)

    def _handle_credentials(
        self, rotate: bool = False, create: bool = False,
        reconcile: bool = False,
    ):
        """Delegate managed credential controls to their HTTP controller."""
        from gateway.runtime.credential_controller import handle_credentials
        return handle_credentials(
            self, rotate=rotate, create=create, reconcile=reconcile,
            unique_pairs=_unique_control_json)

    def _handle_opencode_go_usage(self):
        """Delegate the authenticated Go usage snapshot to its controller."""
        from gateway.runtime.opencode_go_usage_controller import handle_opencode_go_usage
        return handle_opencode_go_usage(self)

    def _handle_opencode_catalog(self, *, sync=False):
        """Delegate the authenticated OpenCode catalog to its controller."""
        from gateway.runtime.opencode_catalog_controller import handle_opencode_catalog
        return handle_opencode_catalog(self, sync=sync)

    def _handle_client_api_keys(self, action: str):
        """Delegate the application-key HTTP endpoint to its controller."""
        from gateway.runtime.client_key_controller import handle_client_api_keys
        return handle_client_api_keys(
            self, action, unique_pairs=_unique_control_json)

    def _handle_route_policy(self):
        """Delegate the route-policy HTTP protocol to its controller."""
        from gateway.runtime.route_policy_controller import handle_route_policy
        return handle_route_policy(self, unique_pairs=_unique_control_json)

    def _send_control_json(self, status: int, value: dict):
        body = json.dumps(value, separators=(",", ":")).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(body)
