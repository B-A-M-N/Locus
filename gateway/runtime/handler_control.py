"""Control-plane HTTP handlers for gateway operations."""
from __future__ import annotations

import hmac
import json
from dataclasses import replace
from typing import Any, Dict

from gateway.config import (
    GenerationConflict, GATEWAY_STATUS_HEADER, active_generation_config,
    env_rebuild_candidate,
)
from gateway.observability.health import credential_health_readiness
from gateway.runtime import http as _runtime_http_mod
from gateway.runtime.composition import (
    RuntimePublicationError,
    restart_required_changes,
)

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
        # (/__fi_gateway_health, /__fi_gateway_liveness,
        # /__fi_gateway_readiness).
        if not self._authorize_control_endpoint():
            self._send_client_error(401, "gateway_authentication_required",
                                    "A valid status credential is required.")
            return
        status = dict(self.admission_controller.get_status())
        active_config = self._active_config()
        # The dashboard needs an editable view of operational settings. Keep
        # this an explicit allowlist so credentials and internal paths never
        # enter the public status document.
        setting_names = (
            "max_concurrent_global", "max_concurrent_per_client",
            "max_concurrent_per_credential",
            "max_concurrent_per_model", "model_max_concurrent",
            "max_queue_wait_seconds", "circuit_breaker_threshold",
            "max_retries_small", "max_retries_medium",
            "max_retries_large", "max_retries_very_large",
            "provider_limits",
        )
        status["settings"] = {
            name: (dict(getattr(active_config, name))
                   if name == "provider_limits" else getattr(active_config, name))
            for name in setting_names
        }
        status["provider_ids"] = sorted({
            str(getattr(controller, "shared_provider_id",
                        getattr(controller, "_provider_id", "")))
            for controller in (self.admission_controllers or {}).values()
            if getattr(controller, "shared_provider_id",
                       getattr(controller, "_provider_id", ""))
        })
        status["generation"] = getattr(active_config, "generation", 0)
        status["telemetry_logging_degraded"] = bool(self.log_degraded)
        try:
            _receipt = dict(
                getattr(self, "deployment_receipt", None)
                or getattr(type(self), "deployment_receipt", None)
                or {})
        except Exception:
            _receipt = {}
        if _receipt:
            status["deployment"] = _receipt
        environments: Dict[str, Any] = {}
        for name, controller in (self.admission_controllers or {}).items():
            try:
                environments[name] = controller.get_status()
            except Exception:
                continue
        if not environments:
            environments[status.get("environment", "primary")] = status
        status["environments"] = environments
        # Provider availability is separate from request-outcome aggregates.
        # Keep this readiness snapshot behind the status credential.
        health = getattr(self, "health_service", None)
        status["provider_readiness"] = (
            health.readiness() if health is not None else {
                "status": "unknown", "ready": False, "providers": [],
            }
        )
        # OPT-IN operational views: an ADDITIONAL sub-object behind the SAME
        # auth gate (or absent entirely when the views are unconfigured).
        views = getattr(self, "operational_views", None)
        if views is not None:
            try:
                status["operational_views"] = views.snapshot()
            except Exception:
                status["operational_views"] = {"error": "views_unavailable"}
        body = json.dumps(status, indent=2).encode("utf-8")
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

        UNCONDITIONALLY authenticated (unlike _handle_status, which gates only
        when some environment is in authenticated identity mode): a mutating
        or diagnostic control endpoint must never be answerable without the
        credential, whatever the identity mode.
        """
        presented = self.headers.get(GATEWAY_STATUS_HEADER, "")
        status_secret = active_generation_config(self).status_api_key
        return bool(
            presented and status_secret
            and hmac.compare_digest(presented, status_secret)
        )


    def _handle_liveness(self):
        """Distinct PROCESS-liveness probe (OPT-IN health service).

        Plain-text "ok"/"unready" so probe scripts stay trivial; a dead
        upstream says nothing about process liveness.
        """
        health = getattr(self, "health_service", None)
        payload = health.liveness() if health is not None else {
            "status": "healthy", "process_alive": True}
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
        health = getattr(self, "health_service", None)
        if health is not None:
            payload = health.readiness()
        else:
            payload = {"status": "unknown", "ready": False,
                       "core_usable": [], "degraded_providers": []}
        # P1-8: durable credential-health state is part of readiness
        # (see gateway.observability.health.credential_health_readiness
        # for the contract). When durability is opted in and degraded,
        # the gateway is not ready: required exclusions may be unknown.
        from gateway.observability.health import (
            credential_health_readiness)
        _chr = credential_health_readiness()
        payload["credential_health_persistence"] = _chr["section"]
        if _chr["blocks_ready"]:
            payload["ready"] = False
            payload["status"] = "unready"
            payload.setdefault("degraded_reasons", []).append(
                "credential_health_persistence_degraded")
        runtime = getattr(
            getattr(getattr(self, "server", None), "application", None),
            "runtime", None)
        if runtime is None:
            runtime = getattr(self, "runtime", None)
        publication_failure = tuple(
            getattr(runtime, "publication_failure", ()) or ())
        payload["runtime_publication"] = {
            "generation": int(getattr(
                getattr(runtime, "generation", None), "generation", 0) or 0),
            "ready": not bool(publication_failure),
            "failed_effects": list(publication_failure),
        }
        if publication_failure:
            payload["ready"] = False
            payload["status"] = "unready"
            payload.setdefault("degraded_reasons", []).append(
                "runtime_publication_incomplete")
        body = json.dumps(payload, indent=2).encode("utf-8")
        self.send_response(200 if payload.get("ready") else 503)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(body)


    def _handle_reload(self):
        """Authenticated administrative config reload (OPT-IN config_manager).

        UNCONDITIONALLY requires the status credential — unlike _handle_status,
        which only gates in authenticated identity mode: a mutating control
        action must never be answerable without the credential. The candidate
        is validated COMPLETELY by ConfigManager.install before publication:
        on failure the previous valid generation stays active and unchanged.
        Body: {"config": {...GatewayConfig kwargs...}, "expected_generation":
        N} (both optional; absent config -> rebuild from the current
        FI_GW_* environment; absent expected_generation -> no precondition).
        A body that changes socket binding or worker topology (bind, port,
        max_inbound_connections, request_header_timeout, log_file) is
        rejected: those settings require a restart. Provider bindings,
        client permissions, routing policy and admission limits are rebuilt
        into new runtime objects and published atomically; in-flight
        requests keep their pinned generation and drain on the old objects.
        """
        config_manager = getattr(self, "config_manager", None)
        if config_manager is None:
            self._send_client_error(
                404, "config_reload_unavailable",
                "configuration reload is not enabled on this gateway",
            )
            return
        presented = self.headers.get(GATEWAY_STATUS_HEADER, "")
        status_secret = active_generation_config(self).status_api_key
        if not (
            presented and status_secret
            and hmac.compare_digest(presented, status_secret)
        ):
            self._send_client_error(
                401, "invalid_status_key",
                "a valid X-FI-Gateway-Status-Key is required for reload",
            )
            return
        # Control-plane body discipline lives in gateway/: bounded
        # read with ceiling + deadline, then typed envelope validation.
        # No direct rfile access here -- oversized, truncated, malformed,
        # contradictory, or stalled bodies are rejected before any
        # installation is attempted, leaving the active generation
        # unchanged.
        try:
            raw = _runtime_http_mod.read_control_body(self)
        except _runtime_http_mod.ControlBodyError as exc:
            self._send_client_error(exc.status, exc.code, str(exc))
            return
        try:
            candidate_kwargs, expected_generation = (
                _runtime_http_mod.parse_reload_envelope(raw)
            )
        except _runtime_http_mod.ControlBodyError as exc:
            self._send_client_error(exc.status, exc.code, str(exc))
            return
        previous_generation = config_manager.generation
        try:
            if candidate_kwargs:
                # Compose on the ACTIVE generation: a body reload must layer
                # onto the currently installed config, never onto the stale
                # startup one (consecutive reloads would otherwise revert
                # each other).
                candidate = replace(active_generation_config(self), **{
                    k: v for k, v in candidate_kwargs.items()
                    if k != "generation"
                })
                candidate.generation = 0
            else:
                # Env rebuild. The credential that authorised THIS reload is
                # the one active at this moment; _env_rebuild_candidate
                # carries it over when the environment does not mention
                # FI_GW_STATUS_API_KEY (an empty key would fail closed and
                # lock the operator out of the control plane).
                candidate = env_rebuild_candidate(status_secret)
            # Restart-required settings are rejected before anything is
            # built or installed: changing them needs a new listener.
            restart_blocked = restart_required_changes(
                active_generation_config(self), candidate)
            if restart_blocked:
                self._send_client_error(
                    400, "restart_required",
                    "reload changes restart-required settings "
                    f"({', '.join(sorted(restart_blocked))}); restart the "
                    f"gateway; generation {previous_generation} remains active",
                )
                return
            # Prepare the complete executable generation BEFORE publication:
            # an invalid adapter, provider or policy binding rejects the
            # reload here, with the previous generation fully active. The
            # runtime is the single publication authority: preparation and
            # installation share one lock, so the manager and the runtime
            # can never publish independently (no mixed generations).
            handler_cls = type(self)
            runtime = getattr(handler_cls, "runtime", None)
            if runtime is None or getattr(runtime, "manager", None) is not config_manager:
                # Handler wired without the composition root (legacy
                # fixtures, pre-runtime startup): adopt the current
                # bindings once, then use the same publication API.
                from gateway.runtime.composition import (
                    adopt_handler_runtime)
                runtime = adopt_handler_runtime(
                    handler_cls, config_manager,
                    getattr(handler_cls, "operational_audit_log", None))
                handler_cls.runtime = runtime
            prepared = runtime.prepare_generation(
                candidate, source="admin-reload")
            installed = runtime.install_generation(
                prepared, expected=expected_generation)
            new_generation = installed.generation
        except GenerationConflict as exc:
            self._send_client_error(409, exc.code, str(exc))
            return
        except RuntimePublicationError as exc:
            self._send_client_error(
                503, "runtime_publication_incomplete", str(exc))
            return
        except Exception as exc:
            # ConfigValidationError (or any candidate-construction failure):
            # the PREVIOUS generation stays active and unchanged.
            self._send_client_error(
                400, "config_reload_rejected",
                f"configuration rejected; generation {previous_generation} "
                f"remains active ({exc})",
            )
            return
        # Publish the installed generation through the single boundary.
        # In-flight requests pinned the previous generation (config snapshot
        # plus instance-level binding references) and drain on the old
        # objects.
        from gateway.runtime.composition import publish_runtime_to_handler
        publish_runtime_to_handler(runtime, handler_cls)
        audit_log = getattr(self, "operational_audit_log", None)
        if audit_log is not None:
            try:
                audit_log.record_configuration_change(
                    actor="admin-reload",
                    target="gateway.config",
                    detail={
                        "previous_generation": previous_generation,
                        "new_generation": new_generation,
                        "source": installed.source,
                    },
                )
            except Exception:
                pass
        # The publish boundary above already moved every handler attribute
        # (including config) to the newly active generation, so the control
        # plane can never observe a stale startup config. In-flight requests
        # are unaffected: they pinned their generation per request in
        # _proxy() as an INSTANCE attribute, which shadows this class
        # attribute for the duration of that request.
        body = json.dumps({
            "ok": True,
            "generation": new_generation,
            "previous_generation": previous_generation,
        }).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(body)
