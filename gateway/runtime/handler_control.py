"""Control-plane HTTP handlers for gateway operations."""
from __future__ import annotations

import hmac
import json
import os
from collections.abc import Mapping
from dataclasses import replace
from typing import Any, Dict

from gateway.config import (
    GenerationConflict, GATEWAY_STATUS_HEADER, LEGACY_GATEWAY_STATUS_HEADER,
    active_generation_config,
    env_rebuild_candidate,
)
from gateway.observability.health import credential_health_readiness
from gateway.runtime import http as _runtime_http_mod
from gateway.runtime.composition import (
    RESTART_REQUIRED_FIELDS,
    RuntimePublicationError,
    restart_required_changes,
)


def _unique_control_json(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON property")
        result[key] = value
    return result


def _jsonable_control_value(value):
    if isinstance(value, Mapping):
        return {str(key): _jsonable_control_value(item)
                for key, item in value.items()}
    if isinstance(value, (tuple, list)):
        return [_jsonable_control_value(item) for item in value]
    return value


#: Per-environment status fields the dashboard and operator CLI consume.
#: The full controller status also carries the top-level aggregates, so
#: embedding it once per route duplicated every field and grew the status
#: payload past the size a local control client can accept.
_ENVIRONMENT_STATUS_FIELDS = (
    "environment", "provider_id", "provider_ids", "endpoint_id",
    "account", "model", "resolved_model",
    "active_upstream", "queued", "max_concurrent_global",
    "max_concurrent_per_client", "max_concurrent_per_credential",
    "max_concurrent_per_model", "model_max_concurrent",
    "health_state", "availability_state", "draining", "shutting_down",
    "cooldown", "cooldown_remaining_seconds", "last_rejection_reason",
    "last_upstream_status", "last_attempt", "last_429_time",
    "consecutive_429s", "recent_429_count", "recent_5xx_count",
    "total_429s", "total_5xxs", "total_transport_errors",
    "recent_transport_error_count", "recent_5xx_models",
    "recent_5xx_unattributed_count", "upstream_failure_category",
    "circuit_state", "account_rate_limit", "model_rate_limits",
    "model_capacity", "client_totals", "active_by_client",
    "active_by_model", "active_by_priority", "queued_by_client",
    "queued_by_model", "shared_budget", "client_identity",
    "effective_max_concurrent", "effective_queue_wait_seconds",
    "rate_limit_scope_source", "request_log_source",
)

#: Maps inside the per-environment view whose size grows with the number of
#: clients, models, or circuits. They are capped so the status payload
#: stays bounded as the gateway's working set grows.
_ENVIRONMENT_MAP_CAPS = {
    "model_capacity": 64,
    "model_rate_limits": 64,
    "client_totals": 64,
    "active_by_client": 64,
    "active_by_model": 64,
    "active_by_priority": 64,
    "queued_by_client": 64,
    "queued_by_model": 64,
}


def _bounded_environment_status(status: Any) -> Dict[str, Any]:
    """Project one environment's controller status onto the fields used.

    The per-environment view exists so a staging 429, degraded streak, or
    open circuit is diagnosable. It does not need to repeat every
    top-level aggregate: the primary environment already publishes those
    at the top level. Keep only the route-scoped fields so the status
    payload stays bounded no matter how many routes are installed.
    """
    if not isinstance(status, Mapping):
        return {}
    bounded = {
        name: _jsonable_control_value(status[name])
        for name in _ENVIRONMENT_STATUS_FIELDS if name in status
    }
    # Cap the maps whose size grows with the gateway's working set.
    for name, cap in _ENVIRONMENT_MAP_CAPS.items():
        value = bounded.get(name)
        if isinstance(value, Mapping) and len(value) > cap:
            kept = dict(list(value.items())[:cap])
            kept["__truncated__"] = len(value) - cap
            bounded[name] = kept
    return bounded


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
        status = dict(self.admission_controller.get_status())
        active_config = self._active_config()
        from gateway.security.identity import client_identity_snapshot
        status["client_identity"] = client_identity_snapshot(
            active_config, self.admission_controllers or {})
        # The dashboard needs an editable view of operational settings. Keep
        # this an explicit allowlist so credentials never enter status. The
        # authenticated local dashboard also needs the actual request-log
        # source to avoid indexing an unrelated checkout file.
        setting_names = (
            "max_concurrent_global", "max_concurrent_per_client",
            "max_concurrent_per_credential",
            "max_concurrent_per_model", "model_max_concurrent",
            "max_queue_wait_seconds", "circuit_breaker_threshold",
            "max_retries_small", "max_retries_medium",
            "max_retries_large", "max_retries_very_large",
            "provider_limits", "client_permissions", "client_quotas",
            "priority_clients", "environment_providers", "routing_policy",
            "declared_models", "declared_providers", "declared_accounts",
            "batch_enabled", "batch_execution_mode",
            "batch_max_job_size", "batch_max_active_jobs",
            "batch_scheduling_priority", "batch_budget_usd",
            "batch_retention_seconds",
            "batch_client_permissions", "batch_provider_permissions",
        )
        status["settings"] = {}
        for name in setting_names:
            value = _jsonable_control_value(getattr(active_config, name))
            status["settings"][name] = value
        # Batch inference is an operator-visible policy block: report each
        # effective value AND where it is enforced so the interface never
        # mints an enforcement claim of its own. Most batch controls are
        # enforced by the gateway's local job store/executor; an execution
        # mode that resolves to native delegates the schedule to the provider.
        from gateway.providers.capabilities import native_batch_mode
        from gateway.providers import get as _provider_get
        from gateway.providers.types import FEATURE_NATIVE_BATCH
        per_provider: Dict[str, Any] = {}
        if getattr(active_config, "batch_enabled", False):
            provider_ids = {str(getattr(active_config, "provider_id", ""))}
            provider_ids.update(str(v) for v in
                                (getattr(active_config, "environment_providers", {}) or {}).values())
            for pname in sorted(item for item in provider_ids if item):
                try:
                    caps = _provider_get(pname).capabilities()
                    per_provider[pname] = {
                        "native_batch": bool(caps.has_feature(FEATURE_NATIVE_BATCH)),
                        "mode": native_batch_mode(caps),
                    }
                except Exception:
                    per_provider[pname] = {
                        "native_batch": False, "mode": "gateway_managed"}
        status["batch_policy"] = {
            "enabled": bool(getattr(active_config, "batch_enabled", False)),
            "enforcement": {
                "batch_enabled": "local",
                "batch_execution_mode": "local",
                "batch_max_job_size": "local",
                "batch_max_active_jobs": "local",
                "batch_scheduling_priority": "local",
                "batch_budget_usd": "local",
                "batch_retention_seconds": "local",
                "batch_client_permissions": "local",
                "batch_provider_permissions": "local",
            },
            "provider_modes": per_provider,
        }
        # Classify every published setting so an operator interface can
        # say whether a value can be changed live, needs a restart, or is
        # read-only. The classification is derived from the same
        # authoritative restart list the reload path enforces, so the
        # interface cannot promise a hot reload the gateway would reject.
        status["setting_mutability"] = {
            name: ("restart_required"
                   if name in RESTART_REQUIRED_FIELDS else "hot_reloadable")
            for name in setting_names
        }
        status["restart_required_settings"] = sorted(RESTART_REQUIRED_FIELDS)
        log_path = str(getattr(active_config, "log_file", "") or "").strip()
        status["request_log_source"] = {
            "configured": bool(log_path),
            "path": (os.path.abspath(os.path.expanduser(log_path))
                if log_path else ""),
        }
        status["provider_ids"] = sorted({
            str(getattr(controller, "shared_provider_id",
                        getattr(controller, "_provider_id", "")))
            for controller in (self.admission_controllers or {}).values()
            if getattr(controller, "shared_provider_id",
                       getattr(controller, "_provider_id", ""))
        })
        status["generation"] = getattr(active_config, "generation", 0)
        status["route_environments"] = sorted(
            {str(getattr(active_config, "provider_id", ""))}
            | set((getattr(active_config, "upstreams", {}) or {}).keys()))
        from gateway.credentials import route_state
        status["disabled_routes"] = route_state.disabled_snapshot()
        status["route_policies"] = {
            name: route_state.route_status(name)
            for name in status["route_environments"]
        }
        status["telemetry_logging_degraded"] = bool(self.log_degraded)
        try:
            from gateway.providers.connection_pool import (
                _DIRECT_CONNECTION_POOL,
            )
            status["upstream_connection_pool"] = (
                _DIRECT_CONNECTION_POOL.stats())
        except Exception:
            status["upstream_connection_pool"] = {"available": False}
        # Report the effective immutable generation policy, not the live
        # environment: changing an environment variable cannot change an
        # already-published transport snapshot. This remains credential-free
        # and is covered by the same status-authentication gate above.
        try:
            application = getattr(
                getattr(self, "server", None), "application", None)
            runtime = getattr(application, "runtime", None)
            generation = getattr(runtime, "generation", None)
            if generation is None:
                status["upstream_transport_policy"] = {"available": False}
            else:
                status["upstream_transport_policy"] = {
                    "connection_reuse_enabled_globally": bool(getattr(
                        generation, "transport_allow_connection_reuse", False)),
                    "connection_reuse_providers": list(getattr(
                        generation, "transport_connection_reuse_providers", ())
                        or ()),
                }
        except Exception:
            status["upstream_transport_policy"] = {"available": False}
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
                environments[name] = _bounded_environment_status(
                    controller.get_status())
            except Exception:
                continue
        if not environments:
            environments[status.get("environment", "primary")] = status
        status["environments"] = environments
        from gateway.runtime.server import runtime_capacity_snapshot
        status["runtime_capacity"] = runtime_capacity_snapshot(
            getattr(self, "server", None),
            self.admission_controllers or {},
        )
        # Provider availability is separate from request-outcome aggregates.
        # Keep this readiness snapshot behind the status credential.
        from gateway.observability.health import operational_health_snapshot
        health = getattr(self, "health_service", None)
        status["operational_health"] = operational_health_snapshot(
            health, self.admission_controllers or {})
        status["provider_readiness"] = status["operational_health"]["readiness"]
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

        UNCONDITIONALLY authenticated, like _handle_status: a mutating or
        diagnostic control endpoint must never be answerable without the
        credential, whatever the identity mode.
        """
        presented = (self.headers.get(GATEWAY_STATUS_HEADER, "")
                     or self.headers.get(LEGACY_GATEWAY_STATUS_HEADER, ""))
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
        from gateway.observability.health import operational_health_snapshot
        health = getattr(self, "health_service", None)
        snapshot = operational_health_snapshot(
            health, getattr(self, "admission_controllers", None) or {})
        payload = snapshot["readiness"]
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
        # Provider readiness is OPT-IN through the operational views
        # (LOCUS_OPERATIONAL_VIEWS). When the operator has NOT configured
        # them, a readiness that merely says "provider health is not being
        # scored" must not become an unexplained PERMANENT 503: the gateway
        # can still serve. Report not-configured/unknown (HTTP 200) whenever
        # every GENUINE serving gate is clean, and keep 503 reserved for the
        # real not-ready conditions (draining/unavailable admission, an
        # incomplete runtime publication, credential-health degradation that
        # blocks ready, or — when provider views ARE configured — no usable
        # core provider). Liveness is untouched: process-level, always 200
        # unless the process is explicitly stopping.
        credential_blocks = bool(_chr.get("blocks_ready"))
        admission_state = (payload.get("admission") or {}).get("state")
        views_configured = health is not None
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
        genuine_gates_clean = (
            admission_state == "ready"
            and not bool(publication_failure)
            and not credential_blocks
        )
        if payload.get("ready"):
            status_code = 200
        elif views_configured:
            # Provider views are a configured, operator-selected gate:
            # not-ready here is a genuine serving failure.
            status_code = 503
        elif genuine_gates_clean:
            # Operational views are simply NOT configured (operator choice)
            # and every genuine serving gate is clean. This is not an outage:
            # report not-configured/unknown instead of a permanent 503.
            status_code = 200
            payload.setdefault("degraded_reasons", []).append(
                "provider_readiness_not_configured")
        else:
            status_code = 503
        body = json.dumps(payload, indent=2).encode("utf-8")
        self.send_response(status_code)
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
        presented = (self.headers.get(GATEWAY_STATUS_HEADER, "")
                     or self.headers.get(LEGACY_GATEWAY_STATUS_HEADER, ""))
        status_secret = active_generation_config(self).status_api_key
        if not (
            presented and status_secret
            and hmac.compare_digest(presented, status_secret)
        ):
            self._send_client_error(
                401, "invalid_status_key",
                "a valid X-Locus-Gateway-Status-Key is required for reload",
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

    def _handle_credentials(self, rotate: bool = False, create: bool = False):
        """Authenticated, secret-safe credential inventory, creation, rotation."""
        if not self._authorize_control_endpoint():
            self._send_client_error(401, "gateway_authentication_required",
                                    "A valid status credential is required.")
            return
        manager = getattr(self, "credential_manager", None)
        if manager is None:
            self._send_control_json(503, {"available": False,
                "message": "Managed credential storage is not configured.",
                "remediation": (
                    "Set LOCUS_CREDENTIAL_MANAGER=1 in the gateway service "
                    "environment and restart the gateway to enable managed "
                    "provider credential storage.")})
            return
        if not rotate and not create:
            raw = manager.status()
            credentials = []
            for row in raw.get("credentials", ()):
                credentials.append({key: row.get(key) for key in (
                    "credential_id", "provider", "account", "version", "status",
                    "fingerprint", "expires_at", "expired_now", "inflight")})
            providers = sorted({row["provider"] for row in credentials if row.get("provider")})
            capabilities = {}
            from gateway.providers.capabilities import native_batch_mode
            from gateway.providers.types import FEATURE_NATIVE_BATCH
            for provider in providers:
                adapter = manager.provider_adapter(provider)
                caps = None
                try:
                    caps = adapter.capabilities()
                except Exception:
                    caps = None
                capabilities[provider] = {
                    "validation_supported": bool(adapter.supports_validate()),
                    "revocation_supported": bool(adapter.supports_revoke()),
                    "native_batch": bool(
                        caps is not None and caps.has_feature(FEATURE_NATIVE_BATCH)),
                    "batch_mode": native_batch_mode(caps) if caps is not None
                        else "gateway_managed",
                }
            self._send_control_json(200, {"available": True,
                "credentials": credentials, "provider_capabilities": capabilities})
            return
        if create:
            self._create_managed_credential(manager)
            return
        try:
            raw = _runtime_http_mod.read_control_body(self)
            payload = json.loads(raw, object_pairs_hook=_unique_control_json)
            if (not isinstance(payload, dict) or set(payload) != {"provider", "account", "secret"}
                    or any(not isinstance(payload[k], str) for k in payload)
                    or not payload["provider"] or not payload["account"]
                    or not payload["secret"]):
                raise ValueError("provider, account, and secret are required")
            if len(payload["provider"]) > 96 or len(payload["account"]) > 96 or len(payload["secret"]) > 8192:
                raise ValueError("credential rotation field exceeds its size limit")
            active_config = self._active_config()
            require_validation = (
                getattr(active_config, "security_profile", "compatibility")
                == "hardened"
                and not getattr(
                    active_config,
                    "allow_unverified_credential_rotation",
                    False,
                )
            )
            result = manager.rotate(
                payload["provider"], payload["account"], payload["secret"],
                actor="dashboard",
                require_provider_validation=require_validation,
            )
        except _runtime_http_mod.ControlBodyError as exc:
            self._send_client_error(exc.status, exc.code, str(exc))
            return
        except (ValueError, TypeError, json.JSONDecodeError) as exc:
            self._send_client_error(400, "invalid_credential_rotation", str(exc))
            return
        except Exception:
            self._send_client_error(400, "credential_rotation_failed",
                                    "Credential rotation was rejected.")
            return
        def safe_record(record):
            if record is None:
                return None
            data = record.as_dict()
            return {key: data.get(key) for key in (
                "credential_id", "provider", "account", "version", "status",
                "fingerprint", "expires_at")}
        self._send_control_json(200 if result.success else 400, {
            "success": result.success,
            "promoted": safe_record(result.promoted),
            "retired": safe_record(result.retired),
            "validation_performed": result.validation_performed,
            "provider_revocation_performed": result.provider_revocation_performed,
            "failure_reason": "rotation rejected" if not result.success else "",
        })

    def _create_managed_credential(self, manager):
        """Register a NEW managed provider credential.

        Creation reuses the credential manager's own register path so the
        durable store, secret backend, fingerprinting, and audit trail
        stay owned by one authority. The submitted secret is never echoed
        back; the response carries only the internal reference and the
        fingerprint.
        """
        try:
            raw = _runtime_http_mod.read_control_body(self)
            payload = json.loads(raw, object_pairs_hook=_unique_control_json)
            if (not isinstance(payload, dict)
                    or set(payload) - {"provider", "account", "secret", "expires_at"}
                    or any(not isinstance(payload.get(k), str)
                           for k in ("provider", "account", "secret"))
                    or not payload.get("provider") or not payload.get("account")
                    or not payload.get("secret")):
                raise ValueError("provider, account, and secret are required")
            if (len(payload["provider"]) > 96 or len(payload["account"]) > 96
                    or len(payload["secret"]) > 8192):
                raise ValueError("credential field exceeds its size limit")
            expires_at = None
            if payload.get("expires_at") is not None:
                raw_expiry = payload.get("expires_at")
                if isinstance(raw_expiry, bool) or not isinstance(raw_expiry, (int, float)):
                    raise ValueError("expires_at must be a unix timestamp")
                expires_at = float(raw_expiry)
            record = manager.register(
                payload["provider"], payload["account"], payload["secret"],
                expires_at=expires_at, actor="dashboard",
            )
        except _runtime_http_mod.ControlBodyError as exc:
            self._send_client_error(exc.status, exc.code, str(exc))
            return
        except (ValueError, TypeError, json.JSONDecodeError) as exc:
            self._send_client_error(400, "invalid_credential_creation", str(exc))
            return
        except Exception:
            self._send_client_error(400, "credential_creation_failed",
                                    "Credential creation was rejected.")
            return
        data = record.as_dict()
        # Multiple managed keys for one provider/account are permitted by the
        # credential manager, so registering a second key for an identity
        # that already has one is not an error. Say so, otherwise the
        # operator cannot tell a deliberate addition of a spare identity
        # from an accidental duplicate registration.
        #
        # Count DISTINCT credential ids, not inventory rows. The inventory
        # carries one row per key VERSION, so a rotated credential (retired
        # version plus active version) contributes two rows while remaining
        # ONE logical key for the identity. Counting rows would report more
        # existing keys than the identity actually has.
        existing = len({
            row.get("credential_id")
            for row in (manager.status().get("credentials") or ())
            if row.get("provider") == payload["provider"]
            and row.get("account") == payload["account"]
            and row.get("credential_id") != record.credential_id
        })
        self._send_control_json(200, {
            "success": True,
            "credential": {key: data.get(key) for key in (
                "credential_id", "provider", "account", "version", "status",
                "fingerprint", "expires_at")},
            "existing_for_identity": existing,
        })

    def _handle_client_api_keys(self, action: str):
        """List and manage verifier-only Locus application keys."""
        if not self._authorize_control_endpoint():
            self._send_client_error(401, "gateway_authentication_required",
                                    "A valid status credential is required.")
            return
        config = self._active_config()
        if not getattr(config, "client_key_store_path", ""):
            self._send_control_json(503, {
                "available": False,
                "message": "Locus application key storage is not configured.",
                "remediation": (
                    "Set LOCUS_CLIENT_KEY_STORE and an explicit "
                    "LOCUS_PRODUCTION_ENVIRONMENTS inventory, then restart."),
            })
            return
        try:
            from gateway.credentials.client_api_keys import client_api_key_store
            store = client_api_key_store(config.client_key_store_path)
            if action == "list":
                self._send_control_json(200, {
                    "available": True,
                    "production_environments": list(config.production_environments),
                    "keys": [key.public_dict() for key in store.list_keys()],
                })
                return
            raw = _runtime_http_mod.read_control_body(self)
            payload = json.loads(raw, object_pairs_hook=_unique_control_json)
            if not isinstance(payload, dict):
                raise ValueError("request body must be an object")
            if action == "create":
                if set(payload) - {"name", "environments", "applications"} \
                        or not isinstance(payload.get("name"), str):
                    raise ValueError("name and optional environments are required")
                environments = payload.get(
                    "environments", list(config.production_environments))
                if not isinstance(environments, list) or any(
                        not isinstance(item, str) for item in environments):
                    raise ValueError("environments must be a list of route names")
                applications = payload.get("applications")
                if applications is not None:
                    if (not isinstance(applications, list)
                            or not applications
                            or any(not isinstance(item, str)
                                   for item in applications)):
                        raise ValueError(
                            "applications must be a list of client names")
                    if len(set(applications)) != len(applications):
                        raise ValueError("duplicate application name")
                name = payload["name"]
                from gateway.security.client_key_policy import (
                    application_key_grant_error,
                )
                grant_error = application_key_grant_error(
                    config, name, environments, applications or ())
                if grant_error:
                    raise ValueError(grant_error)
                key, secret = store.create(
                    name, environments, config.production_environments,
                    applications)
            elif action == "rotate":
                if set(payload) != {"name"} or not isinstance(payload.get("name"), str):
                    raise ValueError("name is required")
                active_key = next((item for item in store.list_keys()
                                   if item.name == payload["name"]
                                   and item.revoked_at is None), None)
                if active_key is None:
                    raise ValueError("no active key exists for this client")
                from gateway.security.client_key_policy import (
                    application_key_grant_error,
                )
                grant_error = application_key_grant_error(
                    config, payload["name"], active_key.environments,
                    active_key.applications)
                if grant_error:
                    raise ValueError(grant_error)
                key, secret = store.rotate(
                    payload["name"], config.production_environments)
            elif action == "revoke":
                if set(payload) != {"name"} or not isinstance(payload.get("name"), str):
                    raise ValueError("name is required")
                key = store.revoke(payload["name"])
                self._send_control_json(200, {
                    "success": True, "key": key.public_dict()})
                return
            else:
                self._send_client_error(404, "not_found", "not found")
                return
        except _runtime_http_mod.ControlBodyError as exc:
            self._send_client_error(exc.status, exc.code, str(exc))
            return
        except Exception as exc:
            from gateway.credentials.client_api_keys import ClientAPIKeyStoreUnavailable
            if isinstance(exc, ClientAPIKeyStoreUnavailable):
                self._send_client_error(
                    503, "client_api_key_store_unavailable",
                    "Locus application key storage is unavailable.")
                return
            if isinstance(exc, (ValueError, TypeError, json.JSONDecodeError)):
                self._send_client_error(
                    400, "invalid_client_api_key_request", str(exc))
                return
            self._send_client_error(
                503, "client_api_key_store_unavailable",
                "Locus application key storage is unavailable.")
            return
        # The only response containing plaintext is creation or rotation; it
        # is returned exactly once and never written to persistent metadata.
        self._send_control_json(200, {
            "success": True, "key": key.public_dict(), "secret": secret})

    def _handle_route_policy(self):
        """Toggle an existing environment route through the shared registry."""
        if not self._authorize_control_endpoint():
            self._send_client_error(401, "gateway_authentication_required",
                                    "A valid status credential is required.")
            return
        try:
            raw = _runtime_http_mod.read_control_body(self)
            payload = json.loads(raw, object_pairs_hook=_unique_control_json)
            if (not isinstance(payload, dict) or set(payload) - {"action", "environment", "reason"}
                    or payload.get("action") not in ("enable", "disable")
                    or not isinstance(payload.get("environment"), str)
                    or not payload["environment"] or len(payload["environment"]) > 96
                    or ("reason" in payload and
                        (not isinstance(payload["reason"], str)
                         or len(payload["reason"]) > 256
                         or any(ord(ch) < 32 for ch in payload["reason"])) )):
                raise ValueError("action and environment are required")
            from gateway.credentials import route_state
            if payload["action"] == "disable":
                result = route_state.disable_route(payload["environment"],
                    str(payload.get("reason", "dashboard operator action"))[:256])
            else:
                result = route_state.enable_route(payload["environment"])
        except _runtime_http_mod.ControlBodyError as exc:
            self._send_client_error(exc.status, exc.code, str(exc))
            return
        except (ValueError, TypeError, json.JSONDecodeError) as exc:
            self._send_client_error(400, "invalid_route_policy", str(exc))
            return
        except Exception:
            self._send_client_error(400, "route_policy_rejected",
                                    "Route policy change was rejected.")
            return
        self._send_control_json(200, result)

    def _send_control_json(self, status: int, value: dict):
        body = json.dumps(value, separators=(",", ":")).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(body)
