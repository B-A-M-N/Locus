"""Authenticated HTTP configuration reload protocol."""

from __future__ import annotations

import json
from dataclasses import replace
from typing import Any

from gateway.config import (
    GenerationConflict,
    active_generation_config,
    env_rebuild_candidate,
)
from gateway.runtime.control_auth import authorize_control_request
from gateway.runtime import http as _runtime_http_mod
from gateway.runtime.composition import (
    RuntimePublicationError,
    adopt_handler_runtime,
    publish_runtime_to_handler,
    restart_required_changes,
)


def handle_reload(handler: Any) -> None:
    """Authenticate, validate, and publish one administrative config reload.

    The handler remains the HTTP framing adapter. `ConfigManager` validates
    candidates, and `GatewayRuntime` remains the only prepare/install/publish
    authority for generations.
    """
    server = getattr(handler, "server", None)
    try:
        # Do not treat a mock's auto-created ``application`` attribute as an
        # attached serving boundary. Production assigns this on the server
        # instance in ``serve_gateway``.
        application = (vars(server).get("application")
                       if server is not None else None)
    except TypeError:
        application = None
    has_serving_application = application is not None
    serving_runtime = getattr(application, "runtime", None)
    config_manager = (
        getattr(serving_runtime, "manager", None)
        if has_serving_application
        else getattr(handler, "config_manager", None))
    if config_manager is None:
        handler._send_client_error(
            404, "config_reload_unavailable",
            "configuration reload is not enabled on this gateway",
        )
        return
    if not authorize_control_request(handler):
        handler._send_client_error(
            401, "invalid_status_key",
            "a valid X-Locus-Gateway-Status-Key is required for reload",
        )
        return
    try:
        raw = _runtime_http_mod.read_control_body(handler)
    except _runtime_http_mod.ControlBodyError as exc:
        handler._send_client_error(exc.status, exc.code, str(exc))
        return
    try:
        candidate_kwargs, expected_generation = (
            _runtime_http_mod.parse_reload_envelope(raw)
        )
    except _runtime_http_mod.ControlBodyError as exc:
        handler._send_client_error(exc.status, exc.code, str(exc))
        return

    previous_generation = config_manager.generation
    try:
        if candidate_kwargs:
            # Body updates layer on the active config, never a stale startup
            # snapshot, so consecutive reloads do not revert one another.
            candidate = replace(active_generation_config(handler), **{
                key: value for key, value in candidate_kwargs.items()
                if key != "generation"
            })
            candidate.generation = 0
        else:
            # Preserve the active credential when the environment omits it.
            active = active_generation_config(handler)
            candidate = env_rebuild_candidate(
                getattr(active, "status_api_key", ""))
        restart_blocked = restart_required_changes(
            active_generation_config(handler), candidate)
        if restart_blocked:
            handler._send_client_error(
                400, "restart_required",
                "reload changes restart-required settings "
                f"({', '.join(sorted(restart_blocked))}); restart the "
                f"gateway; generation {previous_generation} remains active",
            )
            return

        handler_cls = type(handler)
        runtime = (serving_runtime if has_serving_application
                   else getattr(handler_cls, "runtime", None))
        if runtime is None or getattr(runtime, "manager", None) is not config_manager:
            # Legacy direct-handler fixtures may lack the composition root;
            # adopt their current bindings once, then use the same publisher.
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
        handler._send_client_error(409, exc.code, str(exc))
        return
    except RuntimePublicationError as exc:
        handler._send_client_error(
            503, "runtime_publication_incomplete", str(exc))
        return
    except Exception as exc:
        handler._send_client_error(
            400, "config_reload_rejected",
            f"configuration rejected; generation {previous_generation} "
            f"remains active ({exc})",
        )
        return

    try:
        publish_runtime_to_handler(runtime, handler_cls)
    except RuntimePublicationError as exc:
        handler._send_client_error(
            503, "runtime_publication_incomplete", str(exc))
        return
    except Exception as exc:
        handler._send_client_error(
            503, "runtime_publication_incomplete",
            f"generation {new_generation} was installed but handler "
            f"publication failed: {exc}",
        )
        return

    audit_log = getattr(runtime, "audit_log", None)
    if serving_runtime is None and audit_log is None:
        audit_log = getattr(handler, "operational_audit_log", None)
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

    body = json.dumps({
        "ok": True,
        "generation": new_generation,
        "previous_generation": previous_generation,
    }).encode("utf-8")
    handler.send_response(200)
    handler.send_header("Content-Type", "application/json")
    handler.send_header("Content-Length", str(len(body)))
    handler.send_header("Connection", "close")
    handler.end_headers()
    handler.wfile.write(body)
