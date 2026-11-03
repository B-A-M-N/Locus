"""Operator control socket wiring for a running gateway server."""

from __future__ import annotations

import os
import threading
import time
from typing import Any, Callable


def start_operator_control(config: Any, handler: Any, server: Any,
                           stop_receipt: Callable[..., dict]) -> Any:
    """Start the authenticated Unix control plane when configured.

    The callbacks close over the active HTTP server and handler class so
    control operations always act on the currently published runtime.
    Returns the started control server, or ``None`` when disabled.
    """
    control_token = (getattr(config, "status_api_key", "") or "").strip()
    if not control_token:
        print("Control: disabled (LOCUS_STATUS_API_KEY is not set)")
        return None

    from gateway.control.handlers import ControlHandlers, default_socket_path
    from gateway.control.server import ControlError, ControlServer

    def controllers():
        try:
            return dict(getattr(handler, "admission_controllers", None) or {})
        except Exception:
            return {}

    def snapshot(controller):
        try:
            status = controller.get_status()
        except Exception as exc:
            return {"error": type(exc).__name__}
        return {
            "draining": bool(status.get("draining", False)),
            "shutting_down": bool(status.get("shutting_down", False)),
            "active_upstream": status.get("active_upstream", 0),
            "queued": status.get("queued", 0),
        }

    def status():
        receipt = dict(getattr(handler, "deployment_receipt", None) or {})
        started = receipt.get("startup_time") or time.time()
        try:
            uptime = max(0.0, time.time() - float(started))
        except (TypeError, ValueError):
            uptime = 0.0
        application = getattr(server, "application", None)
        generation = getattr(application, "generation", None)
        if generation is None:
            generation = getattr(
                getattr(handler, "runtime", None), "generation", None)
        if generation is None:
            transport_policy = {"available": False}
        else:
            transport_policy = {
                "connection_reuse_enabled_globally": bool(getattr(
                    generation, "transport_allow_connection_reuse", False)),
                "connection_reuse_providers": list(getattr(
                    generation, "transport_connection_reuse_providers", ())
                    or ()),
            }
        from gateway.security.identity import client_identity_snapshot
        generation_config = getattr(generation, "config", None)
        identity_controllers = getattr(generation, "controllers", None)
        if generation is None:
            generation_config = getattr(handler, "config", config)
            identity_controllers = controllers()
        from gateway.runtime.server import runtime_capacity_snapshot
        return {
            "deployment_receipt": receipt,
            "uptime_seconds": round(uptime, 3),
            "upstream_transport_policy": transport_policy,
            "client_identity": client_identity_snapshot(
                generation_config, identity_controllers),
            "runtime_capacity": runtime_capacity_snapshot(
                server, controllers()),
            "controllers": {
                name: snapshot(controller)
                for name, controller in controllers().items()
            },
        }

    def set_draining(enabled: bool):
        from gateway.admission import set_gateway_draining
        try:
            was_global = set_gateway_draining(enabled)
        except Exception:
            was_global = not enabled
        per_route = {}
        for name, controller in controllers().items():
            try:
                was = controller.set_draining(enabled)
            except Exception as exc:
                per_route[str(name)] = {"error": type(exc).__name__}
                continue
            state = snapshot(controller)
            state["was_draining"] = bool(was)
            per_route[str(name)] = state
        return {
            "draining": enabled,
            "was_draining": bool(was_global),
            "controllers": per_route,
        }

    stop_requested = threading.Event()
    shutdown_signal = threading.Event()

    def stop(grace_s):
        from gateway.runtime.server import shutdown_runtime
        try:
            grace = max(0.0, float(grace_s))
        except (TypeError, ValueError):
            grace = 30.0
        if stop_requested.is_set():
            return stop_receipt(True, False, grace)
        stop_requested.set()
        live_runtime = getattr(handler, "runtime", None)
        if live_runtime is not None:
            existing = getattr(live_runtime, "shutdown_signal", None)
            if isinstance(existing, threading.Event):
                cancel_signal = existing
            else:
                try:
                    live_runtime.shutdown_signal = shutdown_signal
                except Exception:
                    pass
                cancel_signal = shutdown_signal
        else:
            cancel_signal = shutdown_signal
        try:
            drained = bool(shutdown_runtime(
                server,
                timeout=grace,
                controllers=list(controllers().values()),
                runtime=live_runtime,
                cancel_event=cancel_signal,
            ))
        except Exception:
            drained = False
        return stop_receipt(False, drained, grace)

    try:
        from gateway.credentials.route_state import sync_known_environments
        from gateway.credentials.resolution import MANAGED_ONLY_ENVIRONMENTS
        known_routes = set(controllers()) | set(MANAGED_ONLY_ENVIRONMENTS)
        provider_primary = (getattr(config, "provider_id", "") or "").strip()
        if provider_primary:
            known_routes.add(provider_primary)
        sync_known_environments(known_routes)
    except Exception:
        pass

    control_server = ControlServer(
        default_socket_path(), control_token, ControlHandlers(
            status_fn=status,
            drain_fn=lambda: set_draining(True),
            undrain_fn=lambda: set_draining(False),
            stop_fn=stop,
        ))
    try:
        bound = control_server.start()
    except ControlError as exc:
        raise RuntimeError(
            "unable to start operator control socket "
            f"({exc.code}: {exc.detail})") from exc
    print(f"Control: {bound}")
    return control_server
