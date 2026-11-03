"""Operator command handlers (runtime-injected, transport-agnostic)."""

from __future__ import annotations

import os
from typing import Any, Callable, Dict, Optional

from gateway.control.server import ControlError
from gateway.credentials import route_state


class ControlHandlers:
    """Implements control commands against injected runtime callables.

    ``status_fn`` returns the deployment/admission snapshot dict.
    ``drain_fn``/``undrain_fn`` toggle graceful drain on every
    admission controller and return per-controller state.
    ``stop_fn`` initiates graceful process stop (non-blocking: the
    reply goes out first) and returns a stop summary.
    Route disable/enable act directly on the runtime registry, which
    resolution checks before every dispatch -- no bypass.
    """

    def __init__(
        self,
        *,
        status_fn: Callable[[], Dict[str, Any]],
        drain_fn: Callable[[], Dict[str, Any]],
        undrain_fn: Callable[[], Dict[str, Any]],
        stop_fn: Callable[[float], Dict[str, Any]],
    ) -> None:
        self._status_fn = status_fn
        self._drain_fn = drain_fn
        self._undrain_fn = undrain_fn
        self._stop_fn = stop_fn

    def status(self) -> Dict[str, Any]:
        snapshot = self._status_fn()
        if not isinstance(snapshot, dict):
            raise ControlError("handler_failed", "status unavailable")
        snapshot = dict(snapshot)
        snapshot["disabled_routes"] = route_state.disabled_snapshot()
        return snapshot

    def drain(self) -> Dict[str, Any]:
        return self._drain_fn()

    def undrain(self) -> Dict[str, Any]:
        return self._undrain_fn()

    def disable_route(self, environment: str, reason: str = "") -> Dict[str, Any]:
        # The ``changed`` verdict comes from the registry's own
        # lock-protected transition -- never from a separately read
        # pre-state, which a concurrent admin command could invalidate.
        try:
            result = route_state.disable_route(environment, reason)
        except route_state.UnknownRouteError as exc:
            raise ControlError("unknown_route", str(exc))
        return {
            "environment": result["environment"],
            "disabled": True,
            "changed": result["changed"],
            "version": result["version"],
            "policy_version": result["policy_version"],
            "reason": str(reason or ""),
        }

    def enable_route(self, environment: str) -> Dict[str, Any]:
        # Pass through the effective-status report: lifting a runtime
        # disable never implies a statically disabled route is usable.
        try:
            return route_state.enable_route(environment)
        except route_state.UnknownRouteError as exc:
            raise ControlError("unknown_route", str(exc))

    def stop(self, grace_seconds: float) -> Dict[str, Any]:
        return self._stop_fn(grace_seconds)


def default_socket_path() -> str:
    """Control socket path: override, existing legacy path, or Locus state."""
    from gateway.environment import gateway_env
    override = (gateway_env("CONTROL_SOCKET", "") or "").strip()
    if override:
        return override
    locus = os.path.join(os.path.expanduser("~"), ".local", "state",
                         "locus", "control.sock")
    if os.path.exists(os.path.dirname(locus)):
        return locus
    legacy = os.path.join(os.path.expanduser("~"), ".fi-gateway", "control.sock")
    if os.path.exists(os.path.dirname(legacy)):
        return legacy
    return locus
