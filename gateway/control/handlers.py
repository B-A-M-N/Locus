"""Operator command handlers (runtime-injected, transport-agnostic)."""

from __future__ import annotations

from dataclasses import dataclass
import os
import socket
from typing import Any, Callable, Dict, Mapping, Optional

from gateway.control.profile import resolve_operator_connection_profile
from gateway.control.server import ControlError
from gateway.credentials import route_state
from gateway.state_paths import locus_state_paths, state_dir_is_configured


@dataclass(frozen=True)
class DrainStateProjection:
    """Canonical drain-state projection from authenticated status (LOC-R19-10).

    ``state`` is strictly one of ``"draining"``, ``"accepting"``, or
    ``"unknown"``. Missing required observations remain ``"unknown"`` rather
    than guessing ``"accepting"``.
    """

    state: str
    local_draining: Optional[bool]
    authority_draining: Optional[bool]
    mode: str
    reason: str = ""

    def to_dict(self) -> Dict[str, Any]:
        return {
            "state": self.state,
            "local_draining": self.local_draining,
            "authority_draining": self.authority_draining,
            "mode": self.mode,
            "reason": self.reason,
        }


def project_drain_state(
    status: Mapping[str, Any] | None,
    mode: str,
) -> DrainStateProjection:
    """Project canonical drain state from an authenticated status payload."""
    if not isinstance(status, Mapping):
        return DrainStateProjection(
            state="unknown",
            local_draining=None,
            authority_draining=None,
            mode=str(mode or "unknown"),
            reason="status_missing",
        )

    controllers = status.get("controllers")
    if not isinstance(controllers, Mapping):
        controllers = {}
    draining_states = [
        bool(state.get("draining"))
        for state in controllers.values()
        if isinstance(state, Mapping)
    ]
    global_draining = status.get("global_admission_draining")
    local_draining: Optional[bool] = None
    if global_draining is True or any(draining_states):
        local_draining = True
    elif global_draining is False and not any(draining_states):
        local_draining = False

    if mode == "go":
        section = status.get("capacity_authority")
        go_sec = section.get("go") if isinstance(section, Mapping) else None
        live = go_sec.get("live") if isinstance(go_sec, Mapping) else None
        if not isinstance(live, Mapping) or live.get("unavailable") is not None:
            return DrainStateProjection(
                state="unknown",
                local_draining=local_draining,
                authority_draining=None,
                mode="go",
                reason="go_authority_unavailable",
            )
        auth_draining = live.get("draining")
        if not isinstance(auth_draining, bool):
            return DrainStateProjection(
                state="unknown",
                local_draining=local_draining,
                authority_draining=None,
                mode="go",
                reason="go_draining_missing",
            )
        if auth_draining is True or local_draining is True:
            return DrainStateProjection(
                state="draining",
                local_draining=local_draining,
                authority_draining=auth_draining,
                mode="go",
                reason="authority_or_local_draining",
            )
        if auth_draining is False and local_draining is False:
            return DrainStateProjection(
                state="accepting",
                local_draining=False,
                authority_draining=False,
                mode="go",
                reason="both_accepting",
            )
        return DrainStateProjection(
            state="unknown",
            local_draining=local_draining,
            authority_draining=auth_draining,
            mode="go",
            reason="local_draining_unknown",
        )

    if local_draining is True:
        return DrainStateProjection(
            state="draining",
            local_draining=True,
            authority_draining=None,
            mode=str(mode or "python"),
            reason="local_draining",
        )
    if local_draining is False:
        return DrainStateProjection(
            state="accepting",
            local_draining=False,
            authority_draining=None,
            mode=str(mode or "python"),
            reason="local_accepting",
        )
    return DrainStateProjection(
        state="unknown",
        local_draining=None,
        authority_draining=None,
        mode=str(mode or "python"),
        reason="local_draining_unknown",
    )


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
        status_fn: Callable[..., Dict[str, Any]],
        drain_fn: Callable[[], Dict[str, Any]],
        undrain_fn: Callable[[], Dict[str, Any]],
        stop_fn: Callable[[float], Dict[str, Any]],
        capacity_freeze_fn: Optional[Callable[[bool, str], Dict[str, Any]]] = None,
        capacity_override_fn: Optional[Callable[[str, str, int, float, str], Dict[str, Any]]] = None,
        capacity_override_clear_fn: Optional[Callable[[str, str], Dict[str, Any]]] = None,
        capacity_reconcile_fn: Optional[Callable[[Optional[int]], Dict[str, Any]]] = None,
        capacity_inspect_fn: Optional[Callable[[], Dict[str, Any]]] = None,
        credential_list_fn: Optional[Callable[[], Dict[str, Any]]] = None,
    ) -> None:
        self._status_fn = status_fn
        self._drain_fn = drain_fn
        self._undrain_fn = undrain_fn
        self._stop_fn = stop_fn
        self._capacity_freeze_fn = capacity_freeze_fn
        self._capacity_override_fn = capacity_override_fn
        self._capacity_override_clear_fn = capacity_override_clear_fn
        self._capacity_reconcile_fn = capacity_reconcile_fn
        self._capacity_inspect_fn = capacity_inspect_fn
        self._credential_list_fn = credential_list_fn

    def status(self, qualification_baseline: Optional[Dict[str, Any]] = None
               ) -> Dict[str, Any]:
        if qualification_baseline is None:
            snapshot = self._status_fn()
        else:
            snapshot = self._status_fn(
                qualification_baseline=qualification_baseline)
        if not isinstance(snapshot, dict):
            raise ControlError("handler_failed", "status unavailable")
        snapshot = dict(snapshot)
        snapshot["disabled_routes"] = route_state.disabled_snapshot()
        snapshot["route_state_versions"] = route_state.versions_snapshot()
        return snapshot

    def drain(self, reason_code: str = "",
              operator_action_id: str = "") -> Dict[str, Any]:
        if reason_code or operator_action_id:
            return self._drain_fn(
                reason_code=str(reason_code or ""),
                operator_action_id=str(operator_action_id or ""))
        return self._drain_fn()

    def undrain(self, operator_action_id: str = "") -> Dict[str, Any]:
        if operator_action_id:
            return self._undrain_fn(operator_action_id=str(operator_action_id))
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

    def capacity_freeze(self, frozen: bool, reason: str = "",
                        expected_generation: Optional[int] = None) -> Dict[str, Any]:
        if self._capacity_freeze_fn is None:
            raise ControlError("unsupported", "adaptive capacity control is unavailable")
        return self._capacity_freeze_fn(
            bool(frozen), str(reason or ""), expected_generation)

    def capacity_override(self, target_key: str, model: str, limit: int,
                          ttl_seconds: float, reason: str,
                          expected_generation: Optional[int] = None) -> Dict[str, Any]:
        if self._capacity_override_fn is None:
            raise ControlError("unsupported", "adaptive capacity control is unavailable")
        return self._capacity_override_fn(
            str(target_key or ""), str(model or ""), int(limit),
            float(ttl_seconds), str(reason or ""), expected_generation)

    def capacity_override_clear(self, target_key: str, reason: str = "",
                                expected_generation: Optional[int] = None) -> Dict[str, Any]:
        if self._capacity_override_clear_fn is None:
            raise ControlError("unsupported", "adaptive capacity control is unavailable")
        return self._capacity_override_clear_fn(
            str(target_key or ""), str(reason or ""), expected_generation)

    def capacity_reconcile(self,
                           expected_generation: Optional[int] = None) -> Dict[str, Any]:
        """The operator half of the recovery ownership transfer."""
        if self._capacity_reconcile_fn is None:
            raise ControlError("unsupported", "recovery reconcile is unavailable")
        return self._capacity_reconcile_fn(expected_generation)

    def capacity_inspect(self) -> Dict[str, Any]:
        """The read-only per-target capacity report.

        Observational: it mutates nothing, so it needs no generation
        pin -- it reports the state as it is at the moment it is read.
        """
        if self._capacity_inspect_fn is None:
            raise ControlError("unsupported", "capacity inspection is unavailable")
        return self._capacity_inspect_fn()

    def credential_list(self) -> Dict[str, Any]:
        """Return the read-only, secret-free managed credential inventory."""
        if self._credential_list_fn is None:
            raise ControlError("unsupported", "managed credentials are unavailable")
        return self._credential_list_fn()


def default_socket_path() -> str:
    """Find the live control socket via the canonical deployment profile."""
    profile = resolve_operator_connection_profile()
    return str(profile.endpoint)
