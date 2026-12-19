"""The ONE owner for drain and adaptive-freeze orchestration.

Extracted (F05) from ``start_operator_control``: the drain path and the
freeze path were closures capturing the same mutable handler state, so
testing one required reconstructing the control plane. This module owns
BOTH orchestration sequences:

- ``set_draining``: the global drain flag, every published route's
  controller, and — when Go is authoritative — the SAME mutation
  brokered to the sidecar with its read-back. A sidecar fault keeps the
  response partial (fail-closed): the operator never mistakes a
  half-applied drain for success. Python controllers still drain; they
  own logical admission even when Go owns physical capacity.
- ``capacity_freeze``: the generation-CAS'd adaptive freeze across all
  published routes, with durable intent/outcome audit.

Preserved verbatim from the pre-extraction closures: the response
shapes, the partial-success arithmetic, the reason-code truncation, and
the durable audit events. No second drain authority: the global flag
belongs to ``gateway.admission``, the route state to the controllers,
and the physical gate to the Go sidecar; this module only ORCHESTRATES
them under the caller's publication lock.
"""
from __future__ import annotations

import threading
from typing import Any, Callable

from gateway.control.server import ControlError
from gateway.runtime.capacity_authority import go_mode_required
from gateway.runtime.operator_control import (
    _operator_authority_client,
    go_drain_effect,
)

__all__ = ["DrainCoordinator"]


class DrainCoordinator:
    """One owner for drain and adaptive-freeze across published routes."""

    def __init__(self, handler: Any, *, active_generation: Callable,
                 check_generation: Callable, controller_snapshot: Callable,
                 published_controllers: Callable,
                 durable_audit: Callable,
                 publication_lock: threading.RLock):
        self._handler = handler
        self._active_generation = active_generation
        self._check_generation = check_generation
        self._snapshot = controller_snapshot
        self._controllers = published_controllers
        self._durable_audit = durable_audit
        self._lock = publication_lock

    def _published_controllers(self) -> dict:
        return dict(self._controllers() or {})

    # -- drain ---------------------------------------------------------------

    def set_draining(self, enabled: bool, *, reason_code: str = "",
                     operator_action_id: str = ""):
        from gateway.admission import (
            DRAIN_ORIGIN_OPERATOR, DRAIN_REASON_OPERATOR_PAUSE,
            set_gateway_draining,
        )
        handler = self._handler
        global_error = None
        go_section = None
        release_id = str((getattr(handler, "deployment_receipt", None) or {}
                          ).get("release_id") or "")
        with self._lock:
            generation = self._active_generation()
            published = self._published_controllers()
            try:
                was_global = set_gateway_draining(
                    enabled,
                    origin=DRAIN_ORIGIN_OPERATOR if enabled else "",
                    reason_code=(reason_code.strip()[:128]
                                 or DRAIN_REASON_OPERATOR_PAUSE) if enabled else "",
                    operator_action_id=operator_action_id[:128],
                    deployment_release_id=release_id,
                )
            except Exception as exc:
                global_error = type(exc).__name__
                was_global = not enabled
            per_route = {}
            for name, controller in published.items():
                try:
                    was = controller.set_draining(enabled)
                    state = self._snapshot(controller)
                    state["was_draining"] = bool(was)
                    per_route[str(name)] = state
                except Exception as exc:
                    per_route[str(name)] = {"error": type(exc).__name__}
            try:
                from gateway.admission import is_gateway_draining
                global_effective = bool(is_gateway_draining())
            except Exception:
                global_effective = bool(enabled) if global_error is None else None
            failed_routes = [
                name for name, state in per_route.items()
                if state.get("error") or state.get("draining") is not bool(enabled)
            ]
            partial = bool(global_error or failed_routes
                           or not published or global_effective is not bool(enabled))
            # Go-authoritative serving holds physical admission in the
            # sidecar: broker the same mutation there and read back the
            # exact authority (instance, epoch, policy). A sidecar fault
            # or unconfirmed state keeps the response partial so the
            # operator never mistakes a half-applied drain for success.
            # Python controllers still drain: they own logical admission
            # and retry accounting even when Go owns physical capacity.
            go_required = go_mode_required()
            if go_required:
                try:
                    go_section = go_drain_effect(
                        bool(enabled), _operator_authority_client(handler))
                except Exception as exc:
                    code = getattr(exc, "code", type(exc).__name__)
                    go_section = {"error": str(code),
                                  "detail": str(exc)[:256]}
                    partial = True
        return {
            "draining": enabled,
            "was_draining": bool(was_global),
            "operator_action_id": operator_action_id[:128],
            "changed": bool(was_global) != bool(enabled),
            "effective_global_draining": global_effective,
            "partial_success": partial,
            "failed_routes": failed_routes,
            "global_error": global_error,
            "go_authority": go_section,
            "runtime_generation": generation,
            "controllers": per_route,
        }

    # -- adaptive freeze ------------------------------------------------------

    def capacity_freeze(self, frozen: bool, reason: str,
                        expected_generation):
        results = {}
        with self._lock:
            generation = self._check_generation(expected_generation)
            published = self._published_controllers()
            intent_detail = {
                "operation": "freeze" if frozen else "unfreeze",
                "generation": generation, "reason": str(reason or "")[:256],
                "frozen": bool(frozen), "controller_count": len(published),
            }
            if not self._durable_audit(
                    "capacity_freeze", "all_routes", intent_detail,
                    phase="intent"):
                raise ControlError(
                    "audit_unavailable",
                    "durable intent was not recorded; capacity state was not changed")
            for name, controller in published.items():
                try:
                    results[str(name)] = controller.set_adaptive_frozen(
                        frozen, reason)
                except Exception as exc:
                    results[str(name)] = {"error": type(exc).__name__}
        if not results:
            raise ControlError("unavailable",
                               "no admission controllers are published")
        succeeded = sum(1 for value in results.values() if "error" not in value)
        outcomes = {name: ("error:" + str(value["error"])[:48]
                           if isinstance(value, dict) and value.get("error")
                           else True)
                    for name, value in results.items()}
        audit_persisted = self._durable_audit(
            "capacity_freeze", "all_routes", {
                **intent_detail, "outcomes": outcomes,
            }, phase="outcome")
        return {"adaptive_frozen": frozen, "runtime_generation": generation,
                "partial_success": succeeded != len(results),
                "audit_intent_persisted": True,
                "audit_persisted": audit_persisted, "controllers": results}
