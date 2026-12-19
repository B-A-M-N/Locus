"""Authenticated gateway admission fence for deployment transactions.

This adapter delegates the state change to the gateway control socket, whose
``DrainCoordinator`` owns global, route, and Go-authority drain mutations. It
only verifies the readback and waits for active work to finish; it does not
own admission state or systemd operations.
"""

from __future__ import annotations

import time
from collections.abc import Mapping
from typing import Any, Callable

from gateway.runtime.operator_verification import (
    verify_go_drain,
    verify_python_drain,
)


def _count(value: Any, label: str) -> int:
    if type(value) is not int or value < 0:
        raise ValueError(f"deployment drain evidence omitted a valid {label} count")
    return value


class GatewayAdmissionFence:
    """Drain the journaled gateway process and prove its ingress gate is closed."""

    def __init__(self, *, request: Callable | None = None,
                 monotonic: Callable[[], float] = time.monotonic,
                 sleep: Callable[[float], None] = time.sleep,
                 timeout_seconds: float = 60.0,
                 poll_interval_seconds: float = 0.25):
        if (timeout_seconds <= 0 or poll_interval_seconds <= 0
                or poll_interval_seconds > timeout_seconds):
            raise ValueError("deployment drain timeout and poll interval are invalid")
        if request is None:
            from gateway.runtime.operator_cli import _control_request
            request = _control_request
        self._request = request
        self._monotonic = monotonic
        self._sleep = sleep
        self._timeout = float(timeout_seconds)
        self._poll_interval = float(poll_interval_seconds)

    def drain_and_fence(self, record: Mapping[str, Any]) -> Mapping[str, Any]:
        """Close admission, then wait for active and queued work to settle."""
        return self._fence(record, require_previously_open=True)

    def fence_ingress(self, record: Mapping[str, Any]) -> Mapping[str, Any]:
        """Idempotently close admission during interrupted-operation recovery."""
        return self._fence(record, require_previously_open=False)

    def _fence(self, record: Mapping[str, Any], *,
               require_previously_open: bool) -> Mapping[str, Any]:
        expected_pid = self._gateway_pid(record)
        before = self._status(expected_pid)
        before_identity = self._deployment_identity(before)
        before_generation = self._runtime_generation(before)
        if require_previously_open:
            self._require_release(before, record.get("previous_active_release"))
            self._require_preflight_runtime(before, record)
            if not self._is_open(before):
                raise ValueError("deployment preflight did not observe open admission")

        mutation = None
        if not self._is_fenced(before):
            mutation = self._request(
                "drain",
                {
                    "reason_code": "deployment_transaction",
                    "operator_action_id": self._transaction_id(record),
                },
                expected_peer_pid=expected_pid,
            )
            if (not isinstance(mutation, Mapping)
                    or mutation.get("ok") is not True
                    or mutation.get("partial_success") is True
                    or mutation.get("control_peer_pid") != expected_pid
                    or mutation.get("runtime_generation") != before_generation):
                raise ValueError("gateway did not confirm a complete admission drain")
            mutation_identity = mutation.get("deployment_identity")
            if mutation_identity != before_identity:
                raise ValueError("gateway deployment identity changed during drain")
            self._verify_go_mutation_identity(before, mutation)

        deadline = self._monotonic() + self._timeout
        while True:
            observed = self._status(expected_pid)
            if self._deployment_identity(observed) != before_identity:
                raise ValueError("gateway deployment identity changed while draining")
            if self._runtime_generation(observed) != before_generation:
                raise ValueError("gateway runtime generation changed while draining")
            mode = self._authority_mode(before)
            try:
                if mode == "go":
                    verify_go_drain(before, observed, True)
                else:
                    verify_python_drain(before, observed, True)
            except RuntimeError as exc:
                raise ValueError("serving authority changed or did not confirm the drain") from exc
            counts = self._fenced_counts(observed)
            if counts["active"] == 0 and counts["queued"] == 0:
                return {
                    "verified": True,
                    "drain_state": "confirmed",
                    "ingress_fence_state": "confirmed",
                    "fence_owner": "gateway_admission",
                    "control_peer_pid": expected_pid,
                    "runtime_generation": before_generation,
                    "active": counts["active"],
                    "queued": counts["queued"],
                    "route_count": counts["route_count"],
                    "serving_authority": counts["serving_authority"],
                    "authority_instance_id": counts["authority_instance_id"],
                    "authority_epoch": counts["authority_epoch"],
                    "policy_revision": counts["policy_revision"],
                    "policy_fingerprint": counts["policy_fingerprint"],
                }
            remaining = deadline - self._monotonic()
            if remaining <= 0:
                raise TimeoutError(
                    "gateway admission is fenced but active work remains")
            self._sleep(min(self._poll_interval, remaining))

    @staticmethod
    def _gateway_pid(record: Mapping[str, Any]) -> int:
        units = record.get("unit_identities")
        identity = units.get("fi-gateway.service") if isinstance(units, Mapping) else None
        pid = identity.get("main_pid") if isinstance(identity, Mapping) else None
        scope = identity.get("scope") if isinstance(identity, Mapping) else None
        if type(pid) is not int or pid <= 0 or scope != "user":
            raise ValueError("deployment journal has no user gateway PID identity")
        return pid

    @staticmethod
    def _transaction_id(record: Mapping[str, Any]) -> str:
        value = record.get("transaction_id")
        if not isinstance(value, str) or not value:
            raise ValueError("deployment journal has no transaction ID")
        return value[:128]

    def _status(self, expected_pid: int) -> Mapping[str, Any]:
        response = self._request("status", expected_peer_pid=expected_pid)
        if (not isinstance(response, Mapping) or response.get("ok") is not True
                or response.get("control_peer_pid") != expected_pid):
            raise ValueError("authenticated gateway status is not bound to the journaled PID")
        return response

    @staticmethod
    def _deployment_identity(status: Mapping[str, Any]) -> Any:
        identity = status.get("deployment_identity")
        if not isinstance(identity, Mapping):
            raise ValueError("gateway status omitted its deployment identity")
        return dict(identity)

    @staticmethod
    def _runtime_generation(status: Mapping[str, Any]) -> int:
        value = status.get("runtime_generation")
        if type(value) is not int or value < 0:
            raise ValueError("gateway status omitted its runtime generation")
        return value

    @classmethod
    def _require_preflight_runtime(cls, status: Mapping[str, Any],
                                  record: Mapping[str, Any]) -> None:
        planned = record.get("preflight_runtime_evidence")
        if not isinstance(planned, Mapping):
            raise ValueError("deployment journal omitted preflight runtime identity")
        actual = cls._runtime_evidence(status)
        if any(actual.get(field) != planned.get(field) for field in planned):
            raise ValueError("gateway runtime identity changed since preflight")

    @classmethod
    def _runtime_evidence(cls, status: Mapping[str, Any]) -> dict[str, Any]:
        authority = status.get("capacity_authority")
        mode = authority.get("mode") if isinstance(authority, Mapping) else None
        evidence = {
            "evidence_version": 1,
            "runtime_generation": cls._runtime_generation(status),
            "serving_authority": mode,
            "authority_instance_id": None,
            "authority_epoch": None,
            "policy_revision": None,
            "policy_fingerprint": None,
        }
        if mode == "go":
            go = authority.get("go")
            live = go.get("live") if isinstance(go, Mapping) else None
            if not isinstance(live, Mapping) or live.get("unavailable"):
                raise ValueError("Go serving authority identity is unavailable")
            evidence.update({
                "authority_instance_id": live.get("authority_instance_id"),
                "authority_epoch": live.get("authority_epoch"),
                "policy_revision": live.get("policy_revision"),
                "policy_fingerprint": live.get("policy_fingerprint"),
            })
        elif mode not in ("python", "shadow"):
            raise ValueError("gateway serving authority mode is unknown")
        return evidence

    @staticmethod
    def _authority_mode(status: Mapping[str, Any]) -> str:
        authority = status.get("capacity_authority")
        mode = authority.get("mode") if isinstance(authority, Mapping) else None
        if not isinstance(mode, str) or mode not in {"python", "shadow", "go"}:
            raise ValueError("gateway serving authority mode is unknown")
        return mode

    @classmethod
    def _verify_go_mutation_identity(cls, before: Mapping[str, Any],
                                     mutation: Mapping[str, Any]) -> None:
        if cls._authority_mode(before) != "go":
            return
        go = mutation.get("go_authority")
        if not isinstance(go, Mapping) or go.get("draining") is not True:
            raise ValueError("Go authority drain receipt is missing or unconfirmed")
        live = (before.get("capacity_authority") or {}).get("go", {}).get("live", {})
        for field in ("authority_instance_id", "authority_epoch",
                      "policy_revision", "policy_fingerprint"):
            if go.get(field) != live.get(field):
                raise ValueError("Go authority identity changed during drain")

    @staticmethod
    def _require_release(status: Mapping[str, Any], expected: Any) -> None:
        if not isinstance(expected, Mapping):
            raise ValueError("deployment journal omitted the previous active release")
        receipt = status.get("deployment_receipt")
        if not isinstance(receipt, Mapping):
            raise ValueError("gateway status omitted its deployment receipt")
        if (receipt.get("release_id") != expected.get("release_id")
                or receipt.get("deployed_commit") != expected.get("commit")
                or receipt.get("artifact_identity") != expected.get("artifact_digest")
                or receipt.get("artifact_state") != "verified"):
            raise ValueError("gateway status does not match the verified active release")

    @staticmethod
    def _is_fenced(status: Mapping[str, Any]) -> bool:
        if status.get("global_admission_draining") is not True:
            return False
        controllers = status.get("controllers")
        if not isinstance(controllers, Mapping) or not controllers:
            return False
        if any(not isinstance(state, Mapping) or state.get("draining") is not True
               for state in controllers.values()):
            return False
        authority = status.get("capacity_authority")
        mode = authority.get("mode") if isinstance(authority, Mapping) else None
        if mode == "go":
            go = authority.get("go")
            live = go.get("live") if isinstance(go, Mapping) else None
            return isinstance(live, Mapping) and live.get("draining") is True
        return mode in ("python", "shadow")

    @classmethod
    def _is_open(cls, status: Mapping[str, Any]) -> bool:
        if status.get("global_admission_draining") is not False:
            return False
        controllers = status.get("controllers")
        if not isinstance(controllers, Mapping) or not controllers:
            return False
        if any(not isinstance(state, Mapping) or state.get("draining") is not False
               for state in controllers.values()):
            return False
        authority = status.get("capacity_authority")
        mode = authority.get("mode") if isinstance(authority, Mapping) else None
        if mode == "go":
            go = authority.get("go")
            live = go.get("live") if isinstance(go, Mapping) else None
            return (isinstance(live, Mapping) and live.get("draining") is False
                    and live.get("recovery_pending") is False)
        return mode in ("python", "shadow")

    @classmethod
    def _fenced_counts(cls, status: Mapping[str, Any]) -> dict[str, Any]:
        if not cls._is_fenced(status):
            raise ValueError("gateway did not confirm global, route, and authority fencing")
        controllers = status.get("controllers")
        gateway_active = 0
        gateway_queued = 0
        for state in controllers.values():
            if not isinstance(state, Mapping):
                raise ValueError("gateway route drain evidence is malformed")
            gateway_active += _count(state.get("active_upstream"), "active")
            gateway_queued += _count(state.get("queued"), "queued")
        authority_active = 0
        authority_queued = 0
        authority = status.get("capacity_authority")
        mode = authority.get("mode")
        if mode == "go":
            go = authority.get("go")
            live = go.get("live") if isinstance(go, Mapping) else None
            if (not isinstance(live, Mapping)
                    or live.get("recovery_pending") is not False):
                raise ValueError("Go authority recovery state is not confirmed clear")
            authority_active = _count(live.get("active"), "Go active")
            authority_queued = _count(live.get("queued"), "Go queued")
            authority_identity = {
                "authority_instance_id": live.get("authority_instance_id"),
                "authority_epoch": live.get("authority_epoch"),
                "policy_revision": live.get("policy_revision"),
                "policy_fingerprint": live.get("policy_fingerprint"),
            }
        else:
            authority_identity = {
                "authority_instance_id": None, "authority_epoch": None,
                "policy_revision": None, "policy_fingerprint": None,
            }
        return {"active": max(gateway_active, authority_active),
                "queued": max(gateway_queued, authority_queued),
                "gateway_active": gateway_active,
                "gateway_queued": gateway_queued,
                "authority_active": authority_active,
                "authority_queued": authority_queued,
                "route_count": len(controllers), "serving_authority": mode,
                **authority_identity}
