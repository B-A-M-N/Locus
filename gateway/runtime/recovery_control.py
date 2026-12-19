"""The ONE owner for the operator half of recovery reconciliation.

Extracted (F05) from ``start_operator_control``: the recovery reconcile
was a closure capturing the same mutable handler state as every other
control operation, so the operator half of the recovery ownership
transfer could not be tested -- or reasoned about -- apart from the
whole control plane.

This module owns the recovery RECONCILE transaction: the sidecar holds
its fail-closed recovery gate until the outstanding liability is
reconciled, and it binds the recovered reservations to the WORKER that
CLAIMED them. Under separated identities that approval must come from
the OPERATOR identity, so it is issued here -- an authenticated
operator-control action -- and relayed by the operator broker when one
is configured.

The action names no reservation of its own: it uses the claim THIS
process made at startup, so the transfer set can never be wider than
the worker's own claim. The sidecar enforces the scope, the one-time
claim consumption, and the claiming worker's liveness. Those are the
authority's guarantees; this module only presents the operator's
approval through the right identity channel and reports the outcome
honestly (including "nothing is claimed").
"""
from __future__ import annotations

from typing import Any, Callable

from gateway.control.server import ControlError
from gateway.runtime.operator_control import (
    _authority_client,
    _operator_authority_client,
)

__all__ = ["RecoveryControlOperations"]


class RecoveryControlOperations:
    """One owner for the operator's recovery reconcile transaction."""

    def __init__(self, handler: Any, *, check_generation: Callable,
                 durable_audit: Callable, runtime: Any = None):
        self._handler = handler
        # The operator-control composition injects the serving runtime. The
        # handler lookup is retained for direct legacy fixtures.
        self._runtime = runtime
        self._check_generation = check_generation
        self._durable_audit = durable_audit

    def reconcile(self, expected_generation) -> dict:
        handler = self._handler
        from gateway.runtime.composition_go import _operator_broker_client_or_none
        generation = self._check_generation(expected_generation)
        runtime = self._runtime
        if runtime is None:
            application = getattr(
                getattr(handler, "server", None), "application", None)
            runtime = getattr(application, "runtime", None)
        if runtime is None:
            runtime = getattr(handler, "runtime", None)
        claim = getattr(runtime, "_go_recovery_claim", None)
        if not isinstance(claim, dict):
            claim = {}
        ids = [str(i) for i in list(claim.get("reservation_ids") or []) if i]
        claim_id = str(claim.get("claim_id", "") or "")
        if not ids or not claim_id:
            # Nothing is claimed: the authority is not holding a
            # recovery for this worker. Report that honestly instead
            # of claiming a clean reconcile.
            detail = {}
            try:
                client = _authority_client(handler, runtime=runtime)
                if client is not None:
                    detail = dict(getattr(client.snapshot(),
                                          "detail", None) or {})
            except Exception:
                detail = {}
            return {"reconciled": 0, "claimed": 0,
                    "recovery_pending": bool(detail.get("recovery_pending")),
                    "runtime_generation": generation,
                    "reason": "no pending recovery claim"}
        try:
            broker = _operator_broker_client_or_none()
        except RuntimeError as exc:
            raise ControlError("unavailable", "operator broker resolution failed") from exc
        try:
            if broker is not None:
                receipt = broker.reconcile(ids, recovery_claim_id=claim_id)
            else:
                client = _operator_authority_client(handler, runtime=runtime)
                if client is None:
                    raise ControlError(
                        "unavailable",
                        "no operator authority client is available")
                receipt = client.reconcile(
                    ids, recovery_claim_id=claim_id)
        except Exception as exc:
            code = getattr(exc, "code", type(exc).__name__)
            raise ControlError("unavailable",
                               "recovery reconcile was refused: %s" % code)
        detail = {}
        try:
            client = _authority_client(handler, runtime=runtime)
            if client is not None:
                detail = dict(getattr(client.snapshot(),
                                      "detail", None) or {})
        except Exception:
            detail = {}
        reconciled = 0
        if isinstance(receipt, dict):
            try:
                reconciled = int(receipt.get("reconciled", 0) or 0)
            except (TypeError, ValueError):
                reconciled = 0
        audit_persisted = self._durable_audit(
            "capacity_reconcile", "all_routes", {
                "operation": "reconcile",
                "generation": generation,
                "claimed": len(ids),
                "reconciled": reconciled,
            }, phase="outcome")
        return {"reconciled": reconciled, "claimed": len(ids),
                "recovery_pending": bool(detail.get("recovery_pending")),
                "retained": detail.get("retained"),
                "runtime_generation": generation,
                "audit_persisted": audit_persisted}
