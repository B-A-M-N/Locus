"""Per-request Go capacity permits for gateway-managed batch inference.

The batch runner owns one permit for one physical upstream execution. This
module owns its queue cancellation, lease renewal, and exactly-once settlement;
the Go sidecar remains the capacity decision and state authority.
"""
from __future__ import annotations

import threading
from typing import Any, Callable, Optional

from gateway.go_lease_supervisor import GoLeaseSupervisor


class GoBatchAdmissionDenied(RuntimeError):
    """Go authority proved that this item has no execution permit."""

    def __init__(self, reason: str, *, cancelled: bool = False) -> None:
        super().__init__(reason)
        self.cancelled = bool(cancelled)


class GoBatchAdmissionUncertain(RuntimeError):
    """Permit or settlement state could not be proven."""


class GoBatchPermit:
    """Own a granted Go reservation for one managed batch item."""

    def __init__(self, authority: Any, request: Any, ticket: Any) -> None:
        self.authority = authority
        self.request = request
        self.ticket = ticket
        self._settled = False
        self._settlement_lock = threading.Lock()
        try:
            ttl_ms = int(getattr(ticket, "lease_ttl_ms", 0) or 0)
        except (TypeError, ValueError):
            ttl_ms = 0
        lease_ms = ttl_ms or 60000
        self._renewal = GoLeaseSupervisor(
            self, authority, ticket,
            interval_s=max(1.0, lease_ms / 3000.0),
            additional_ttl_ms=lease_ms)
        self._renewal.start()

    @property
    def held(self) -> bool:
        return not self._settled

    def settle(self, *, outcome: str = "succeeded") -> None:
        with self._settlement_lock:
            if self._settled:
                return
            self._settled = True
        self._renewal.stop()
        renewal_stopped = self._renewal.wait_for_renewal(
            timeout_s=float(getattr(self._renewal, "_join_timeout_s", 2.0)))
        if not renewal_stopped:
            # Never release while a renewal RPC can still be in flight against
            # this grant. Keep the sidecar liability for operator recovery.
            raise GoBatchAdmissionUncertain(
                "Go lease renewal did not stop before settlement")
        renewal_uncertain = self._renewal.uncertain
        try:
            self.authority.release(self.ticket, outcome=outcome)
        except Exception as exc:
            raise GoBatchAdmissionUncertain(
                "Go reservation release outcome is uncertain") from exc
        if renewal_uncertain:
            raise GoBatchAdmissionUncertain(
                "Go reservation lease renewal outcome is uncertain")


def acquire_go_batch_permit(
        authority: Any, request: Any, *, timeout_s: float,
        cancel_check: Optional[Callable[[], bool]] = None
        ) -> GoBatchPermit:
    """Acquire a Go permit, proving queued cancellation before returning.

    The caller must not invoke its provider adapter unless this returns a
    permit. Ambiguous acquisition, queue cancellation, or promotion-race
    settlement is surfaced as uncertainty for durable batch reconciliation.
    """
    timeout_s = max(0.0, float(timeout_s or 0.0))
    try:
        acquired = authority.acquire(request, timeout_s=timeout_s)
    except Exception as exc:
        raise GoBatchAdmissionUncertain(
            "Go reservation acquisition outcome is uncertain") from exc
    verdict = str(getattr(acquired, "verdict", "") or "")
    ticket = getattr(acquired, "ticket", None)
    if (verdict == "admitted" and ticket is not None
            and str(getattr(ticket, "reservation_id", "") or "")):
        return GoBatchPermit(authority, request, ticket)
    if verdict == "rejected":
        raise GoBatchAdmissionDenied(
            str(getattr(acquired, "reason", "") or "capacity_rejected"))
    if verdict != "queued" or ticket is None:
        raise GoBatchAdmissionUncertain(
            "Go authority returned an invalid acquire result")

    try:
        granted = authority.wait_grant(
            ticket, timeout_s=timeout_s, cancel_check=cancel_check)
    except Exception as exc:
        raise GoBatchAdmissionUncertain(
            "Go queued reservation state is uncertain") from exc
    if granted:
        if not str(getattr(ticket, "reservation_id", "") or ""):
            raise GoBatchAdmissionUncertain(
                "Go grant omitted its reservation identity")
        return GoBatchPermit(authority, request, ticket)

    cancelled = False
    try:
        if callable(cancel_check):
            cancelled = bool(cancel_check())
    except Exception:
        cancelled = False
    try:
        state = authority.cancel_ticket(request, ticket)
    except Exception as exc:
        raise GoBatchAdmissionUncertain(
            "Go queued reservation cancellation is uncertain") from exc
    if state in ("cancelled", "gone"):
        raise GoBatchAdmissionDenied(
            "batch_cancelled" if cancelled else "queue_wait_expired",
            cancelled=cancelled)
    if state == "granted":
        # The queue promotion won the cancellation race. This worker now
        # owns the grant and must settle it before returning without dispatch.
        permit = GoBatchPermit(authority, request, ticket)
        try:
            permit.settle(outcome="cancelled")
        except GoBatchAdmissionUncertain:
            raise
        raise GoBatchAdmissionDenied(
            "batch_cancelled" if cancelled else "queue_wait_expired",
            cancelled=cancelled)
    raise GoBatchAdmissionUncertain(
        "Go authority returned an unknown cancellation outcome")
