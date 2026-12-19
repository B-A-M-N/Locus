"""Single-flight coordination for worker-side Go acquire operations."""
from __future__ import annotations

from typing import Any, Callable, Dict, Optional

from gateway.runtime.capacity_authority import (
    CapacityAuthorityError,
    CapacityRequest,
)
from gateway.runtime.go_capacity_types import _PendingAcquire, _same_operation


class AcquireCoordination:
    """Own pending acquires while sharing the authority's state lock.

    Live handles and unresolved liabilities remain owned by their existing
    collaborators. Their small query callbacks are evaluated under the shared
    lock so admission of a pending operation stays atomic with those views.
    """

    def __init__(self, lock) -> None:
        self._lock = lock
        self._pending: Dict[str, _PendingAcquire] = {}

    def reserve(self, logical: str, request: CapacityRequest, *,
                is_live: Callable[[], bool], live_count: Callable[[], int],
                liability_saturated: Callable[[], bool],
                reserve_owner: Callable[[CapacityRequest], Any],
                max_live: int) -> Optional[_PendingAcquire]:
        """Join an exact in-flight operation or reserve its local slot.

        Returns the existing waiter for an exact duplicate. Returns ``None``
        when this caller owns the new RPC. A racing different operation and
        all bounded-capacity failures are rejected before the RPC is issued.
        """
        with self._lock:
            pending = self._pending.get(logical)
            if pending is not None:
                if _same_operation(pending.request, request):
                    return pending
                raise CapacityAuthorityError(
                    "pending_acquire",
                    "logical %s already has an acquire in flight "
                    "for a different operation; concurrent "
                    "acquire refused" % logical)
            if not is_live() and liability_saturated():
                raise CapacityAuthorityError(
                    "authority_liability_capacity_exhausted",
                    "unresolved liability store saturated; admission refused")
            if not is_live() and live_count() + len(self._pending) >= max_live:
                raise CapacityAuthorityError(
                    "overloaded", "too many live sidecar handles")
            pending = _PendingAcquire(request)
            # Reserve the ticket's bounded ownership slot before the
            # side-effecting Acquire RPC can mint server-side state.
            # The slot follows the ticket after this single-flight entry
            # completes and is released only on terminal settlement or
            # acknowledged liability handoff.
            if not is_live():
                pending.owner_reservation = reserve_owner(request)
            self._pending[logical] = pending
            return None

    def owner_reservation(self, logical: str):
        """Return the reservation allocated to the pending owner RPC."""
        with self._lock:
            pending = self._pending.get(logical)
            return getattr(pending, "owner_reservation", None)

    def complete(self, logical: str, result: Any, error: Any) -> None:
        """Publish the owner RPC's outcome and release its single-flight slot."""
        with self._lock:
            pending = self._pending.pop(logical, None)
            if pending is None:
                return
            pending.result = result
            pending.error = error
        try:
            pending.event.set()
        except Exception:
            pass

    def await_result(self, waiter: _PendingAcquire,
                     request: CapacityRequest, *, timeout_s: float,
                     default_timeout_s: float):
        """Wait boundedly for an exact duplicate's shared acquire result."""
        try:
            if timeout_s and float(timeout_s) > 0:
                budget = max(0.01, float(timeout_s))
            else:
                budget = max(0.01, float(default_timeout_s))
        except (TypeError, ValueError):
            budget = max(0.01, float(default_timeout_s))
        try:
            done = waiter.event.wait(budget)
        except Exception:
            done = False
        if not done:
            raise CapacityAuthorityError(
                "pending_acquire",
                "timed out waiting for the in-flight acquire for "
                "logical %s; concurrent acquire refused"
                % (request.logical_request_id or "?"))
        if waiter.error is not None:
            raise waiter.error
        return waiter.result

    def has_pending(self) -> bool:
        return bool(self._pending)
