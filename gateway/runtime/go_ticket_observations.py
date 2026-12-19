"""Read-only reconciliation views for worker-issued Go tickets."""
from __future__ import annotations

from typing import Any, Callable, Dict, Tuple

from gateway.runtime.capacity_authority import (
    CapacityAuthorityError,
)
from gateway.runtime.go_capacity_types import (
    GoTicket,
    TicketObservation,
    _classify_observe,
)
from gateway.runtime.go_protocol import (
    OP_OBSERVE,
    OP_OBSERVE_TICKET,
    TICKET_STATE_CANCELLED,
    TICKET_STATE_EXPIRED,
    TICKET_STATE_GRANTED,
    TICKET_STATE_QUEUED,
    TICKET_STATE_UNKNOWN,
    _GONE_OBSERVE_CODES,
    _OBSERVE_UNKNOWN_CODES,
)


class GoTicketObservations:
    """Own read-only reservation and queue-ticket reconciliation RPCs.

    The caller supplies the worker's existing transport. This collaborator
    owns no socket, lock, ticket map, or settlement state.
    """

    def __init__(self, *, rpc: Callable[..., Dict[str, Any]]) -> None:
        self._rpc = rpc

    def observe_reservation(self, ticket: GoTicket) -> Tuple[str, Dict[str, Any]]:
        """Observe one reservation/ticket without mutation."""
        body: Dict[str, Any] = {}
        if ticket.reservation_id:
            body["reservation_id"] = ticket.reservation_id
            body["epoch"] = ticket.epoch
        elif ticket.queue_token:
            body["queue_token"] = ticket.queue_token
        if ticket.logical_request_id:
            body["logical_request_id"] = ticket.logical_request_id
        if not body:
            raise CapacityAuthorityError("invalid_ticket", "nothing to observe")
        try:
            response = self._rpc(OP_OBSERVE, body)
        except CapacityAuthorityError as exc:
            if exc.code in _GONE_OBSERVE_CODES:
                return "gone", {}
            raise
        return _classify_observe(response), response

    def verify_settled(self, ticket: GoTicket) -> bool:
        """Confirm settlement only when an observation proves the handle gone."""
        try:
            outcome, _ = self.observe_reservation(ticket)
        except CapacityAuthorityError:
            return False
        except Exception:
            return False
        return outcome == "gone"

    def observe_ticket(self, queue_token: str = "",
                       logical_request_id: str = "",
                       *, ticket: Any = None) -> TicketObservation:
        """Read a queue token, including promotion to a reservation grant."""
        if ticket is not None:
            if not isinstance(ticket, GoTicket):
                raise CapacityAuthorityError("ownership_mismatch",
                                             "not a Go-issued ticket")
            queue_token = queue_token or ticket.queue_token
            logical_request_id = (logical_request_id
                                  or ticket.logical_request_id)
        if not queue_token:
            raise CapacityAuthorityError("invalid_ticket",
                                         "observe needs a queue token")
        body: Dict[str, Any] = {"queue_token": queue_token}
        if logical_request_id:
            body["logical_request_id"] = logical_request_id
        try:
            response = self._rpc(OP_OBSERVE_TICKET, body)
        except CapacityAuthorityError as exc:
            if exc.code in _OBSERVE_UNKNOWN_CODES:
                return TicketObservation(status=TICKET_STATE_UNKNOWN)
            raise
        status = str(response.get("status", "") or "").strip().lower()
        if status == TICKET_STATE_GRANTED:
            reservation_id = str(response.get("reservation_id", "") or "")
            if not reservation_id:
                return TicketObservation(status=TICKET_STATE_UNKNOWN)
            try:
                epoch = int(response.get("epoch", 0) or 0)
            except (TypeError, ValueError):
                return TicketObservation(status=TICKET_STATE_UNKNOWN)
            return TicketObservation(status=TICKET_STATE_GRANTED,
                                     reservation_id=reservation_id,
                                     epoch=epoch)
        if status == TICKET_STATE_QUEUED:
            try:
                position = int(response.get("queue_position", -1))
            except (TypeError, ValueError):
                position = -1
            return TicketObservation(status=TICKET_STATE_QUEUED,
                                     queue_position=position)
        if status == TICKET_STATE_CANCELLED:
            return TicketObservation(status=TICKET_STATE_CANCELLED)
        if status == TICKET_STATE_EXPIRED:
            return TicketObservation(status=TICKET_STATE_EXPIRED)
        return TicketObservation(status=TICKET_STATE_UNKNOWN)


__all__ = ["GoTicketObservations"]
