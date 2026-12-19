"""Registration and compensation for a newly acquired Go ticket."""
from __future__ import annotations

from typing import Any, Callable, Dict

from gateway.runtime.capacity_authority import (
    AcquireResult,
    CapacityAuthorityError,
    CapacityBinding,
    CapacityRequest,
)
from gateway.runtime.go_capacity_types import (
    GoTicket,
    OpObservation,
    _request_fingerprint,
)
from gateway.runtime.go_protocol import DECISION_ADMITTED, DECISION_QUEUED
from gateway.runtime.go_protocol import (
    ERR_ALREADY_GRANTED, OUTCOME_CANCELLED, TICKET_STATE_CANCELLED,
    TICKET_STATE_EXPIRED, TICKET_STATE_GRANTED,
)


def settle_losing_acquire_ticket(
        request: CapacityRequest, ticket: GoTicket, *, release_ticket: Callable,
        cancel: Callable, observe_ticket: Callable, fill_granted: Callable,
        drop_live: Callable) -> None:
    """Compensate a grant that lost local handle registration.

    This operation may perform IPC and must run outside the shared live-map
    lock. A cancel/promotion race is reconciled by observing the exact ticket;
    unknown outcomes propagate so the registration owner can retain liability.
    """
    if ticket.reservation_id:
        release_ticket(ticket, OUTCOME_CANCELLED)
        return
    try:
        cancel(request, ticket=ticket)
        return
    except CapacityAuthorityError as exc:
        if exc.code != ERR_ALREADY_GRANTED:
            raise
    observed = observe_ticket(ticket=ticket)
    if observed.status == TICKET_STATE_GRANTED:
        fill_granted(ticket, {
            "reservation_id": observed.reservation_id,
            "epoch": observed.epoch,
        })
        release_ticket(ticket, OUTCOME_CANCELLED)
        return
    if observed.status in (TICKET_STATE_CANCELLED, TICKET_STATE_EXPIRED):
        # Terminal evidence drops only the exact observed handle.
        drop_live(ticket)
        return
    raise CapacityAuthorityError(
        "ambiguous_release",
        "losing ticket neither granted nor settled")


def replay_live_acquire(*, lock, live: Dict[str, GoTicket],
                        request: CapacityRequest) -> AcquireResult | None:
    """Return an exact replay of an already-owned ticket, if one exists."""
    with lock:
        ticket = live.get(request.logical_request_id)
    if ticket is None or not request.logical_request_id:
        return None

    try:
        request_binding = CapacityBinding.from_request(request)
    except Exception:
        request_binding = None
    ticket_binding = getattr(ticket, "binding", None)
    if (request_binding is not None and ticket_binding is not None
            and ticket_binding != request_binding):
        raise CapacityAuthorityError(
            "attempt_conflict",
            "logical %s holds a live %s handle bound to a "
            "different capacity target; binding drift refused"
            % (request.logical_request_id, ticket.verdict or "admission"))

    ticket_fingerprint = getattr(ticket, "fingerprint", "") or ""
    if ticket_fingerprint:
        try:
            request_fp = _request_fingerprint(request)
        except Exception:
            request_fp = ""
        if not request_fp or request_fp != ticket_fingerprint:
            raise CapacityAuthorityError(
                "attempt_conflict",
                "logical %s holds a live %s handle for a "
                "different wire request; replay refused"
                % (request.logical_request_id, ticket.verdict or "admission"))
        return _replay_result(ticket)

    if (ticket.attempt_id == (request.attempt_id or "")
            and ticket.idempotency_key == (request.idempotency_key or "")):
        return _replay_result(ticket)
    raise CapacityAuthorityError(
        "attempt_conflict",
        "logical %s holds a live %s handle for attempt %r; "
        "attempt %r refused" % (
            request.logical_request_id, ticket.verdict or "admission",
            ticket.attempt_id, request.attempt_id or ""))


def _replay_result(ticket: GoTicket) -> AcquireResult:
    return AcquireResult(
        verdict=ticket.verdict or DECISION_ADMITTED,
        reason="idempotent-replay",
        ticket=ticket,
        reservation_id=ticket.reservation_id,
        queue_token=ticket.queue_token,
        queue_position=ticket.queue_position,
        epoch=ticket.epoch)


def adopt_reconciled_grant(
    *, lock, live: Dict[str, GoTicket], request: CapacityRequest,
    observation: OpObservation, op_id: str, socket_domain: str,
    max_live: int, settle_loser: Callable, stash_unresolved: Callable,
    set_policy_revision: Callable[[int], None],
) -> AcquireResult:
    """Rebuild and register a grant proven by operation reconciliation."""
    if observation.reservation_id:
        verdict = DECISION_ADMITTED
    elif observation.queue_token:
        verdict = DECISION_QUEUED
    else:
        raise CapacityAuthorityError(
            "ambiguous_acquire",
            "granted op names no handle; nothing verified")
    ticket = GoTicket(
        logical_request_id=request.logical_request_id,
        reservation_id=observation.reservation_id,
        epoch=observation.epoch,
        queue_token=observation.queue_token,
        verdict=verdict,
        attempt_id=request.attempt_id or "",
        idempotency_key=request.idempotency_key or "")
    ticket.op_id = op_id
    ticket.queue_position = observation.queue_position
    ticket.lease_deadline_unix_nano = observation.lease_deadline_unix_nano
    try:
        ticket.binding = CapacityBinding.from_request(request)
    except Exception:
        ticket.binding = None
    ticket.fingerprint = _request_fingerprint(request)
    ticket.socket_domain = socket_domain or ""
    try:
        ticket.deadline_unix_nano = int(request.deadline_unix_nano or 0)
    except (TypeError, ValueError):
        ticket.deadline_unix_nano = 0
    if observation.policy_revision:
        set_policy_revision(observation.policy_revision)
    ticket = register_acquired_ticket(
        lock=lock, live=live, request=request, ticket=ticket,
        max_live=max_live, settle_loser=settle_loser,
        stash_unresolved=stash_unresolved, op_id=op_id)
    return AcquireResult(
        verdict=verdict, reason="replayed-grant", ticket=ticket,
        reservation_id=ticket.reservation_id,
        queue_token=ticket.queue_token,
        queue_position=ticket.queue_position, epoch=ticket.epoch)


def register_acquired_ticket(
    *, lock, live: Dict[str, GoTicket], request: CapacityRequest,
    ticket: GoTicket, max_live: int, settle_loser: Callable,
    stash_unresolved: Callable, op_id: str = "",
) -> GoTicket:
    """Register one grant, or compensate a grant that lost the local race.

    The worker's existing lock makes winner selection atomic with pending
    acquire and liability accounting. Any IPC needed to settle the loser runs
    after releasing that lock; an unverified settle is retained as a liability.
    """
    logical = request.logical_request_id or ""
    if not logical:
        return ticket

    loser = None
    loser_code = ""
    with lock:
        if len(live) >= max_live and logical not in live:
            loser = ticket
            loser_code = "overloaded"
        else:
            existing = live.get(logical)
        if loser is None and existing is not None:
            existing_binding = getattr(existing, "binding", None)
            ticket_binding = getattr(ticket, "binding", None)
            if (existing_binding is not None and ticket_binding is not None
                    and existing_binding != ticket_binding):
                loser = ticket
                loser_code = "attempt_conflict"
            elif (existing.attempt_id == ticket.attempt_id
                    and existing.idempotency_key == ticket.idempotency_key):
                ticket = existing
            else:
                loser = ticket
                loser_code = "attempt_conflict"
        elif loser is None:
            live[logical] = ticket

    if loser is None:
        return ticket

    try:
        settle_loser(request, loser)
    except CapacityAuthorityError as exc:
        stash_unresolved(
            request, loser, exc.code or "settle_failed", op_id=op_id)
        if loser_code == "overloaded":
            raise CapacityAuthorityError(
                "unresolved_liability",
                "local handle capacity exhausted and the server-side grant "
                "could not be settled; liability retained for reconciliation")
        raise CapacityAuthorityError(
            "unresolved_liability",
            "concurrent acquire refused and the losing grant could not be "
            "settled; liability retained for reconciliation")
    except Exception:
        stash_unresolved(request, loser, "settle_failed", op_id=op_id)
        raise CapacityAuthorityError(
            "unresolved_liability",
            "concurrent acquire refused and the losing grant could not be "
            "settled; liability retained for reconciliation")

    if loser_code == "overloaded":
        raise CapacityAuthorityError("overloaded", "too many live sidecar handles")
    raise CapacityAuthorityError(
        "attempt_conflict",
        "concurrent acquire for a different attempt refused")
