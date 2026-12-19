"""Queued-ticket, lease, and reservation lifecycle for the Go worker.

This collaborator owns transitions over the worker's existing live-ticket map
and lock. It receives the canonical transport and reconciliation operations
explicitly; it owns no socket, second lock, or duplicate liability registry.
"""
from __future__ import annotations

import time
from typing import Any, Callable, Dict, Optional

from gateway.runtime.capacity_authority import (
    CANCEL_RESULT_CANCELLED, CancelResult, CapacityAuthorityError,
    CapacityRequest, ReleaseResult, RenewResult,
)
from gateway.runtime.go_capacity_types import GoTicket, _new_op_id
from gateway.runtime.go_protocol import (
    DECISION_ADMITTED, ERR_ALREADY_GRANTED, ERR_NOT_FOUND, GONE_CANCEL_CODES,
    GONE_SETTLED_CODES, GRANT_CANCELLED, GRANT_EXPIRED, GRANT_GRANTED,
    OP_CANCEL, OP_RELEASE, OP_RENEW, OP_WAIT_GRANT, OUTCOME_CANCELLED,
    OUTCOMES, TICKET_STATE_CANCELLED, TICKET_STATE_EXPIRED,
    TICKET_STATE_GRANTED, TICKET_STATE_UNKNOWN, _GONE_OBSERVE_CODES,
    _PRESEND_CANCEL_CODES,
)


class GoTicketLifecycle:
    """One worker's ticket transitions over shared authority-owned state."""

    def __init__(self, *, lock, live: Dict[str, GoTicket],
                 timeout_s: float, rpc: Callable, rpc_with_op: Callable,
                 observe_op: Callable, observe_ticket: Callable,
                 verify_settled: Callable, stash_unresolved: Callable,
                 settle_owner: Callable) -> None:
        self._lock = lock
        self._live = live
        self._timeout_s = timeout_s
        self._rpc = rpc
        self._rpc_with_op = rpc_with_op
        self.observe_op = observe_op
        self.observe_ticket = observe_ticket
        self._verify_settled = verify_settled
        self._stash_unresolved = stash_unresolved
        self._settle_owner = settle_owner


    def _drop_live(self, ticket: GoTicket) -> None:
        with self._lock:
            try:
                live = self._live.get(ticket.logical_request_id)
            except Exception:
                live = None
            if live is ticket:
                self._live.pop(ticket.logical_request_id, None)
            elif (live is not None and ticket.reservation_id
                  and live.reservation_id == ticket.reservation_id
                  and live.epoch == ticket.epoch):
                # An admitted handle can be reconstructed during replay or
                # recovery; its server-issued reservation and epoch remain
                # the exact identity.
                self._live.pop(ticket.logical_request_id, None)
            elif (live is not None and ticket.queue_token
                  and live.queue_token == ticket.queue_token):
                # All queued handles have the same empty reservation/epoch.
                # A delayed cleanup must therefore match the unique token,
                # never just ('', 0), or it could pop a newer queue ticket.
                self._live.pop(ticket.logical_request_id, None)
        # Terminal evidence releases only this exact ticket's pre-reserved
        # ownership slot. A newer live ticket under the same logical ID is
        # left untouched.
        try:
            self._settle_owner(ticket)
        except Exception:
            # Failing to release a bookkeeping slot is conservative: it
            # backpressures later acquires rather than losing a handle.
            pass


    def _release_ticket(self, ticket: GoTicket,
                        outcome: str,
                        _retried: bool = False) -> ReleaseResult:
        """Settle one reservation; shared by release() and internal
        orphan cleanup (which callers translate to their own error).

        One stable op ID per attempt: a repeat transport loss is
        reconciled via observe_op — settled drops the handle, granted
        or not_committed retains and settles the exact reservation
        under a single fresh op ID, and unknown keeps the legacy
        ambiguous path (verify-then-stash, never a claimed cleanup).
        """
        op_id = _new_op_id()
        try:
            resp = self._rpc_with_op(OP_RELEASE, {
                "reservation_id": ticket.reservation_id,
                "epoch": ticket.epoch,
                "outcome": outcome,
            }, op_id)
        except CapacityAuthorityError as exc:
            if exc.code in GONE_SETTLED_CODES:
                # Hint, not proof: verify before reporting settled.
                if self._verify_settled(ticket):
                    self._drop_live(ticket)
                    return ReleaseResult(settled=True,
                                         duplicate=True)
                raise CapacityAuthorityError(
                    exc.code,
                    "%s; reservation %s still live" % (
                        exc.code, ticket.reservation_id))
            if getattr(exc, "ambiguous_commit", False) and not _retried:
                obs = self.observe_op(op_id)
                if obs.status == "settled":
                    self._drop_live(ticket)
                    return ReleaseResult(settled=True, duplicate=True)
                if obs.status in (TICKET_STATE_GRANTED, "not_committed"):
                    # The settle never committed (or the grant is still
                    # live): retain the exact handle and settle it under
                    # a single fresh op ID.
                    return self._release_ticket(ticket, outcome,
                                                _retried=True)
                # Unknown: fall through to the legacy ambiguous path —
                # the handle stays observable, never claimed cleaned.
            if exc.code in ("transport_failure", "bad_response",
                            "bad_frame", "short_read"):
                # The frame may have committed server-side; the
                # outcome is unknowable from here.
                raise CapacityAuthorityError(
                    "ambiguous_release",
                    "%s; reservation %s may still be held" % (
                        exc.code, ticket.reservation_id))
            raise
        # Exact contract: only an explicit settled:true confirms the
        # release. A missing, null, false, zero, or string-typed
        # "settled" is a malformed ack, never a proven settlement.
        # The ack must also name THIS reservation (echo of the request
        # body): an ack for another permit never confirms this one.
        # When the ticket knows its issuing authority instance, the
        # ack must echo that too.
        if resp.get("settled") is not True:
            raise CapacityAuthorityError(
                "bad_response",
                "server ack without settlement for %s"
                % ticket.reservation_id)
        if resp.get("reservation_id") != ticket.reservation_id:
            raise CapacityAuthorityError(
                "bad_response",
                "release ack names %r, not held reservation %s"
                % (resp.get("reservation_id"), ticket.reservation_id))
        _known_inst = getattr(ticket, "authority_instance_id", "") or ""
        if _known_inst:
            _ack_inst = resp.get("authority_instance_id") or ""
            if _ack_inst and _ack_inst != _known_inst:
                # Authority rotation (e.g. sidecar restart with
                # recovered reservations): the ack comes from a new
                # instance lifetime. The reservation echo above is the
                # permit binding; record the rotation rather than
                # rejecting a legitimate post-restart settlement.
                try:
                    ticket.authority_instance_id = str(_ack_inst)
                except Exception:
                    pass
        duplicate = bool(resp.get("duplicate", False))
        self._drop_live(ticket)
        return ReleaseResult(settled=True, duplicate=duplicate)


    def _fill_granted(self, ticket: GoTicket, resp: Dict[str, Any]) -> None:
        """Record an authoritative grant on the live handle.

        Raises fail-closed when the grant carries no reservation id:
        a classified grant without an id is unverified.
        """
        rsv = str(resp.get("reservation_id", "") or "") or ticket.reservation_id
        if not rsv:
            raise CapacityAuthorityError(
                "bad_response", "promotion without reservation id")
        try:
            epoch = int(resp.get("epoch", ticket.epoch) or ticket.epoch)
        except (TypeError, ValueError):
            raise CapacityAuthorityError("bad_response", "bad grant epoch")
        ticket.reservation_id = rsv
        ticket.epoch = epoch
        ticket.verdict = DECISION_ADMITTED
        ticket.queue_token = ""
        try:
            _inst = str(resp.get("authority_instance_id") or "")
        except Exception:
            _inst = ""
        if _inst:
            ticket.authority_instance_id = _inst
        try:
            ticket.lease_deadline_unix_nano = int(resp.get(
                "lease_deadline_unix_nano",
                ticket.lease_deadline_unix_nano) or
                ticket.lease_deadline_unix_nano)
        except (TypeError, ValueError):
            pass
        logical = ticket.logical_request_id or ""
        stale = False
        with self._lock:
            if logical:
                current = self._live.get(logical)
                if current is None or current is ticket:
                    self._live[logical] = ticket
                elif (current.reservation_id == ticket.reservation_id
                      and current.epoch == ticket.epoch):
                    # A replay may surface the same server permit through a
                    # second local object. Keep the existing canonical handle.
                    pass
                else:
                    # Never let an older delayed promotion replace the newer
                    # ticket already selected for this logical request.
                    stale = True
        if stale:
            request = CapacityRequest(
                logical_request_id=logical,
                attempt_id=ticket.attempt_id,
                idempotency_key=ticket.idempotency_key)
            try:
                self._release_ticket(ticket, OUTCOME_CANCELLED)
            except Exception as exc:
                try:
                    self._stash_unresolved(
                        request, ticket, "stale_promotion_settle_failed")
                except Exception as stash_error:
                    # Preserve the exact handle on the error for the request
                    # owner to retry cleanup. Never say the liability was
                    # retained when the bounded store rejected it.
                    failure = CapacityAuthorityError(
                        "unresolved_liability_unretained",
                        "stale promoted reservation could not be settled "
                        "or retained; caller must continue reconciliation")
                    failure.ticket = ticket
                    failure.liability_retained = False
                    raise failure from stash_error
                raise CapacityAuthorityError(
                    "unresolved_liability",
                    "stale promoted reservation could not be settled; "
                    "liability retained for reconciliation") from exc
            raise CapacityAuthorityError(
                "attempt_conflict",
                "stale promoted reservation was settled; a newer ticket "
                "owns this logical request")


    def wait_grant(self, ticket: Any, timeout_s: float = 0.0,
                     cancel_check: Any = None) -> bool:
        """Block until a queued entry is promoted (exact-ticket WaitGrant).

        One server call per hold, each carrying a wait deadline capped
        at the hold end (never past the server's single-hold cap) and
        never past the ticket's true request deadline. A hold expiry
        reports the ticket still queued — the engine only terminates
        on the ticket's own deadline, explicit cancel, or revocation.
        The socket timeout covers each hold plus margin, so a queue
        wait longer than the default IPC timeout still grants
        normally. A transport loss mid-hold is reconciled with one
        ObserveTicket round (the promotion may have landed): granted
        fills the handle, authenticated terminal states
        (cancelled/expired) return False, still-queued re-issues
        while the overall timeout allows. AUTHORITY_UNAVAILABLE keeps
        waiting (the ticket stays queued) until the overall timeout.
        An ``unknown`` ticket observation is NEVER terminal: the
        entry may have promoted while the reply was lost, so the
        hold op is reconciled via ObserveOp and anything still
        unproven raises ``queue_outcome_unknown`` with the live
        ownership record retained — never a clean False.
        ``cancel_check`` aborts the bounded wait promptly instead of
        sleeping out the admission timeout; the ticket stays live so
        the caller (which owns the request) reconciles it.
        Returns True only when the server proves the promotion
        (reservation id on the live handle). A gone entry
        (cancelled/expired) returns False — a set local flag alone is
        never treated as admission.
        """
        if not isinstance(ticket, GoTicket):
            raise CapacityAuthorityError("ownership_mismatch",
                                         "not a Go-issued ticket")
        if not ticket.queue_token:
            if ticket.verdict == DECISION_ADMITTED and ticket.reservation_id:
                return True
            raise CapacityAuthorityError("invalid_ticket",
                                         "queued ticket has no token")
        overall = timeout_s if timeout_s and timeout_s > 0 else self._timeout_s
        stop = time.monotonic() + overall
        while True:
            if callable(cancel_check):
                try:
                    _cancelled = bool(cancel_check())
                except Exception:
                    _cancelled = False
                if _cancelled:
                    # Abort the bounded wait now; the ticket stays
                    # live in this client so the caller reconciles
                    # (cancel-withdraw or release) instead of leaking
                    # a promotable entry.
                    raise CapacityAuthorityError(
                        "client_disconnected",
                        "queue wait aborted: caller cancelled; "
                        "ticket %s retained live for reconcile"
                        % (ticket.queue_token or "?"))
            remaining = max(0.0, stop - time.monotonic())
            # Hold no longer than the server's single-hold cap and no
            # longer than the overall wait; the socket covers the hold
            # plus connect/read margin. The per-hold wait deadline is
            # capped at the hold end even when the ticket carries a
            # later true request deadline — the server refuses waits
            # past its single-hold cap, and the ticket's own deadline
            # (enforced separately by the engine) still terminates the
            # entry when the request truly expires. A hold expiry is a
            # poll budget, never a termination.
            hold_s = min(25.0, remaining)
            hold_end_ns = time.time_ns() + int(hold_s * 1e9)
            wait_dns = hold_end_ns
            if ticket.deadline_unix_nano > 0:
                wait_dns = min(ticket.deadline_unix_nano, hold_end_ns)
            body: Dict[str, Any] = {"queue_token": ticket.queue_token,
                                    "deadline_unix_nano": wait_dns}
            # One stable op ID per hold: a lost hold reply resends it
            # identically (deduped server-side). Later holds use fresh
            # op IDs so a replayed verdict can never mask new state.
            hold_op_id = _new_op_id()
            try:
                resp = self._rpc_with_op(OP_WAIT_GRANT, body,
                                         hold_op_id,
                                         timeout_s=hold_s + 5.0)
            except CapacityAuthorityError as exc:
                if exc.code in _GONE_OBSERVE_CODES:
                    self._drop_live(ticket)
                    return False
                if getattr(exc, "ambiguous_commit", False):
                    # The hold may have promoted while both replies were
                    # lost: reconcile the exact op first.
                    obs = self.observe_op(hold_op_id)
                    if obs.status == TICKET_STATE_GRANTED and obs.reservation_id:
                        self._fill_granted(ticket, {
                            "reservation_id": obs.reservation_id,
                            "epoch": obs.epoch,
                        })
                        return True
                    if obs.status == "settled":
                        self._drop_live(ticket)
                        return False
                    # not_committed or unknown: fall through to the
                    # exact-ticket reconcile below.
                if exc.code in ("transport_failure", "short_read",
                                "bad_frame"):
                    # The hold may have promoted server-side while the
                    # reply was lost: reconcile with one ObserveTicket
                    # round on the exact queue token — ObserveAttempt
                    # reads reservations and cannot resolve a token
                    # that may already have promoted.
                    try:
                        observed = self.observe_ticket(ticket=ticket)
                    except CapacityAuthorityError:
                        raise
                    if (observed.status == TICKET_STATE_GRANTED
                            and observed.reservation_id):
                        self._fill_granted(ticket, {
                            "reservation_id": observed.reservation_id,
                            "epoch": observed.epoch,
                        })
                        return True
                    if observed.status in (TICKET_STATE_CANCELLED, TICKET_STATE_EXPIRED):
                        # Authenticated terminal states: provably
                        # nothing is held. Drop the dead handle and
                        # report the clean withdrawal.
                        self._drop_live(ticket)
                        return False
                    if observed.status == TICKET_STATE_UNKNOWN:
                        # No record: never-issued, evicted tombstone,
                        # or owned elsewhere. NOT proof of
                        # cancellation — the entry may have promoted
                        # while the hold reply was lost. Reconcile
                        # the exact hold op first.
                        op_obs = self.observe_op(hold_op_id)
                        if (op_obs.status == TICKET_STATE_GRANTED
                                and op_obs.reservation_id):
                            self._fill_granted(ticket, {
                                "reservation_id":
                                    op_obs.reservation_id,
                                "epoch": op_obs.epoch,
                            })
                            return True
                        if op_obs.status == "settled":
                            self._drop_live(ticket)
                            return False
                        # not_committed or unknown: the queue outcome
                        # is unproven. Keep the live ownership record
                        # (never drop it, never claim a clean
                        # cancellation) and raise so the caller
                        # reconciles instead of withdrawing.
                        try:
                            ticket.op_id = hold_op_id
                        except Exception:
                            pass
                        try:
                            self._stash_unresolved(
                                CapacityRequest(
                                    logical_request_id=(
                                        ticket.logical_request_id),
                                    attempt_id=ticket.attempt_id,
                                    idempotency_key=(
                                        ticket.idempotency_key)),
                                ticket, "queue_outcome_unknown",
                                op_id=hold_op_id)
                        except CapacityAuthorityError:
                            # Liability store saturated: the live map
                            # still retains the ticket, so nothing is
                            # abandoned; the raise below carries the
                            # outcome either way.
                            pass
                        raise CapacityAuthorityError(
                            "queue_outcome_unknown",
                            "queue ticket %s unreconciled after lost "
                            "wait response (ticket observation "
                            "unknown, hold op %s); ticket retained "
                            "live" % (ticket.queue_token or "?",
                                      hold_op_id))
                    if time.monotonic() >= stop:
                        return False
                    time.sleep(0.025)
                    continue
                raise
            decision = str(resp.get("decision", "") or "")
            if decision == GRANT_GRANTED:
                self._fill_granted(ticket, resp)
                return True
            if decision in (GRANT_CANCELLED, GRANT_EXPIRED):
                self._drop_live(ticket)
                return False
            if time.monotonic() >= stop:
                return False
            time.sleep(0.025)


    def cancel_ticket(self, request: CapacityRequest,
                      ticket: GoTicket) -> str:
        """Cancel one queued ticket and reconcile a promotion race.

        Returns "cancelled" (entry withdrawn — nothing will execute),
        "gone" (already withdrawn/expired/settled — nothing held), or
        "unreconciled" (outcome unproven — nothing claimed cleaned; the
        caller must treat the ticket as possibly live). This call NEVER
        returns an executable grant: a promotion that wins the race is
        settled via the normal release path inside this call. Any other
        fault raises fail-closed. The caller must never abandon a queued
        ticket without this call — an uncancelled entry can promote
        after the request was already rejected.
        """
        if not isinstance(ticket, GoTicket):
            raise CapacityAuthorityError("ownership_mismatch",
                                         "not a Go-issued ticket")
        if ticket.verdict == DECISION_ADMITTED and ticket.reservation_id:
            # Already a live grant: withdrawing it means settling via
            # the normal release path — never hand it back executable.
            self.release(ticket, outcome=OUTCOME_CANCELLED)
            return CANCEL_RESULT_CANCELLED
        try:
            self.cancel(request, ticket=ticket)
            return CANCEL_RESULT_CANCELLED
        except CapacityAuthorityError as exc:
            if exc.code in GONE_CANCEL_CODES:
                # The authority proves the exact queue ticket is already
                # terminal. Release its local owner even when no Cancel
                # mutation was needed; preserve any newer logical winner.
                self._drop_live(ticket)
                return "gone"
            if exc.code in _PRESEND_CANCEL_CODES:
                # Nothing reached the server: nothing to reconcile.
                raise
            # Ambiguous (lost reply, ALREADY_GRANTED, suspected
            # promotion): fall through to exact-ticket reconcile.
        # Reconcile the EXACT ticket — never a reservation-id lookup,
        # which cannot resolve a queue token. observe_ticket raises on
        # transport loss (fail-closed); only a typed outcome returns.
        observed = self.observe_ticket(ticket=ticket)
        if observed.status == TICKET_STATE_GRANTED:
            # The promotion won: the grant is real, so it must be
            # settled — but this is a cancel path, so release it via
            # the normal release path instead of executing it. The
            # release may itself raise ambiguous (fail-closed); that
            # propagates — cleanup is never claimed unverified.
            self._fill_granted(ticket, {
                "reservation_id": observed.reservation_id,
                "epoch": observed.epoch,
            })
            self.release(ticket, outcome=OUTCOME_CANCELLED)
            return CANCEL_RESULT_CANCELLED
        if observed.status in (TICKET_STATE_CANCELLED, TICKET_STATE_EXPIRED):
            # Provably terminal: nothing held, drop the dead handle.
            self._drop_live(ticket)
            return "gone"
        # "queued" (still pending — the cancel is unproven) or
        # "unknown" (no record): claim nothing.
        return "unreconciled"


    def cancel(self, request: CapacityRequest,
               queue_token: str = "",
               ticket: Any = None) -> CancelResult:
        """Withdraw a queued Go-side entry by token or logical id.

        A live GoTicket handle is preferred: its queue token and
        logical id identify the entry exactly, and a foreign
        (Python-path) handle is refused. A token-only cancel names the
        entry the same way the server does. Cancelling an already-
        admitted reservation is refused (settle via release).
        """
        if ticket is not None and not isinstance(ticket, GoTicket):
            raise CapacityAuthorityError("ownership_mismatch",
                                         "not a Go-issued ticket")
        token = queue_token
        logical = request.logical_request_id or ""
        owner_ticket = ticket
        if ticket is not None:
            if ticket.verdict == DECISION_ADMITTED and ticket.reservation_id:
                raise CapacityAuthorityError(
                    "invalid_ticket",
                    "admitted reservations release via release, "
                    "not cancel")
            token = token or ticket.queue_token
            logical = logical or ticket.logical_request_id
        if logical and owner_ticket is None:
            with self._lock:
                live = self._live.get(logical)
            if live is not None and (not token or live.queue_token == token):
                owner_ticket = live
        if not token:
            live = owner_ticket
            if live is not None:
                if (live.verdict == DECISION_ADMITTED
                        and live.reservation_id):
                    raise CapacityAuthorityError(
                        "invalid_ticket",
                        "admitted reservations release via release, "
                        "not cancel")
                token = live.queue_token
        body: Dict[str, Any] = {}
        if token:
            body["queue_token"] = token
        if logical:
            body["logical_request_id"] = logical
        if not body:
            raise CapacityAuthorityError("invalid_ticket",
                                         "nothing to cancel")
        return self._cancel_with_op(
            body, request, logical, token, owner_ticket=owner_ticket)


    def _cancel_with_op(self, body: Dict[str, Any],
                        request: CapacityRequest,
                        logical: str, token: str,
                        owner_ticket: Any = None,
                        _retried: bool = False) -> CancelResult:
        """Withdraw a queued entry under a stable op ID.

        A repeat transport loss is reconciled via observe_op: settled
        drops the handle, a promotion that won the race raises
        ALREADY_GRANTED (the caller settles the exact reservation via
        the normal release path), not_committed retries once under a
        fresh op ID, and unknown propagates so the caller reconciles
        the exact ticket instead of claiming cleanup.
        """
        op_id = _new_op_id()
        try:
            resp = self._rpc_with_op(OP_CANCEL, body, op_id)
        except CapacityAuthorityError as exc:
            if getattr(exc, "ambiguous_commit", False) and not _retried:
                obs = self.observe_op(op_id)
                if obs.status == "settled":
                    if obs.removed:
                        if owner_ticket is not None:
                            self._drop_live(owner_ticket)
                        return CancelResult(removed=obs.removed)
                    raise CapacityAuthorityError(
                        ERR_NOT_FOUND,
                        "cancel recorded no removal for op %s" % op_id)
                if obs.status == TICKET_STATE_GRANTED:
                    # The promotion won: the grant is real, so the
                    # caller must settle it via the normal release path
                    # instead of executing it.
                    raise CapacityAuthorityError(
                        ERR_ALREADY_GRANTED,
                        "ticket already granted for op %s; release the "
                        "reservation" % op_id)
                if obs.status == "not_committed":
                    return self._cancel_with_op(body, request, logical,
                                                token,
                                                owner_ticket=owner_ticket,
                                                _retried=True)
                # Unknown: propagate for exact-ticket reconcile
                # downstream — never claim cleanup here.
            raise
        try:
            removed = int(resp.get("removed", 0) or 0)
        except (TypeError, ValueError):
            removed = 0
        if removed and owner_ticket is not None:
            self._drop_live(owner_ticket)
        return CancelResult(removed=removed)


    def release(self, ticket: Any, *,
                outcome: str = "succeeded") -> ReleaseResult:
        """Settle a Go reservation. Ambiguous transport ⇒ raise, never
        claim settlement: the caller must treat the outcome as unknown
        (slot may still be held server-side). Settled is reported only
        after a confirmed server ack or a verified already-settled
        observe (see _verify_settled)."""
        if not isinstance(ticket, GoTicket):
            raise CapacityAuthorityError("ownership_mismatch",
                                         "not a Go-issued ticket")
        if not ticket.reservation_id:
            raise CapacityAuthorityError(
                "invalid_ticket",
                "queued entries release via cancel, not release")
        if outcome not in OUTCOMES:
            raise CapacityAuthorityError("invalid_request",
                                         "bad outcome %r" % (outcome,))
        return self._release_ticket(ticket, outcome)


    def renew(self, ticket: Any,
              additional_ttl_ms: int = 60000) -> RenewResult:
        if not isinstance(ticket, GoTicket):
            raise CapacityAuthorityError("ownership_mismatch",
                                         "not a Go-issued ticket")
        if not ticket.reservation_id:
            raise CapacityAuthorityError("invalid_ticket",
                                         "nothing to renew")
        resp = self._rpc(OP_RENEW, {
            "reservation_id": ticket.reservation_id,
            "epoch": ticket.epoch,
            "additional_ttl_ms": int(additional_ttl_ms or 60000),
        })
        try:
            dl = int(resp.get("lease_deadline_unix_nano", 0) or 0)
        except (TypeError, ValueError):
            dl = 0
        ticket.lease_deadline_unix_nano = dl
        return RenewResult(ok=True, lease_deadline_unix_nano=dl)
