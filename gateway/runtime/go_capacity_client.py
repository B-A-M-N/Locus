"""The worker-role client for the Go capacity authority.

Talks to the Go concurrency sidecar over the Unix socket with the
length-prefixed JSON framing from ops/GO_CONCURRENCY_AUTHORITY.md:

* ``PreviewAcquire`` — advisory vote only, never an execution permit.
* ``Acquire`` — real reservation (admitted) or queue placement (queued).
* ``Release`` — settle by ``(reservation_id, epoch, outcome)``.
* ``CancelPending`` — remove queued entries.
* ``RenewLease`` — extend a live reservation's lease.
* ``ObserveTicket`` — read-only reconcile of one queued ticket
  (queued/granted/cancelled/expired/unknown), keyed by the exact
  queue token under the same ownership gate as ``WaitGrant`` —
  never by logical-ID polling, and never via ``ObserveAttempt``
  on a reservation id (which cannot resolve a queue token that
  may already have promoted).
* ``ObserveOp`` — read-only reconcile of one mutating operation by
  its stable op ID (not_committed/granted/settled/unknown).

Stable operation IDs: every state-changing attempt (Acquire,
Release, CancelPending, WaitGrant hold) executes under one
client-generated op ID carried as the envelope id. After a transport
loss or timeout the identical envelope — same op ID — is resent once
before any reconcile, so the sidecar dedupes the replay instead of
minting fresh state. A repeat loss is reconciled with ``ObserveOp``:
not_committed is safe for a fresh op ID, granted retains and settles the
exact handle, settled drops it, and unknown stays observable without
ever claiming cleanup.

FAIL-CLOSED: any transport failure, timeout, version mismatch
(``v != 1``), Go-side rejection (``ok=false``), ownership mismatch, or
ambiguous outcome (request may have committed server-side but the reply
was lost — notably ``Release``) raises :class:`CapacityAuthorityError`.
This client NEVER returns an unverified success.

Ownership: only tickets issued by this instance (GoTicket with matching
reservation id + epoch) may be released/renewed/cancelled here.
Foreign (Python-path) tickets are refused.

No double-permit: one live reservation per logical request id. A second
``acquire`` while one is live raises instead of taking another slot —
including for a *different* attempt id (returning the prior attempt's
grant would alias two attempts onto one reservation); idempotent replay
of the same (logical, key, attempt) returns the live ticket.

Ticket handles are request-scoped: the live map is keyed by logical
request id on a transport shared per capacity domain (see
``gateway.runtime.capacity_registry``), and the server remains the
idempotency authority on ``(logical_request_id, idempotency_key,
attempt_id)``. ``ReleaseResult`` is returned only after a confirmed
server ack (``settled:true``) or a verified already-settled state
(server reports already-released AND a follow-up observe confirms the
reservation is gone); anything else raises.

This module owns the WORKER role. The operator role (policy
installation, drain, recovery reconcile) lives in
``gateway.runtime.go_operator_client``; the operator override record
lives in ``gateway.runtime.capacity_overrides``; the process-wide client
registry lives in ``gateway.runtime.capacity_registry``; the wire
contract lives in ``gateway.runtime.go_protocol``; the WIRE ITSELF
(socket, framing, timeout, stable op IDs, read-only views) lives in
``gateway.runtime.go_capacity_transport``, which both roles share.
"""

from __future__ import annotations
import threading
import time
from dataclasses import asdict, dataclass
from typing import Any, Dict, List, Optional, Tuple

from gateway.runtime.capacity_authority import (
    CANCEL_RESULT_CANCELLED,
    AcquireResult,
    CancelResult,
    CapacityAuthority,
    CapacityAuthorityError,
    CapacityBinding,
    CapacityRequest,
    ReleaseResult,
    RenewResult,
)
from gateway.runtime.go_acquire_coordination import AcquireCoordination
from gateway.runtime.go_acquire_lifecycle import (
    adopt_reconciled_grant, replay_live_acquire,
    settle_losing_acquire_ticket,
)
from gateway.runtime.go_acquire_workflow import (
    acquire_with_generation_retry,
)
from gateway.runtime.go_ticket_lifecycle import GoTicketLifecycle
from gateway.runtime.go_ticket_observations import GoTicketObservations

# The WIRE has ONE owner: gateway/runtime/go_capacity_transport.py.
# It owns the socket, the timeout, the framing, the stable-op-ID slot
# and the read-only wire views; this module owns the WORKER role's
# admission protocol on top of it. The socket/timeout constants stay
# re-exported here because they are part of this module's published
# surface.
from gateway.runtime.go_capacity_transport import (  # noqa: F401
    DEFAULT_TIMEOUT_S,
    OPERATOR_SOCKET_ENV,
    SOCKET_ENV,
    TIMEOUT_ENV,
    AuthorityConnection,
    _POST_SEND_AMBIGUOUS,
    _RETRYABLE_TRANSPORT,
)

# The wire contract has ONE owner on this side of the socket:
# gateway/runtime/go_protocol.py. The manifest
# (concurrency/protocol_manifest.json) records what the Go sidecar
# speaks, and the conformance check asserts both against it.
from gateway.runtime.go_protocol import (
    OP_ACQUIRE,
    OP_CANCEL,
    OP_OBSERVE,
    OP_OBSERVE_TICKET,
    OP_PREVIEW,
    OP_RELEASE,
    OP_RENEW,
    OP_WAIT_GRANT,
)

# The wire-level classification (which ops are operator-role, which
# rejections mean "already gone") belongs to the protocol owner.

# The liability registry has ONE owner: gateway/runtime/go_liability_state.py.
# The client retains the records, the journal restores them, and the
# identity helpers both sides compare are the owner's -- so the two
# modules no longer import each other.
from gateway.runtime.go_liability_state import (  # noqa: F401
    MAX_UNRESOLVED_LIABILITIES,
    LiabilityStore,
    _liability_identity,
    _same_acknowledged_liability,
)

# The wire data types (tickets, observations) have their own owner.
from gateway.runtime.go_capacity_types import (  # noqa: F401
    GoTicket,
    OpObservation,
    TicketObservation,
    _classify_observe,
    _new_op_id,
    _request_fingerprint,
    _same_liability_target,
    _same_operation,
)

from gateway.runtime.go_protocol import (  # noqa: F401
    DECISION_ADMITTED,
    DECISION_QUEUED,
    DECISION_REJECTED,
    ERR_ALREADY_GRANTED,
    ERR_NOT_FOUND,
    ERR_STALE_GENERATION,
    GONE_CANCEL_CODES,
    GONE_SETTLED_CODES,
    GRANT_CANCELLED,
    GRANT_EXPIRED,
    GRANT_GRANTED,
    OUTCOME_CANCELLED,
    OUTCOMES,
    TICKET_STATE_CANCELLED,
    TICKET_STATE_EXPIRED,
    TICKET_STATE_GRANTED,
    TICKET_STATE_QUEUED,
    TICKET_STATE_UNKNOWN,
    _GONE_OBSERVE_CODES,
    _OBSERVE_UNKNOWN_CODES,
    _PRESEND_CANCEL_CODES,
)

# Bound on live (admitted or queued) handles tracked per client: the
# request holder owns handle lifetime (acquire → release/cancel), but
# an abandoned holder must not grow this map without bound. Overflow
# raises fail-closed (no silent aliasing, no eviction of live permits).
MAX_LIVE_TICKETS = 4096

#: Transport failures that may have committed server-side (the request
#: was sent, or a previous attempt sent it, but the reply was lost).
#: Callers treat these as ambiguous only when the error carries
#: ``ambiguous_commit`` (set by _rpc after an identical retry was
#: attempted); anything earlier is fail-closed legacy handling.
_POST_SEND_AMBIGUOUS = frozenset({
    "transport_failure",
    "bad_frame",
    "bad_response",
})

#: Transport failures retried once with the identical envelope (same op
#: ID) inside _rpc before surfacing. Encode/oversize faults and server
#: verdicts are never retried: the former would fail identically, the
#: latter are answers, not losses. A connect failure is retried (nothing
#: could have committed before connect), but it never marks the outcome
#: ambiguous unless an earlier attempt already sent the request.
_RETRYABLE_TRANSPORT = frozenset({
    "socket_down",
    "transport_failure",
    "bad_frame",
    "bad_response",
})

#: The bound on retained unresolved liabilities (grants that may still
#: be held server-side after a failed settle) belongs to the store's
#: owner, gateway/runtime/go_liability_state.py. The store NEVER
#: evicts: once full, new admissions are refused fail-closed with
#: ``authority_liability_capacity_exhausted`` so no physical permit
#: is ever silently dropped. Eviction would abandon a possibly-live
#: reservation — a lost permit — so saturation back-pressures
#: instead. Server-side idempotency keys still dedupe replays, and
#: lease expiry bounds the leaked capacity.









@dataclass


@dataclass


@dataclass








# ---- shared transport per capacity domain ----

class GoCapacityAuthority(AuthorityConnection, CapacityAuthority):
    """Reservation client for the Go sidecar. Fail-closed on all faults.

    This is the WORKER role: the admission protocol (acquire,
    release, renew, cancel, wait) and the live-handle bookkeeping
    that owns them. The wire it speaks belongs to
    ``gateway.runtime.go_capacity_transport``; the operator role
    lives in ``gateway.runtime.go_operator_client`` and shares only
    that wire, never the admission protocol.
    """

    def __init__(self, socket_path: Optional[str] = None,
                 timeout_s: float = DEFAULT_TIMEOUT_S,
                 operator_socket_path: Optional[str] = None) -> None:
        # The wire (socket, timeout, framing, op-ID slot) belongs to
        # the transport owner; the role-specific state below belongs
        # to this class.
        super().__init__(socket_path=socket_path,
                         timeout_s=timeout_s,
                         operator_socket_path=operator_socket_path)
        # Reentrant: the admission path holds this mutex while it
        # reads the live handles, the pending acquires and the
        # liability count as ONE view, and the liability store -- the
        # owner of the retained records -- shares this same mutex.
        self._lock = threading.RLock()
        # logical_request_id -> GoTicket (live: admitted or queued)
        self._live: Dict[str, GoTicket] = {}
        # Owns pending acquires while sharing the lock used by the live
        # ticket and liability state. The pending map stays private to this
        # collaborator.
        self._acquire_coordination = AcquireCoordination(self._lock)
        # Tickets that may still hold server-side capacity after a
        # failed settle, keyed "logical:attempt". Retained (bounded)
        # instead of dropped so the liability stays observable and a
        # later release/cancel by logical id can reconcile it; never
        # silently claimed as cleaned. The registry's OWNER is
        # gateway/runtime/go_liability_state.py: this client holds a
        # store and speaks to it through the store's contract. The
        # store shares this client's mutex so the admission path's
        # "live + pending + liabilities" view stays atomic.
        self._liabilities = LiabilityStore(lock=self._lock)
        # Ticket wait/cancel/release/renew transitions share this worker's
        # live-map lock and its existing wire/reconciliation owners.
        self._ticket_observations = GoTicketObservations(rpc=self._rpc)
        self._ticket_lifecycle = GoTicketLifecycle(
            lock=self._lock, live=self._live, timeout_s=self._timeout_s,
            rpc=self._rpc, rpc_with_op=self._rpc_with_op,
            observe_op=self.observe_op, observe_ticket=self.observe_ticket,
            verify_settled=self._ticket_observations.verify_settled,
            stash_unresolved=self._stash_unresolved,
            settle_owner=self._liabilities.settle_owner)

    # -- CapacityAuthority interface --

    def acquire(self, request: CapacityRequest,
                timeout_s: float = 0.0) -> AcquireResult:
        """Acquire with a locally reserved handle and single-flight.

        The first thread per logical id owns the state-changing RPC;
        threads arriving with the EXACT same operation wait for the
        owner's result and share it (one server-side grant, no
        duplicate). A racing different operation is refused
        fail-closed with ``pending_acquire`` — it must not run
        concurrently against an unverified attempt. The pending id
        counts toward MAX_LIVE_TICKETS so a grant is never created
        server-side only to be compensated for a local limit; the
        post-acquire check inside stays as a backstop for genuine
        races.
        """
        logical = request.logical_request_id or ""
        if not logical:
            _owner = self._liabilities.reserve_owner(request)
            try:
                result = self._acquire_inner(
                    request, timeout_s=timeout_s,
                    owner_reservation=_owner)
                self._finish_acquire_owner(_owner, request, result=result)
                return result
            except Exception as exc:
                self._finish_acquire_owner(
                    _owner, request, error=exc)
                raise
        waiter = self._acquire_coordination.reserve(
            logical, request,
            is_live=lambda: logical in self._live,
            live_count=lambda: len(self._live),
            liability_saturated=self._liabilities.is_saturated,
            reserve_owner=self._liabilities.reserve_owner,
            max_live=MAX_LIVE_TICKETS,
        )
        if waiter is not None:
            return self._acquire_coordination.await_result(
                waiter, request, timeout_s=timeout_s,
                default_timeout_s=self._timeout_s)
        _owner = self._acquire_coordination.owner_reservation(logical)
        try:
            result = self._acquire_inner(
                request, timeout_s=timeout_s,
                owner_reservation=_owner)
        except Exception as exc:
            try:
                self._finish_acquire_owner(_owner, request, error=exc)
            finally:
                self._acquire_coordination.complete(logical, None, exc)
            raise
        try:
            self._finish_acquire_owner(_owner, request, result=result)
        except Exception as exc:
            self._acquire_coordination.complete(logical, None, exc)
            raise
        self._acquire_coordination.complete(logical, result, None)
        return result

    def _finish_acquire_owner(self, reservation: Any,
                              request: CapacityRequest, *,
                              result: Any = None,
                              error: Any = None) -> None:
        """Transfer or release the pre-RPC bounded ownership slot."""
        if reservation is None:
            return
        if error is not None:
            code = str(getattr(error, "code", "") or "")
            if code == "ambiguous_acquire":
                self._liabilities.mark_owner_unresolved(
                    reservation, "acquire_outcome_unknown",
                    op_id=str(getattr(error, "op_id", "") or ""))
                return
            if code in ("unresolved_liability", "unresolved_liability_unretained",
                        "queue_outcome_unknown"):
                # The workflow already retained the exact ticket through
                # this slot, or the request still owns the queue handle.
                return
            self._liabilities.release_owner(reservation)
            return
        ticket = getattr(result, "ticket", None)
        if ticket is None:
            self._liabilities.release_owner(reservation)
            return
        if not self._liabilities.attach_owner(reservation, ticket):
            raise CapacityAuthorityError(
                "ownership_slot_lost",
                "acquired Go ticket could not take its reserved local owner")

    def _acquire_inner(self, request: CapacityRequest,
                       timeout_s: float = 0.0,
                       _generation: int = 0,
                       owner_reservation: Any = None) -> AcquireResult:
        """Delegate worker acquire RPC policy to its workflow owner."""
        def _stash(request, ticket, reason, *, op_id=""):
            _reservation = (getattr(ticket, "_liability_owner_token", None)
                            or owner_reservation)
            return self._stash_unresolved(
                request, ticket, reason, op_id=op_id,
                reservation=_reservation)

        return acquire_with_generation_retry(
            request=request, timeout_s=timeout_s,
            generation_retry=_generation,
            lock=self._lock, live=self._live,
            socket_domain=self._socket_path or "",
            max_live=MAX_LIVE_TICKETS,
            get_policy_revision=lambda: self._policy_revision,
            set_policy_revision=lambda revision: setattr(
                self, "_policy_revision", revision),
            validated_revision=self._validated_revision,
            rpc_with_op=self._rpc_with_op,
            snapshot=self.snapshot,
            observe_op=self.observe_op,
            adopt_granted=lambda req, obs, *, op_id="":
                self._adopt_granted_acquire(
                    req, obs, op_id=op_id,
                    owner_reservation=owner_reservation),
            settle_loser=self._settle_loser,
            stash_unresolved=_stash)

    def _adopt_granted_acquire(self, request: CapacityRequest,
                               obs: OpObservation, *,
                               op_id: str = "",
                               owner_reservation: Any = None) -> AcquireResult:
        """Delegate adoption of an operation-journal-proven grant."""
        def _stash_reconciled(req, ticket, reason, *, op_id=""):
            reservation = (getattr(ticket, "_liability_owner_token", None)
                           or owner_reservation)
            return self._stash_unresolved(
                req, ticket, reason, op_id=op_id,
                reservation=reservation)

        return adopt_reconciled_grant(
            lock=self._lock, live=self._live, request=request,
            observation=obs, op_id=op_id,
            socket_domain=self._socket_path or "",
            max_live=MAX_LIVE_TICKETS,
            settle_loser=self._settle_loser,
            stash_unresolved=_stash_reconciled,
            set_policy_revision=lambda revision: setattr(
                self, "_policy_revision", revision))

    def _settle_loser(self, request: CapacityRequest,
                      ticket: GoTicket) -> None:
        """Compatibility adapter for losing-grant compensation policy."""
        settle_losing_acquire_ticket(
            request, ticket,
            release_ticket=self._release_ticket,
            cancel=self.cancel,
            observe_ticket=self.observe_ticket,
            fill_granted=self._fill_granted,
            drop_live=self._drop_live)

    def _observe_ticket(self, ticket: GoTicket) -> Tuple[str, Dict[str, Any]]:
        """Compatibility facade for reservation/ticket observation."""
        return self._ticket_observations.observe_reservation(ticket)

    def _verify_settled(self, ticket: GoTicket) -> bool:
        """Compatibility facade for fail-closed settlement verification."""
        return self._ticket_observations.verify_settled(ticket)

    def observe_ticket(self, queue_token: str = "",
                       logical_request_id: str = "",
                       *, ticket: Any = None) -> TicketObservation:
        """Compatibility facade for exact queue-ticket reconciliation."""
        return self._ticket_observations.observe_ticket(
            queue_token, logical_request_id, ticket=ticket)

    def _stash_unresolved(self, request: CapacityRequest,
                          ticket: GoTicket, reason: str,
                          *, op_id: str = "",
                          reservation: Any = None) -> str:
        """Retain a possibly-still-held ticket as an observable liability.

        The registry's owner is ``gateway/runtime/go_liability_state.py``:
        this client speaks to the store through its contract and never
        mutates the records directly.
        """
        _reservation = (reservation or getattr(
            ticket, "_liability_owner_token", None))
        if (_reservation is not None
                and not self._liabilities.attach_owner(
                    _reservation, ticket)):
            # attach_owner is idempotent only for the exact owner token and
            # ticket. A converted/foreign slot is not safe to impersonate.
            _token = getattr(ticket, "_liability_owner_token", None)
            if _token is not _reservation:
                raise CapacityAuthorityError(
                    "invalid_liability_reservation",
                    "ticket does not own the supplied liability slot")
        return self._liabilities.stash(
            request, ticket, reason, op_id=op_id,
            socket_domain=self._socket_path or "",
            reservation=_reservation)

    def unresolved_liability_count(self) -> int:
        """Number of locally retained possibly-still-held tickets."""
        return self._liabilities.count()

    def liability_snapshot(self) -> List[Dict[str, Any]]:
        """JSON-serializable copy of every unresolved liability."""
        return self._liabilities.snapshot()

    def transfer_unresolved_to(self, sink: Any) -> int:
        """Move every unresolved liability into recovery ownership.

        See ``LiabilityStore.transfer_to``: only the records the
        recipient acknowledged are cleared, and an unusable sink
        leaves the local state untouched.
        """
        return self._liabilities.transfer_to(sink)

    def restore_liability(self, key: str, ticket: GoTicket) -> bool:
        """Put a recovered liability back under its key.

        The recovery path restores a liability the durable journal
        recorded. It asks the client's store to do it, so no module
        reaches into another module's private state. First owner
        wins, and a saturated store refuses the record -- the caller
        keeps it in the durable journal rather than dropping it.
        True when the record was retained.
        """
        return self._liabilities.restore(key, ticket)

    def release_acknowledged_liability(self, key: str, identity) -> bool:
        """Remove a liability the recovery owner has acknowledged.

        The durable handoff persists the records first and clears them
        only after the write proves durability. The identity is what
        was persisted, so the removal can prove it is removing THAT
        record and not a concurrent replacement under the same key.

        True when the record was removed.
        """
        return self._liabilities.acknowledge_and_remove(key, identity)

    def release_acknowledged_operation(self, key: str, op_id: str,
                                       fingerprint: str) -> bool:
        """Remove a restored op-only liability after ObserveOp proof."""
        return self._liabilities.acknowledge_operation_and_remove(
            key, op_id, fingerprint)

    def owns_capacity(self) -> bool:
        """True when this client holds server-side capacity state.

        The worker role does: live handles, in-flight acquires and
        unresolved liabilities. The operator role holds none, which is
        how the client registry knows an operator connection can be
        evicted without abandoning a permit.
        """
        with self._lock:
            return bool(self._live
                        or self._acquire_coordination.has_pending()
                        or self._liabilities.ownership_count())

    @property
    def liabilities(self) -> LiabilityStore:
        """The liability store: the owner of the retained records.

        Exposed so a caller that must reason about the retained
        liabilities (inspection, a recovery handoff) speaks to the
        OWNER's contract instead of reaching into private state.
        """
        return self._liabilities

    def _drop_live(self, ticket: GoTicket) -> None:
        self._ticket_lifecycle._drop_live(ticket)

    def _release_ticket(self, ticket: GoTicket, outcome: str,
                        _retried: bool = False) -> ReleaseResult:
        return self._ticket_lifecycle._release_ticket(
            ticket, outcome, _retried=_retried)

    def _fill_granted(self, ticket: GoTicket, resp: Dict[str, Any]) -> None:
        self._ticket_lifecycle._fill_granted(ticket, resp)

    def wait_grant(self, ticket: Any, timeout_s: float = 0.0,
                   cancel_check: Any = None) -> bool:
        return self._ticket_lifecycle.wait_grant(
            ticket, timeout_s=timeout_s, cancel_check=cancel_check)

    def cancel_ticket(self, request: CapacityRequest,
                      ticket: GoTicket) -> str:
        return self._ticket_lifecycle.cancel_ticket(request, ticket)

    def claim_recovery(self, reservation_ids) -> str:
        """Claim restored reservations for THIS worker (the worker half).

        The operator and the gateway worker are different processes
        under separate service identities, so a single Reconcile call
        cannot both approve the recovery and bind the reservation: the
        operator's connection carries the operator's identity, and
        binding to it would leave the worker unable to perform its
        owner-checked Release or RenewLease.

        So the worker first claims the reservations. The claim is bound
        to THIS CONNECTION's peer identity (observed by the sidecar
        from the socket), never to a PID supplied by the caller: an
        unverified PID would let any peer claim another's reservation.

        Returns the claim id the operator authorizes.
        """
        try:
            ids = [i for i in list(reservation_ids or []) if i]
        except TypeError:
            raise CapacityAuthorityError("invalid_request",
                                         "reservation ids must be a list")
        if not ids:
            raise CapacityAuthorityError("invalid_request",
                                         "recovery claim names no reservation")
        body = self._rpc("ClaimRecovery", {"reservation_ids": ids})
        claim_id = str(body.get("claim_id", "") or "")
        if not claim_id:
            raise CapacityAuthorityError("bad_response",
                                         "recovery claim was not acknowledged")
        return claim_id

    def cancel(self, request: CapacityRequest, queue_token: str = "",
               ticket: Any = None) -> CancelResult:
        return self._ticket_lifecycle.cancel(
            request, queue_token=queue_token, ticket=ticket)

    def _cancel_with_op(self, body: Dict[str, Any],
                        request: CapacityRequest, logical: str, token: str,
                        _retried: bool = False) -> CancelResult:
        return self._ticket_lifecycle._cancel_with_op(
            body, request, logical, token, _retried=_retried)

    def release(self, ticket: Any, *,
                outcome: str = "succeeded") -> ReleaseResult:
        return self._ticket_lifecycle.release(ticket, outcome=outcome)

    def renew(self, ticket: Any,
              additional_ttl_ms: int = 60000) -> RenewResult:
        return self._ticket_lifecycle.renew(
            ticket, additional_ttl_ms=additional_ttl_ms)

    def preview(self, request: CapacityRequest
                ) -> Tuple[str, str, int]:
        """Advisory vote only. Never an execution permit.

        Returns (decision, reason, epoch). Diagnostics/comparison use.
        """
        resp = self._rpc(OP_PREVIEW, request.identity_fields())
        decision = str(resp.get("decision", ""))
        if decision not in (DECISION_ADMITTED, DECISION_QUEUED,
                           DECISION_REJECTED):
            raise CapacityAuthorityError("bad_response",
                                         "unknown decision %r" % decision)
        try:
            epoch = int(resp.get("epoch", 0) or 0)
        except (TypeError, ValueError):
            epoch = 0
        return decision, str(resp.get("reason", ""))[:256], epoch
