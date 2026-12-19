"""The unresolved-liability registry: the ONE owner of the records a
possibly-live reservation leaves behind.

A liability is a ticket that may still hold server-side capacity
because its settlement was not proven. The client retains it so it
stays OBSERVABLE and can be reconciled later; the durable journal
records it so it survives a restart.

Both halves used to live in different modules that imported EACH
OTHER: the client held the registry, the journal held the identity
helpers, and the journal restored a recovered liability by reaching
into the client's private attributes (``client._unresolved`` and
``client._lock``). That is one responsibility with two owners and a
module cycle -- the reason the journal had to defer its imports ("a
module-level import would close a cycle").

This module is that responsibility's owner: the registry, its bound,
and the identity of a liability. The client holds a store and speaks
to it through its methods; the journal restores a recovered liability
through the client's public contract. Neither reaches into the
other's state.
"""

from __future__ import annotations

import threading
from dataclasses import asdict, replace
from typing import Any, Dict, List, Optional, Tuple

from gateway.runtime.capacity_authority import (
    CapacityAuthorityError,
    CapacityBinding,
)
from gateway.runtime.go_capacity_types import (
    GoTicket,
    _request_fingerprint,
    _same_liability_target,
)

#: Bound on the retained liabilities a client may hold. The store is
#: never evicted: when it is saturated for a new key it refuses, so
#: the caller back-pressures instead of abandoning a possibly-live
#: reservation.
MAX_UNRESOLVED_LIABILITIES = 256

# A caller must reserve one ownership slot before an operation can mint a
# ticket. A reserved slot can be converted into a liability even after the
# ordinary liability allowance is full. The combined bound preserves room
# for the existing live-ticket allowance plus the ordinary liability bound.
MAX_ACTIVE_OWNER_SLOTS = 4096
MAX_TOTAL_OWNERSHIP_SLOTS = (
    MAX_UNRESOLVED_LIABILITIES + MAX_ACTIVE_OWNER_SLOTS)


class LiabilityReservation:
    """Opaque, one-shot ownership slot issued by one :class:`LiabilityStore`.

    Callers may retain the token on a live ticket. It is consumed by a
    reservation-backed ``stash`` or released when the ticket is proven
    terminal. Tokens are store-local and cannot be reused after either
    operation.
    """

    __slots__ = ("_owner", "_request", "_liability_key")

    def __init__(self, owner: object, request: Any) -> None:
        self._owner = owner
        self._request = request
        self._liability_key = ""


def _liability_identity(source: Any) -> Tuple[str, str, str, str, str, str, str, str, str]:
    """The IMMUTABLE identity of one liability, from stable fields only.

    The identity is what a recovery owner must acknowledge: it names
    the exact server-side unit (authority instance, reservation id or
    queue token, epoch) together with the operation identity (op ID)
    and the immutable request fingerprint.

    It deliberately does NOT use the dictionary key and does NOT use
    the mutable ticket object's identity: a handoff must remove only
    the exact record that was transferred. A concurrent replacement
    under the same key is a DIFFERENT liability and must survive.

    Accepts either a live ticket or a serialized snapshot record (the
    two carry the same field names), so an appendable sink -- which
    receives the serialized record -- can be compared against the live
    ticket without a second, divergent notion of identity.
    """
    def _f(name: str) -> str:
        # A snapshot RECORD is a mapping; a live ticket is an object.
        # Both carry the same field names, so the identity is computed
        # the same way for both: an appendable sink receives the record,
        # and it must be comparable against the live ticket.
        try:
            if isinstance(source, dict):
                value = source.get(name, "")
            else:
                value = getattr(source, name, "")
        except Exception:
            value = ""
        if value is None:
            return ""
        try:
            return str(value)
        except Exception:
            return ""

    return (
        _f("authority_instance_id"),
        _f("reservation_id"),
        _f("epoch"),
        _f("queue_token"),
        _f("op_id"),
        _f("fingerprint"),
        _f("socket_domain"),
        _f("logical_request_id"),
        _f("attempt_id"),
    )


def _same_acknowledged_liability(current: Any,
                                 acknowledged_identity) -> bool:
    """True when ``current`` IS the liability that was acknowledged.

    Compares the stable fields, never the key and never the mutable
    object reference. A replacement liability under the same key has a
    different identity and is therefore NOT the acknowledged record.
    """
    if current is None or acknowledged_identity is None:
        return False
    try:
        return _liability_identity(current) == tuple(acknowledged_identity)
    except Exception:
        return False


class LiabilityStore:
    """The retained liabilities of one client.

    The store owns the records; it never hands out its mapping for
    mutation. A caller that needs to restore a recovered liability
    asks the store to do it (:meth:`restore`), and a caller that needs
    to hand the records to a recovery owner asks it to do that
    (:meth:`transfer_to`). Neither can replace a record the store
    holds, and neither can reach past the store's lock.
    """

    def __init__(self, lock: Optional[Any] = None) -> None:
        # The mutex is shared with the client that holds this store: the
        # admission path reads the live handles, the pending acquires
        # and the liability count as ONE view ("never mint server-side
        # state we could not retain"), so those reads must be atomic
        # with each other. The records still belong to this store; the
        # mutex is only the coordination primitive.
        self._lock = lock if lock is not None else threading.RLock()
        # stash key -> GoTicket
        self._items: Dict[str, GoTicket] = {}
        # Opaque tokens count toward the same finite ownership budget as
        # retained items. A token is converted to an item without increasing
        # occupancy, so saturation of the ordinary liability allowance cannot
        # strand a ticket that already reserved ownership before its RPC.
        self._reservation_owner = object()
        self._reservations: Dict[LiabilityReservation, GoTicket] = {}

    def reserve_owner(self, request: Any) -> LiabilityReservation:
        """Reserve one bounded slot before a side-effecting acquire.

        The token consumes one slot from the combined liability + active
        ownership bound. A full ordinary liability allowance does not prevent
        reserving an active slot; converting that slot to a liability remains
        bounded by ``MAX_TOTAL_OWNERSHIP_SLOTS``.
        """
        with self._lock:
            if (len(self._items) + len(self._reservations)
                    >= MAX_TOTAL_OWNERSHIP_SLOTS):
                raise CapacityAuthorityError(
                    "authority_liability_capacity_exhausted",
                    "ticket ownership slots exhausted; reconcile existing "
                    "liabilities or handles before acquiring")
            try:
                _request_context = replace(
                    request, logical_ticket=None, log_entry=None,
                    result_diagnostic=None)
            except Exception:
                _request_context = request
            token = LiabilityReservation(
                self._reservation_owner, _request_context)
            # Keep request identity observable from the moment the slot is
            # reserved. If Acquire becomes ambiguous before returning a
            # ticket, mark_owner_unresolved can snapshot an operation record.
            ticket = GoTicket(
                logical_request_id=(request.logical_request_id or ""),
                attempt_id=(request.attempt_id or ""),
                idempotency_key=(request.idempotency_key or ""),
                deadline_unix_nano=(request.deadline_unix_nano or 0),
                verdict="pending")
            try:
                ticket.binding = CapacityBinding.from_request(request)
            except Exception:
                pass
            try:
                ticket.fingerprint = _request_fingerprint(request)
            except Exception:
                pass
            self._reservations[token] = ticket
            return token

    def attach_owner(self, token: LiabilityReservation,
                     ticket: GoTicket) -> bool:
        """Attach a returned ticket to its reserved ownership slot."""
        if not isinstance(token, LiabilityReservation):
            return False
        with self._lock:
            if (token._owner is not self._reservation_owner
                    or token not in self._reservations):
                return False
            try:
                _prior = getattr(ticket, "_liability_owner_token", None)
            except Exception:
                _prior = None
            if _prior is not None and _prior is not token:
                return False
            _current = self._reservations[token]
            if _current is not ticket:
                _request = token._request
                if (getattr(_current, "verdict", "") != "pending"
                        or getattr(ticket, "logical_request_id", "")
                        != getattr(_request, "logical_request_id", "")
                        or getattr(ticket, "attempt_id", "")
                        != getattr(_request, "attempt_id", "")
                        or getattr(ticket, "idempotency_key", "")
                        != getattr(_request, "idempotency_key", "")):
                    return False
            self._reservations[token] = ticket
            try:
                ticket._liability_owner_token = token
            except Exception:
                pass
            return True

    def mark_owner_unresolved(self, token: LiabilityReservation,
                              reason: str, *, op_id: str = "") -> str:
        """Convert a reserved slot into an observable operation liability.

        This covers an ambiguous Acquire that did not return a GoTicket. The
        provisional ticket retains request binding/fingerprint from
        ``reserve_owner(request)`` and the operation id needed for later
        reconciliation.
        """
        if not isinstance(token, LiabilityReservation):
            raise CapacityAuthorityError(
                "invalid_liability_reservation",
                "ownership slot is foreign, released, or consumed")
        with self._lock:
            if (token._owner is not self._reservation_owner
                    or token not in self._reservations):
                raise CapacityAuthorityError(
                    "invalid_liability_reservation",
                    "ownership slot is foreign, released, or consumed")
            ticket = self._reservations[token]
            request = token._request
        return self.stash(request, ticket, reason, op_id=op_id,
                          reservation=token)

    def release_owner(self, token: Any) -> bool:
        """Release an active ownership slot exactly once."""
        if not isinstance(token, LiabilityReservation):
            try:
                token = getattr(token, "_liability_owner_token", None)
            except Exception:
                token = None
        if not isinstance(token, LiabilityReservation):
            return False
        with self._lock:
            if token._owner is not self._reservation_owner:
                return False
            if token not in self._reservations:
                return False
            ticket = self._reservations.pop(token)
            try:
                if getattr(ticket, "_liability_owner_token", None) is token:
                    ticket._liability_owner_token = None
            except Exception:
                pass
            return True

    def settle_owner(self, ticket: GoTicket) -> bool:
        """Release this ticket's slot or its converted liability on proof.

        The converted ticket object is captured by the store. A valid
        promotion or settlement may update mutable ticket fields (for
        example, a queue token becoming a reservation ID, or an authority
        instance after restart) before terminal cleanup. Object identity
        plus the exact store key prevents removal of a replacement record.
        """
        try:
            token = getattr(ticket, "_liability_owner_token", None)
        except Exception:
            token = None
        if not isinstance(token, LiabilityReservation):
            # A ticket restored from the durable journal has no in-process
            # reservation token, but the store owns this exact object. A
            # proven terminal transition may remove that object by identity.
            with self._lock:
                for key, current in list(self._items.items()):
                    if current is ticket:
                        self._items.pop(key, None)
                        return True
            return False
        with self._lock:
            if token._owner is not self._reservation_owner:
                return False
            if token in self._reservations:
                self._reservations.pop(token, None)
                ticket._liability_owner_token = None
                return True
            key = token._liability_key
            current = self._items.get(key) if key else None
            if current is ticket:
                self._items.pop(key, None)
                ticket._liability_owner_token = None
                return True
        return False

    def stash(self, request: CapacityRequest,
              ticket: GoTicket, reason: str,
              *, op_id: str = "",
              socket_domain: str = "",
              reservation: Optional[LiabilityReservation] = None) -> str:
        """Retain a possibly-still-held ticket as an observable liability.

        NEVER evicts: an unreserved new key is refused at the ordinary
        liability bound. A valid reservation token is converted atomically
        into this item and can therefore be stashed after that ordinary bound
        is reached, without increasing combined occupancy. Each record carries the stable operation
        identity (op ID), the immutable request fingerprint, the
        reservation ID or queue token, the epoch, the socket domain
        owning the server-side state, and the reason it became
        unresolved. Returns the stash key.
        """
        try:
            _req_binding = CapacityBinding.from_request(request)
        except Exception:
            _req_binding = None
        if getattr(ticket, "binding", None) is None and _req_binding is not None:
            try:
                if any((_req_binding.provider_id,
                        _req_binding.account_id,
                        _req_binding.model_id,
                        _req_binding.target_id,
                        _req_binding.endpoint,
                        _req_binding.credential_scope)):
                    ticket.binding = _req_binding
            except Exception:
                pass
        if op_id and not getattr(ticket, "op_id", ""):
            try:
                ticket.op_id = op_id
            except Exception:
                pass
        if not getattr(ticket, "fingerprint", ""):
            try:
                ticket.fingerprint = _request_fingerprint(request)
            except Exception:
                pass
        if not getattr(ticket, "socket_domain", ""):
            try:
                ticket.socket_domain = socket_domain or ""
            except Exception:
                pass
        try:
            ticket.liability_reason = reason
        except Exception:
            pass
        key = "%s:%s" % (request.logical_request_id or "?",
                         ticket.attempt_id or request.attempt_id or "?")
        with self._lock:
            _reserved = reservation is not None
            if _reserved:
                if (not isinstance(reservation, LiabilityReservation)
                        or reservation._owner is not self._reservation_owner
                        or reservation not in self._reservations
                        or self._reservations[reservation] is not ticket):
                    raise CapacityAuthorityError(
                        "invalid_liability_reservation",
                        "ownership slot is foreign, released, or consumed")
            existing = self._items.get(key)
            if existing is not None and not _same_liability_target(
                    existing, ticket):
                # A second, different possibly-live permit under the
                # same local key: NEVER overwrite the original.
                # Retain both under distinct immutable liability
                # identities derived from the server-side handle.
                _handle = (ticket.reservation_id
                           or ticket.queue_token
                           or (ticket.fingerprint or "?")[:8])
                key = "%s:%s" % (key, _handle)
                _n = 1
                while (key in self._items
                       and not _same_liability_target(
                           self._items[key], ticket)):
                    _n += 1
                    if _n > 16:
                        raise CapacityAuthorityError(
                            "authority_liability_capacity_exhausted",
                            "unresolved liability store saturated; "
                            "ticket for %s retained nowhere; "
                            "reconcile existing liabilities first "
                            "(%s)" % (
                                request.logical_request_id or "?",
                                reason))
                    key = "%s:%s:%d" % (
                        "%s:%s" % (request.logical_request_id or "?",
                                   ticket.attempt_id
                                   or request.attempt_id or "?"),
                        _handle, _n)
            if key not in self._items and not _reserved and (
                    len(self._items) >= MAX_UNRESOLVED_LIABILITIES):
                raise CapacityAuthorityError(
                    "authority_liability_capacity_exhausted",
                    "unresolved liability store saturated; "
                    "ticket for %s retained nowhere; "
                    "reconcile existing liabilities first (%s)" % (
                        request.logical_request_id or "?", reason))
            self._items[key] = ticket
            if _reserved:
                # Convert the slot while holding the same lock: occupancy is
                # unchanged and no competing reservation can steal it.
                self._reservations.pop(reservation)
                try:
                    reservation._liability_key = key
                    ticket._liability_owner_token = reservation
                except Exception:
                    pass
        return key

    def ownership_count(self) -> int:
        """Number of retained items plus unconsumed ownership reservations."""
        with self._lock:
            return len(self._items) + len(self._reservations)

    def reservation_count(self) -> int:
        """Number of active ownership tokens, for bounded admission views."""
        with self._lock:
            return len(self._reservations)

    def count(self) -> int:
        """Number of retained possibly-still-held tickets."""
        with self._lock:
            return len(self._items)

    def is_saturated(self) -> bool:
        """True when the store is at its bound.

        The bound is read from this module at call time, so the owner
        of the bound is the owner of the store -- there is one number
        and one place that applies it.
        """
        with self._lock:
            return len(self._items) >= MAX_UNRESOLVED_LIABILITIES

    def snapshot(self) -> List[Dict[str, Any]]:
        """JSON-serializable copy of every retained liability.

        Each record carries the stash key, logical/attempt/
        idempotency identity, immutable capacity binding, request
        fingerprint, stable op ID, reservation ID or queue token,
        epoch, socket domain owning the server-side state, and the
        reason it became unresolved. Never raises: a broken record
        serializes as an error entry rather than failing the export.
        """
        with self._lock:
            items = list(self._items.items())
        out: List[Dict[str, Any]] = []
        for key, ticket in items:
            try:
                binding = getattr(ticket, "binding", None)
                try:
                    binding_d = asdict(binding) if binding is not None else {}
                except Exception:
                    binding_d = {"error": "unserializable_binding"}
                out.append({
                    "key": key,
                    "logical_request_id": getattr(
                        ticket, "logical_request_id", ""),
                    "attempt_id": getattr(ticket, "attempt_id", ""),
                    "idempotency_key": getattr(
                        ticket, "idempotency_key", ""),
                    "verdict": getattr(ticket, "verdict", ""),
                    "reservation_id": getattr(
                        ticket, "reservation_id", ""),
                    "queue_token": getattr(ticket, "queue_token", ""),
                    "queue_position": getattr(
                        ticket, "queue_position", -1),
                    "epoch": getattr(ticket, "epoch", 0),
                    "op_id": getattr(ticket, "op_id", ""),
                    "fingerprint": getattr(ticket, "fingerprint", ""),
                    "socket_domain": getattr(
                        ticket, "socket_domain", ""),
                    "authority_instance_id": getattr(
                        ticket, "authority_instance_id", ""),
                    "reason": getattr(ticket, "liability_reason", ""),
                    "binding": binding_d,
                })
            except Exception as exc:
                out.append({"key": key,
                            "error": str(exc)[:200]})
        return out

    def transfer_to(self, sink: Any) -> int:
        """Move every retained liability into recovery ownership.

        ``sink`` is owned by the recovery mechanism: a mutable
        mapping receiving ``key -> GoTicket``, or an object exposing
        ``append``/``extend`` receiving liability-snapshot records.
        Only entries whose exact identity the sink acknowledges are
        removed locally: a mapping acknowledges by storing the
        identical ticket object under the same key (verified by
        readback); an appendable acknowledges each record it
        accepts, so a partial failure keeps every unaccepted
        record. Nothing is cleared for an unusable sink -- it raises
        ``invalid_sink`` with local state untouched. Returns the
        acknowledged count. This is the worker-shutdown handoff: the
        process must not exit with liabilities visible only in this
        dict, but it must never destroy them without a proven
        recipient either.
        """
        if not (hasattr(sink, "update")
                or callable(getattr(sink, "extend", None))
                or callable(getattr(sink, "append", None))):
            raise CapacityAuthorityError(
                "invalid_sink",
                "recovery sink must be a mapping or an appendable")
        records = self.snapshot()
        with self._lock:
            items = list(self._items.items())
        by_key = dict(items)
        rec_by_key = {rec.get("key"): rec for rec in records
                      if isinstance(rec, dict) and "key" in rec}
        # Capture each entry's IMMUTABLE identity alongside its key, so
        # the removal below can prove it is removing the exact record
        # that was transferred -- not a concurrent replacement that
        # happens to sit under the same key.
        #
        # The identity is computed from the SNAPSHOT RECORD (not the
        # live object), because an appendable sink receives the
        # serialized record: comparing against the live ticket's
        # identity keeps both sink kinds on one notion of identity.
        entries: List[Tuple[str, Tuple[Any, ...]]] = []
        for key, _ticket in items:
            rec = rec_by_key.get(key)
            if rec is None:
                continue
            entries.append((key, _liability_identity(rec)))
        acknowledged: List[Tuple[str, Tuple[Any, ...]]] = []
        if hasattr(sink, "update"):
            try:
                sink.update(by_key)
            except Exception as exc:
                raise CapacityAuthorityError(
                    "handoff_failed",
                    "recovery mapping refused %d liabilities: %s"
                    % (len(items), str(exc)[:160]))
            for key, ticket in items:
                try:
                    if sink.get(key) is ticket:
                        acknowledged.append(
                            (key, _liability_identity(ticket)))
                except Exception:
                    continue
        elif callable(getattr(sink, "extend", None)):
            try:
                sink.extend([rec_by_key.get(key, {"key": key})
                             for key, _ in items])
                acknowledged = list(entries)
            except Exception:
                # extend is atomic-or-nothing for the caller to
                # judge: without per-record acceptance there is no
                # acknowledgment, so nothing is cleared.
                return 0
        else:
            for key, identity in entries:
                try:
                    sink.append(rec_by_key.get(key, {"key": key}))
                except Exception:
                    break
                acknowledged.append((key, identity))
        if acknowledged:
            with self._lock:
                for key, identity in acknowledged:
                    # Compare-before-delete: remove ONLY the exact
                    # liability the recipient acknowledged. A
                    # replacement under the same key is a different
                    # liability that was never handed over, so it stays.
                    current = self._items.get(key)
                    if _same_acknowledged_liability(current, identity):
                        self._items.pop(key, None)
        return len(acknowledged)

    def restore(self, key: str, ticket: GoTicket) -> bool:
        """Put a recovered liability back under its key.

        First owner wins: a liability already held under this key is
        kept and the recovered one is refused, because the held one
        may still be live server-side. A saturated store refuses the
        record too -- the caller keeps it in the durable journal
        rather than dropping a liability it cannot retain.

        Returns True when the record was retained.
        """
        with self._lock:
            existing = self._items.get(key)
            if existing is not None:
                # Repeated recovery passes are idempotent. The same op-only
                # record may have learned its reservation/queue handle on a
                # prior pass, so compare the stable operation + request
                # identity before refusing it as a conflicting owner.
                _op_id = str(getattr(ticket, "op_id", "") or "")
                _fingerprint = str(
                    getattr(ticket, "fingerprint", "") or "")
                if (existing is ticket
                        or (_op_id and _fingerprint
                            and str(getattr(existing, "op_id", "") or "")
                            == _op_id
                            and str(getattr(existing, "fingerprint", "")
                                    or "") == _fingerprint)
                        or _same_liability_target(existing, ticket)):
                    return True
                return False
            if len(self._items) >= MAX_UNRESOLVED_LIABILITIES:
                return False
            if (len(self._items) + len(self._reservations)
                    >= MAX_TOTAL_OWNERSHIP_SLOTS):
                return False
            self._items[key] = ticket
        return True

    def acknowledge_and_remove(self, key: str, identity) -> bool:
        """Remove the record under ``key`` only if it IS that record.

        The durable-ledger handoff persists records first and clears
        them only after the write proves durability. The identity is
        what the ledger actually persisted, so the removal can prove
        it is removing THAT record and not a concurrent replacement
        that happens to sit under the same key.

        True when the record was removed.
        """
        with self._lock:
            current = self._items.get(key)
            if _same_acknowledged_liability(current, identity):
                self._items.pop(key, None)
                return True
        return False

    def acknowledge_operation_and_remove(self, key: str, op_id: str,
                                         fingerprint: str) -> bool:
        """Remove a restored op-only liability after exact op reconciliation.

        A lost Acquire response has no reservation ID or queue token in its
        original journal record. Its exact stable op ID plus request
        fingerprint therefore names the local restored ticket when a later
        ObserveOp proves the operation terminal.
        """
        if not key or not op_id or not fingerprint:
            return False
        with self._lock:
            current = self._items.get(key)
            if (current is not None
                    and str(getattr(current, "op_id", "") or "") == op_id
                    and str(getattr(current, "fingerprint", "") or "")
                    == fingerprint):
                self._items.pop(key, None)
                try:
                    token = getattr(current, "_liability_owner_token", None)
                    if isinstance(token, LiabilityReservation):
                        current._liability_owner_token = None
                except Exception:
                    pass
                return True
        return False

    def settle(self, key: str) -> bool:
        """Remove one retained record: its outcome became known.

        The record is gone because it no longer needs recovery
        ownership -- the local settlement resolved it. True when a
        record was removed.
        """
        with self._lock:
            if key in self._items:
                self._items.pop(key, None)
                return True
        return False

    def replace(self, key: str, ticket: GoTicket) -> bool:
        """Install a DIFFERENT liability under an existing key.

        This is the race the compare-before-delete rule exists for:
        another thread stashes a new possibly-live permit that
        resolves to the same local key while a handoff is in flight.
        The replacement is a DIFFERENT liability, so a handoff that
        persisted the older one must not remove it.
        """
        with self._lock:
            self._items[key] = ticket
        return True

    def items(self) -> Dict[str, GoTicket]:
        """A copy of the retained records, for read-only inspection."""
        with self._lock:
            return dict(self._items)
