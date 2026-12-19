"""The wire data types of the Go capacity authority.

These are the shapes that cross the socket and the shapes the client
keeps per live request: a ticket (an admitted or queued reservation),
the observations the sidecar reports for a ticket or an operation, and
the small helpers that classify them. They own no behaviour beyond
their own contents, so the client, the operator client and the journal
can all speak the same vocabulary.
"""

from __future__ import annotations

import json
import os
import socket
import struct
import threading
import time
import uuid
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple

from gateway.runtime.capacity_authority import (
    CapacityAuthorityError,
    CapacityRequest,
)


def _same_operation(first: CapacityRequest,
                    second: CapacityRequest) -> bool:
    """True when two requests are the exact same idempotent operation.

    Compares the canonical wire fingerprint: logical id, attempt
    id, idempotency key, the full immutable capacity binding, AND
    the wire parameters (priority, deadline, worker, lease). Only
    exact duplicates may share one in-flight acquire result; a
    request differing in any fingerprinted field is a different
    wire operation and racing it is refused.
    """
    try:
        if ((first.logical_request_id or "")
                != (second.logical_request_id or "")):
            return False
        return (_request_fingerprint(first)
                == _request_fingerprint(second))
    except Exception:
        return False

def _same_liability_target(first, second):
    """True when two liability tickets name the same server-side unit.

    Same authority instance AND same reservation id + epoch, or same
    queue token. Anything else is a different possibly-live permit
    and must be retained separately.
    """
    try:
        if (getattr(first, 'authority_instance_id', '') or '') != (getattr(second, 'authority_instance_id', '') or ''):
            return False
        fr = getattr(first, 'reservation_id', '') or ''
        sr = getattr(second, 'reservation_id', '') or ''
        if fr or sr:
            return bool(fr and fr == sr and getattr(first, 'epoch', 0) == getattr(second, 'epoch', 0))
        fq = getattr(first, 'queue_token', '') or ''
        sq = getattr(second, 'queue_token', '') or ''
        if fq or sq:
            return bool(fq and fq == sq)
        ff = getattr(first, 'fingerprint', '') or ''
        sf = getattr(second, 'fingerprint', '') or ''
        return bool(ff and ff == sf)
    except Exception:
        return False

class _PendingAcquire:
    """One in-flight acquire RPC plus its waiters.

    The owner thread runs the state-changing RPC; threads arriving
    with the exact same operation wait on ``event`` and share the
    owner's result instead of issuing a duplicate RPC. A racing
    DIFFERENT operation is refused immediately (never queued behind
    an unverified attempt).
    """

    def __init__(self, request: CapacityRequest) -> None:
        self.request = request
        self.event = threading.Event()
        self.result: Any = None
        self.error: Any = None

def _request_fingerprint(request: CapacityRequest) -> str:
    """Canonical fingerprint of one admission request's wire identity.

    Covers the full immutable capacity scope, the complete
    operation identity (logical id, attempt id, idempotency key) AND
    the lease parameters the authority will enforce
    (``lease_ttl_ms``). Two requests sharing a fingerprint name the
    exact same server-side unit of work; anything else — a different
    priority, deadline, worker, binding, or lease — is a different
    wire request and must never share an acquire result, a cached
    grant, or a liability record with it. Best-effort: never raises.
    """
    try:
        import hashlib as _hl
        body = request.identity_fields()
        try:
            body["lease_ttl_ms"] = int(
                getattr(request, "lease_ttl_ms", 0) or 0)
        except Exception:
            body["lease_ttl_ms"] = 0
        raw = json.dumps(body, sort_keys=True,
                         default=str).encode("utf-8")
        return _hl.sha256(raw).hexdigest()[:32]
    except Exception:
        try:
            return "%s:%s:%s" % (
                request.logical_request_id or "?",
                request.attempt_id or "?",
                request.idempotency_key or "?")
        except Exception:
            return "unknown"

@dataclass
class GoTicket:
    """Ownership handle for one Go-side reservation or queue entry."""

    logical_request_id: str = ""
    reservation_id: str = ""
    epoch: int = 0
    queue_token: str = ""
    queue_position: int = -1
    verdict: str = ""  # admitted | queued
    lease_deadline_unix_nano: int = 0
    # Attempt identity: a live handle belongs to exactly one
    # (logical, key, attempt). A different attempt while one is live
    # is a conflict, never an alias for the live handle.
    attempt_id: str = ""
    idempotency_key: str = ""
    # True request admission deadline (unix nano, 0 = none). WaitGrant
    # carries this — never a short poll slice — because the server
    # expires the entry when the supplied wait deadline passes.
    deadline_unix_nano: int = 0
    # Authority instance that issued the live reservation (learned
    # from the grant response). Release acks must echo it back: an ack
    # naming another instance never confirms this permit.
    authority_instance_id: str = ""
    # Immutable capacity identity pinned from the validated request
    # plan. A live handle belongs to exactly one CapacityBinding: a
    # cached grant is returned only when the incoming request
    # carries this same binding, so a retry can never drift to a
    # different provider/account/model/target via a stale handle.
    binding: Any = None
    # Stable operation identity for recovery: the op ID whose commit
    # may still hold server-side capacity, plus the request
    # fingerprint naming the exact attempt. Empty until the ticket
    # is retained as an unresolved liability.
    op_id: str = ""
    fingerprint: str = ""
    # Socket domain (authority instance address) that owns the
    # server-side state, so a liability record names where to
    # reconcile it after a worker restart.
    socket_domain: str = ""
    # Why this ticket became an unresolved liability
    # (settle failure code, queue_outcome_unknown, ...). Empty for
    # live handles that were never stashed.
    liability_reason: str = ""

@dataclass
class TicketObservation:
    """Typed read-only reconcile snapshot for one queue ticket.

    ``status`` is one of "queued" (still waiting — no cleanup proven),
    "granted" (promoted: ``reservation_id`` + ``epoch`` name the live
    reservation, which the caller must settle via the normal release
    path — never execute from a cancel path), "cancelled" /
    "expired" (terminal: nothing held), or "unknown" (no record: never
    issued, tombstone evicted, or owned elsewhere — reconcile nothing,
    claim nothing). ``queue_position`` is the live partition index for
    queued tickets, -1 otherwise.
    """

    status: str = "unknown"  # queued | granted | cancelled | expired | unknown
    reservation_id: str = ""
    epoch: int = 0
    queue_position: int = -1

@dataclass
class OpObservation:
    """Typed read-only reconcile snapshot for one stable op ID.

    ``status`` is one of "not_committed" (rejected or never ran — safe
    to issue a fresh op ID), "granted" (holds a live reservation named
    by ``reservation_id`` + ``epoch`` or a queued ticket named by
    ``queue_token`` — retain and settle the exact handle), "settled"
    (terminal — drop the handle), or "unknown" (no record: reconcile
    nothing, claim nothing). Only the fields relevant to the recorded
    op are populated.
    """

    status: str = "unknown"  # not_committed | granted | settled | unknown
    op: str = ""
    reservation_id: str = ""
    epoch: int = 0
    queue_token: str = ""
    queue_position: int = -1
    lease_deadline_unix_nano: int = 0
    policy_revision: int = 0
    fingerprint: str = ""
    removed: int = 0
    dropped: int = 0
    reason: str = ""

def _new_op_id() -> str:
    """One stable op ID per state-changing attempt.

    The op ID travels as the envelope id; resending the identical op ID
    after a transport loss or timeout lets the sidecar dedupe the replay
    instead of minting fresh state.
    """
    return "op-%s" % uuid.uuid4().hex

def _recv_exact(sock: Any, n: int) -> Optional[bytes]:
    buf = b""
    while len(buf) < n:
        try:
            chunk = sock.recv(n - len(buf))
        except socket.timeout:
            return None
        except Exception:
            return None
        if not chunk:
            return None
        buf += chunk
    return buf

def _observation_flag(body: Dict[str, Any], name: str) -> Any:
    """One observation flag, in whichever spelling the wire used.

    The authority's ``ObserveAttempt`` answer is a STATE REPORT, and
    its field names are the Go struct's own. The documented spelling
    is lowercase (``released``, ``lease_expired``, ``uncertain``) and
    the sidecar's default JSON spelling is capitalized
    (``Released``, ``LeaseExpired``, ``Uncertain``). Both are read, so
    the client keeps working against either spelling.
    """
    for key in (name, name[:1].upper() + name[1:], name.upper()):
        if key in body:
            return body[key]
    return None


def _classify_observe(body: Dict[str, Any]) -> str:
    """Map an ObserveAttempt body to admitted | queued | gone.

    Returns "queued" (keep waiting) for shapes that prove nothing:
    claiming admission or settlement from an undecipherable body would
    be an unverified outcome, so the caller keeps polling until its
    deadline and then reports not-granted.

    The authority's answer is a state report about ONE permit: it
    names whether the permit was FOUND and whether it was RELEASED.
    That report is read here, because an unread answer is the
    difference between a settled permit and a permit that is still
    held: a client that cannot read it keeps every settled permit
    outstanding forever (and the durable liability journal never
    discharges).
    """
    try:
        for key in ("decision", "state", "status"):
            raw = body.get(key, "")
            val = str(raw or "").strip().lower()
            if val in ("admitted", "granted", "active", "promoted",
                       "held"):
                return "admitted"
            if val in ("queued", "pending", "waiting"):
                return "queued"
            if val in ("rejected", "released", "settled",
                       "cancelled", "canceled", "expired",
                       "not_found", "gone"):
                return "gone"
        released = _observation_flag(body, "released")
        if released is not None:
            if bool(released):
                # Settled: the permit is released, so it is gone.
                return "gone"
            found = _observation_flag(body, "found")
            if found is not None and not bool(found):
                # No record at all: nothing is held.
                return "gone"
            # Found and not released: the permit still holds its
            # capacity, so it is still live -- even when the lease has
            # expired and the outcome is uncertain (an expired permit
            # is held until its owner settles it).
            return "admitted"
        if str(body.get("reservation_id", "") or ""):
            return "admitted"
        if bool(body.get("settled", False)):
            return "gone"
    except Exception:
        pass
    return "queued"
