"""The wire transport for the Go capacity authority.

This module is the ONE owner of the wire: the socket path(s), the
request timeout, the length-prefixed JSON framing, the identical-
envelope resend, the per-thread stable-op-ID slot and the read-only
wire views (observe one op, the capacity view, the health snapshot).

Before this module the transport lived inside the WORKER-role client,
and the OPERATOR-role client inherited the whole worker client to
reach it. That inheritance handed the operator role every worker
admission operation (acquire, release, renew, cancel, wait_grant)
although the sidecar refuses those for an operator peer: the role
split was documented, but the types did not enforce it.

Two owners live here:

* ``CapacityTransport`` -- the bytes. It knows the socket, the
  framing, the timeout, the retry and the op-ID slot, and nothing
  about admission or policy.
* ``AuthorityConnection`` -- what a ROLE needs to speak those bytes:
  the transport, the op-ID binding, the policy revision it installed
  and validated, and the read-only views.

The worker role (the admission protocol) lives in
``gateway.runtime.go_capacity_client``; the operator role (policy,
drain, recovery reconciliation) lives in
``gateway.runtime.go_operator_client``. Neither owns the wire.
"""

from __future__ import annotations

import json
import os
import socket
import struct
import threading
import uuid
from typing import Any, Dict, Optional

from gateway.runtime.capacity_authority import (
    AuthoritySnapshot,
    CapacityAuthorityError,
)
from gateway.runtime.go_capacity_types import OpObservation, _recv_exact
from gateway.runtime.go_protocol import (
    MAX_FRAME_BYTES,
    OP_GET_CAPACITY as OP_CAPACITY,
    OP_GET_HEALTH as OP_HEALTH,
    OP_OBSERVE_OP,
    PROTOCOL_VERSION,
    TICKET_STATE_GRANTED,
    TICKET_STATE_UNKNOWN,
    _OPERATOR_OPS,
)

SOCKET_ENV = "LOCUS_CAPACITY_SOCKET"
#: The OPTIONAL operator socket. When the sidecar runs a separate
#: operator socket, the operator-role operations (policy installation,
#: drain, reconcile) are served ONLY there. The serving gateway
#: worker connects to the operator socket with the operator identity
#: to install its capacity policy; it never needs operator authority
#: on the worker socket it uses for admission.
OPERATOR_SOCKET_ENV = "LOCUS_CAPACITY_OPERATOR_SOCKET"
TIMEOUT_ENV = "LOCUS_CAPACITY_TIMEOUT_S"
DEFAULT_TIMEOUT_S = 0.25

#: Transport failures that may have committed server-side (the request
#: was sent, or a previous attempt sent it, but the reply was lost).
#: Callers treat these as ambiguous only when the error carries
#: ``ambiguous_commit`` (set by the transport after an identical retry
#: was attempted); anything earlier is fail-closed legacy handling.
_POST_SEND_AMBIGUOUS = frozenset({
    "transport_failure",
    "bad_frame",
    "bad_response",
})

#: Transport failures retried once with the identical envelope (same op
#: ID) inside the transport before surfacing. Encode/oversize faults
#: and server verdicts are never retried: the former would fail
#: identically, the latter are answers, not losses. A connect failure
#: is retried (nothing could have committed before connect), but it
#: never marks the outcome ambiguous unless an earlier attempt already
#: sent the request.
_RETRYABLE_TRANSPORT = frozenset({
    "socket_down",
    "transport_failure",
    "bad_frame",
    "bad_response",
})


class CapacityTransport:
    """One connection's wire: framing, timeout, retry, op-ID slot.

    The transport holds no admission state and no policy state. It
    moves one envelope at a time and reports what came back.
    """

    def __init__(self, socket_path: Optional[str] = None,
                 timeout_s: float = DEFAULT_TIMEOUT_S,
                 operator_socket_path: Optional[str] = None) -> None:
        if socket_path is None:
            socket_path = os.environ.get(SOCKET_ENV, "")
        self._socket_path = socket_path or ""
        if operator_socket_path is None:
            operator_socket_path = os.environ.get(OPERATOR_SOCKET_ENV, "")
        self._operator_socket_path = operator_socket_path or ""
        try:
            self._timeout_s = max(
                0.01, float(os.environ.get(TIMEOUT_ENV, timeout_s)))
        except (TypeError, ValueError):
            self._timeout_s = DEFAULT_TIMEOUT_S
        # Per-thread stable-op-ID slot: a mutating RPC binds one op ID
        # for the attempt; the read-only RPCs send it as the envelope
        # id so the identical op ID is resent after a transport loss or
        # timeout. Read-only RPCs leave the slot empty (random ids).
        self._op_slot = threading.local()

    @property
    def socket_path(self) -> str:
        return self._socket_path

    @property
    def operator_socket_path(self) -> str:
        return self._operator_socket_path

    @property
    def timeout_s(self) -> float:
        return self._timeout_s

    def bound_op_id(self) -> Optional[str]:
        """Stable op ID bound for the current call (None if unbound)."""
        try:
            return self._op_slot.current  # type: ignore[attr-defined]
        except AttributeError:
            return None

    def bind_op_id(self, op_id: Optional[str]) -> Optional[str]:
        """Bind ``op_id`` for the current thread; return the previous.

        The previous binding is returned so the caller can restore it
        after the mutating attempt it belongs to.
        """
        prev = self.bound_op_id()
        self._op_slot.current = op_id  # type: ignore[attr-defined]
        return prev

    def rpc(self, op: str,
            body: Dict[str, Any],
            timeout_s: Optional[float] = None) -> Dict[str, Any]:
        """One request/response round trip. Returns the body or raises.

        The envelope id is the bound op ID when set (mutating RPCs),
        else a random correlation id. After a transport loss or
        timeout the identical envelope -- same id -- is resent once on
        a fresh socket so the sidecar dedupes the replay. A repeat
        loss surfaces with ``ambiguous_commit`` set on the error when
        the request may have committed server-side (a send succeeded,
        or the failure is post-send by construction); callers
        reconcile via observe_op in that case and keep legacy handling
        otherwise.

        Raises CapacityAuthorityError on transport failure, timeout,
        bad framing, version mismatch, or Go-side rejection.
        """
        # OPERATOR ROUTING: the operator-role operations are served on
        # the OPERATOR socket when one is configured. The worker socket
        # refuses them, so a serving gateway worker must reach the
        # operator socket to install its policy.
        socket_path = self._socket_path
        if op in _OPERATOR_OPS and self._operator_socket_path:
            socket_path = self._operator_socket_path
        if not socket_path:
            raise CapacityAuthorityError("socket_down",
                                         "no sidecar socket configured")
        corr = self.bound_op_id() or "py-%s" % uuid.uuid4().hex[:12]
        try:
            envelope = {"v": PROTOCOL_VERSION, "op": op, "id": corr,
                        "body": body}
            payload = json.dumps(envelope).encode("utf-8")
        except Exception as exc:
            raise CapacityAuthorityError("encode_failed",
                                         str(exc)[:200])
        if len(payload) > MAX_FRAME_BYTES:
            raise CapacityAuthorityError("frame_oversize",
                                         "request exceeds 64KiB")
        frame = struct.pack(">I", len(payload)) + payload
        try:
            wait_s = float(timeout_s) if timeout_s else 0.0
        except (TypeError, ValueError):
            wait_s = 0.0
        per_attempt = max(0.01, wait_s or self._timeout_s)
        sent_once = False
        raw: Optional[bytes] = None
        for _attempt in (0, 1):
            sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            try:
                sock.settimeout(per_attempt)
                try:
                    sock.connect(socket_path)
                except (FileNotFoundError, ConnectionRefusedError,
                        OSError) as exc:
                    raise CapacityAuthorityError("socket_down",
                                                 str(exc)[:200])
                try:
                    sock.sendall(frame)
                except Exception as exc:
                    raise CapacityAuthorityError("transport_failure",
                                                 str(exc)[:200])
                sent_once = True
                try:
                    hdr = _recv_exact(sock, 4)
                    if hdr is None:
                        raise CapacityAuthorityError(
                            "transport_failure", "short read on header")
                    (n,) = struct.unpack(">I", hdr)
                    if n == 0 or n > MAX_FRAME_BYTES:
                        raise CapacityAuthorityError("bad_frame",
                                                     "bad response length")
                    raw = _recv_exact(sock, n)
                    if raw is None:
                        raise CapacityAuthorityError(
                            "transport_failure", "short read on body")
                except CapacityAuthorityError:
                    raise
                except Exception as exc:
                    raise CapacityAuthorityError("transport_failure",
                                                 str(exc)[:200])
            except CapacityAuthorityError as exc:
                if exc.code in _RETRYABLE_TRANSPORT and _attempt == 0:
                    # Identical resend on a fresh socket: same envelope,
                    # same op ID, so the sidecar dedupes the replay.
                    continue
                if sent_once and (exc.code in _POST_SEND_AMBIGUOUS
                                  or exc.code == "socket_down"):
                    # The request may have committed server-side (a send
                    # succeeded and the reply was lost, or the reconnect
                    # failed after a send) and the identical retry was
                    # attempted: callers must reconcile via observe_op
                    # instead of assuming loss. Server verdicts
                    # (STALE_GENERATION, go_rejected, ...) are answers,
                    # never ambiguity, even when replayed.
                    exc.ambiguous_commit = True  # type: ignore[attr-defined]
                raise
            except Exception as exc:
                raise CapacityAuthorityError("transport_failure",
                                             str(exc)[:200])
            else:
                break
            finally:
                try:
                    sock.close()
                except Exception:
                    pass
        if raw is None:
            raise CapacityAuthorityError("transport_failure",
                                         "no response after retry")
        try:
            resp = json.loads(raw.decode("utf-8"))
        except Exception:
            raise CapacityAuthorityError("bad_response",
                                         "undecodable response")
        if not isinstance(resp, dict) or resp.get("v") != PROTOCOL_VERSION:
            raise CapacityAuthorityError(
                "version_mismatch",
                "sidecar protocol v=%r" % (resp.get("v")
                                           if isinstance(resp, dict)
                                           else None,))
        if resp.get("op") != op or resp.get("id") != corr:
            raise CapacityAuthorityError("bad_response",
                                         "op/id mismatch")
        if not resp.get("ok", False):
            err = resp.get("error") or {}
            code = str(err.get("code", "go_rejected") if isinstance(
                err, dict) else "go_rejected")[:96]
            reason = str(err.get("reason", "") if isinstance(
                err, dict) else "")[:256]
            raise CapacityAuthorityError(code or "go_rejected", reason)
        resp_body = resp.get("body")
        if not isinstance(resp_body, dict):
            raise CapacityAuthorityError("bad_response",
                                         "missing body")
        return resp_body


class AuthorityConnection:
    """What a role needs to speak the wire, and nothing more.

    Both roles need the same four things: the transport, the stable
    op-ID binding for a mutating attempt, the policy revision this
    connection installed and validated, and the read-only views. They
    are the same code, so they live here -- once.

    The worker role adds the admission protocol on top of this
    (``GoCapacityAuthority``); the operator role adds the authority's
    own mutations (``GoOperatorAuthority``). Neither inherits the
    other's operations.
    """

    mode = "go"

    def __init__(self, socket_path: Optional[str] = None,
                 timeout_s: float = DEFAULT_TIMEOUT_S,
                 operator_socket_path: Optional[str] = None) -> None:
        self._transport = CapacityTransport(
            socket_path=socket_path,
            timeout_s=timeout_s,
            operator_socket_path=operator_socket_path,
        )
        # Last sidecar policy revision seen (0 = unknown). Stamped on
        # every Acquire so the authority can fence stale policy
        # generations.
        self._policy_revision = 0
        # Revision installed by an explicit publish through this
        # client (None = never published). A STALE_GENERATION against
        # a validated revision fails typed (publication_mismatch)
        # instead of auto-healing: a pinned request must run under the
        # policy it was validated against, never silently slide onto
        # a newer one. Only a client that has never learned any
        # revision (bootstrap, typically process startup before the
        # first publication) refreshes once and retries.
        self._validated_revision: Optional[int] = None

    # -- the wire -------------------------------------------------------

    @property
    def socket_path(self) -> str:
        return self._transport.socket_path

    @property
    def _socket_path(self) -> str:
        return self._transport.socket_path

    @property
    def _operator_socket_path(self) -> str:
        return self._transport.operator_socket_path

    @property
    def _timeout_s(self) -> float:
        return self._transport.timeout_s

    def _bound_op_id(self) -> Optional[str]:
        """Stable op ID bound by _rpc_with_op (None for read-only RPCs)."""
        return self._transport.bound_op_id()

    def _rpc_with_op(self, op: str,
                     body: Dict[str, Any],
                     op_id: str,
                     timeout_s: Optional[float] = None) -> Dict[str, Any]:
        """One mutating RPC under a stable op ID.

        Binds op_id as this call's envelope id so the identical op ID
        is resent after a transport loss or timeout (see _rpc), then
        restores the previous binding. Read-only callers must keep using
        _rpc directly so their envelope ids stay uncorrelated.
        """
        prev = self._transport.bind_op_id(op_id)
        try:
            return self._rpc(op, body, timeout_s)
        finally:
            self._transport.bind_op_id(prev)

    def _rpc(self, op: str,
             body: Dict[str, Any],
             timeout_s: Optional[float] = None) -> Dict[str, Any]:
        """One request/response round trip. Returns the body or raises.

        Overridable on purpose: a test double replaces the wire, not
        the protocol above it.
        """
        return self._transport.rpc(op, body, timeout_s)

    # -- the read-only views --------------------------------------------

    def observe_op(self, op_id: str) -> OpObservation:
        """Report one stable op ID's recorded outcome without executing.

        Returns not_committed (rejected or never ran -- safe to issue a
        fresh op ID), granted (retain and settle the exact handle named
        by reservation_id/queue_token), settled (terminal -- drop the
        handle), or unknown (no record, undecipherable body, or the
        query itself failed -- reconcile nothing, claim nothing).
        Never raises: every failure mode maps to unknown (fail-closed).
        """
        if not op_id or len(str(op_id)) > 128:
            return OpObservation(status=TICKET_STATE_UNKNOWN, reason="bad_op_id")
        try:
            resp = self._rpc(OP_OBSERVE_OP, {"op_id": op_id})
        except CapacityAuthorityError as exc:
            return OpObservation(status=TICKET_STATE_UNKNOWN, reason=exc.code)
        except Exception:
            return OpObservation(status=TICKET_STATE_UNKNOWN, reason="observe_failed")
        status = str(resp.get("status", "") or "").strip().lower()
        if status not in ("not_committed", TICKET_STATE_GRANTED,
                          "settled", TICKET_STATE_UNKNOWN):
            return OpObservation(status=TICKET_STATE_UNKNOWN, reason="bad_response")
        seen = OpObservation(status=status,
                             op=str(resp.get("op", "") or ""),
                             reason=str(resp.get("reason", "") or "")[:256])
        if status == TICKET_STATE_UNKNOWN:
            return seen
        seen.reservation_id = str(resp.get("reservation_id", "") or "")
        try:
            seen.epoch = int(resp.get("epoch", 0) or 0)
        except (TypeError, ValueError):
            seen.epoch = 0
        seen.queue_token = str(resp.get("queue_token", "") or "")
        try:
            seen.queue_position = int(resp.get("queue_position", -1))
        except (TypeError, ValueError):
            seen.queue_position = -1
        try:
            seen.lease_deadline_unix_nano = int(
                resp.get("lease_deadline_unix_nano", 0) or 0)
        except (TypeError, ValueError):
            seen.lease_deadline_unix_nano = 0
        try:
            seen.policy_revision = int(
                resp.get("policy_revision", 0) or 0)
        except (TypeError, ValueError):
            seen.policy_revision = 0
        seen.fingerprint = str(resp.get("fingerprint", "") or "")
        try:
            seen.removed = int(resp.get("removed", 0) or 0)
        except (TypeError, ValueError):
            seen.removed = 0
        try:
            seen.dropped = int(resp.get("dropped", 0) or 0)
        except (TypeError, ValueError):
            seen.dropped = 0
        if status == TICKET_STATE_GRANTED and not seen.reservation_id \
                and not seen.queue_token:
            # A grant that names nothing can be neither released nor
            # executed: prove nothing, claim nothing.
            return OpObservation(status=TICKET_STATE_UNKNOWN, reason="bad_response")
        return seen

    def capacity(self) -> Dict[str, Any]:
        """The authority's CAPACITY view.

        The health view reports liveness; the capacity view reports the
        limits the authority actually ENFORCES, including
        ``installed_target_caps``.

        The override reconciliation needs the installed caps: a receipt
        that disagrees with them is not evidence that a cap is in
        force. The health view does not carry them, so reading them
        from the health body silently yielded nothing and every
        override looked unknown.

        Never raises: an unreadable view is an empty one, and the
        caller then treats the cap as NOT proven in force.
        """
        try:
            view = self._rpc(OP_CAPACITY, {})
        except Exception:
            return {}
        return dict(view) if isinstance(view, dict) else {}

    def snapshot(self) -> AuthoritySnapshot:
        health = self._rpc(OP_HEALTH, {})
        try:
            epoch = int(health.get("epoch", 0) or 0)
        except (TypeError, ValueError):
            epoch = 0
        return AuthoritySnapshot(mode=self.mode, believed_epoch=epoch,
                                 detail=dict(health))

    def owns_capacity(self) -> bool:
        """True when this connection holds server-side capacity state.

        Only the worker role can: the operator role holds admission
        handles nowhere, so a registry that caches connections by
        domain can evict an idle operator connection.
        """
        return False
