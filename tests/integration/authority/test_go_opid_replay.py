"""Slice: stable operation IDs with lost-response replay (synthetic).

A scripted socket transport (fake socket module, no sidecar, no live
traffic) proves the client contract end to end through the real framing
and retry code:

* one stable op ID per mutating attempt, resent identically after a
  transport loss (envelope ids on the wire are equal);
* the server dedupes the replay (a single mint for two sends);
* double loss reconciles via ObserveOp — not_committed earns a fresh
  op ID, granted retains the exact handle, settled drops it, unknown
  stays observable and never claims cleanup;
* only an explicit ``settled:true`` confirms a release (absent, null,
  false, zero, and string-typed acks are ``bad_response``).
"""

from __future__ import annotations

import json
import struct
import time
from typing import Any, Dict, List, Optional, Tuple

import pytest

import gateway.runtime.go_capacity_authority as gca
import gateway.runtime.go_capacity_client as goclient
import gateway.runtime.go_capacity_transport as gtransport
import gateway.runtime.go_operator_client as gooperator
from gateway.runtime.capacity_authority import (
    CapacityAuthorityError,
    CapacityRequest,
)
from gateway.runtime.go_capacity_authority import (
    GoCapacityAuthority,
    GoTicket,
)


def make_request(logical: str = "L-op", attempt: str = "a1") -> CapacityRequest:
    return CapacityRequest(
        logical_request_id=logical, attempt_id=attempt,
        attempt_kind="initial", client_id="cli", provider_id="prov",
        model_id="m", workload_class="foreground", priority=1,
        runtime_generation=3, policy_generation=1,
        idempotency_key="k-%s" % attempt)


class ScriptedSidecar:
    """Minimal op-deduping sidecar double speaking the real wire framing.

    Per-op script: a list with one entry per received send —
    "ok" (commit + reply), "drop_commit" (commit, no reply),
    "drop" (no commit, no reply), "send_fail" (sendall raises, no
    commit). Exhausted scripts default to "ok". Keyed replays return
    the recorded response (single mint); mismatched reuse fails closed
    with INVALID_REQUEST, mirroring the Go journal.
    """

    def __init__(self) -> None:
        self.plans: Dict[str, List[str]] = {}
        self.sent: List[Tuple[str, str, Dict[str, Any]]] = []
        self.oplog: Dict[str, Dict[str, Any]] = {}
        self.released: set = set()
        self.mints = 0
        self.policy_revision = 1
        # One-shot fresh-execution rejection (decision reason), consumed
        # by the next non-replay Acquire execution. Replays always
        # return the recorded verdict instead.
        self.reject_next: Optional[str] = None
        # One-shot invalid PreparePolicy validation, consumed by the
        # next non-replay Prepare execution.
        self.prepare_violations_once = False
        self.queue_next = False
        self.ticket_grants: Dict[str, str] = {}
        self.observe_ticket_status = "unknown"
        self.observe_attempt_live = True

    # -- script helpers --

    def _mode(self, op: str) -> str:
        steps = self.plans.get(op, [])
        if steps:
            return steps.pop(0)
        return "ok"

    # -- wire --

    def on_send(self, frame: bytes) -> Optional[bytes]:
        (n,) = struct.unpack(">I", frame[:4])
        env = json.loads(frame[4:4 + n].decode("utf-8"))
        op, oid, body = env["op"], env["id"], env.get("body") or {}
        self.sent.append((op, oid, dict(body)))
        mode = self._mode(op)
        if mode == "send_fail":
            raise TimeoutError("scripted send loss")
        if mode == "drop":
            return None
        resp_body, err = self._execute(op, oid, body)
        if mode == "drop_commit":
            # Commit, but the reply is lost on the wire.
            if err is None and resp_body is not None:
                self._commit(op, oid, body, resp_body)
            return None
        if err is not None:
            return self._frame(op, oid, None, err)
        recorded = self._commit(op, oid, body, resp_body)
        return self._frame(op, oid, recorded, None)

    def _frame(self, op: str, oid: str,
               body: Optional[Dict[str, Any]],
               err: Optional[Tuple[str, str]]) -> bytes:
        env: Dict[str, Any] = {"v": 1, "op": op, "id": oid,
                               "ok": err is None}
        if body is not None:
            env["body"] = body
        if err is not None:
            env["error"] = {"code": err[0], "reason": err[1]}
        payload = json.dumps(env).encode("utf-8")
        return struct.pack(">I", len(payload)) + payload

    def _replay(self, op: str, oid: str,
                body: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Recorded response for a replayed op, or mismatch verdict."""
        rec = self.oplog.get(oid)
        if rec is None:
            return None
        if rec["op"] != op or rec["body"] != body:
            return {"__err__": ("INVALID_REQUEST",
                                "op id reuse with different "
                                "operation or request")}
        return rec["resp"]

    def _execute(self, op: str, oid: str,
                 body: Dict[str, Any]) -> Tuple[Optional[Dict[str, Any]],
                                               Optional[Tuple[str, str]]]:
        if op == "Acquire":
            seen = self._replay(op, oid, body)
            if seen is not None:
                if "__err__" in seen:
                    return None, seen["__err__"]
                # Mirror the server's state-aware replay (P0-01): a
                # recorded grant whose reservation has since been
                # released replays as a terminal duplicate, never as
                # the live permit again.
                if (seen.get("decision") == "admitted"
                        and seen.get("reservation_id", "") in self.released):
                    return {"decision": "rejected",
                            "reason": "duplicate: attempt already settled",
                            "epoch": 7,
                            "policy_revision": self.policy_revision}, None
                return dict(seen), None
            if self.reject_next is not None:
                reason = self.reject_next
                self.reject_next = None
                return {"decision": "rejected", "reason": reason,
                        "epoch": 7,
                        "policy_revision": self.policy_revision}, None
            self.mints += 1
            if self.queue_next:
                self.queue_next = False
                tok = "q-1-%d" % self.mints
                return {"decision": "queued", "reason": "capacity",
                        "epoch": 7, "policy_revision": self.policy_revision,
                        "queue_token": tok, "queue_position": 0}, None
            rsv = "rsv-7-%d" % self.mints
            return {"decision": "admitted", "reason": "admitted",
                    "epoch": 7, "policy_revision": self.policy_revision,
                    "reservation_id": rsv,
                    "authority_instance_id": "sidecar-scripted",
                    "lease_deadline_unix_nano": time.time_ns() + 10**9}, None
        if op == "Release":
            seen = self._replay(op, oid, body)
            if seen is not None:
                if "__err__" in seen:
                    return None, seen["__err__"]
                return dict(seen), None
            self.released.add(body.get("reservation_id", ""))
            return {"settled": True,
                    "reservation_id": body.get("reservation_id", ""),
                    "authority_instance_id": "sidecar-scripted"}, None
        if op == "CancelPending":
            seen = self._replay(op, oid, body)
            if seen is not None:
                if "__err__" in seen:
                    return None, seen["__err__"]
                return dict(seen), None
            return {"removed": 1}, None
        if op == "WaitGrant":
            seen = self._replay(op, oid, body)
            if seen is not None:
                if "__err__" in seen:
                    return None, seen["__err__"]
                return dict(seen), None
            tok = body.get("queue_token", "")
            rsv = self.ticket_grants.get(tok, "rsv-7-9")
            return {"decision": "granted", "reason": "granted",
                    "queue_token": tok, "queue_position": 0,
                    "reservation_id": rsv, "epoch": 7,
                    "lease_deadline_unix_nano": time.time_ns() + 10**9}, None
        if op == "PreparePolicy":
            seen = self._replay(op, oid, body)
            if seen is not None:
                if "__err__" in seen:
                    return None, seen["__err__"]
                return dict(seen), None
            if self.prepare_violations_once:
                self.prepare_violations_once = False
                return {"policy_revision": self.policy_revision,
                        "fingerprint": "fp-bad",
                        "valid": False,
                        "violations": ["gateway_capacity: must be "
                                       "positive"]}, None
            return {"policy_revision": self.policy_revision,
                    "fingerprint": "fp-test",
                    "valid": True}, None
        if op == "ActivatePolicy":
            seen = self._replay(op, oid, body)
            if seen is not None:
                if "__err__" in seen:
                    return None, seen["__err__"]
                return dict(seen), None
            want = int(body.get("expected_revision", 0) or 0)
            if want != self.policy_revision:
                return None, ("STALE_GENERATION", "stale revision")
            self.policy_revision = want + 1
            return {"policy_revision": self.policy_revision,
                    "fingerprint": "fp-test",
                    "dropped": 0}, None
        if op == "ObserveOp":
            target = body.get("op_id", "")
            rec = self.oplog.get(target)
            if rec is None:
                return {"status": "unknown"}, None
            return self._describe(rec), None
        if op == "ObserveAttempt":
            rsv = body.get("reservation_id", "")
            if rsv in self.released or not self.observe_attempt_live:
                return {"decision": "released", "state": "settled",
                        "reservation_id": rsv}, None
            return {"decision": "admitted",
                    "reservation_id": rsv}, None
        if op == "ObserveTicket":
            tok = body.get("queue_token", "")
            if self.observe_ticket_status == "granted":
                return {"status": "granted", "queue_token": tok,
                        "reservation_id": self.ticket_grants.get(tok, ""),
                        "epoch": 7}, None
            return {"status": self.observe_ticket_status,
                    "queue_token": tok}, None
        if op == "GetHealth":
            return {"epoch": 7,
                    "policy_revision": self.policy_revision}, None
        return {"ok": True}, None

    def _commit(self, op: str, oid: str, body: Dict[str, Any],
                resp: Dict[str, Any]) -> Dict[str, Any]:
        stored = dict(resp)
        if op == "CancelPending" and "removed" not in stored:
            stored["removed"] = 1
        self.oplog[oid] = {"op": op, "body": dict(body),
                           "resp": stored}
        return stored

    def _describe(self, rec: Dict[str, Any]) -> Dict[str, Any]:
        resp = rec["resp"]
        if rec["op"] == "Acquire":
            if resp.get("decision") == "admitted":
                rsv = resp.get("reservation_id", "")
                if rsv in self.released:
                    return {"status": "settled",
                            "reservation_id": rsv}
                return {"status": "granted", "op": "Acquire",
                        "reservation_id": rsv,
                        "epoch": resp.get("epoch", 0),
                        "lease_deadline_unix_nano": resp.get(
                            "lease_deadline_unix_nano", 0),
                        "policy_revision": resp.get(
                            "policy_revision", 0)}
            if resp.get("decision") == "queued":
                return {"status": "granted", "op": "Acquire",
                        "queue_token": resp.get("queue_token", ""),
                        "queue_position": resp.get(
                            "queue_position", 0)}
            return {"status": "not_committed", "op": "Acquire",
                    "reason": resp.get("reason", "")}
        if rec["op"] in ("Release", "CancelPending"):
            out: Dict[str, Any] = {"status": "settled",
                                   "op": rec["op"]}
            if "removed" in resp:
                out["removed"] = resp["removed"]
            return out
        if rec["op"] in ("PreparePolicy", "ActivatePolicy"):
            if rec["op"] == "PreparePolicy" and not resp.get(
                    "valid", True):
                return {"status": "not_committed", "op": rec["op"],
                        "reason": "INVALID_REQUEST: policy snapshot "
                                  "invalid"}
            return {"status": "settled", "op": rec["op"],
                    "policy_revision": resp.get("policy_revision", 0),
                    "fingerprint": resp.get("fingerprint", ""),
                    "dropped": resp.get("dropped", 0)}
        if rec["op"] == "WaitGrant":
            if resp.get("decision") == "granted":
                return {"status": "granted", "op": "WaitGrant",
                        "reservation_id": resp.get("reservation_id",
                                                   ""),
                        "epoch": resp.get("epoch", 0)}
            return {"status": "settled", "op": "WaitGrant"}
        return {"status": "unknown"}


class _FakeSocket:
    """One scripted connection serving queued reply bytes."""

    def __init__(self, sidecar: ScriptedSidecar) -> None:
        self._sc = sidecar
        self._rx = b""

    def settimeout(self, timeout: float) -> None:
        pass

    def connect(self, path: str) -> None:
        pass

    def sendall(self, frame: bytes) -> None:
        reply = self._sc.on_send(frame)
        if reply is not None:
            self._rx += reply

    def recv(self, n: int) -> bytes:
        if not self._rx:
            return b""
        chunk, self._rx = self._rx[:n], self._rx[n:]
        return chunk

    def close(self) -> None:
        pass


class _FakeSocketModule:
    import socket as _std

    AF_UNIX = _std.AF_UNIX
    SOCK_STREAM = _std.SOCK_STREAM
    timeout = _std.timeout

    def __init__(self, sidecar: ScriptedSidecar) -> None:
        self._sc = sidecar

    def socket(self, family: int, kind: int) -> _FakeSocket:
        return _FakeSocket(self._sc)


def _client(sidecar: ScriptedSidecar,
            monkeypatch: pytest.MonkeyPatch) -> GoCapacityAuthority:
    # the transport lives in its own module now
    monkeypatch.setattr(gtransport, "socket", _FakeSocketModule(sidecar))
    # the admission operations belong to the WORKER role
    return GoCapacityAuthority(socket_path="/fake/sidecar.sock",
                               timeout_s=0.5)


def _operator_client(
        sidecar: ScriptedSidecar,
        monkeypatch: pytest.MonkeyPatch) -> gooperator.GoOperatorAuthority:
    # the operator role (prepare/activate policy) is a separate client
    # with its own operations.
    monkeypatch.setattr(gtransport, "socket", _FakeSocketModule(sidecar))
    return gooperator.GoOperatorAuthority(socket_path="/fake/sidecar.sock",
                                          timeout_s=0.5)


def _op_ids(sidecar: ScriptedSidecar, op: str) -> List[str]:
    return [oid for name, oid, _ in sidecar.sent if name == op]


# ---- acquire: identical resend, single mint ----

def test_acquire_lost_response_replays_identical_op_id(
        monkeypatch: pytest.MonkeyPatch):
    sc = ScriptedSidecar()
    sc.plans["Acquire"] = ["drop_commit", "ok"]
    go = _client(sc, monkeypatch)
    out = go.acquire(make_request(), timeout_s=1.0)
    assert out.verdict == "admitted"
    assert sc.mints == 1
    ids = _op_ids(sc, "Acquire")
    assert len(ids) == 2 and ids[0] == ids[1]
    assert out.ticket is not None and out.ticket.reservation_id
    assert out.reservation_id == out.ticket.reservation_id


def test_acquire_double_loss_not_committed_issues_fresh_op_id(
        monkeypatch: pytest.MonkeyPatch):
    sc = ScriptedSidecar()
    # The server records a rejection (no state change) but both replies
    # are lost: reconcile proves not_committed, so the client retries
    # the same attempt under a fresh op ID instead of guessing.
    sc.reject_next = "QUEUE_FULL"
    sc.plans["Acquire"] = ["drop_commit", "drop_commit", "ok"]
    go = _client(sc, monkeypatch)
    out = go.acquire(make_request(), timeout_s=1.0)
    assert out.verdict == "admitted"
    assert sc.mints == 1
    ids = _op_ids(sc, "Acquire")
    assert len(ids) == 3 and ids[0] == ids[1] and ids[2] != ids[0]


def test_acquire_stale_rejection_refreshes_policy(
        monkeypatch: pytest.MonkeyPatch):
    sc = ScriptedSidecar()
    # Recorded STALE_GENERATION reconciles as correctable: the client
    # heals its stamped policy revision and retries corrected, exactly
    # like the direct STALE path.
    sc.reject_next = "STALE_GENERATION"
    sc.policy_revision = 2
    sc.plans["Acquire"] = ["drop_commit", "drop_commit", "ok"]
    go = _client(sc, monkeypatch)
    out = go.acquire(make_request(), timeout_s=1.0)
    assert out.verdict == "admitted"
    assert go._policy_revision == 2  # noqa: SLF001
    ids = _op_ids(sc, "Acquire")
    assert len(ids) == 3 and ids[0] == ids[1] and ids[2] != ids[0]


def test_acquire_double_loss_granted_retains_exact_handle(
        monkeypatch: pytest.MonkeyPatch):
    sc = ScriptedSidecar()
    sc.plans["Acquire"] = ["drop_commit", "drop_commit"]
    go = _client(sc, monkeypatch)
    out = go.acquire(make_request(), timeout_s=1.0)
    assert out.verdict == "admitted"
    assert _op_ids(sc, "Acquire") == [sc.sent[0][1]] * 2
    assert _op_ids(sc, "ObserveOp")
    assert out.reservation_id.startswith("rsv-7-")
    live = go._live["L-op"]  # noqa: SLF001
    assert live.reservation_id == out.reservation_id


def test_acquire_unknown_stays_observable(
        monkeypatch: pytest.MonkeyPatch):
    sc = ScriptedSidecar()
    sc.plans["Acquire"] = ["drop", "drop"]
    go = _client(sc, monkeypatch)
    with pytest.raises(CapacityAuthorityError) as ei:
        go.acquire(make_request(), timeout_s=1.0)
    assert ei.value.code == "ambiguous_acquire"
    assert "L-op" not in go._live  # noqa: SLF001
    assert go.unresolved_liability_count() == 1
    liability = go.liability_snapshot()[0]
    assert liability["key"] == "L-op:a1"
    assert liability["op_id"]
    assert liability["reason"] == "acquire_outcome_unknown"


def test_acquire_precommit_send_loss_resends_identical(
        monkeypatch: pytest.MonkeyPatch):
    sc = ScriptedSidecar()
    sc.plans["Acquire"] = ["send_fail", "ok"]
    go = _client(sc, monkeypatch)
    out = go.acquire(make_request(), timeout_s=1.0)
    assert out.verdict == "admitted"
    assert sc.mints == 1
    ids = _op_ids(sc, "Acquire")
    assert len(ids) == 2 and ids[0] == ids[1]


# ---- release: reconcile settled / retained / exact contract ----

def _admitted(go: GoCapacityAuthority,
              monkeypatch: pytest.MonkeyPatch,
              logical: str = "L-rel") -> GoTicket:
    out = go.acquire(make_request(logical), timeout_s=1.0)
    assert out.verdict == "admitted"
    return out.ticket


def test_release_lost_responses_reconcile_settled(
        monkeypatch: pytest.MonkeyPatch):
    sc = ScriptedSidecar()
    go = _client(sc, monkeypatch)
    ticket = _admitted(go, monkeypatch)
    sc.plans["Release"] = ["drop_commit", "drop_commit"]
    res = go.release(ticket, outcome="succeeded")
    assert res.settled is True
    assert "L-rel" not in go._live  # noqa: SLF001
    assert go.unresolved_liability_count() == 0
    rsv = ticket.reservation_id
    assert rsv in sc.released


def test_release_unknown_retained_never_claimed(
        monkeypatch: pytest.MonkeyPatch):
    sc = ScriptedSidecar()
    go = _client(sc, monkeypatch)
    ticket = _admitted(go, monkeypatch)
    sc.plans["Release"] = ["drop", "drop"]
    with pytest.raises(CapacityAuthorityError) as ei:
        go.release(ticket, outcome="succeeded")
    assert ei.value.code == "ambiguous_release"
    assert go._live["L-rel"] is ticket  # noqa: SLF001
    # Unknown stays observable via the live handle (never dropped, never
    # claimed cleaned); public release() leaves stashing to the holder.
    assert go.unresolved_liability_count() == 0
    assert ticket.reservation_id not in sc.released


@pytest.mark.parametrize("settled", [
    pytest.param("__absent__", id="absent"),
    pytest.param(None, id="null"),
    pytest.param(False, id="false"),
    pytest.param(0, id="zero"),
    pytest.param("true", id="string-true"),
])
def test_release_non_true_settled_is_bad_response(
        monkeypatch: pytest.MonkeyPatch, settled: Any):
    sc = ScriptedSidecar()
    go = _client(sc, monkeypatch)
    ticket = _admitted(go, monkeypatch)
    real_execute = sc._execute

    def _spoof(op: str, oid: str,
               body: Dict[str, Any]) -> Tuple[Any, Any]:
        resp, err = real_execute(op, oid, body)
        if op == "Release" and err is None:
            assert resp is not None
            if settled == "__absent__":
                resp.pop("settled", None)
            else:
                resp["settled"] = settled
        return resp, err

    sc._execute = _spoof  # type: ignore[method-assign]
    with pytest.raises(CapacityAuthorityError) as ei:
        go.release(ticket, outcome="succeeded")
    assert ei.value.code == "bad_response"
    assert go._live["L-rel"] is ticket  # noqa: SLF001


def test_release_true_settled_confirms(
        monkeypatch: pytest.MonkeyPatch):
    sc = ScriptedSidecar()
    go = _client(sc, monkeypatch)
    ticket = _admitted(go, monkeypatch)
    res = go.release(ticket, outcome="succeeded")
    assert res.settled is True
    assert "L-rel" not in go._live  # noqa: SLF001


# ---- cancel: reconcile settled / granted / unknown ----

def _queued(go: GoCapacityAuthority,
            monkeypatch: pytest.MonkeyPatch) -> GoTicket:
    sc_ticket: GoTicket
    out = go.acquire(make_request("L-can"), timeout_s=1.0)
    assert out.verdict == "queued"
    assert out.ticket is not None
    return out.ticket


def test_cancel_lost_replies_settle_via_op_reconcile(
        monkeypatch: pytest.MonkeyPatch):
    sc = ScriptedSidecar()
    sc.queue_next = True
    go = _client(sc, monkeypatch)
    ticket = _queued(go, monkeypatch)
    sc.plans["CancelPending"] = ["drop_commit", "drop_commit"]
    assert go.cancel_ticket(make_request("L-can"), ticket) == "cancelled"
    assert "L-can" not in go._live  # noqa: SLF001
    ids = _op_ids(sc, "CancelPending")
    assert len(ids) == 2 and ids[0] == ids[1]


def test_cancel_unknown_stays_unreconciled(
        monkeypatch: pytest.MonkeyPatch):
    sc = ScriptedSidecar()
    sc.queue_next = True
    go = _client(sc, monkeypatch)
    ticket = _queued(go, monkeypatch)
    sc.plans["CancelPending"] = ["drop", "drop"]
    sc.observe_ticket_status = "unknown"
    assert go.cancel_ticket(make_request("L-can"), ticket) == \
        "unreconciled"
    assert go._live["L-can"] is ticket  # noqa: SLF001
    assert _op_ids(sc, "Release") == []


# ---- wait_grant: lost hold replays identical ----

def test_wait_hold_loss_replays_identical_op_id(
        monkeypatch: pytest.MonkeyPatch):
    sc = ScriptedSidecar()
    sc.queue_next = True
    go = _client(sc, monkeypatch)
    ticket = _queued(go, monkeypatch)
    sc.ticket_grants[ticket.queue_token] = "rsv-7-42"
    sc.plans["WaitGrant"] = ["drop_commit", "ok"]
    assert go.wait_grant(ticket, timeout_s=5.0) is True
    ids = _op_ids(sc, "WaitGrant")
    assert len(ids) == 2 and ids[0] == ids[1]
    assert ticket.reservation_id == "rsv-7-42"


# ---- prepare / activate: lost reply replays, single install ----

def _snapshot() -> Dict[str, Any]:
    return {"gateway_capacity": 4, "foreground_reserve": 1,
            "default_provider_cap": 4, "max_queue_depth": 8,
            "per_client_queue_limit": 2, "max_queued_total": 64,
            "max_partitions": 8, "aging_step": 30_000_000_000,
            "tombstone_ttl": 300_000_000_000, "retry_percent": 20.0,
            "retry_min_floor": 1, "max_deadline_ahead": 600_000_000_000}


def test_prepare_activate_loss_replay_single_install(
        monkeypatch: pytest.MonkeyPatch):
    sc = ScriptedSidecar()
    go = _operator_client(sc, monkeypatch)
    sc.plans["PreparePolicy"] = ["drop_commit", "ok"]
    sc.plans["ActivatePolicy"] = ["drop_commit", "ok"]
    prep = go.prepare_policy(_snapshot())
    assert prep["valid"] is True and prep["fingerprint"] == "fp-test"
    assert _op_ids(sc, "PreparePolicy")[0] == \
        _op_ids(sc, "PreparePolicy")[1]
    act = go.activate_policy(_snapshot(), 1)
    assert act["policy_revision"] == 2
    assert sc.policy_revision == 2
    assert _op_ids(sc, "ActivatePolicy")[0] == \
        _op_ids(sc, "ActivatePolicy")[1]


def test_prepare_double_loss_not_committed_retries_fresh(
        monkeypatch: pytest.MonkeyPatch):
    sc = ScriptedSidecar()
    # The server records the invalid validation (no state change) but
    # both replies are lost: not_committed earns a fresh op ID, which
    # validates cleanly.
    sc.prepare_violations_once = True
    sc.plans["PreparePolicy"] = ["drop_commit", "drop_commit", "ok"]
    go = _operator_client(sc, monkeypatch)
    prep = go.prepare_policy(_snapshot())
    assert prep["valid"] is True
    ids = _op_ids(sc, "PreparePolicy")
    assert len(ids) == 3 and ids[0] == ids[1] and ids[2] != ids[0]


# ---- wait_grant: ObserveTicket reconcile, hold cap ----

def test_wait_hold_loss_reconciles_via_observe_ticket(
        monkeypatch: pytest.MonkeyPatch):
    sc = ScriptedSidecar()
    sc.queue_next = True
    go = _client(sc, monkeypatch)
    ticket = _queued(go, monkeypatch)
    # The hold reply is lost without commit: reconcile must use the
    # exact-token ObserveTicket read, never the reservation-scoped
    # ObserveAttempt.
    sc.plans["WaitGrant"] = ["drop", "drop"]
    sc.observe_ticket_status = "granted"
    sc.ticket_grants[ticket.queue_token] = "rsv-9-77"
    assert go.wait_grant(ticket, timeout_s=5.0) is True
    assert ticket.reservation_id == "rsv-9-77"
    ops = [name for name, _, _ in sc.sent]
    assert "ObserveTicket" in ops, ops
    assert "ObserveAttempt" not in ops, ops


def test_wait_hold_loss_still_queued_reissues_fresh_hold(
        monkeypatch: pytest.MonkeyPatch):
    sc = ScriptedSidecar()
    sc.queue_next = True
    go = _client(sc, monkeypatch)
    ticket = _queued(go, monkeypatch)
    sc.plans["WaitGrant"] = ["drop", "drop", "ok"]
    sc.observe_ticket_status = "queued"
    assert go.wait_grant(ticket, timeout_s=5.0) is True
    ids = _op_ids(sc, "WaitGrant")
    # First hold + identical _rpc resend both lost; the re-issued hold
    # carries a fresh op ID.
    assert len(ids) == 3, ids
    assert ids[0] == ids[1] and ids[2] != ids[0], ids
    assert ticket.reservation_id != ""


def test_wait_hold_deadline_capped_at_hold_end(
        monkeypatch: pytest.MonkeyPatch):
    sc = ScriptedSidecar()
    sc.queue_next = True
    go = _client(sc, monkeypatch)
    far = time.time_ns() + 3_600_000_000_000
    req = CapacityRequest(
        logical_request_id="L-cap", attempt_id="a1",
        attempt_kind="initial", client_id="cli", provider_id="prov",
        model_id="m", workload_class="foreground", priority=1,
        runtime_generation=3, policy_generation=1,
        idempotency_key="k-cap", deadline_unix_nano=far)
    out = go.acquire(req, timeout_s=1.0)
    assert out.verdict == "queued"
    assert go.wait_grant(out.ticket, timeout_s=0.5) is True
    holds = [body for name, _, body in sc.sent if name == "WaitGrant"]
    assert holds, sc.sent
    for body in holds:
        sent_dns = int(body.get("deadline_unix_nano", 0) or 0)
        assert 0 < sent_dns <= time.time_ns() + 26_000_000_000, body
        assert sent_dns < far, body


def test_stale_acquire_replay_returns_terminal_duplicate(
        monkeypatch: pytest.MonkeyPatch):
    sc = ScriptedSidecar()
    go = _client(sc, monkeypatch)
    req = make_request("L-stale")
    out = go.acquire(req, timeout_s=1.0)
    assert out.verdict == "admitted", out
    rsv = out.ticket.reservation_id
    res = go.release(out.ticket, outcome="succeeded")
    assert res.settled is True
    # Replay the ORIGINAL acquire op (same envelope id + body, as the
    # identical resend after a transport loss would): the grant settled,
    # so the server answers a terminal duplicate, never the live
    # permit again — and nothing new is minted.
    mints_before = sc.mints
    op_name, op_id, op_body = sc.sent[0]
    assert op_name == "Acquire", sc.sent
    resp = go._rpc_with_op("Acquire", dict(op_body), op_id,
                           timeout_s=0.5)
    assert resp.get("decision") == "rejected", resp
    assert str(resp.get("reason", "")).startswith(
        "duplicate: attempt already "), resp
    assert sc.mints == mints_before, sc.mints


@pytest.mark.parametrize("spoof,expect", [
    pytest.param("wrong-rsv", "release ack names", id="wrong-reservation"),
    pytest.param("absent-rsv", "release ack names", id="absent-reservation"),
])
def test_release_ack_mismatch_is_bad_response(
        monkeypatch: pytest.MonkeyPatch, spoof: str, expect: str):
    sc = ScriptedSidecar()
    go = _client(sc, monkeypatch)
    ticket = _admitted(go, monkeypatch)
    assert ticket.authority_instance_id == "sidecar-scripted"
    real_execute = sc._execute

    def _spoof(op: str, oid: str,
               body: Dict[str, Any]) -> Tuple[Any, Any]:
        resp, err = real_execute(op, oid, body)
        if op == "Release" and err is None:
            assert resp is not None
            resp = dict(resp)
            if spoof == "wrong-rsv":
                resp["reservation_id"] = "rsv-other-9"
            elif spoof == "wrong-inst":
                resp["authority_instance_id"] = "sidecar-evil"
            else:
                resp.pop("reservation_id", None)
        return resp, err

    sc._execute = _spoof  # type: ignore[method-assign]
    with pytest.raises(CapacityAuthorityError) as ei:
        go.release(ticket, outcome="succeeded")
    assert ei.value.code == "bad_response"
    assert expect in str(ei.value)
    # Nothing confirmed: the live handle stays observable.
    assert go._live["L-rel"] is ticket  # noqa: SLF001


def test_release_ack_instance_rotation_recorded_not_rejected(
        monkeypatch: pytest.MonkeyPatch):
    sc = ScriptedSidecar()
    go = _client(sc, monkeypatch)
    ticket = _admitted(go, monkeypatch)
    assert ticket.authority_instance_id == "sidecar-scripted"
    real_execute = sc._execute

    def _spoof(op: str, oid: str,
               body: Dict[str, Any]) -> Tuple[Any, Any]:
        resp, err = real_execute(op, oid, body)
        if op == "Release" and err is None:
            assert resp is not None
            resp = dict(resp)
            # A restarted sidecar answers with a new instance id.
            resp["authority_instance_id"] = "sidecar-restarted"
        return resp, err

    sc._execute = _spoof  # type: ignore[method-assign]
    res = go.release(ticket, outcome="succeeded")
    assert res.settled is True
    # Settlement accepted (reservation echo binds the permit); the
    # rotation is recorded on the handle for evidence.
    assert ticket.authority_instance_id == "sidecar-restarted"
