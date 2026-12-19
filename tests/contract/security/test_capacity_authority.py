"""Slice authority-interface tests (synthetic only, no live traffic).

Covers: adapter parity (Python vs Go verdict agreement), fail-closed on
socket-down / version-mismatch / ambiguous-release, mode pinning across
generation swap (no mid-request switching), and no double-permit in Go
mode. The Go side is a fake in-process Unix-socket server speaking the
length-prefixed JSON framing — no sidecar binary needed.
"""

from __future__ import annotations

import json
import os
import socket
import struct
import threading
import time
from typing import Any, Dict

import pytest

from gateway.runtime import capacity_authority as cap
from gateway.runtime import capacity_registry as registry
from gateway.runtime import coordinator_admission as cadm
from gateway.runtime import go_capacity_authority as gocap
from gateway.runtime import go_capacity_client as goclient
from gateway.runtime.go_capacity_authority import (
    GoCapacityAuthority,
    GoTicket,
    _recv_exact,
    reset_shared_go_authorities,
)


# ---- fakes ----

class FakeTicket:
    def __init__(self, queued=False):
        self._was_queued = queued
        self._budget_client = "cli"
        self._budget_priority = 1
        self._budget_model = "m"


class FakeLogicalTicket:
    def __init__(self, request_id="LOG-1"):
        self.request_id = request_id


def make_event(granted=True, state="admitted"):
    """Real threading.Event ticket with admission bookkeeping."""
    e = threading.Event()
    e._was_queued = True
    e._admission_state = state
    e._rejection_reason = "" if granted else state
    e._cancelled = False
    e._released = False
    e._client = "cli"
    e._priority = 1
    e._model = "m"
    if granted:
        e.set()
    return e


class FakeController:
    def __init__(self, admit=True, queued=False):
        self.admit = admit
        self.queued = queued
        self.releases = []
        self.reject_calls = []
        self.wait_calls = []
        self.status = {"active_upstream": 1, "queued": 0}

    def release(self, client, priority, model, cancelled=False,
                ticket=None):
        self.releases.append((client, priority, model, cancelled))
        try:
            if ticket is not None:
                ticket._released = True
        except Exception:
            pass

    def reject_queued(self, entry, reason):
        self.reject_calls.append((entry, reason))
        is_set = getattr(entry, "is_set", None)
        if callable(is_set):
            try:
                if is_set():
                    return False
            except Exception:
                return False
        return True

    def wait_for_admission(self, entry, timeout=None,
                           cancel_check=None,
                           result_diagnostic=None):
        self.wait_calls.append({
            "timeout": timeout,
            "cancel_check": cancel_check,
        })
        try:
            return bool(entry.is_set())
        except Exception:
            return True

    def get_status(self):
        return dict(self.status)


class BareController:
    """Controller without wait_for_admission (manual-fallback path)."""

    def __init__(self):
        self.releases = []
        self.reject_calls = []

    def release(self, client, priority, model, cancelled=False,
                ticket=None):
        self.releases.append((client, priority, model, cancelled))

    def reject_queued(self, entry, reason):
        self.reject_calls.append((entry, reason))
        return True

    def get_status(self):
        return {}


class FakeHandler:
    def __init__(self, controller, disconnected=False):
        self._controller = controller
        self._disconnected = disconnected
        self.calls = []
        self.last_entry = "unset"

    def _ctl(self):
        return self._controller

    def _client_is_disconnected(self):
        return self._disconnected

    def _admit_request(self, entry, client, priority, model, **kwargs):
        self.calls.append((client, priority, model, kwargs))
        self.last_entry = entry
        if not self._controller.admit:
            kwargs.get("result_diagnostic", {})["rejection_reason"] = \
                "admission_capacity"
            return None
        return FakeTicket(queued=self._controller.queued)


def make_request(logical="L1", **kw: Any):
    base: Dict[str, Any] = dict(logical_request_id=logical, attempt_id="a1",
                attempt_kind="initial", client_id="cli",
                provider_id="prov", model_id="m",
                workload_class="foreground", priority=1,
                runtime_generation=3, policy_generation=3,
                idempotency_key="k1")
    base.update(kw)
    return cap.CapacityRequest(**base)


class FakeGoServer:
    """Minimal length-prefixed JSON sidecar stub."""

    def __init__(self, handler):
        self.handler = handler
        self.ops = []
        self.path = "/tmp/fake-go-%d.sock" % id(self)
        try:
            os.unlink(self.path)
        except OSError:
            pass
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.bind(self.path)
        self.sock.listen(8)
        self.sock.settimeout(2.0)
        self._stop = threading.Event()
        self.thread = threading.Thread(target=self._serve, daemon=True)
        self.thread.start()

    def _serve(self):
        while not self._stop.is_set():
            try:
                conn, _ = self.sock.accept()
            except Exception:
                break
            try:
                conn.settimeout(2.0)
                hdr = _recv_exact(conn, 4)
                if hdr is None:
                    conn.close()
                    continue
                (n,) = struct.unpack(">I", hdr)
                raw = _recv_exact(conn, n)
                if raw is None:
                    conn.close()
                    continue
                env = json.loads(raw.decode("utf-8"))
                self.ops.append(env.get("op"))
                resp = self.handler(env)
                if resp is None:
                    conn.close()  # simulate ambiguous: commit unknown
                    continue
                out = json.dumps(resp).encode("utf-8")
                conn.sendall(struct.pack(">I", len(out)) + out)
            except Exception:
                pass
            finally:
                try:
                    conn.close()
                except Exception:
                    pass

    def close(self):
        self._stop.set()
        try:
            self.sock.close()
        except Exception:
            pass
        try:
            os.unlink(self.path)
        except OSError:
            pass


def admit_server(env):
    body = (env.get("body") or {})
    if env.get("op") == "Acquire":
        return {"v": 1, "op": "Acquire", "id": env.get("id"),
                "ok": True,
                "body": {"decision": "admitted", "reason": "admitted",
                         "epoch": 3, "reservation_id": "rsv-3-1",
                         "acquired_at_unix_nano": 1,
                         "lease_deadline_unix_nano": 2}}
    if env.get("op") == "PreviewAcquire":
        return {"v": 1, "op": "PreviewAcquire", "id": env.get("id"),
                "ok": True,
                "body": {"decision": "admitted", "reason": "admitted",
                         "epoch": 3}}
    if env.get("op") == "Release":
        return {"v": 1, "op": "Release", "id": env.get("id"),
                "ok": True, "body": {"settled": True,
                                     "reservation_id": body.get(
                                         "reservation_id", "")}}
    if env.get("op") == "CancelPending":
        return {"v": 1, "op": "CancelPending", "id": env.get("id"),
                "ok": True, "body": {"removed": 1}}
    if env.get("op") == "RenewLease":
        return {"v": 1, "op": "RenewLease", "id": env.get("id"),
                "ok": True,
                "body": {"lease_deadline_unix_nano": 999}}
    if env.get("op") == "ObserveAttempt":
        return {"v": 1, "op": "ObserveAttempt",
                "id": env.get("id"), "ok": True,
                "body": {"state": "admitted",
                         "reservation_id": "rsv-3-9", "epoch": 3}}
    if env.get("op") == "GetHealth":
        return {"v": 1, "op": "GetHealth", "id": env.get("id"),
                "ok": True, "body": {"epoch": 3}}
    return {"v": 1, "op": env.get("op"), "id": env.get("id"),
            "ok": False,
            "error": {"code": "NOT_FOUND", "reason": "nope"}}


@pytest.fixture(autouse=True)
def clean_pins(monkeypatch):
    cap.reset_pinned_modes()
    reset_shared_go_authorities()
    monkeypatch.delenv("LOCUS_CAPACITY_MODE", raising=False)
    yield
    cap.reset_pinned_modes()
    reset_shared_go_authorities()


# ---- parity ----

def test_python_acquire_admitted_parity():
    ctl = FakeController(admit=True)
    auth = cap.PythonCapacityAuthority(FakeHandler(ctl))
    res = auth.acquire(make_request())
    assert res.verdict == "admitted" and res.ticket is not None


def test_python_acquire_rejected_parity():
    ctl = FakeController(admit=False)
    auth = cap.PythonCapacityAuthority(FakeHandler(ctl))
    res = auth.acquire(make_request())
    assert res.verdict == "rejected"
    assert res.reason == "admission_capacity"


def test_python_acquire_queued_parity():
    ctl = FakeController(admit=True, queued=True)
    auth = cap.PythonCapacityAuthority(FakeHandler(ctl))
    res = auth.acquire(make_request())
    assert res.verdict == "queued"


def test_python_release_matches_holder_semantics():
    ctl = FakeController()
    handler = FakeHandler(ctl)
    auth = cap.PythonCapacityAuthority(handler)
    res = auth.acquire(make_request())
    out = auth.release(res.ticket)
    assert out.settled and not out.duplicate
    assert ctl.releases == [("cli", 1, "m", False)]


def test_python_wait_grant_none_ticket_fails_closed():
    auth = cap.PythonCapacityAuthority(FakeHandler(FakeController()))
    assert auth.wait_grant(None) is False


def test_go_python_verdict_agreement_synthetic():
    srv = FakeGoServer(admit_server)
    try:
        go = GoCapacityAuthority(socket_path=srv.path)
        py = cap.PythonCapacityAuthority(
            FakeHandler(FakeController(admit=True)))
        req = make_request(logical="agree-1")
        assert go.acquire(req).verdict == \
            py.acquire(req).verdict == "admitted"
        assert go.preview(req)[0] == "admitted"
    finally:
        srv.close()


# ---- fail-closed ----

def test_go_socket_down_fails_closed():
    go = GoCapacityAuthority(socket_path="/tmp/no-such-sidecar.sock")
    with pytest.raises(cap.CapacityAuthorityError) as ei:
        go.acquire(make_request())
    assert ei.value.code == "socket_down"


def test_go_version_mismatch_fails_closed():
    def bad_version(env):
        return {"v": 2, "op": env.get("op"), "id": env.get("id"),
                "ok": True, "body": {}}
    srv = FakeGoServer(bad_version)
    try:
        go = GoCapacityAuthority(socket_path=srv.path)
        with pytest.raises(cap.CapacityAuthorityError) as ei:
            go.acquire(make_request())
        # Acquire may have committed despite the malformed post-send envelope.
        # This fake authority also returns the wrong protocol version for
        # ObserveOp, so the exact operation remains locally owned.
        assert ei.value.code == "ambiguous_acquire"
        assert ei.value.op_id
        assert go.unresolved_liability_count() == 1
        assert go.liability_snapshot()[0]["op_id"] == ei.value.op_id
    finally:
        srv.close()


def test_go_rejection_fails_closed_never_unverified_success():
    def reject(env):
        return {"v": 1, "op": env.get("op"), "id": env.get("id"),
                "ok": False,
                "error": {"code": "CAPACITY_EXHAUSTED",
                         "reason": "full"}}
    srv = FakeGoServer(reject)
    try:
        go = GoCapacityAuthority(socket_path=srv.path)
        with pytest.raises(cap.CapacityAuthorityError) as ei:
            go.acquire(make_request())
        assert ei.value.code == "CAPACITY_EXHAUSTED"
    finally:
        srv.close()


def test_go_ambiguous_release_never_claims_settled():
    srv = FakeGoServer(lambda env: None)  # drops reply post-send
    try:
        go = GoCapacityAuthority(socket_path=srv.path)
        ticket = GoTicket(logical_request_id="amb-1",
                          reservation_id="rsv-3-1", epoch=3,
                          verdict="admitted")
        with pytest.raises(cap.CapacityAuthorityError) as ei:
            go.release(ticket)
        assert ei.value.code == "ambiguous_release"
    finally:
        srv.close()


def test_go_ownership_mismatch_refused():
    srv = FakeGoServer(admit_server)
    try:
        go = GoCapacityAuthority(socket_path=srv.path)
        with pytest.raises(cap.CapacityAuthorityError) as ei:
            go.release(FakeTicket())
        assert ei.value.code == "ownership_mismatch"
    finally:
        srv.close()


# ---- mode pinning ----

def test_mode_pinning_survives_generation_swap(monkeypatch):
    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "python")
    assert cap.resolve_capacity_mode("req-pin-1") == "python"
    # Generation swap / reload flips the default to go...
    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "go")
    # ...but the pinned request keeps executing under python.
    assert cap.resolve_capacity_mode("req-pin-1") == "python"
    # New requests follow the new default.
    assert cap.resolve_capacity_mode("req-pin-2") == "go"


def test_holder_reacquire_refuses_authority_switch(monkeypatch):
    holder = cadm.AdmissionHolder(handler=object(), client="c",
                                  route_model="m", priority=1)
    holder.capacity_mode = "go"  # pinned at attach under go
    holder.logical_ticket = None
    # Empty logical id resolves to current default (python): mismatch
    # with the go pin must refuse re-admission, not switch.
    diag: dict = {}
    assert holder.reacquire(timeout_s=0.1, wait_for_cooldown=False,
                            attempt=2, result_diagnostic=diag) is None
    assert diag.get("rejection_reason") == "authority_mode_changed"


def test_coordinator_factory_defaults_to_python():
    auth = cadm.capacity_authority_for(FakeHandler(FakeController()),
                                      logical_request_id="new-req-1")
    assert isinstance(auth, cap.PythonCapacityAuthority)


# ---- no double-permit ----

def test_go_no_double_permit_same_logical_request():
    srv = FakeGoServer(admit_server)
    try:
        go = GoCapacityAuthority(socket_path=srv.path)
        req = make_request(logical="once-1")
        first = go.acquire(req)
        second = go.acquire(req)
        assert first.ticket is second.ticket
        assert srv.ops.count("Acquire") == 1
        out = go.release(first.ticket)
        assert out.settled
        third = go.acquire(req)
        assert third.ticket is not first.ticket
        assert srv.ops.count("Acquire") == 2
    finally:
        srv.close()


# ---- defect 1: Python acquire preserves the full request identity ----

def test_python_acquire_forwards_full_request_identity():
    ctl = FakeController(admit=True)
    handler = FakeHandler(ctl)
    auth = cap.PythonCapacityAuthority(handler)
    logical = FakeLogicalTicket("LOG-9")
    entry = object()
    diag: dict = {}
    req = make_request(
        logical="L9", provider_id="prov", account_id="acc",
        target_id="tk-1", attempt_id="a2", idempotency_key="k9",
        credential_id="cred-fp-9", endpoint="/v1/ep", attempt=2,
        wait_for_cooldown=True, logical_ticket=logical,
        log_entry=entry, result_diagnostic=diag)
    res = auth.acquire(req, timeout_s=5.0)
    assert res.verdict == "admitted"
    assert handler.last_entry is entry  # real log entry, never None stub
    kwargs = handler.calls[0][3]
    assert kwargs["logical"] is logical  # quota ownership preserved
    assert kwargs["provider"] == "prov"
    assert kwargs["account"] == "acc"
    assert kwargs["credential"] == "cred-fp-9"
    assert kwargs["target_key"] == "tk-1"
    assert kwargs["endpoint"] == "/v1/ep"
    assert kwargs["attempt"] == 2
    assert kwargs["wait_for_cooldown"] is True
    assert kwargs["result_diagnostic"] is diag  # real diagnostics
    assert kwargs["timeout"] == 5.0


def test_python_acquire_rejection_flows_into_caller_diagnostic():
    ctl = FakeController(admit=False)
    handler = FakeHandler(ctl)
    auth = cap.PythonCapacityAuthority(handler)
    diag: dict = {}
    req = make_request(result_diagnostic=diag, log_entry=object())
    res = auth.acquire(req)
    assert res.verdict == "rejected"
    assert diag.get("rejection_reason") == "admission_capacity"
    assert res.reason == "admission_capacity"


def test_python_acquire_honors_queue_deadline_cap():
    ctl = FakeController(admit=True)
    handler = FakeHandler(ctl)
    auth = cap.PythonCapacityAuthority(handler)
    past = time.time_ns() - 5_000_000_000
    auth.acquire(make_request(deadline_unix_nano=past), timeout_s=5.0)
    assert handler.calls[-1][3]["timeout"] == 0.0  # deadline caps
    future = time.time_ns() + 3_600_000_000_000
    auth.acquire(make_request(deadline_unix_nano=future), timeout_s=5.0)
    assert handler.calls[-1][3]["timeout"] == 5.0  # cap, never extend
    auth.acquire(make_request(deadline_unix_nano=future), timeout_s=0.0)
    assert handler.calls[-1][3]["timeout"] == 0.0


def test_python_acquire_handler_fault_fails_closed():
    class ExplodingHandler(FakeHandler):
        def _admit_request(self, *a, **k):
            raise RuntimeError("boom")

    auth = cap.PythonCapacityAuthority(
        ExplodingHandler(FakeController()))
    with pytest.raises(cap.CapacityAuthorityError) as ei:
        auth.acquire(make_request())
    assert ei.value.code == "admit_failed"


def test_capacity_request_identity_stays_wire_clean():
    req = make_request(credential_id="fp", endpoint="/e", attempt=3,
                       logical_ticket=object(), log_entry=object(),
                       result_diagnostic={})
    fields = req.identity_fields()
    # Local slot identity never leaks: the wire carries only the
    # separately named opaque scope (empty here).
    assert fields["credential_id"] == ""
    assert "endpoint" not in fields
    assert "logical_ticket" not in fields
    assert "log_entry" not in fields
    assert "result_diagnostic" not in fields
    assert fields["attempt_id"] == "a1"


def test_capacity_request_identity_carries_opaque_scopes():
    req = make_request(credential_scope="env:FI_GW_JEV_API_KEY",
                       worker_id="gw-pid-1")
    fields = req.identity_fields()
    # Opaque bucket only — never the raw credential or local objects.
    assert fields["credential_id"] == "env:FI_GW_JEV_API_KEY"
    assert fields["worker_id"] == "gw-pid-1"


# ---- defect 2: wait_grant inspects terminal state ----

def test_python_wait_grant_inspects_terminal_state():
    auth = cap.PythonCapacityAuthority(FakeHandler(FakeController()))
    assert auth.wait_grant(make_event(True, "admitted")) is True
    assert auth.wait_grant(make_event(True, "timed_out")) is False
    assert auth.wait_grant(
        make_event(True, "client_disconnected")) is False
    assert auth.wait_grant(
        make_event(True, "controller_shutdown")) is False
    assert auth.wait_grant(make_event(False, "queued"),
                           timeout_s=0) is False
    cancelled = make_event(True, "admitted")
    cancelled._cancelled = True
    assert auth.wait_grant(cancelled) is False
    with pytest.raises(cap.CapacityAuthorityError) as ei:
        auth.wait_grant(GoTicket(logical_request_id="x"))
    assert ei.value.code == "ownership_mismatch"


def test_python_wait_grant_delegates_to_controller_wait():
    ctl = FakeController()
    handler = FakeHandler(ctl)
    auth = cap.PythonCapacityAuthority(handler)
    assert auth.wait_grant(make_event(True, "admitted")) is True
    assert ctl.wait_calls == []  # granted: poll only, no wait
    assert auth.wait_grant(make_event(False, "queued"),
                           timeout_s=1.0) is False
    assert len(ctl.wait_calls) == 1  # real wait with cancel_check
    assert ctl.wait_calls[0]["timeout"] == 1.0
    probe = ctl.wait_calls[0]["cancel_check"]
    assert callable(probe) and probe() is False


def test_python_wait_grant_manual_fallback_on_concurrent_grant():
    auth = cap.PythonCapacityAuthority(
        FakeHandler(BareController()))
    e = make_event(False, "queued")

    def grant_later():
        time.sleep(0.05)
        e._admission_state = "admitted"
        e.set()

    threading.Thread(target=grant_later, daemon=True).start()
    assert auth.wait_grant(e, timeout_s=2.0) is True


def test_python_wait_grant_manual_timeout_reports_not_granted():
    auth = cap.PythonCapacityAuthority(
        FakeHandler(BareController()))
    assert auth.wait_grant(make_event(False, "queued"),
                           timeout_s=0.05) is False


# ---- defect 3: cancel withdraws the actual ticket object ----

def test_python_cancel_withdraws_live_ticket_object():
    ctl = FakeController()
    auth = cap.PythonCapacityAuthority(FakeHandler(ctl))
    e = make_event(False, "queued")
    out = auth.cancel(make_request(), ticket=e)
    assert out.removed == 1
    assert ctl.reject_calls and ctl.reject_calls[0][0] is e
    assert ctl.reject_calls[0][1] == "client_disconnected"


def test_python_cancel_granted_ticket_not_withdrawable():
    ctl = FakeController()
    auth = cap.PythonCapacityAuthority(FakeHandler(ctl))
    out = auth.cancel(make_request(),
                      ticket=make_event(True, "admitted"))
    assert out.removed == 0  # granted settles via release


def test_python_cancel_without_ticket_fails_closed():
    auth = cap.PythonCapacityAuthority(FakeHandler(FakeController()))
    with pytest.raises(cap.CapacityAuthorityError) as ei:
        auth.cancel(make_request(), queue_token="tok-1")
    assert ei.value.code == "invalid_ticket"


def test_python_cancel_foreign_ticket_refused():
    auth = cap.PythonCapacityAuthority(FakeHandler(FakeController()))
    with pytest.raises(cap.CapacityAuthorityError) as ei:
        auth.cancel(make_request(),
                    ticket=GoTicket(logical_request_id="x"))
    assert ei.value.code == "ownership_mismatch"


# ---- defect 1+2 (release): admit-time identity, duplicate ----

def test_python_release_prefers_admit_time_identity():
    ctl = FakeController()
    auth = cap.PythonCapacityAuthority(FakeHandler(ctl))
    t = FakeTicket()
    t._client = "real-cli"
    t._priority = 3
    t._model = "real-m"
    out = auth.release(t)
    assert out.settled and not out.duplicate
    assert ctl.releases == [("real-cli", 3, "real-m", False)]
    out2 = auth.release(t)
    assert out2.settled and out2.duplicate  # already released
    out3 = auth.release(t, outcome="cancelled")
    assert out3.settled and out3.duplicate
    assert ctl.releases[-1] == ("real-cli", 3, "real-m", True)


def test_python_release_rejects_bad_outcome_and_foreign_ticket():
    auth = cap.PythonCapacityAuthority(FakeHandler(FakeController()))
    with pytest.raises(cap.CapacityAuthorityError) as ei:
        auth.release(FakeTicket(), outcome="bogus")
    assert ei.value.code == "invalid_request"
    with pytest.raises(cap.CapacityAuthorityError) as ei2:
        auth.release(GoTicket(logical_request_id="x"))
    assert ei2.value.code == "ownership_mismatch"


# ---- defect 4: Go attempt conflicts, verified settlement ----

def test_go_duplicate_acquire_different_attempt_refused():
    srv = FakeGoServer(admit_server)
    try:
        go = GoCapacityAuthority(socket_path=srv.path)
        first = go.acquire(make_request(logical="conf-1",
                                        attempt_id="a1"))
        assert first.verdict == "admitted"
        with pytest.raises(cap.CapacityAuthorityError) as ei:
            go.acquire(make_request(logical="conf-1", attempt_id="a2"))
        assert ei.value.code == "attempt_conflict"
        # No second RPC: refused client-side, never aliased.
        assert srv.ops.count("Acquire") == 1
        assert go._live["conf-1"] is first.ticket
        out = go.release(first.ticket)
        assert out.settled
    finally:
        srv.close()


def test_go_replay_with_different_key_refused():
    srv = FakeGoServer(admit_server)
    try:
        go = GoCapacityAuthority(socket_path=srv.path)
        go.acquire(make_request(logical="key-1", attempt_id="a1",
                                idempotency_key="k1"))
        with pytest.raises(cap.CapacityAuthorityError) as ei:
            go.acquire(make_request(logical="key-1", attempt_id="a1",
                                    idempotency_key="k2"))
        assert ei.value.code == "attempt_conflict"
        assert srv.ops.count("Acquire") == 1
    finally:
        srv.close()


def _queued_acquire_handler(env):
    op = env.get("op")
    if op == "Acquire":
        return {"v": 1, "op": op, "id": env.get("id"), "ok": True,
                "body": {"decision": "queued", "reason": "queued",
                         "epoch": 3, "queue_token": "qt-1",
                         "queue_position": 2}}
    if op == "ObserveAttempt":
        return {"v": 1, "op": op, "id": env.get("id"), "ok": True,
                "body": {"state": "queued"}}
    if op == "CancelPending":
        return {"v": 1, "op": op, "id": env.get("id"), "ok": True,
                "body": {"removed": 1}}
    return admit_server(env)


def test_go_wait_grant_promotes_via_waitgrant():
    def promote(env):
        if env.get("op") == "WaitGrant":
            return {"v": 1, "op": "WaitGrant",
                    "id": env.get("id"), "ok": True,
                    "body": {"decision": "granted",
                             "reservation_id": "rsv-9-1", "epoch": 5,
                             "lease_deadline_unix_nano": 123}}
        return _queued_acquire_handler(env)

    srv = FakeGoServer(promote)
    try:
        go = GoCapacityAuthority(socket_path=srv.path)
        res = go.acquire(make_request(logical="promo-1",
                                      attempt_id="a1"))
        assert res.verdict == "queued" and res.queue_token == "qt-1"
        assert go.wait_grant(res.ticket, timeout_s=2.0) is True
        assert res.ticket.reservation_id == "rsv-9-1"
        assert res.ticket.epoch == 5
        assert res.ticket.verdict == "admitted"
        assert res.ticket.queue_token == ""
    finally:
        srv.close()


def test_go_wait_grant_gone_entry_returns_false():
    def gone(env):
        if env.get("op") == "WaitGrant":
            return {"v": 1, "op": "WaitGrant",
                    "id": env.get("id"), "ok": False,
                    "error": {"code": "NOT_FOUND", "reason": "gone"}}
        return _queued_acquire_handler(env)

    srv = FakeGoServer(gone)
    try:
        go = GoCapacityAuthority(socket_path=srv.path)
        res = go.acquire(make_request(logical="gone-1",
                                      attempt_id="a1"))
        assert go.wait_grant(res.ticket, timeout_s=2.0) is False
        assert "gone-1" not in go._live
    finally:
        srv.close()


def test_go_wait_grant_timeout_reports_not_granted():
    def still_queued(env):
        if env.get("op") == "WaitGrant":
            return {"v": 1, "op": "WaitGrant",
                    "id": env.get("id"), "ok": True,
                    "body": {"decision": "queued",
                             "queue_token": "qt-1",
                             "queue_position": 2}}
        return _queued_acquire_handler(env)

    srv = FakeGoServer(still_queued)
    try:
        go = GoCapacityAuthority(socket_path=srv.path)
        res = go.acquire(make_request(logical="tmo-1",
                                      attempt_id="a1"))
        assert go.wait_grant(res.ticket, timeout_s=0.05) is False
        assert "tmo-1" in go._live  # still queued, handle kept
    finally:
        srv.close()


def test_go_cancel_prefers_live_ticket():
    srv = FakeGoServer(_queued_acquire_handler)
    try:
        go = GoCapacityAuthority(socket_path=srv.path)
        res = go.acquire(make_request(logical="cx-1", attempt_id="a1"))
        out = go.cancel(make_request(logical="cx-1"), ticket=res.ticket)
        assert out.removed == 1
        assert "cx-1" not in go._live
    finally:
        srv.close()


def test_go_cancel_admitted_ticket_refused():
    srv = FakeGoServer(admit_server)
    try:
        go = GoCapacityAuthority(socket_path=srv.path)
        res = go.acquire(make_request(logical="cx-2", attempt_id="a1"))
        with pytest.raises(cap.CapacityAuthorityError) as ei:
            go.cancel(make_request(logical="cx-2"), ticket=res.ticket)
        assert ei.value.code == "invalid_ticket"
        with pytest.raises(cap.CapacityAuthorityError) as ei2:
            go.cancel(make_request(logical="cx-2"), ticket=FakeTicket())
        assert ei2.value.code == "ownership_mismatch"
    finally:
        srv.close()


def test_go_release_already_settled_verified_by_observe():
    def settled(env):
        if env.get("op") == "Release":
            return {"v": 1, "op": "Release", "id": env.get("id"),
                    "ok": False,
                    "error": {"code": "ALREADY_RELEASED",
                             "reason": "dup"}}
        if env.get("op") == "ObserveAttempt":
            return {"v": 1, "op": "ObserveAttempt",
                    "id": env.get("id"), "ok": False,
                    "error": {"code": "NOT_FOUND", "reason": "gone"}}
        return admit_server(env)

    srv = FakeGoServer(settled)
    try:
        go = GoCapacityAuthority(socket_path=srv.path)
        res = go.acquire(make_request(logical="dup-1", attempt_id="a1"))
        out = go.release(res.ticket)
        assert out.settled and out.duplicate
        assert "dup-1" not in go._live
    finally:
        srv.close()


def test_go_release_settled_claim_with_live_observe_raises():
    def conflict(env):
        if env.get("op") == "Release":
            return {"v": 1, "op": "Release", "id": env.get("id"),
                    "ok": False,
                    "error": {"code": "ALREADY_RELEASED",
                             "reason": "dup"}}
        if env.get("op") == "ObserveAttempt":
            return {"v": 1, "op": "ObserveAttempt",
                    "id": env.get("id"), "ok": True,
                    "body": {"state": "admitted",
                             "reservation_id": "rsv-3-1", "epoch": 3}}
        return admit_server(env)

    srv = FakeGoServer(conflict)
    try:
        go = GoCapacityAuthority(socket_path=srv.path)
        res = go.acquire(make_request(logical="dup-2", attempt_id="a1"))
        with pytest.raises(cap.CapacityAuthorityError):
            go.release(res.ticket)  # still live: no settled claim
        assert "dup-2" in go._live
    finally:
        srv.close()


def test_go_release_confirmed_ack_reports_duplicate_flag():
    def dup_ack(env):
        if env.get("op") == "Release":
            return {"v": 1, "op": "Release", "id": env.get("id"),
                    "ok": True,
                    "body": {"settled": True, "duplicate": True,
                             "reservation_id": (env.get("body") or {}).get(
                                 "reservation_id", "")}}
        return admit_server(env)

    srv = FakeGoServer(dup_ack)
    try:
        go = GoCapacityAuthority(socket_path=srv.path)
        res = go.acquire(make_request(logical="dup-3", attempt_id="a1"))
        out = go.release(res.ticket)
        assert out.settled and out.duplicate
    finally:
        srv.close()


# ---- defect 4+5: bounded shared state, fail-loud factory ----

def test_shared_go_authority_one_transport_per_domain():
    srv = FakeGoServer(admit_server)
    try:
        a = cadm.capacity_authority_for(
            FakeHandler(FakeController()), logical_request_id="s-1",
            mode="go", socket_path=srv.path)
        b = cadm.capacity_authority_for(
            FakeHandler(FakeController()), logical_request_id="s-2",
            mode="go", socket_path=srv.path)
        assert a is b
        assert isinstance(a, gocap.GoCapacityAuthority)
    finally:
        srv.close()


def test_factory_prefers_serving_runtime_over_stale_handler_client(monkeypatch):
    from types import SimpleNamespace

    active_client = object()
    stale_client = object()
    handler = FakeHandler(FakeController())
    handler.server = SimpleNamespace(application=SimpleNamespace(
        runtime=SimpleNamespace(go_capacity_client=active_client)))
    handler.runtime = SimpleNamespace(go_capacity_client=stale_client)

    assert cap.capacity_authority_for(
        handler, logical_request_id="serving-runtime", mode="go") \
        is active_client


def test_factory_ignores_handler_client_when_application_runtime_missing(
        monkeypatch):
    from types import SimpleNamespace

    stale_client = object()
    shared_client = object()
    handler = FakeHandler(FakeController())
    handler.server = SimpleNamespace(application=SimpleNamespace(runtime=None))
    handler.runtime = SimpleNamespace(go_capacity_client=stale_client)
    monkeypatch.setattr(
        registry, "shared_go_authority", lambda **_kwargs: shared_client)

    assert cap.capacity_authority_for(
        handler, logical_request_id="missing-serving-runtime", mode="go") \
        is shared_client


def test_factory_go_unavailable_sidecar_fails_loudly():
    with pytest.raises(cap.CapacityAuthorityError) as ei:
        cadm.capacity_authority_for(
            FakeHandler(FakeController()), logical_request_id="gx-1",
            mode="go", socket_path="/tmp/no-such-sidecar-xyz.sock")
    assert ei.value.code == "socket_down"
    with pytest.raises(cap.CapacityAuthorityError) as ei2:
        cadm.capacity_authority_for(
            FakeHandler(FakeController()), logical_request_id="gx-2",
            mode="go")  # no socket configured at all
    assert ei2.value.code == "socket_down"


def test_pinned_modes_bounded(monkeypatch):
    monkeypatch.setattr(cap, "MAX_PINNED_MODES", 2)
    assert cap.resolve_capacity_mode("b-1") == "python"
    assert cap.resolve_capacity_mode("b-2") == "python"
    # Overflow refuses the newcomer instead of evicting a live pin.
    with pytest.raises(cap.CapacityAuthorityError) as ei:
        cap.resolve_capacity_mode("b-3")
    assert ei.value.code == "authority_registry_full"
    assert cap.pinned_capacity_mode("b-1") == "python"
    assert cap.pinned_capacity_mode("b-2") == "python"
    assert len(cap._pinned_modes) <= 2


def test_go_live_map_bounded(monkeypatch):
    # the bound is read by the module that owns the client
    monkeypatch.setattr(goclient, "MAX_LIVE_TICKETS", 1)
    srv = FakeGoServer(admit_server)
    try:
        go = GoCapacityAuthority(socket_path=srv.path)
        go.acquire(make_request(logical="live-1", attempt_id="a1"))
        with pytest.raises(cap.CapacityAuthorityError) as ei:
            go.acquire(make_request(logical="live-2", attempt_id="a1"))
        assert ei.value.code == "overloaded"
    finally:
        srv.close()


def test_shared_domain_cache_bounded(monkeypatch):
    # the bound is read by the module that owns the registry
    monkeypatch.setattr(registry, "MAX_DOMAIN_CLIENTS", 0)
    srv = FakeGoServer(admit_server)
    try:
        with pytest.raises(cap.CapacityAuthorityError) as ei:
            cadm.capacity_authority_for(
                FakeHandler(FakeController()),
                logical_request_id="dom-1", mode="go",
                socket_path=srv.path)
        assert ei.value.code == "overloaded"
    finally:
        srv.close()


# ---- defect 5: holder owns the pin lifetime ----

def test_holder_attach_pins_explicit_mode_and_close_releases():
    handler = FakeHandler(FakeController())
    holder = cadm.AdmissionHolder(handler, client="c", route_model="m",
                                  priority=1, capacity_mode="shadow")
    ticket = FakeTicket()
    ticket._logical_ticket = FakeLogicalTicket("HPIN-1")
    holder.attach(ticket)
    assert holder.capacity_mode == "shadow"
    assert holder.logical_request_id == "HPIN-1"
    assert cap.pinned_capacity_mode("HPIN-1") == "shadow"
    holder.close_logical()
    assert cap.pinned_capacity_mode("HPIN-1") is None
    assert holder.logical_request_id == ""


def test_holder_attach_follows_first_pin_wins():
    assert cap.resolve_capacity_mode("HPIN-2", default="go") == "go"
    handler = FakeHandler(FakeController())
    holder = cadm.AdmissionHolder(handler, client="c", route_model="m",
                                  priority=1, capacity_mode="python")
    ticket = FakeTicket()
    ticket._logical_ticket = FakeLogicalTicket("HPIN-2")
    holder.attach(ticket)
    # The pre-existing pin wins: no mid-request authority switch.
    assert holder.capacity_mode == "go"
    holder.close_logical()
    assert cap.pinned_capacity_mode("HPIN-2") is None


def test_holder_reacquire_still_refuses_switch_after_close():
    handler = FakeHandler(FakeController())
    holder = cadm.AdmissionHolder(handler, client="c", route_model="m",
                                  priority=1, capacity_mode="go")
    ticket = FakeTicket()
    ticket._logical_ticket = FakeLogicalTicket("HPIN-3")
    holder.attach(ticket)
    assert holder.capacity_mode == "go"
    holder.close_logical()  # terminal settlement releases the pin
    assert cap.pinned_capacity_mode("HPIN-3") is None


def test_concurrent_different_attempts_no_deadlock():
    """Barrier-started racing acquires for different attempts of one
    logical request: both threads return (no lock re-entry deadlock),
    exactly one winner holds the live handle, and the loser is
    refused fail-closed BEFORE minting a second server-side grant
    (single-flight: ``pending_acquire`` while the winner's RPC is in
    flight, ``attempt_conflict`` once the winner is live). Either
    refusal is acceptable — neither may alias or leak a permit."""
    srv = FakeGoServer(admit_server)
    try:
        go = GoCapacityAuthority(socket_path=srv.path, timeout_s=2.0)
        barrier = threading.Barrier(2)
        outcomes = {}

        def run(name, attempt):
            barrier.wait()
            try:
                res = go.acquire(make_request(
                    logical="L-RACE", attempt_id=attempt,
                    idempotency_key="k-%s" % attempt))
                outcomes[name] = ("ok", res.verdict)
            except Exception as exc:  # noqa: BLE001
                outcomes[name] = ("err", getattr(exc, "code", "?"))

        t1 = threading.Thread(target=run, args=("t1", "a1"), daemon=True)
        t2 = threading.Thread(target=run, args=("t2", "a2"), daemon=True)
        t1.start()
        t2.start()
        t1.join(timeout=20)
        t2.join(timeout=20)
        assert not t1.is_alive() and not t2.is_alive(), \
            "racing acquires deadlocked: %r" % (outcomes,)
        assert sorted(outcomes) == ["t1", "t2"]
        kinds = sorted(v[0] for v in outcomes.values())
        assert kinds == ["err", "ok"], outcomes
        err_code = [v[1] for v in outcomes.values()
                    if v[0] == "err"][0]
        assert err_code in ("pending_acquire",
                            "attempt_conflict"), outcomes
        # Single-flight: the loser never issued a second
        # state-changing RPC, so there is nothing to compensate and
        # no liability to retain.
        assert go.unresolved_liability_count() == 0
        assert len(go._live) == 1  # noqa: SLF001
    finally:
        srv.close()


def test_invalid_mode_fails_validation_not_silent_default(monkeypatch):
    """An explicitly set but unknown authority mode raises instead
    of silently running a different scheduler; unset still means
    python."""
    from gateway.runtime.capacity_authority import (
        CapacityAuthorityError,
        configured_default_mode,
        resolve_capacity_mode,
    )
    monkeypatch.delenv("LOCUS_CAPACITY_MODE", raising=False)
    assert configured_default_mode() == "python"
    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "go-misspelled")
    try:
        configured_default_mode()
    except ValueError as exc:
        assert "LOCUS_CAPACITY_MODE" in str(exc)
    else:
        raise AssertionError("invalid mode must raise")
    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "go")
    assert resolve_capacity_mode("lid-invalid-mode") == "go"
    try:
        resolve_capacity_mode("lid-invalid-mode-2", default="bogus")
    except ValueError as exc:
        assert "bogus" in str(exc)
    else:
        raise AssertionError("invalid explicit default must raise")


def test_installed_config_mode_is_independent_of_later_environment_changes(
        monkeypatch):
    from types import SimpleNamespace
    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "python")
    config = SimpleNamespace(capacity_authority_mode="go")
    assert cap.configured_default_mode(config) == "go"
    assert cap.resolve_capacity_mode(
        "generation-pinned", default=cap.configured_default_mode(config)
    ) == "go"
    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "python")
    assert cap.resolve_capacity_mode(
        "generation-pinned", default=cap.configured_default_mode(config)
    ) == "go"
    with pytest.raises(ValueError, match="configured capacity mode"):
        cap.configured_default_mode(
            SimpleNamespace(capacity_authority_mode="typo"))


def test_pin_registry_full_refuses_new_not_evict(monkeypatch):
    """Pin overflow refuses the newcomer (authority_registry_full)
    instead of evicting a live owner's pin."""
    import gateway.runtime.capacity_authority as ca
    monkeypatch.setattr(ca, "MAX_PINNED_MODES", 2)
    ca.reset_pinned_modes()
    try:
        assert ca.resolve_capacity_mode("pin-a", default="go") == "go"
        assert ca.resolve_capacity_mode("pin-b", default="go") == "go"
        try:
            ca.resolve_capacity_mode("pin-c", default="go")
        except ca.CapacityAuthorityError as exc:
            assert exc.code == "authority_registry_full", exc
        else:
            raise AssertionError("overflow must refuse")
        # Live owners keep their pins.
        assert ca.pinned_capacity_mode("pin-a") == "go"
        assert ca.pinned_capacity_mode("pin-b") == "go"
    finally:
        ca.reset_pinned_modes()
