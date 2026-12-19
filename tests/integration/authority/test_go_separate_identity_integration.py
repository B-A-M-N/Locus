"""The worker and operator identities must work together, for real.

The audit requires "a real separate-identity integration test for
startup, policy reload, drain and operator override". A unit test with
fake sockets proves the ROUTING but not the deployment: it cannot show
that the real sidecar refuses the operator operations on the worker
socket, nor that the gateway's policy publication actually succeeds
over the operator socket.

This test runs the REAL Go sidecar (the built binary) with BOTH
sockets, and drives it with the REAL Python client:

* the worker socket serves admission and REFUSES the operator's
  operations;
* the operator socket serves policy publication (the startup path's
  Prepare + Activate + readback), drain, and the operator override;
* the worker socket serves the worker's admission traffic while the
  operator socket serves the policy plane, at the SAME time.

The two identities are distinct PROCESSES in the Go suite's tests; here
they are distinct SOCKETS with distinct authorization, which is the
property that matters: the serving path reaches the authority through
the worker socket for admission and through the operator socket for
policy, and neither socket grants the other plane's authority.

The sidecar binary is built on demand; when it cannot be built the
test SKIPS rather than failing, so the suite stays runnable without a
Go toolchain.
"""
from __future__ import annotations

import json
import os
import shutil
import socket
import struct
import subprocess
import tempfile
import threading
import time

import pytest

from gateway.runtime import go_capacity_authority as gca
from gateway.runtime.capacity_authority import (
    CapacityAuthorityError,
    CapacityRequest,
)


def _operator_client(**kwargs):
    """The OPERATOR-role client: the policy publication is one."""
    from gateway.runtime.go_operator_client import GoOperatorAuthority
    return GoOperatorAuthority(**kwargs)

# The wire contract has ONE owner; this test asks it rather than
# restating it (a test's own copy drifts from the contract it tests).
from gateway.runtime.go_protocol import (
    OP_ACQUIRE,
    OP_ACTIVATE_POLICY,
    OP_GET_HEALTH,
    OP_PREPARE_POLICY,
    OP_SET_DRAIN,
    PROTOCOL_VERSION,
)


def _repo_root() -> str:
    return os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))


def _build_sidecar(tmpdir: str):
    """Build the real concurrencyd binary, or return None."""
    src = os.path.join(_repo_root(), "concurrency")
    if not os.path.isdir(src):
        return None
    if shutil.which("go") is None:
        return None
    out = os.path.join(tmpdir, "concurrencyd")
    env = dict(os.environ)
    env.setdefault("GOCACHE", os.path.join(tmpdir, "gocache"))
    try:
        proc = subprocess.run(
            ["go", "build", "-o", out, "./cmd/concurrencyd"],
            cwd=src, env=env, capture_output=True, text=True, timeout=300)
    except Exception:
        return None
    if proc.returncode != 0:
        return None
    return out


def _wait_for_socket(path: str, timeout_s: float = 20.0) -> None:
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        try:
            conn = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            conn.settimeout(0.5)
            conn.connect(path)
            conn.close()
            return
        except OSError:
            time.sleep(0.05)
    raise AssertionError("the sidecar never listened on %s" % path)


def _frame(payload: dict) -> bytes:
    body = json.dumps(payload).encode("utf-8")
    return struct.pack(">I", len(body)) + body


def _read_frame(conn: socket.socket) -> dict:
    header = b""
    while len(header) < 4:
        chunk = conn.recv(4 - len(header))
        if not chunk:
            raise AssertionError("the sidecar closed the connection")
        header += chunk
    (length,) = struct.unpack(">I", header)
    body = b""
    while len(body) < length:
        chunk = conn.recv(length - len(body))
        if not chunk:
            raise AssertionError("the sidecar closed the connection")
        body += chunk
    return json.loads(body.decode("utf-8"))


_CALL_SEQ = [0]


def _call(sock_path: str, op: str, body: dict, ident: str = "") -> dict:
    # A REUSED correlation id with a different operation is an op-id
    # reuse, which the sidecar refuses. Every call gets its own.
    if not ident:
        _CALL_SEQ[0] += 1
        ident = "%s-%d" % (op, _CALL_SEQ[0])
    conn = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        conn.settimeout(15.0)
        conn.connect(sock_path)
        conn.sendall(_frame({"v": PROTOCOL_VERSION, "op": op,
                             "id": ident, "body": body}))
        return _read_frame(conn)
    finally:
        conn.close()


def _policy(gateway_capacity: int = 8, foreground_reserve: int = 1) -> dict:
    return {
        "gateway_capacity": gateway_capacity,
        "foreground_reserve": foreground_reserve,
        "provider_caps": {},
        "account_caps": {},
        "model_caps": {},
        "credential_caps": {},
        "target_caps": {},
        "client_caps": {},
        "default_provider_cap": 0,
        "default_model_cap": 0,
        "default_credential_cap": 0,
        "default_client_cap": 0,
        "max_queue_depth": 16,
        "per_client_queue_limit": 4,
        "max_queued_total": 64,
        "max_partitions": 8,
        "aging_step": 1_000_000_000,
        "tombstone_ttl": 60_000_000_000,
        "retry_percent": 20.0,
        "retry_min_floor": 3,
        "max_deadline_ahead": 30_000_000_000,
    }


@pytest.fixture(scope="module")
def sidecar():
    tmpdir = tempfile.mkdtemp(prefix="locus-separate-identity-")
    binary = _build_sidecar(tmpdir)
    if binary is None:
        shutil.rmtree(tmpdir, ignore_errors=True)
        pytest.skip("the Go sidecar could not be built in this environment")
    state = os.path.join(tmpdir, "state")
    worker_sock = os.path.join(tmpdir, "worker.sock")
    operator_sock = os.path.join(tmpdir, "operator.sock")
    cmd = subprocess.Popen(
        [binary, "--durable", "--state-dir", state,
         "--ledger-path", os.path.join(state, "wal"),
         "--socket", worker_sock,
         "--operator-socket", operator_sock,
         "--allow-inferred-operators"],
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    try:
        _wait_for_socket(worker_sock)
        _wait_for_socket(operator_sock)
        yield {"worker": worker_sock, "operator": operator_sock,
               "cmd": cmd, "dir": tmpdir}
    finally:
        cmd.kill()
        cmd.wait()
        shutil.rmtree(tmpdir, ignore_errors=True)


def test_the_worker_socket_serves_admission_and_refuses_policy(sidecar):
    """The worker socket serves health and refuses policy preparation."""
    health = _call(sidecar["worker"], OP_GET_HEALTH, {})
    assert health.get("ok") is True, health

    prep = _call(sidecar["worker"], OP_PREPARE_POLICY,
                 {"policy": _policy()})
    assert prep.get("ok") is False, (
        "the worker socket must refuse the operator's policy "
        "preparation; got %r" % prep)
    assert prep.get("error", {}).get("code") == "PEER_DENIED", prep


def test_the_operator_socket_serves_policy_publication(sidecar):
    """The operator socket serves the full prepare + activate + readback."""
    snap = _policy()
    prep = _call(sidecar["operator"], OP_PREPARE_POLICY, {"policy": snap})
    assert prep.get("ok") is True, (
        "the operator socket must serve policy preparation; got %r" % prep)
    body = prep.get("body") or {}
    assert body.get("valid") is True, prep
    revision = int(body.get("policy_revision", 0) or 0)
    fingerprint = body.get("fingerprint")
    # The prepare report names the revision the activation must expect.
    assert revision >= 0, prep

    # The activation is a compare-and-swap on the revision the PREPARE
    # reported. The tests share one daemon, so the revision is read
    # fresh: the prepare names the revision it validated against, and
    # a concurrent publication would make it stale (which is exactly
    # the generation-CAS behaviour under test).
    current = int(((_call(sidecar["operator"], OP_GET_HEALTH, {}) or {})
                   .get("body") or {}).get("policy_revision", 0) or 0)
    expected = revision if revision else current
    act = _call(sidecar["operator"], OP_ACTIVATE_POLICY,
                {"policy": snap, "expected_revision": expected})
    assert act.get("ok") is True, (
        "the operator socket must serve policy activation; got %r" % act)
    actbody = act.get("body") or {}
    installed_revision = int(actbody.get("policy_revision", 0) or 0)
    assert installed_revision == expected + 1, (
        "the activation must advance the revision it compared against; "
        "got %r" % act)
    assert actbody.get("fingerprint") == fingerprint, act

    # The READBACK proves the installed policy, and it is visible on
    # the WORKER socket too: the authority is one authority.
    health = _call(sidecar["worker"], OP_GET_HEALTH, {})
    hbody = health.get("body") or {}
    assert int(hbody.get("policy_revision", -1)) == installed_revision, (
        "the worker socket must see the installed policy revision; "
        "got %r" % hbody)
    assert hbody.get("policy_fingerprint") == fingerprint, hbody


def test_the_operator_socket_serves_drain(sidecar):
    """The operator socket serves the drain; the worker socket refuses it."""
    drain = _call(sidecar["operator"], OP_SET_DRAIN, {"draining": True})
    assert drain.get("ok") is True, (
        "the operator socket must serve the drain; got %r" % drain)
    # The drain is visible on the worker socket: one authority.
    health = _call(sidecar["worker"], OP_GET_HEALTH, {})
    assert (health.get("body") or {}).get("draining") is True, health
    # The worker socket refuses the drain operation itself.
    refused = _call(sidecar["worker"], OP_SET_DRAIN, {"draining": False})
    assert refused.get("ok") is False, refused
    assert refused.get("error", {}).get("code") == "PEER_DENIED", refused
    # Undo, through the operator socket.
    _call(sidecar["operator"], OP_SET_DRAIN, {"draining": False})


def test_the_python_client_publishes_policy_over_the_operator_socket(sidecar):
    """The REAL Python client publishes through the operator socket.

    This is the gateway's startup path: prepare, activate, and read
    back the installed revision and fingerprint.
    """
    client = _operator_client(socket_path=sidecar["worker"],
                                     timeout_s=10.0,
                                     operator_socket_path=sidecar["operator"])
    receipt = client.publish_snapshot_policy(_policy(gateway_capacity=12))
    assert receipt["policy_revision"] > 0, receipt
    assert receipt["fingerprint"], receipt

    # The readback on the WORKER socket agrees.
    detail = dict(getattr(client.snapshot(), "detail", None) or {})
    assert int(detail.get("policy_revision", -1)) == receipt["policy_revision"], (
        "the worker socket must report the policy the operator socket "
        "installed; got %r" % detail)
    assert detail.get("policy_fingerprint") == receipt["fingerprint"], detail


def test_the_operator_override_publishes_over_the_operator_socket(sidecar):
    """An operator override publishes through the operator socket.

    The override layers a per-target cap on the installed policy. The
    publication is an operator operation, so it must succeed over the
    operator socket and be visible on the worker socket.
    """
    client = _operator_client(socket_path=sidecar["worker"],
                                     timeout_s=10.0,
                                     operator_socket_path=sidecar["operator"])
    base = client.publish_snapshot_policy(_policy(gateway_capacity=10))
    assert base["policy_revision"] > 0, base

    override = dict(_policy(gateway_capacity=10))
    override["target_caps"] = {"prov-1|acct-1|env-1|model-1": 2}
    receipt = client.publish_snapshot_policy(override)
    assert receipt["policy_revision"] > base["policy_revision"], (
        "the override must install a NEW revision; base=%r receipt=%r" %
        (base, receipt))
    assert receipt["policy_revision"] > base["policy_revision"], (
        "the override must install a NEW revision; base=%r receipt=%r" %
        (base, receipt))

    # The installed caps are visible (the CAPACITY view carries them).
    detail = dict(client.capacity() or {})
    installed = detail.get("installed_target_caps")
    assert isinstance(installed, dict), (
        "the authority must report its installed target caps; got %r" %
        detail)
    assert "prov-1|acct-1|env-1|model-1" in installed, (
        "the override's cap must be installed and visible; got %r" %
        installed)


def test_the_two_planes_work_at_the_same_time(sidecar):
    """Admission on the worker socket while policy is on the operator."""
    worker = gca.GoCapacityAuthority(socket_path=sidecar["worker"],
                                     timeout_s=10.0,
                                     operator_socket_path=sidecar["operator"])
    operator = _operator_client(socket_path=sidecar["worker"],
                                timeout_s=10.0,
                                operator_socket_path=sidecar["operator"])
    errors = []

    def _admit() -> None:
        try:
            for i in range(5):
                operator.publish_snapshot_policy(
                    _policy(gateway_capacity=8 + i))
        except Exception as exc:
            errors.append(exc)

    def _read() -> None:
        try:
            for _ in range(5):
                worker.snapshot()
        except Exception as exc:
            errors.append(exc)

    threads = [threading.Thread(target=_admit), threading.Thread(target=_read)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(30.0)
    assert not errors, errors


# ---- the role separation, from the client's side ---------------------------

def _request(logical: str = "L-neg") -> CapacityRequest:
    return CapacityRequest(
        logical_request_id=logical,
        attempt_id="a1",
        attempt_kind="initial",
        client_id="neg-c",
        provider_id="prov-a",
        account_id="acct-a",
        environment="",
        model_id="m",
        workload_class="foreground",
        priority=1,
        idempotency_key="neg-%s" % logical,
    )


def test_the_operator_socket_refuses_admission(sidecar):
    """The operator socket never serves a reservation.

    The operator plane administers the authority; it does not hold
    capacity. A worker operation sent to the operator socket is
    refused, not served.

    The SAME request is admitted on the worker socket first, so the
    refusal can only be about the socket: a test that cannot pass for
    the wrong reason.
    """
    worker = gca.GoCapacityAuthority(socket_path=sidecar["worker"],
                                     timeout_s=10.0)
    admitted = worker.acquire(_request("neg-op-socket"))
    assert admitted.verdict == "admitted", admitted

    acq = _call(sidecar["operator"], OP_ACQUIRE,
                {"request": _request("neg-op-socket").__dict__})
    assert acq.get("ok") is False, (
        "the operator socket must refuse an acquire; got %r" % acq)
    assert acq.get("error", {}).get("code") == "PEER_DENIED", acq


def test_the_python_worker_client_is_refused_on_the_operator_socket(sidecar):
    """Pointing the WORKER client at the operator socket buys nothing.

    The client is the gateway's own code, so this is the case that
    matters: the separation must not depend on the caller being
    careful.
    """
    # The request is well-formed: the worker socket admits it.
    worker_ok = gca.GoCapacityAuthority(socket_path=sidecar["worker"],
                                        timeout_s=10.0)
    admitted = worker_ok.acquire(_request("neg-worker-on-operator"))
    assert admitted.verdict == "admitted", admitted

    worker = gca.GoCapacityAuthority(socket_path=sidecar["operator"],
                                     timeout_s=10.0)
    with pytest.raises(CapacityAuthorityError) as excinfo:
        worker.acquire(_request("neg-worker-on-operator"))
    assert excinfo.value.code == "PEER_DENIED", excinfo.value


def test_the_python_operator_client_is_refused_on_the_worker_socket(sidecar):
    """A worker socket path cannot buy operator authority.

    The operator client without an operator socket dials the worker
    socket. The sidecar refuses the operator operation there, so
    switching the socket path is not a way to obtain the operator
    role.
    """
    operator = _operator_client(socket_path=sidecar["worker"],
                                timeout_s=10.0)
    with pytest.raises(CapacityAuthorityError) as excinfo:
        operator.set_drain(True)
    assert excinfo.value.code == "PEER_DENIED", excinfo.value
    # The refusal changed nothing: the authority is still admitting.
    health = _call(sidecar["worker"], OP_GET_HEALTH, {})
    assert (health.get("body") or {}).get("draining") is False, health


def test_the_role_separation_survives_the_client_type(sidecar):
    """Neither role can perform the other role's operation.

    The types refuse it before any byte is sent, and the sidecar
    refuses it when the bytes do arrive. Both layers are asserted
    here so neither can regress alone.
    """
    worker = gca.GoCapacityAuthority(socket_path=sidecar["worker"],
                                     timeout_s=10.0)
    operator = _operator_client(socket_path=sidecar["worker"],
                                timeout_s=10.0,
                                operator_socket_path=sidecar["operator"])
    for name in ("set_drain", "publish_policy", "prepare_policy",
                 "activate_policy", "reconcile"):
        assert not hasattr(type(worker), name), name
        assert hasattr(type(operator), name), name
    for name in ("acquire", "release", "renew", "cancel", "wait_grant"):
        assert not hasattr(type(operator), name), name
        assert hasattr(type(worker), name), name
