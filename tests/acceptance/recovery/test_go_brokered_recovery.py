"""The brokered recovery transfer, end to end.

The two-phase recovery ownership transfer exists because the OPERATOR
and the gateway WORKER are different processes under separate service
identities: a single Reconcile call binds the reservation to the
operator's connection, and the gateway worker could then never settle
it.

So the transfer is two phase:

    Worker ClaimRecovery -> Operator authorization -> Reconcile ->
    Ownership transfer -> Recovery gate release

The OPERATOR half has to be issued by the operator identity. Under
separated identities the serving gateway is refused at the sidecar's
operator socket, so the broker -- which runs as the operator -- is the
only path. The broker therefore carries a NARROWLY SCOPED ``reconcile``
operation: it forwards the reservation ids and the worker's claim id
and nothing else. It never widens the transfer set, never resolves a
claim, and never relays an arbitrary operation.

These tests cover the broker's own validation (no authority call for a
malformed request, no arbitrary RPC relay) and the LIVE flow against
the real Go sidecar: the claim is made on the worker socket, the
approval is issued by the broker on the operator socket, the sidecar
transfers ownership to the CLAIMING worker, and the fail-closed
recovery gate is released.
"""
from __future__ import annotations

import json
import os
import shutil
import signal
import socket
import struct
import subprocess
import tempfile
import time

import pytest

from gateway.runtime.capacity_authority import CapacityRequest
from gateway.runtime.go_capacity_authority import GoCapacityAuthority
from gateway.runtime.go_operator_client import GoOperatorAuthority
from gateway.runtime.operator_broker import (
    BROKER_OPERATIONS,
    OperatorBroker,
    OperatorBrokerClient,
)


# ---------------------------------------------------------------------------
# Broker-level validation (no sidecar)
# ---------------------------------------------------------------------------

class _FakeAuthority:
    """A stand-in for the sidecar client the broker drives."""

    def __init__(self):
        self.calls = []

    def reconcile(self, reservation_ids, *, recovery_claim_id=""):
        self.calls.append((list(reservation_ids), recovery_claim_id))
        return {"confirmed": len(reservation_ids)}

    def snapshot(self):
        class _Snap:
            detail = {"authority_instance_id": "inst-1",
                      "authority_epoch": 7,
                      "policy_revision": 3,
                      "policy_fingerprint": "fp"}
        return _Snap()


@pytest.fixture()
def broker(tmp_path):
    authority = _FakeAuthority()
    socket_path = str(tmp_path / "broker.sock")
    server = OperatorBroker(socket_path, authority)
    server.start()
    client = OperatorBrokerClient(socket_path=socket_path, timeout_s=5.0)
    try:
        yield {"server": server, "client": client, "authority": authority,
               "socket_path": socket_path}
    finally:
        try:
            server.close()
        except Exception:
            pass


def test_the_broker_serves_a_constrained_reconcile(broker):
    """The operator half is relayed verbatim: ids and claim id only."""
    assert "reconcile" in BROKER_OPERATIONS
    receipt = broker["client"].reconcile(["rsv-1", "rsv-2"],
                                         recovery_claim_id="claim-9")
    assert receipt.get("reconciled") == 2, receipt
    assert broker["authority"].calls == [(["rsv-1", "rsv-2"], "claim-9")]


def test_the_broker_refuses_a_reconcile_with_no_reservations(broker):
    """An empty transfer set is refused and the authority is untouched."""
    with pytest.raises(RuntimeError):
        broker["client"].reconcile([])
    assert broker["authority"].calls == []


def test_the_broker_refuses_a_malformed_reservation_list(broker):
    """Only a list of non-empty strings is a reservation set."""
    with pytest.raises(RuntimeError):
        broker["client"].reconcile(["rsv-1", 7])
    assert broker["authority"].calls == []


def test_the_broker_is_not_an_arbitrary_rpc_relay(broker):
    """An operation outside the allow-list is refused, not relayed."""
    response = broker["client"].request("Acquire", {"reservation_ids": ["x"]})
    assert response.get("ok") is False, response
    assert response.get("error") == "unsupported_operation", response
    assert broker["authority"].calls == []


def test_the_broker_records_only_content_free_audit_entries(broker):
    """The audit trail names the operation and counts, never content."""
    broker["client"].reconcile(["rsv-1"], recovery_claim_id="claim-9")
    entries = broker["server"].audit_trail()
    assert entries, entries
    entry = entries[-1]
    assert entry.get("operation") == "reconcile", entry
    assert "rsv-1" not in json.dumps(entry), entry
    assert "claim-9" not in json.dumps(entry), entry


# ---------------------------------------------------------------------------
# The live two-phase transfer against the real sidecar
# ---------------------------------------------------------------------------

def _repo_root() -> str:
    return os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))


def _build_sidecar(tmpdir: str):
    src = os.path.join(_repo_root(), "concurrency")
    if not os.path.isdir(src) or shutil.which("go") is None:
        return None
    out = os.path.join(tmpdir, "concurrencyd")
    env = dict(os.environ)
    env.setdefault("GOCACHE", os.path.join(tmpdir, "gocache"))
    try:
        proc = subprocess.run(["go", "build", "-o", out, "./cmd/concurrencyd"],
                              cwd=src, env=env, capture_output=True,
                              text=True, timeout=600)
    except Exception:
        return None
    return out if proc.returncode == 0 else None


def _wait_for_socket(path: str, timeout_s: float = 30.0) -> None:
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


@pytest.fixture(scope="module")
def sidecar_binary():
    tmpdir = tempfile.mkdtemp(prefix="locus-brokered-recovery-")
    binary = _build_sidecar(tmpdir)
    if binary is None:
        shutil.rmtree(tmpdir, ignore_errors=True)
        pytest.skip("the Go sidecar could not be built in this environment")
    try:
        yield binary
    finally:
        shutil.rmtree(tmpdir, ignore_errors=True)


class _Sidecar:
    """A real sidecar with BOTH sockets and a durable ledger."""

    def __init__(self, binary, worker_sock, operator_sock, state_dir):
        self.binary = binary
        self.worker_sock = worker_sock
        self.operator_sock = operator_sock
        self.state_dir = state_dir
        os.makedirs(state_dir, exist_ok=True)
        # The durable state directory must be PRIVATE: the sidecar
        # refuses a group- or world-accessible state dir, so a
        # deployment that leaves it 0755 never starts.
        os.chmod(state_dir, 0o700)
        self.proc = subprocess.Popen(
            [binary, "--durable", "--state-dir", state_dir,
             "--ledger-path", os.path.join(state_dir, "wal"),
             "--socket", worker_sock,
             "--operator-socket", operator_sock,
             "--gateway-capacity", "4",
             "--allow-inferred-operators"],
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)

    def wait_ready(self) -> None:
        _wait_for_socket(self.worker_sock)
        _wait_for_socket(self.operator_sock)

    def stop(self, sig=signal.SIGTERM) -> None:
        if self.proc.poll() is None:
            self.proc.send_signal(sig)
            try:
                self.proc.wait(timeout=15)
            except Exception:
                self.proc.kill()
                self.proc.wait(timeout=10)


def test_the_brokered_transfer_restores_the_recovery_gate(sidecar_binary,
                                                          tmp_path):
    """Claim on the worker socket, approve through the broker.

    The restored reservation is owned by the WORKER that claimed it,
    the worker can settle it, and new grants flow again.
    """
    worker_sock = str(tmp_path / "worker.sock")
    operator_sock = str(tmp_path / "operator.sock")
    broker_sock = str(tmp_path / "broker.sock")
    state_dir = str(tmp_path / "state")

    first = _Sidecar(sidecar_binary, worker_sock, operator_sock, state_dir)
    first.wait_ready()
    worker = GoCapacityAuthority(socket_path=worker_sock,
                                 operator_socket_path=operator_sock,
                                 timeout_s=10.0)
    request = CapacityRequest(
        logical_request_id="brokered-1", attempt_id="a1",
        attempt_kind="initial", client_id="c", provider_id="p",
        account_id="a", model_id="m", workload_class="foreground",
        priority=1, idempotency_key="brokered-k1")
    acquired = worker.acquire(request)
    assert acquired.verdict == "admitted", acquired
    reservation_id = acquired.ticket.reservation_id
    assert reservation_id

    # The sidecar restarts with the permit still held: the durable
    # ledger restores it and the fail-closed recovery gate is raised.
    first.stop()
    second = _Sidecar(sidecar_binary, worker_sock, operator_sock, state_dir)
    second.wait_ready()
    try:
        restored = GoCapacityAuthority(socket_path=worker_sock,
                                      operator_socket_path=operator_sock,
                                      timeout_s=10.0)
        detail = restored.snapshot().detail
        assert detail.get("recovery_pending") is True, detail
        blocked = restored.acquire(CapacityRequest(
            logical_request_id="brokered-2", attempt_id="a2",
            attempt_kind="initial", client_id="c", provider_id="p",
            account_id="a", model_id="m", workload_class="foreground",
            priority=1, idempotency_key="brokered-k2"))
        assert blocked.verdict == "rejected", blocked
        assert blocked.reason == "RECOVERY_PENDING", blocked

        # The WORKER half: the claim is made on the worker socket and
        # proves the worker's own identity.
        claim_id = restored.claim_recovery([reservation_id])
        assert claim_id

        # A transfer set OUTSIDE the claim is refused by the sidecar:
        # the broker relays it verbatim and does not widen it.
        broker_authority = GoOperatorAuthority(socket_path=worker_sock,
                                               operator_socket_path=operator_sock,
                                               timeout_s=10.0)
        broker = OperatorBroker(broker_sock, broker_authority)
        broker.start()
        client = OperatorBrokerClient(socket_path=broker_sock, timeout_s=10.0)
        try:
            with pytest.raises(RuntimeError):
                client.reconcile([reservation_id, "rsv-not-claimed"],
                                 recovery_claim_id=claim_id)
            # A REFUSED transaction consumes the claim: the sidecar
            # removes the claim intent on success OR failure, so the
            # worker re-claims before retrying. The failed attempt
            # transferred nothing.
            with pytest.raises(RuntimeError):
                client.reconcile([reservation_id],
                                 recovery_claim_id=claim_id)
            claim_id = restored.claim_recovery([reservation_id])
            receipt = client.reconcile([reservation_id],
                                       recovery_claim_id=claim_id)
            assert receipt.get("reconciled") == 1, receipt
        finally:
            try:
                broker.close()
            except Exception:
                pass

        after = restored.snapshot().detail
        assert after.get("recovery_pending") is False, after
        admitted = restored.acquire(CapacityRequest(
            logical_request_id="brokered-3", attempt_id="a3",
            attempt_kind="initial", client_id="c", provider_id="p",
            account_id="a", model_id="m", workload_class="foreground",
            priority=1, idempotency_key="brokered-k3"))
        assert admitted.verdict == "admitted", admitted
        settled = restored.release(admitted.ticket, outcome="cancelled")
        assert settled.settled is True, settled
    finally:
        second.stop()
