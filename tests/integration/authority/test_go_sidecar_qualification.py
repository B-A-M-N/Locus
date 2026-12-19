"""Stage 3 -- isolated sidecar qualification against the REAL binary.

The activation plan's Stage 3 gate is "isolated sidecar qualification
(no live traffic)": start ``concurrencyd --durable`` on private paths
and prove the behaviours the deployment depends on. The Go unit tests
prove the engine; they cannot settle what the DEPLOYMENT asks, because
they drive the engine in-process.

Three gates, each run against the built binary and the REAL Python
client:

1. The IPC gate -- the daemon's own fail-closed starts. An unset
   identity configuration is refused BEFORE a socket is bound; an
   established authority whose ledger disappeared is refused instead of
   silently re-initialized over lost history; a second writer on the
   same state directory is refused; the private socket stays
   owner-only.

2. The restart gate -- a SIGKILL (not a clean shutdown) with a permit
   held. The permit must survive, the fail-closed recovery gate must
   be raised, new grants must be refused until an authenticated worker
   reconciles, the surviving permit must still be releasable by its
   owner, and the capacity must not be over-admitted.

3. The reconciliation gate -- the Python liability journal against the
   REAL authority. A liability is discharged only when the authority
   that issued the permit proves it is gone; after a restart the
   authority lifetime has changed, so the record must be PRESERVED,
   never silently dropped.

Everything runs under a temporary directory on private paths: no unit
is installed, no service account is provisioned, no live traffic is
sent, and nothing outside the temporary directory is touched.
"""
from __future__ import annotations

import os
import shutil
import signal
import socket
import subprocess
import tempfile
import time
from typing import List, Optional, Tuple

import pytest

from gateway.runtime import capacity_registry
from gateway.runtime import go_capacity_authority as gca
from gateway.runtime.capacity_authority import CapacityRequest
from gateway.runtime.go_capacity_client import GoCapacityAuthority
from gateway.runtime.go_operator_client import GoOperatorAuthority


# ---------------------------------------------------------------------------
# Harness
# ---------------------------------------------------------------------------

def _repo_root() -> str:
    return os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))


def _build_sidecar(tmpdir: str) -> Optional[str]:
    """Build the real concurrencyd binary, or return None."""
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


class _Sidecar:
    """A real sidecar with a durable ledger and BOTH sockets."""

    def __init__(self, binary: str, worker_sock: str, operator_sock: str,
                 state_dir: str, gateway_capacity: int = 4,
                 extra_args: Tuple[str, ...] = ()) -> None:
        self.binary = binary
        self.worker_sock = worker_sock
        self.operator_sock = operator_sock
        self.state_dir = state_dir
        os.makedirs(state_dir, exist_ok=True)
        # The durable state directory must be PRIVATE: the sidecar
        # refuses a group- or world-accessible state directory, so a
        # deployment that leaves it 0755 never starts.
        os.chmod(state_dir, 0o700)
        self.args = [binary, "--durable", "--state-dir", state_dir,
                     "--ledger-path", os.path.join(state_dir, "wal"),
                     "--socket", worker_sock,
                     "--operator-socket", operator_sock,
                     "--gateway-capacity", str(gateway_capacity),
                     "--allow-inferred-operators"]
        self.args.extend(extra_args)
        self.proc: Optional[subprocess.Popen] = None

    def start(self) -> None:
        self.proc = subprocess.Popen(
            self.args, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            text=True)
        _wait_for_socket(self.worker_sock)
        _wait_for_socket(self.operator_sock)

    def stop(self, sig=signal.SIGTERM) -> None:
        if self.proc is None or self.proc.poll() is not None:
            return
        self.proc.send_signal(sig)
        try:
            self.proc.wait(timeout=15)
        except Exception:
            self.proc.kill()
            self.proc.wait(timeout=10)

    def output(self) -> str:
        """What the daemon printed, for a refusal that must be explained."""
        if self.proc is None:
            return ""
        try:
            return self.proc.stdout.read() or ""
        except Exception:
            return ""


def _run_to_completion(binary: str, args: List[str],
                       timeout_s: float = 30.0) -> Tuple[int, str]:
    """Run the daemon until it exits; return (returncode, output)."""
    proc = subprocess.run([binary] + list(args), capture_output=True,
                          text=True, timeout=timeout_s)
    return proc.returncode, (proc.stdout or "") + (proc.stderr or "")


def _request(logical: str, attempt: str, key: str) -> CapacityRequest:
    return CapacityRequest(
        logical_request_id=logical, attempt_id=attempt,
        attempt_kind="initial", client_id="c", provider_id="p",
        account_id="a", model_id="m", workload_class="foreground",
        priority=1, idempotency_key=key)


@pytest.fixture(scope="module")
def sidecar_binary():
    tmpdir = tempfile.mkdtemp(prefix="locus-sidecar-qualification-")
    binary = _build_sidecar(tmpdir)
    if binary is None:
        shutil.rmtree(tmpdir, ignore_errors=True)
        pytest.skip("the Go sidecar could not be built in this environment")
    try:
        yield binary
    finally:
        shutil.rmtree(tmpdir, ignore_errors=True)


@pytest.fixture()
def registry_reset():
    """The shared client registry must not leak across the gates."""
    capacity_registry.reset_shared_go_authorities()
    yield
    capacity_registry.reset_shared_go_authorities()


# ---------------------------------------------------------------------------
# Gate 1 -- the isolated IPC gate (no live traffic)
# ---------------------------------------------------------------------------

def test_the_daemon_refuses_an_unset_identity_configuration(
        sidecar_binary, tmp_path):
    """No identity policy means no socket.

    The deployment's identity drop-ins are UNSET by default, so the
    daemon must fail closed BEFORE it binds: a socket that exists
    without an authorization policy is a reachable authority with no
    owner policy.
    """
    sock = str(tmp_path / "worker.sock")
    op_sock = str(tmp_path / "operator.sock")
    state = str(tmp_path / "state")
    os.makedirs(state, exist_ok=True)
    os.chmod(state, 0o700)
    code, out = _run_to_completion(sidecar_binary, [
        "--durable", "--state-dir", state,
        "--ledger-path", os.path.join(state, "wal"),
        "--socket", sock, "--operator-socket", op_sock])
    assert code != 0, out
    assert "operator authorization policy is not explicit" in out, out
    # It refused BEFORE binding: no socket was created, so nothing can
    # connect to an authority with no authorization policy.
    assert not os.path.exists(sock), out
    assert not os.path.exists(op_sock), out


def test_an_established_authority_refuses_to_start_over_a_lost_ledger(
        sidecar_binary, tmp_path):
    """A missing ledger is LOSS, not a first install.

    The durable state directory carries an initialization marker. Once
    it exists, the authority has committed durable state, so a ledger
    that disappeared means the history was lost: the daemon must
    refuse rather than come up as a fresh authority that silently
    forgets every permit it ever granted.
    """
    sock = str(tmp_path / "worker.sock")
    op_sock = str(tmp_path / "operator.sock")
    state = str(tmp_path / "state")
    first = _Sidecar(sidecar_binary, sock, op_sock, state)
    first.start()
    first.stop()
    marker = os.path.join(state, ".concurrencyd.initialized")
    assert os.path.exists(marker), "the daemon must mark its durable state"
    ledger = os.path.join(state, "wal")
    assert os.path.exists(ledger), "the daemon must commit a ledger"
    os.remove(ledger)

    code, out = _run_to_completion(sidecar_binary, [
        "--durable", "--state-dir", state, "--ledger-path", ledger,
        "--socket", sock, "--operator-socket", op_sock,
        "--allow-inferred-operators"])
    assert code != 0, out
    assert "refusing to start a fresh authority over lost history" in out, out

    # The contrast the plan asks for: a FIRST install -- no marker, no
    # ledger -- is a normal start, not a failure.
    fresh_state = str(tmp_path / "fresh-state")
    fresh = _Sidecar(sidecar_binary, str(tmp_path / "fresh.sock"),
                     str(tmp_path / "fresh-op.sock"), fresh_state)
    fresh.start()
    try:
        assert os.path.exists(fresh.worker_sock), "the first install must serve"
    finally:
        fresh.stop()


def test_a_second_writer_on_the_same_state_directory_is_refused(
        sidecar_binary, tmp_path):
    """One writer per ledger: a second daemon is refused.

    Two daemons over one ledger would interleave two writers into one
    write-ahead log, and the replay could not be trusted.
    """
    sock = str(tmp_path / "worker.sock")
    op_sock = str(tmp_path / "operator.sock")
    state = str(tmp_path / "state")
    first = _Sidecar(sidecar_binary, sock, op_sock, state)
    first.start()
    try:
        code, out = _run_to_completion(sidecar_binary, [
            "--durable", "--state-dir", state,
            "--ledger-path", os.path.join(state, "wal"),
            "--socket", str(tmp_path / "second.sock"),
            "--operator-socket", str(tmp_path / "second-op.sock"),
            "--allow-inferred-operators"])
        assert code != 0, out
        assert "already holds the writer lock" in out, out
    finally:
        first.stop()


def test_the_private_socket_is_owner_only_and_the_group_is_opt_in(
        sidecar_binary, tmp_path):
    """The socket is 0600 unless a socket group is configured.

    The socket is the authority's only reachable surface, so its access
    policy is part of the deployment: owner-only by default, and the
    group is a REACHABILITY grant that never carries an operator role.
    """
    sock = str(tmp_path / "worker.sock")
    op_sock = str(tmp_path / "operator.sock")
    state = str(tmp_path / "state")
    sidecar = _Sidecar(sidecar_binary, sock, op_sock, state)
    sidecar.start()
    try:
        mode = os.stat(sock).st_mode & 0o777
        assert mode == 0o600, "the socket must be owner-only, got %04o" % mode
    finally:
        sidecar.stop()

    # A socket group is only a REACHABILITY grant: the group's members
    # must be able to traverse the socket's directory, or the grant is
    # unreachable in practice. The deployment's runtime directory is
    # per-service and group-traversable.
    run_dir = os.path.join(str(tmp_path), "run")
    os.makedirs(run_dir, exist_ok=True)
    os.chmod(run_dir, 0o750)
    group_sock = os.path.join(run_dir, "group.sock")
    group_op = os.path.join(run_dir, "group-op.sock")
    group_state = str(tmp_path / "group-state")
    grouped = _Sidecar(sidecar_binary, group_sock, group_op, group_state,
                       extra_args=("--socket-group", str(os.getgid())))
    grouped.start()
    try:
        mode = os.stat(group_sock).st_mode & 0o777
        assert mode == 0o660, (
            "a socket group must make the socket group-reachable, got %04o"
            % mode)
        assert os.stat(group_sock).st_gid == os.getgid()
    finally:
        grouped.stop()

    # And the grant must not be made when the group cannot reach it:
    # a socket nobody can open is not a working access policy.
    closed_dir = os.path.join(str(tmp_path), "closed")
    os.makedirs(closed_dir, exist_ok=True)
    os.chmod(closed_dir, 0o700)
    closed_state = str(tmp_path / "closed-state")
    os.makedirs(closed_state, exist_ok=True)
    os.chmod(closed_state, 0o700)
    code, out = _run_to_completion(sidecar_binary, [
        "--durable", "--state-dir", closed_state,
        "--ledger-path", os.path.join(closed_state, "wal"),
        "--socket", os.path.join(closed_dir, "w.sock"),
        "--operator-socket", os.path.join(closed_dir, "o.sock"),
        "--socket-group", str(os.getgid()),
        "--allow-inferred-operators"])
    assert code != 0, out
    assert "cannot traverse it" in out, out


# ---------------------------------------------------------------------------
# Gate 2 -- restart recovery (SIGKILL, not a clean shutdown)
# ---------------------------------------------------------------------------

def test_a_sigkill_keeps_the_permit_and_gates_new_grants(sidecar_binary, tmp_path, registry_reset):
    """A killed authority must not forget a permit it granted.

    A clean shutdown exports a snapshot; a SIGKILL does not, so the
    WAL is the only durable evidence. The permit must survive the
    kill, the fail-closed recovery gate must be raised, new grants
    must be refused until an authenticated worker reconciles, the
    surviving permit must still be releasable by its owner, and the
    capacity must not be over-admitted.
    """
    sock = str(tmp_path / "worker.sock")
    op_sock = str(tmp_path / "operator.sock")
    state = str(tmp_path / "state")
    # ONE slot: a second grant would be over-admission if the restored
    # permit were forgotten.
    sidecar = _Sidecar(sidecar_binary, sock, op_sock, state,
                        gateway_capacity=1,
                        extra_args=("--foreground-reserve", "0"))
    sidecar.start()
    worker = GoCapacityAuthority(socket_path=sock,
                                 operator_socket_path=op_sock,
                                 timeout_s=10.0)
    acquired = worker.acquire(_request("q-restart-1", "a1", "q-k1"))
    assert acquired.verdict == "admitted", acquired
    ticket = acquired.ticket
    reservation_id = ticket.reservation_id
    assert reservation_id
    epoch = ticket.epoch
    assert epoch

    # The hard kill: no clean shutdown, no snapshot export.
    sidecar.stop(signal.SIGKILL)
    assert sidecar.proc is not None and sidecar.proc.returncode != 0

    restarted = _Sidecar(sidecar_binary, sock, op_sock, state,
                         gateway_capacity=1,
                         extra_args=("--foreground-reserve", "0"))
    restarted.start()
    try:
        recovered = GoCapacityAuthority(socket_path=sock,
                                        operator_socket_path=op_sock,
                                        timeout_s=10.0)
        detail = recovered.snapshot().detail
        # The permit survived: the authority counts it as live.
        assert detail.get("recovery_pending") is True, detail
        assert int(detail.get("active", 0) or 0) == 1, detail
        assert int(recovered.capacity().get("gateway_active", 0) or 0) == 1

        # Fail-closed: no new grant while the gate is raised.
        blocked = recovered.acquire(_request("q-restart-2", "a2", "q-k2"))
        assert blocked.verdict == "rejected", blocked
        assert blocked.reason == "RECOVERY_PENDING", blocked

        # The worker's half: the claim proves the worker's own identity.
        claim_id = recovered.claim_recovery([reservation_id])
        assert claim_id, "the worker must be able to claim the permit"

        # The operator's half: the reconcile lowers the gate.
        operator = GoOperatorAuthority(socket_path=sock,
                                       operator_socket_path=op_sock,
                                       timeout_s=10.0)
        receipt = operator.reconcile([reservation_id],
                                     recovery_claim_id=claim_id)
        # The authority CONFIRMED the permit the worker still holds.
        # Nothing is auto-released: an unconfirmed permit stays held.
        assert int(receipt.get("confirmed", 0) or 0) == 1, receipt
        assert int(receipt.get("retained", 0) or 0) == 0, receipt
        assert int(receipt.get("uncertain", 0) or 0) == 0, receipt
        assert recovered.snapshot().detail.get("recovery_pending") is False

        # No over-admission: the recovered permit still holds the only
        # slot, so a new request is NOT granted. It may queue, but it
        # must not be admitted over the recovered permit.
        still_blocked = recovered.acquire(
            _request("q-restart-3", "a3", "q-k3"))
        assert still_blocked.verdict != "admitted", still_blocked
        assert still_blocked.reason == "CAPACITY_EXHAUSTED", still_blocked
        assert int(recovered.capacity().get("gateway_active", 0) or 0) == 1

        # The queued request is withdrawn while it is still queued: it
        # is ahead of the next request in the queue, so it would be the
        # one promoted when the permit below is released.
        cancelled = recovered.cancel(_request("q-restart-3", "a3", "q-k3"),
                                     queue_token=still_blocked.ticket.queue_token)
        assert cancelled is not None

        # The permit is the SAME permit: its epoch survived the kill,
        # so its owner can still settle it.
        assert ticket.epoch == epoch, "the granting epoch must survive"
        settled = recovered.release(ticket, outcome="succeeded")
        assert settled.settled is True, settled

        # And the freed capacity is grantable again.
        after = recovered.acquire(_request("q-restart-4", "a4", "q-k4"))
        assert after.verdict == "admitted", after
        assert recovered.release(after.ticket,
                                 outcome="succeeded").settled is True
    finally:
        restarted.stop()


# ---------------------------------------------------------------------------
# Gate 3 -- unresolved-liability reconciliation against the real binary
# ---------------------------------------------------------------------------

def _journal_env(monkeypatch, ledger_path: str) -> None:
    monkeypatch.setenv(gca.LIABILITY_LEDGER_ENV, ledger_path)


def test_a_liability_is_discharged_when_the_authority_proves_it_gone(sidecar_binary, tmp_path, monkeypatch, registry_reset):
    """The journal is reconciled against the REAL authority.

    A liability is discharged only when the authority that issued the
    permit proves the permit is gone. Here the permit really was
    released, the real sidecar says so, and the liability is
    discharged.
    """
    sock = str(tmp_path / "worker.sock")
    op_sock = str(tmp_path / "operator.sock")
    state = str(tmp_path / "state")
    ledger = str(tmp_path / "liabilities.jsonl")
    _journal_env(monkeypatch, ledger)

    sidecar = _Sidecar(sidecar_binary, sock, op_sock, state)
    sidecar.start()
    try:
        # The client is registered, so the handoff and the recovery
        # reach the SAME owner the record names.
        client = capacity_registry.shared_go_authority(socket_path=sock)
        request = _request("q-liability-1", "a1", "q-lk1")
        acquired = client.acquire(request)
        assert acquired.verdict == "admitted", acquired
        ticket = acquired.ticket

        # The settle's outcome is unknown to the client: it retains the
        # permit as an observable liability instead of dropping it.
        client._stash_unresolved(request, ticket, "settle_failed")
        assert client.unresolved_liability_count() == 1

        # The real handoff: the record is fsync'd to the durable
        # journal and only then cleared from the live client.
        moved = gca.transfer_shared_liabilities_to_recovery()
        assert moved == 1, moved
        assert client.unresolved_liability_count() == 0
        with open(ledger, "r", encoding="utf-8") as fh:
            written = fh.read()
        assert ticket.reservation_id in written, written

        # The permit is really settled on the authority.
        settled = client.release(ticket, outcome="succeeded")
        assert settled.settled is True, settled

        report = gca.recover_liabilities_from_ledger(authority=client)
        assert report["read"] == 1, report
        assert report["discharged"] == 1, report
        assert report["retained"] == 0, report
        assert report["durable_only"] == 0, report
    finally:
        sidecar.stop()


def test_a_liability_recorded_before_a_restart_is_preserved(
        sidecar_binary, tmp_path, monkeypatch, registry_reset):
    """A restart must not silently DROP a liability.

    After a restart the authority has a NEW lifetime, so it cannot
    answer for a permit the previous lifetime issued. The recovery
    must therefore PRESERVE the liability -- it stays visible and
    accountable -- instead of treating the new instance's answer as
    proof that the permit is gone.

    A recovery that discharged the record here would drop a permit that
    the authority is still holding: the slot would be free while the
    request is still running.
    """
    sock = str(tmp_path / "worker.sock")
    op_sock = str(tmp_path / "operator.sock")
    state = str(tmp_path / "state")
    ledger = str(tmp_path / "liabilities.jsonl")
    _journal_env(monkeypatch, ledger)

    sidecar = _Sidecar(sidecar_binary, sock, op_sock, state)
    sidecar.start()
    try:
        client = capacity_registry.shared_go_authority(socket_path=sock)
        request = _request("q-liability-2", "a1", "q-lk2")
        acquired = client.acquire(request)
        assert acquired.verdict == "admitted", acquired
        ticket = acquired.ticket
        client._stash_unresolved(request, ticket, "settle_failed")
        moved = gca.transfer_shared_liabilities_to_recovery()
        assert moved == 1, moved
        with open(ledger, "r", encoding="utf-8") as fh:
            written = fh.read()
        assert ticket.reservation_id in written, written
    finally:
        # The hard kill again: the permit survives in the WAL.
        sidecar.stop(signal.SIGKILL)

    restarted = _Sidecar(sidecar_binary, sock, op_sock, state)
    restarted.start()
    try:
        # The authority really still holds the permit.
        client = capacity_registry.shared_go_authority(socket_path=sock)
        detail = client.snapshot().detail
        assert int(detail.get("active", 0) or 0) == 1, detail
        assert int(client.capacity().get("gateway_active", 0) or 0) == 1

        report = gca.recover_liabilities_from_ledger(authority=client)
        assert report["read"] == 1, report
        assert report["discharged"] == 0, (
            "a new authority lifetime must not discharge a liability it "
            "cannot answer for; got %r" % report)
        # It is preserved: owned by a live client and still visible.
        assert report["retained"] == 1, report
        assert client.unresolved_liability_count() == 1
        snapshot = client.liability_snapshot()
        assert len(snapshot) == 1, snapshot
        preserved = snapshot[0]
        # The ORIGINAL permit identity, not a fresh one.
        assert preserved["reservation_id"] == ticket.reservation_id
        assert preserved["epoch"] == ticket.epoch
        # And the record is still in the durable journal.
        with open(ledger, "r", encoding="utf-8") as fh:
            assert ticket.reservation_id in fh.read()
    finally:
        restarted.stop()
