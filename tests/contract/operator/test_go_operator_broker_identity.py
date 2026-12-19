"""The operator publication must work under GENUINELY separate identities.

The sidecar authorizes the operator socket's peers by their NUMERIC
UNIX UID. Reaching the operator socket's PATH does not change the
caller's identity: a serving gateway running as the WORKER account is
still the worker UID, so the operator socket refuses its publication.

That refusal is correct. The gap was that the serving process had no
way to install its own capacity policy under the service identities the
deployment declares.

So the publication is BROKERED: a separate process runs under the
operator account, and only it calls PreparePolicy and ActivatePolicy.
The serving gateway submits a constrained request.

These tests run the REAL Go sidecar with BOTH sockets and REAL
distinct process identities:

* the WORKER process cannot publish (the operator socket refuses it);
* the OPERATOR process CAN publish;
* the BROKER, running under the operator identity, publishes on the
  serving gateway's behalf, and the gateway's own publication path
  (the composition seam) goes through the broker.

The distinct UIDs are produced with real user namespaces: a child
process is given a genuinely different numeric UID, so the daemon's
``SO_PEERCRED`` check sees a different identity -- not an inferred
one. The test SKIPS when the environment cannot provide distinct
identities, rather than passing vacuously.
"""
from __future__ import annotations

import ctypes
import json
import os
import shutil
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time

import pytest

from gateway.runtime import go_capacity_authority as gca


def _operator_client(**kwargs):
    """The OPERATOR-role client: the broker performs operator ops."""
    from gateway.runtime.go_operator_client import GoOperatorAuthority
    return GoOperatorAuthority(**kwargs)
from gateway.runtime import operator_broker as broker_mod

# The wire contract has ONE owner; this test asks it rather than
# restating it (a test's own copy drifts from the contract it tests).
from gateway.runtime.go_protocol import (
    OP_ACTIVATE_POLICY,
    OP_GET_HEALTH,
    OP_PREPARE_POLICY,
    OP_SET_DRAIN,
    PROTOCOL_VERSION,
)

_LIBC = ctypes.CDLL("libc.so.6", use_errno=True)
_CLONE_NEWUSER = 0x10000000


# ---- real distinct identities ------------------------------------------

def _subuid_range() -> tuple:
    """The first subordinate uid range of the current user."""
    uid = os.getuid()
    names = set()
    try:
        import pwd
        names.add(pwd.getpwuid(uid).pw_name)
    except Exception:
        pass
    try:
        with open("/etc/subuid") as fh:
            for line in fh:
                parts = line.strip().split(":")
                if len(parts) < 3:
                    continue
                try:
                    if int(parts[0]) == uid:
                        return int(parts[1]), int(parts[2])
                except ValueError:
                    pass
                if parts[0] in names:
                    return int(parts[1]), int(parts[2])
    except Exception:
        pass
    return (None, None)


def _probe_distinct_uid_capability() -> None:
    """Prove the FULL distinct-uid pipeline works in this environment.

    Spawns a child that unshares a user namespace, runs through the real
    newuidmap/newgidmap mapping, sets its ids, and writes a ready marker
    that only exists if setresuid(1,1,1) actually succeeded. Anything less
    than end-to-end success raises, so callers skip instead of failing the
    deployment-topology assertions downstream.
    """
    workdir = tempfile.mkdtemp(prefix="locus-uid-probe-")
    os.chmod(workdir, 0o777)
    marker = os.path.join(workdir, "ready")
    # Reuse the real spawn path, then wait for the child to exit cleanly:
    # a child that cannot setresuid under the mapping exits non-zero.
    pid, _peer = _spawn_distinct_uid(
        [sys.executable, "-c",
         "import os, sys, time\n"
         "assert os.getuid() == 1, os.getuid()\n"
         "open(sys.argv[1], 'w').write('ok')\n"
         "time.sleep(2)\n",
         marker])
    deadline = time.time() + 20.0
    while time.time() < deadline and not os.path.exists(marker):
        time.sleep(0.05)
    try:
        os.kill(pid, 9)
    except OSError:
        pass
    try:
        os.waitpid(pid, 0)
    except OSError:
        pass
    if not os.path.exists(marker):
        raise RuntimeError("mapped-uid child never ran")
    shutil.rmtree(workdir, ignore_errors=True)


def _spawn_distinct_uid(argv, env=None, primary_group_is_parent=False):
    """Run ``argv`` in a child whose SO_PEERCRED UID is genuinely distinct.
    The child unshares a user namespace; the parent maps the parent's
    uid to 0 and a subordinate uid to 1 inside it; the child then
    becomes uid 1. The daemon, in the initial namespace, observes the
    subordinate uid -- a different numeric identity, in a real separate
    process.

    ``primary_group_is_parent`` reproduces the DEPLOYED topology of
    the broker: in the deployment the broker's PRIMARY group IS the
    access group (``locus-operator``'s primary group is
    ``locus-gateway``), so the broker may set the socket's group to
    it, and the serving gateway -- a member of that same group -- can
    reach the socket. With the flag, the child's primary group inside
    the namespace maps to the parent's group outside, and the
    subordinate gid is mapped to the unused namespace id.

    Returns (pid, peer_uid). Raises RuntimeError when the environment
    cannot provide one.
    """
    sub_start, _count = _subuid_range()
    if sub_start is None:
        raise RuntimeError("no subordinate uid range is configured")
    ready_r, ready_w = os.pipe()
    go_r, go_w = os.pipe()
    pid = os.fork()
    if pid == 0:  # pragma: no cover - child process
        os.close(ready_r)
        os.close(go_w)
        try:
            if _LIBC.unshare(_CLONE_NEWUSER) != 0:
                os._exit(3)
        except Exception:
            os._exit(3)
        os.write(ready_w, b"OK")
        os.close(ready_w)
        if os.read(go_r, 1) != b"G":
            os._exit(8)
        os.close(go_r)
        if _LIBC.setresgid(1, 1, 1) != 0:
            os._exit(6)
        if _LIBC.setresuid(1, 1, 1) != 0:
            os._exit(5)
        try:
            os.execvpe(argv[0], argv,
                        env if env is not None else os.environ)
        except Exception:
            os._exit(7)
    os.close(ready_w)
    os.close(go_r)
    msg = os.read(ready_r, 4)
    os.close(ready_r)
    if msg != b"OK":
        try:
            os.waitpid(pid, 0)
        except OSError:
            pass
        raise RuntimeError("could not create a distinct-uid child")
    try:
        with open("/proc/%d/setgroups" % pid, "w") as fh:
            fh.write("deny")
    except Exception:
        pass
    uid = os.getuid()
    gid = os.getgid()
    subprocess.run(["newuidmap", str(pid), "0", str(uid), "1",
                    "1", str(sub_start), "1"], check=True)
    if primary_group_is_parent:
        # Namespace gid 1 is the child's PRIMARY group and maps to the
        # parent's group outside; namespace gid 0 takes the
        # subordinate gid, which nothing in the test uses.
        subprocess.run(["newgidmap", str(pid), "0", str(sub_start), "1",
                        "1", str(gid), "1"], check=True)
    else:
        subprocess.run(["newgidmap", str(pid), "0", str(gid), "1",
                        "1", str(sub_start), "1"], check=True)
    os.write(go_w, b"G")
    os.close(go_w)
    return pid, sub_start


# ---- the sidecar ---------------------------------------------------------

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
    if proc.returncode != 0:
        return None
    return out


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


def _call(sock_path: str, op: str, body: dict) -> dict:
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


#: A runner executed UNDER a distinct identity: it connects to a socket,
#: performs one operation, and writes the response to a file. The file
#: is how the parent reads the result back from the forked child.
_RUNNER = r"""
import json, os, socket, struct, sys
path, op, body_json, out_path = sys.argv[1:5]
body = json.loads(body_json)
payload = json.dumps({"v": 1, "op": op, "id": "probe-1",
                       "body": body}).encode("utf-8")
conn = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
conn.settimeout(15.0)
conn.connect(path)
conn.sendall(struct.pack(">I", len(payload)) + payload)
header = b""
while len(header) < 4:
    chunk = conn.recv(4 - len(header))
    if not chunk:
        sys.exit(3)
    header += chunk
(length,) = struct.unpack(">I", header)
data = b""
while len(data) < length:
    chunk = conn.recv(length - len(data))
    if not chunk:
        sys.exit(3)
    data += chunk
with open(out_path, "w") as fh:
    fh.write(json.dumps(json.loads(data.decode("utf-8"))))
"""

@pytest.fixture(scope="module")
def deployment():
    """A real sidecar with BOTH sockets and REAL distinct identities."""
    tmpdir = tempfile.mkdtemp(prefix="locus-broker-identity-")
    # The distinct-identity processes are a DIFFERENT uid, so the
    # directory holding the sockets must be traversable by them.
    os.chmod(tmpdir, 0o777)
    # LOC-R35-14 follow-up: probe the WHOLE distinct-uid pipeline first —
    # unshare, uid/gid map, setresuid, and exec under the mapped identity —
    # not merely the unshare call. Hosted runners without a working
    # user-namespace topology (newuidmap policy, AppArmor userns
    # restrictions) must SKIP these deployment-topology tests with a clear
    # reason instead of failing 12 of them with misleading assertions.
    try:
        _probe_distinct_uid_capability()
    except Exception as exc:
        shutil.rmtree(tmpdir, ignore_errors=True)
        pytest.skip("this environment cannot provide distinct process "
                    "identities: %s" % type(exc).__name__)
    binary = _build_sidecar(tmpdir)
    if binary is None:
        shutil.rmtree(tmpdir, ignore_errors=True)
        pytest.skip("the Go sidecar could not be built in this environment")
    try:
        _spawn_distinct_uid(["/bin/true"])
    except Exception as exc:
        shutil.rmtree(tmpdir, ignore_errors=True)
        pytest.skip("this environment cannot provide distinct process "
                    "identities: %s" % type(exc).__name__)
    # The subordinate uid is the OPERATOR identity; the test's own uid
    # is the WORKER identity.
    _sub_start, _ = _subuid_range()
    worker_uid = os.getuid()
    operator_uid = int(_sub_start)
    state = os.path.join(tmpdir, "state")
    worker_sock = os.path.join(tmpdir, "worker.sock")
    operator_sock = os.path.join(tmpdir, "operator.sock")
    # The durable state directory must be OWNER-ONLY: the daemon
    # refuses a group/other-accessible state directory.
    os.makedirs(state, mode=0o700, exist_ok=True)
    os.chmod(state, 0o700)
    # THE DEPLOYED ACCESS POLICY.
    #
    # The daemon's own `--socket-group` makes the sockets 0660
    # owner:group, so an authorized non-root service identity in that
    # group can REACH them. The deployment's access group is the
    # gateway's group, and the broker's primary group is that same
    # group -- so the group is what carries reachability.
    #
    # Reproducing it through the daemon's OWN flag is what makes this
    # a deployment test rather than a harness test: the sockets are
    # reached exactly as the deployment reaches them.
    access_gid = os.getgid()
    cmd = subprocess.Popen(
        [binary, "--durable", "--state-dir", state,
         "--ledger-path", os.path.join(state, "wal"),
         "--socket", worker_sock,
         "--operator-socket", operator_sock,
         "--socket-group", str(access_gid),
         "--worker-uids", str(worker_uid),
         "--operator-uids", str(operator_uid)],
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    try:
        _wait_for_socket(worker_sock)
        _wait_for_socket(operator_sock)
        yield {"worker": worker_sock, "operator": operator_sock,
               "worker_uid": worker_uid, "operator_uid": operator_uid,
               "access_gid": access_gid,
               "dir": tmpdir, "binary": binary, "cmd": cmd}
    finally:
        cmd.kill()
        cmd.wait()
        shutil.rmtree(tmpdir, ignore_errors=True)


def sys_executable() -> str:
    import sys
    return sys.executable


def test_the_worker_identity_cannot_publish(deployment):
    """The serving identity is refused by the operator socket.

    This is the failure the audit reproduced: connecting to the
    operator socket does not change the caller's identity, so the
    worker UID is refused.

    The refusal is a CLOSED CONNECTION with no error oracle: a peer
    without the operator role never learns whether the operation
    exists. The test therefore asserts the transport outcome, not a
    response body.
    """
    from gateway.runtime.capacity_authority import CapacityAuthorityError
    client = _operator_client(
        socket_path=deployment["worker"],
        operator_socket_path=deployment["operator"])
    with pytest.raises(CapacityAuthorityError) as excinfo:
        client.prepare_policy(_policy())
    assert excinfo.value.code in ("transport_failure", "socket_down"), (
        "the worker identity must be refused by the operator socket; "
        "got %r" % excinfo.value)

    # The worker socket itself still serves the WORKER's operations:
    # the refusal is about the operator plane, not about the peer.
    health = _call(deployment["worker"], OP_GET_HEALTH, {})
    assert health.get("ok") is True, (
        "the worker identity must still be served on the worker socket; "
        "got %r" % health)


def test_the_operator_identity_can_publish(deployment):
    """A process with the OPERATOR identity publishes successfully."""
    script_dir = tempfile.mkdtemp(prefix="locus-probe-")
    runner = os.path.join(script_dir, "runner.py")
    with open(runner, "w", encoding="utf-8") as fh:
        fh.write(_RUNNER)
    out_path = os.path.join(script_dir, "out.json")
    # The distinct-identity process runs under a DIFFERENT uid, so the
    # script and its output must be reachable by that uid.
    os.chmod(script_dir, 0o777)
    os.chmod(runner, 0o755)
    pid, peer_uid = _spawn_distinct_uid(
        [sys_executable(), runner, deployment["operator"],
         OP_PREPARE_POLICY, json.dumps({"policy": _policy()}), out_path])
    deadline = time.time() + 20.0
    while time.time() < deadline and not os.path.exists(out_path):
        time.sleep(0.05)
    try:
        os.kill(pid, 9)
    except OSError:
        pass
    try:
        os.waitpid(pid, 0)
    except OSError:
        pass
    assert peer_uid == deployment["operator_uid"], (
        "the probe must run under the operator identity")
    assert os.path.exists(out_path), (
        "the operator-identity probe produced no response")
    with open(out_path, "r", encoding="utf-8") as fh:
        resp = json.loads(fh.read())
    assert resp.get("ok") is True, (
        "the operator identity must be able to prepare the policy; "
        "got %r" % resp)
    assert (resp.get("body") or {}).get("valid") is True, resp


def test_the_broker_publishes_under_the_operator_identity(deployment,
                                                          tmp_path):
    """The BROKER publishes on the serving gateway's behalf.

    The broker runs as the operator identity; the gateway submits the
    constrained request. The publication lands in the authority, and
    the gateway reads it back over the WORKER socket.
    """
    # The broker process runs under the OPERATOR identity, so its
    # script, its socket and its ready-marker must be reachable by
    # that uid. A pytest tmp_path's parents are not, so the broker's
    # artifacts live in their own traversable directory.
    workdir = tempfile.mkdtemp(prefix="locus-broker-run-")
    os.chmod(workdir, 0o777)
    broker_sock = os.path.join(workdir, "broker.sock")
    runner = os.path.join(workdir, "broker_runner.py")
    with open(runner, "w", encoding="utf-8") as _fh:
        _fh.write(
            "import os, sys, time\n"
            "sys.path.insert(0, %r)\n"
            "from gateway.runtime.operator_broker import OperatorBroker\n"
            "from gateway.runtime.go_operator_client import "
            "GoOperatorAuthority\n"
            "authority = GoOperatorAuthority(socket_path=%r)\n"
            "broker = OperatorBroker(%r, authority, socket_mode=0o666)\n"
            "broker.start()\n"
            "open(%r, 'w').write('ready')\n"
            "time.sleep(120)\n" % (_repo_root(), deployment["worker"],
                                   broker_sock,
                                   os.path.join(workdir, "ready")))
    os.chmod(runner, 0o755)
    env = dict(os.environ)
    env["LOCUS_CAPACITY_SOCKET"] = deployment["worker"]
    env["LOCUS_CAPACITY_OPERATOR_SOCKET"] = deployment["operator"]
    pid, peer_uid = _spawn_distinct_uid(
        [sys_executable(), str(runner)], env=env)
    try:
        ready = os.path.join(workdir, "ready")
        deadline = time.time() + 30.0
        while time.time() < deadline and not os.path.exists(ready):
            time.sleep(0.05)
        assert os.path.exists(ready), "the broker did not start"

        # The gateway's client submits the constrained request.
        client = broker_mod.OperatorBrokerClient(broker_sock)
        assert client.configured() is True
        receipt = client.publish_policy(_policy())
        assert receipt.get("policy_revision") is not None, receipt

        # The INSTALLED policy is visible on the WORKER socket: one
        # authority, and the gateway can read it back.
        health = _call(deployment["worker"], OP_GET_HEALTH, {})
        installed = int((health.get("body") or {}).get("policy_revision",
                                                        -1))
        assert installed == int(receipt.get("policy_revision", -1)), (
            "the broker's publication must be the installed policy; "
            "installed=%r receipt=%r" % (installed, receipt))
    finally:
        try:
            os.kill(pid, 9)
        except OSError:
            pass
        try:
            os.waitpid(pid, 0)
        except OSError:
            pass
        shutil.rmtree(workdir, ignore_errors=True)


def test_the_serving_publication_path_goes_through_the_broker(deployment,
                                                               tmp_path,
                                                               monkeypatch):
    """The gateway's publication seam uses the broker when configured.

    The composition seam is what the startup and reload paths call, so
    it is the path that must work under separate identities.

    The REAL broker runs under the OPERATOR identity and the REAL
    gateway-side client submits the request. The publication must
    land in the authority, and the gateway must read it back over the
    WORKER socket.
    """
    from gateway.runtime import composition_go as comp_go

    workdir = tempfile.mkdtemp(prefix="locus-broker-run-")
    os.chmod(workdir, 0o777)
    broker_sock = os.path.join(workdir, "broker.sock")
    runner = os.path.join(workdir, "broker_runner.py")
    with open(runner, "w", encoding="utf-8") as _fh:
        _fh.write(
            "import os, sys, time\n"
            "sys.path.insert(0, %r)\n"
            "from gateway.runtime.operator_broker import OperatorBroker\n"
            "from gateway.runtime.go_operator_client import "
            "GoOperatorAuthority\n"
            "authority = GoOperatorAuthority(socket_path=%r)\n"
            "broker = OperatorBroker(%r, authority, socket_mode=0o666)\n"
            "broker.start()\n"
            "open(%r, 'w').write('ready')\n"
            "time.sleep(120)\n" % (_repo_root(), deployment["worker"],
                                   broker_sock,
                                   os.path.join(workdir, "ready")))
    os.chmod(runner, 0o755)
    env = dict(os.environ)
    env["LOCUS_CAPACITY_SOCKET"] = deployment["worker"]
    env["LOCUS_CAPACITY_OPERATOR_SOCKET"] = deployment["operator"]
    pid, _peer_uid = _spawn_distinct_uid(
        [sys_executable(), str(runner)], env=env)
    try:
        ready = os.path.join(workdir, "ready")
        deadline = time.time() + 30.0
        while time.time() < deadline and not os.path.exists(ready):
            time.sleep(0.05)
        assert os.path.exists(ready), "the broker did not start"

        # The gateway's own client talks to the broker.
        real_client = broker_mod.OperatorBrokerClient(broker_sock)
        monkeypatch.setattr(comp_go, "_operator_broker_client",
                            lambda: real_client)
        monkeypatch.setattr(comp_go, "_serving_go_client", lambda: (
            _operator_client(socket_path=deployment["worker"],
                                    operator_socket_path=deployment["operator"])))

        class _Config:
            max_concurrent_background = None
            max_concurrent_global = 8
            foreground_reserve = 1
            provider_limits = {}
            max_concurrent_per_model = 0
            max_concurrent_per_credential = 0
            max_concurrent_per_client = 0
            max_queue_size = 16
            max_queued_per_client = 4
            retry_budget_percent = 20.0
            retry_budget_min_concurrency = 3
            max_queue_wait_seconds = 30.0

        receipt = comp_go.publish_go_policy_for_generation(_Config(), 1, {})
        assert receipt["policy_revision"] >= 1, receipt
        # The readback proves the policy is the INSTALLED policy.
        health = _call(deployment["worker"], OP_GET_HEALTH, {})
        installed = int((health.get("body") or {}).get("policy_revision", -1))
        assert installed == receipt["policy_revision"], (
            "the brokered publication must be the installed policy; "
            "installed=%r receipt=%r" % (installed, receipt))
    finally:
        try:
            os.kill(pid, 9)
        except OSError:
            pass
        try:
            os.waitpid(pid, 0)
        except OSError:
            pass
        shutil.rmtree(workdir, ignore_errors=True)


def test_broker_commit_with_lost_receipt_is_uncertain_without_fallback(
        deployment, monkeypatch):
    """A committed publication with a lost receipt is uncertain, never replayed.

    The real broker and Go sidecar commit the policy. The serving client then
    drops the successful broker receipt before it reaches composition, which
    models a transport break after the side effect. Composition must surface
    uncertainty and must not fall back to the direct operator client.
    """
    from gateway.runtime import composition_go as comp_go
    from gateway.runtime.capacity_authority import UncertainCapacityAuthorityError

    workdir = tempfile.mkdtemp(prefix="locus-broker-lost-receipt-")
    os.chmod(workdir, 0o777)
    broker_sock = os.path.join(workdir, "broker.sock")
    runner = os.path.join(workdir, "broker_runner.py")
    with open(runner, "w", encoding="utf-8") as _fh:
        _fh.write(
            "import os, sys, time\n"
            "sys.path.insert(0, %r)\n"
            "from gateway.runtime.operator_broker import OperatorBroker\n"
            "from gateway.runtime.go_operator_client import "
            "GoOperatorAuthority\n"
            "authority = GoOperatorAuthority(socket_path=%r)\n"
            "broker = OperatorBroker(%r, authority, socket_mode=0o666)\n"
            "broker.start()\n"
            "open(%r, 'w').write('ready')\n"
            "time.sleep(120)\n" % (_repo_root(), deployment["worker"],
                                   broker_sock,
                                   os.path.join(workdir, "ready")))
    os.chmod(runner, 0o755)
    env = dict(os.environ)
    env["LOCUS_CAPACITY_SOCKET"] = deployment["worker"]
    env["LOCUS_CAPACITY_OPERATOR_SOCKET"] = deployment["operator"]
    pid, _peer_uid = _spawn_distinct_uid(
        [sys_executable(), str(runner)], env=env)
    try:
        ready = os.path.join(workdir, "ready")
        deadline = time.time() + 30.0
        while time.time() < deadline and not os.path.exists(ready):
            time.sleep(0.05)
        assert os.path.exists(ready), "the broker did not start"

        broker_client = broker_mod.OperatorBrokerClient(broker_sock)
        real_request = broker_client.request
        committed_receipts = []

        def lose_publish_receipt(operation, arguments=None):
            response = real_request(operation, arguments)
            if operation == "publish_policy":
                assert response.get("ok") is True, response
                committed_receipts.append(response.get("receipt"))
                raise OSError("simulated lost broker receipt")
            return response

        monkeypatch.setattr(broker_client, "request", lose_publish_receipt)
        monkeypatch.setattr(comp_go, "_operator_broker_client",
                            lambda: broker_client)
        worker_client = _operator_client(
            socket_path=deployment["worker"],
            operator_socket_path=deployment["operator"])
        monkeypatch.setattr(comp_go, "_serving_go_client",
                            lambda: worker_client)

        class _Config:
            max_concurrent_background = None
            max_concurrent_global = 8
            foreground_reserve = 1
            provider_limits = {}
            max_concurrent_per_model = 0
            max_concurrent_per_credential = 0
            max_concurrent_per_client = 0
            max_queue_size = 16
            max_queued_per_client = 4
            retry_budget_percent = 20.0
            retry_budget_min_concurrency = 3
            max_queue_wait_seconds = 30.0

        class _ForbiddenDirectClient:
            def publish_snapshot_policy(self, _snapshot):
                raise AssertionError("broker failure fell back to direct mode")

        before = _call(deployment["worker"], OP_GET_HEALTH, {})
        before_revision = int((before.get("body") or {}).get(
            "policy_revision", -1))
        with pytest.raises(UncertainCapacityAuthorityError) as raised:
            comp_go.publish_go_policy_for_generation(
                _Config(), 1, {}, client=worker_client,
                operator_client=_ForbiddenDirectClient())

        assert raised.value.uncertain is True
        assert "outcome uncertain" in str(raised.value)
        assert len(committed_receipts) == 1
        assert isinstance(committed_receipts[0], dict)

        # Read through the worker interface: the side effect committed exactly
        # once even though the gateway never received its acknowledgment.
        after = _call(deployment["worker"], OP_GET_HEALTH, {})
        after_revision = int((after.get("body") or {}).get(
            "policy_revision", -1))
        assert after_revision == before_revision + 1, after
    finally:
        try:
            os.kill(pid, 9)
        except OSError:
            pass
        try:
            os.waitpid(pid, 0)
        except OSError:
            pass
        shutil.rmtree(workdir, ignore_errors=True)


def test_the_broker_serves_the_drain(deployment, tmp_path, monkeypatch):
    """The drain is an operator mutation, so the broker performs it.

    A worker identity cannot drain the sidecar, and it must not be
    able to: the drain is part of the operator control plane.
    """
    from gateway.runtime import operator_control as opc

    workdir = tempfile.mkdtemp(prefix="locus-broker-drain-")
    os.chmod(workdir, 0o777)
    broker_sock = os.path.join(workdir, "broker.sock")
    runner = os.path.join(workdir, "broker_runner.py")
    with open(runner, "w", encoding="utf-8") as _fh:
        _fh.write(
            "import os, sys, time\n"
            "sys.path.insert(0, %r)\n"
            "from gateway.runtime.operator_broker import OperatorBroker\n"
            "from gateway.runtime.go_operator_client import "
            "GoOperatorAuthority\n"
            "authority = GoOperatorAuthority(socket_path=%r)\n"
            "broker = OperatorBroker(%r, authority, socket_mode=0o666)\n"
            "broker.start()\n"
            "open(%r, 'w').write('ready')\n"
            "time.sleep(120)\n" % (_repo_root(), deployment["worker"],
                                   broker_sock,
                                   os.path.join(workdir, "ready")))
    os.chmod(runner, 0o755)
    env = dict(os.environ)
    env["LOCUS_CAPACITY_SOCKET"] = deployment["worker"]
    env["LOCUS_CAPACITY_OPERATOR_SOCKET"] = deployment["operator"]
    pid, _peer_uid = _spawn_distinct_uid(
        [sys_executable(), str(runner)], env=env)
    try:
        ready = os.path.join(workdir, "ready")
        deadline = time.time() + 30.0
        while time.time() < deadline and not os.path.exists(ready):
            time.sleep(0.05)
        assert os.path.exists(ready), "the broker did not start"

        real_client = broker_mod.OperatorBrokerClient(broker_sock)
        from gateway.runtime import composition_go as comp_go
        monkeypatch.setattr(comp_go, "_operator_broker_client",
                            lambda: real_client)
        # The drain path resolves the shared sidecar client, which
        # needs the sidecar's socket path.
        monkeypatch.setenv(gca.SOCKET_ENV, deployment["worker"])
        monkeypatch.setenv(gca.OPERATOR_SOCKET_ENV, deployment["operator"])

        # The brokered drain confirms the sidecar's admission state.
        # The drain is an OPERATOR-role operation, so the control plane
        # receives the operator client from the runtime.
        operator_client = _operator_client(socket_path=deployment["worker"],
                                           timeout_s=10.0,
                                           operator_socket_path=deployment[
                                               "operator"])
        receipt = opc.go_drain_effect(True, operator_client)
        assert receipt["accepted"] is True, receipt
        assert receipt["draining"] is True, receipt

        # The sidecar really is draining, and the worker socket sees it.
        health = _call(deployment["worker"], OP_GET_HEALTH, {})
        assert (health.get("body") or {}).get("draining") is True, health

        # Undo, through the same broker.
        opc.go_drain_effect(False, operator_client)
        health = _call(deployment["worker"], OP_GET_HEALTH, {})
        assert (health.get("body") or {}).get("draining") is False, health
    finally:
        try:
            os.kill(pid, 9)
        except OSError:
            pass
        try:
            os.waitpid(pid, 0)
        except OSError:
            pass
        shutil.rmtree(workdir, ignore_errors=True)


# ---- the SHIPPED entrypoint ---------------------------------------------
#
# The tests above drive a custom runner, so they prove the BROKER
# works but not that the thing the deployment actually launches works.
#
# The gap that mattered: the shipped runner constructed the broker
# without overriding the socket mode, so the deployment got an
# owner-only (0600) socket. The serving gateway -- a DIFFERENT service
# identity -- could never connect to it, and the broker looked
# healthy the whole time.
#
# So this test runs the ACTUAL ops/run_operator_broker.py, under a
# genuinely distinct identity, and checks the socket the deployment
# would really get.


def test_the_shipped_entrypoint_serves_a_reachable_socket(deployment):
    """The real ops/run_operator_broker.py serves a reachable socket.

    The runner is launched as the operator identity and must produce a
    socket the serving gateway can actually connect to -- the mode and
    the group are the deployment's access policy, not an incidental
    detail of the test harness.
    """
    workdir = tempfile.mkdtemp(prefix="locus-broker-entrypoint-")
    os.chmod(workdir, 0o777)
    broker_sock = os.path.join(workdir, "broker.sock")

    env = dict(os.environ)
    env["LOCUS_CAPACITY_SOCKET"] = deployment["worker"]
    env["LOCUS_CAPACITY_OPERATOR_SOCKET"] = deployment["operator"]
    # The access group the deployment configures. The socket must be
    # reachable through it.
    #
    # The DEPLOYED topology is reproduced here: the broker's PRIMARY
    # group IS the access group (the unit runs with
    # Group=locus-gateway), so the broker may set the socket's group
    # to it, and the serving gateway -- a member of that group -- can
    # reach the socket.
    # The access group the broker's socket is given.
    #
    # In the DEPLOYMENT the broker's PRIMARY group IS the access group
    # (the unit runs with Group=locus-gateway), so the broker may set
    # the socket's group to it and the serving gateway -- a member of
    # that group -- can reach the socket.
    #
    # Inside the user namespace the broker's primary group is gid 1
    # (namespace-local), which is what the socket must be given: the
    # broker may only set a group it belongs to. The serving gateway
    # in this test shares the namespace's parent group mapping, so the
    # same reachability the deployment grants is reproduced.
    env[broker_mod.BROKER_SOCKET_GROUP_ENV] = "1"
    # The shipped entrypoint REQUIRES an explicit peer allow-list, and
    # refuses to start without one.
    #
    # The UID is the one the BROKER observes for the connecting peer.
    # The broker runs inside the user namespace, so it sees the
    # NAMESPACE-LOCAL uid of the peer -- the parent's uid mapped into
    # the namespace, which is 0 for the namespace's root. That is the
    # identity the peer credentials actually carry there.
    env[broker_mod.BROKER_ALLOWED_PEER_UIDS_ENV] = "0"

    runner = os.path.join(_repo_root(), "ops", "run_operator_broker.py")
    assert os.path.exists(runner), "the shipped runner must exist"

    pid, peer_uid = _spawn_distinct_uid(
        [sys_executable(), runner, "--socket", broker_sock], env=env,
        primary_group_is_parent=True)
    try:
        deadline = time.time() + 30.0
        while time.time() < deadline:
            if os.path.exists(broker_sock):
                break
            time.sleep(0.05)
        assert os.path.exists(broker_sock), (
            "the shipped entrypoint never created its socket")

        # THE ACCESS POLICY: the socket must be group-accessible, so
        # the serving gateway's group can reach it.
        mode = os.stat(broker_sock).st_mode & 0o777
        assert mode == 0o660, (
            "the shipped entrypoint must serve a group-accessible socket "
            "(0660), not %o: the serving gateway runs under a different "
            "service identity and could never connect to an owner-only "
            "socket" % mode)
        # The socket's group is the ACCESS GROUP. Inside the namespace
        # the broker's primary group is gid 1, which maps to the
        # parent's group outside, so the parent observes the parent's
        # gid -- the same group the serving gateway belongs to.
        group = os.stat(broker_sock).st_gid
        assert group == os.getgid(), (
            "the broker socket must be owned by the access group the "
            "deployment configures; got gid %d, expected %d"
            % (group, os.getgid()))

        # AND the gateway's client must actually connect and publish.
        client = broker_mod.OperatorBrokerClient(broker_sock)
        assert client.configured() is True
        receipt = client.publish_policy(_policy())
        assert receipt.get("policy_revision") is not None, receipt

        # The publication really landed in the authority.
        health = _call(deployment["worker"], OP_GET_HEALTH, {})
        installed = int((health.get("body") or {}).get("policy_revision", -1))
        assert installed == int(receipt.get("policy_revision", -1)), (
            "the shipped entrypoint must publish through the real "
            "protocol; installed=%r receipt=%r" % (installed, receipt))
    finally:
        try:
            os.kill(pid, 9)
        except OSError:
            pass
        try:
            os.waitpid(pid, 0)
        except OSError:
            pass
        shutil.rmtree(workdir, ignore_errors=True)


def test_the_shipped_entrypoint_refuses_to_start_without_a_group(
        deployment, monkeypatch):
    """An unresolvable access group must stop the runner.

    Starting without one would leave the socket owner-only, which is
    the outage the group exists to prevent.
    """
    import importlib.util
    runner = os.path.join(_repo_root(), "ops", "run_operator_broker.py")
    spec = importlib.util.spec_from_file_location(
        "locus_shipped_entrypoint", runner)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    monkeypatch.delenv(broker_mod.BROKER_SOCKET_GROUP_ENV, raising=False)
    monkeypatch.setattr(module, "_ACCESS_GROUP_NAMES", ())
    with pytest.raises(SystemExit) as excinfo:
        module._resolve_socket_group()
    assert excinfo.value.code == 2, (
        "the shipped entrypoint must exit non-zero when no access group "
        "resolves")


def test_the_shipped_entrypoint_refuses_an_unauthorized_peer(deployment):
    """A peer outside the allow-list is refused, under real identities.

    The broker's socket is group-accessible, so whoever is in that
    group can CONNECT. The peer authorization is what states WHO may
    invoke the broker's operator mutations, and it is enforced against
    the kernel's own record of the connecting process.

    The allow-list names the namespace-local uid the broker observes
    for the serving gateway. A peer whose uid is NOT on the list must
    be refused, and the authority must never be reached.
    """
    workdir = tempfile.mkdtemp(prefix="locus-broker-authz-")
    os.chmod(workdir, 0o777)
    broker_sock = os.path.join(workdir, "broker.sock")

    env = dict(os.environ)
    env["LOCUS_CAPACITY_SOCKET"] = deployment["worker"]
    env["LOCUS_CAPACITY_OPERATOR_SOCKET"] = deployment["operator"]
    env[broker_mod.BROKER_SOCKET_GROUP_ENV] = "1"
    # The allow-list names a UID that is NOT the serving gateway's.
    env[broker_mod.BROKER_ALLOWED_PEER_UIDS_ENV] = "4242"

    runner = os.path.join(_repo_root(), "ops", "run_operator_broker.py")
    pid, peer_uid = _spawn_distinct_uid(
        [sys_executable(), runner, "--socket", broker_sock], env=env,
        primary_group_is_parent=True)
    try:
        deadline = time.time() + 30.0
        while time.time() < deadline and not os.path.exists(broker_sock):
            time.sleep(0.05)
        assert os.path.exists(broker_sock), (
            "the shipped entrypoint never created its socket")

        client = broker_mod.OperatorBrokerClient(broker_sock)
        response = client.request("authority_snapshot")
        assert response.get("ok") is False, (
            "a peer outside the allow-list must be refused; got %r"
            % response)
        assert response.get("error") == "unauthorized_peer", response
    finally:
        try:
            os.kill(pid, 9)
        except OSError:
            pass
        try:
            os.waitpid(pid, 0)
        except OSError:
            pass
        shutil.rmtree(workdir, ignore_errors=True)


def test_the_shipped_entrypoint_refuses_to_start_without_a_policy(deployment):
    """The shipped entrypoint must fail closed with no allow-list.

    Its socket is group-accessible, so "can connect" must never
    silently mean "may drain the sidecar".
    """
    workdir = tempfile.mkdtemp(prefix="locus-broker-nopolicy-")
    os.chmod(workdir, 0o777)
    broker_sock = os.path.join(workdir, "broker.sock")

    env = dict(os.environ)
    env["LOCUS_CAPACITY_SOCKET"] = deployment["worker"]
    env["LOCUS_CAPACITY_OPERATOR_SOCKET"] = deployment["operator"]
    env[broker_mod.BROKER_SOCKET_GROUP_ENV] = "1"
    env.pop(broker_mod.BROKER_ALLOWED_PEER_UIDS_ENV, None)

    runner = os.path.join(_repo_root(), "ops", "run_operator_broker.py")
    pid, _peer_uid = _spawn_distinct_uid(
        [sys_executable(), runner, "--socket", broker_sock], env=env,
        primary_group_is_parent=True)
    try:
        deadline = time.time() + 20.0
        while time.time() < deadline and not os.path.exists(broker_sock):
            time.sleep(0.05)
        assert not os.path.exists(broker_sock), (
            "the shipped entrypoint must refuse to start without an "
            "explicit peer allow-list")
    finally:
        try:
            os.kill(pid, 9)
        except OSError:
            pass
        try:
            os.waitpid(pid, 0)
        except OSError:
            pass
        shutil.rmtree(workdir, ignore_errors=True)
