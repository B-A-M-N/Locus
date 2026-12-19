"""The operator broker must be deployable and genuinely constrained.

The broker is the ONLY way the serving gateway publishes capacity
policy under a separate operator identity. That makes two properties
load-bearing:

* the broker's SERVICE IDENTITY must be the operator account, never
  the gateway's worker account and never root -- otherwise the
  brokered publication proves nothing;
* the broker's PROTOCOL must be constrained. It serves a fixed
  operation set and refuses everything else, so a peer cannot turn it
  into a general RPC relay against the sidecar's operator socket.

These tests read the unit as text (no systemd required) and exercise
the broker's request handling directly.
"""
from __future__ import annotations

import json
import os
import re
import socket

import pytest

from gateway.runtime import operator_broker as broker_mod

UNIT = os.path.join(os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "..")),
                     "ops", "systemd", "locus-operator-broker.service")
RUNNER = os.path.join(os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "..")),
                       "ops", "run_operator_broker.py")


def _unit() -> str:
    with open(UNIT, "r", encoding="utf-8") as fh:
        return fh.read()


# ---- the service unit ---------------------------------------------------

def test_the_unit_exists():
    assert os.path.exists(UNIT), (
        "the operator broker must ship as a deployable unit")


def test_the_broker_runs_as_the_operator_account():
    text = _unit()
    m = re.search(r"^User=(\S+)", text, re.M)
    assert m, "the unit must declare the broker's user"
    assert m.group(1) == "locus-operator", (
        "the broker must run as the OPERATOR account; got %r"
        % m.group(1))


def test_the_broker_does_not_run_as_root():
    text = _unit()
    assert "User=root" not in text, (
        "the broker must not run as root: it holds the operator role")
    assert "User=locus-gateway" not in text, (
        "the broker must not run as the gateway's worker account: the "
        "brokered publication would prove nothing")


def test_the_unit_points_at_the_broker_socket():
    text = _unit()
    assert "LOCUS_OPERATOR_BROKER_SOCKET=" in text, (
        "the unit must name the broker's socket")
    assert "locus-operator-broker" in text or "broker.sock" in text, (
        "the unit must name the broker's socket path")


def test_the_unit_depends_on_the_sidecar():
    text = _unit()
    assert "locus-concurrencyd.service" in text, (
        "the broker needs the sidecar to publish through")


def test_the_runner_script_exists():
    assert os.path.exists(RUNNER), (
        "the broker must ship a runnable entry point")


# ---- the broker's protocol ----------------------------------------------

class _RecordingAuthority:
    """An authority double that records the operations it received."""

    def __init__(self, outcome: str = "gone") -> None:
        self.calls = []
        self.outcome = outcome

    def publish_snapshot_policy(self, snapshot):
        self.calls.append(("publish_snapshot_policy", snapshot))
        return {"policy_revision": 2, "fingerprint": "fp-1",
                "dropped": 0}

    def prepare_policy(self, snapshot):
        self.calls.append(("prepare_policy", snapshot))
        return {"policy_revision": 1, "fingerprint": "fp-1",
                "valid": True}

    def activate_policy(self, snapshot, expected):
        self.calls.append(("activate_policy", snapshot, expected))
        return {"policy_revision": 2, "fingerprint": "fp-1"}

    def set_drain(self, draining):
        self.calls.append(("set_drain", draining))
        return {"draining": draining}

    def snapshot(self):
        return type("S", (), {"detail": {
            "authority_instance_id": "inst-1",
            "authority_epoch": 3,
            "policy_revision": 2,
            "policy_fingerprint": "fp-1"}})()


def test_an_unknown_operation_is_refused():
    """The broker is not a general RPC relay."""
    authority = _RecordingAuthority()
    broker = broker_mod.OperatorBroker("/tmp/does-not-matter.sock",
                                       authority)
    response = broker._dispatch({"operation": "Acquire"})
    assert response["ok"] is False, response
    assert response["error"] == "unsupported_operation", response
    assert authority.calls == [], (
        "a refused operation must not reach the authority")


def test_a_worker_operation_is_refused():
    authority = _RecordingAuthority()
    broker = broker_mod.OperatorBroker("/tmp/does-not-matter.sock",
                                       authority)
    for operation in ("Acquire", "Release", "ObserveAttempt",
                       "ObserveOp", "ClaimRecovery"):
        response = broker._dispatch({"operation": operation})
        assert response["ok"] is False, (operation, response)
    assert authority.calls == [], (
        "a worker operation must never reach the operator authority")


def test_a_request_without_a_policy_is_refused():
    authority = _RecordingAuthority()
    broker = broker_mod.OperatorBroker("/tmp/does-not-matter.sock",
                                       authority)
    response = broker._dispatch({"operation": "publish_policy"})
    assert response["ok"] is False, response
    assert authority.calls == [], (
        "a publication without a policy must not reach the authority")


def test_a_publication_reaches_the_authority():
    authority = _RecordingAuthority()
    broker = broker_mod.OperatorBroker("/tmp/does-not-matter.sock",
                                       authority)
    response = broker._dispatch({"operation": "publish_policy",
                                 "policy": {"gateway_capacity": 8}})
    assert response["ok"] is True, response
    assert response["receipt"]["policy_revision"] == 2, response
    assert response["authority"]["authority_instance_id"] == "inst-1", (
        "the receipt must name the identity the publication was made "
        "under")
    assert len(authority.calls) == 1, authority.calls


def test_the_audit_trail_carries_no_policy_contents():
    """The audit trail is content-free."""
    authority = _RecordingAuthority()
    broker = broker_mod.OperatorBroker("/tmp/does-not-matter.sock",
                                       authority)
    broker._dispatch({"operation": "publish_policy",
                       "policy": {"gateway_capacity": 8,
                                  "provider_caps": {"openai": 3}}})
    trail = broker.audit_trail()
    assert trail, "the publication must be audited"
    blob = json.dumps(trail)
    assert "openai" not in blob, (
        "the audit trail must not carry policy contents: %r" % trail)
    assert trail[0]["operation"] == "publish_policy", trail


def test_the_client_reports_an_unreachable_broker():
    client = broker_mod.OperatorBrokerClient("/nonexistent/broker.sock")
    assert client.configured() is True
    with pytest.raises(RuntimeError):
        client.publish_policy({"gateway_capacity": 8})


def test_an_unconfigured_client_is_not_configured():
    client = broker_mod.OperatorBrokerClient("")
    assert client.configured() is False


# ---- the socket's access policy ----------------------------------------
#
# The broker is reached by the serving gateway, which runs as a
# DIFFERENT service identity. The socket's mode and group ARE the
# reachability mechanism.
#
# The defect this pins: the broker's socket was owner-only (0600) by
# default, and the production runner used that default, so the
# serving gateway could never connect to the broker -- even though
# both accounts belonged to the configured access group. The broker
# looked healthy while the publication path was unreachable.
#
# A chmod or chown that FAILS must also be fatal: a broker that
# silently kept an owner-only socket is exactly the same outage,
# hidden behind a successful startup.


def _broker_authority():
    """A minimal authority double for the broker's constructor."""
    return broker_mod.OperatorBroker  # not used; see _FakeAuthority


class _FakeAuthority:
    def snapshot(self):
        return type("S", (), {"detail": {
            "authority_instance_id": "inst-1",
            "authority_epoch": 3,
            "policy_revision": 1,
            "policy_fingerprint": "fp"}})()

    def publish_snapshot_policy(self, snapshot):
        return {"policy_revision": 1}

    def prepare_policy(self, snapshot):
        return {"policy_revision": 1, "valid": True}

    def activate_policy(self, snapshot, expected):
        return {"policy_revision": 2}

    def set_drain(self, draining):
        return {"draining": bool(draining)}


def test_the_default_socket_mode_is_group_accessible():
    """The default must let a DIFFERENT-IDENTITY peer reach the socket.

    The broker exists to serve the serving gateway under a separate
    identity. An owner-only default makes it unreachable by the very
    peer it exists for.
    """
    assert broker_mod.DEFAULT_SOCKET_MODE == 0o660, (
        "the broker socket must default to group-accessible (0660): an "
        "owner-only socket cannot be connected to by the gateway under "
        "its separate service identity")
    assert broker_mod.DEFAULT_SOCKET_MODE & 0o060 == 0o060, (
        "the broker socket must grant the group read and write")
    assert broker_mod.DEFAULT_SOCKET_MODE & 0o007 == 0, (
        "the broker socket must not be world-accessible")


def test_the_bound_socket_carries_the_group_accessible_mode(tmp_path):
    """The mode actually applied to the socket file is the group one."""
    sock_path = str(tmp_path / "broker.sock")
    broker = broker_mod.OperatorBroker(sock_path, _FakeAuthority())
    try:
        broker.start()
        mode = os.stat(sock_path).st_mode & 0o777
    finally:
        broker.stop()
    assert mode == broker_mod.DEFAULT_SOCKET_MODE, (
        "the broker socket must be created %o, not %o"
        % (broker_mod.DEFAULT_SOCKET_MODE, mode))


def test_a_failed_chmod_is_fatal(tmp_path, monkeypatch):
    """A chmod that fails must stop the broker from starting.

    Silently ignoring it would leave an owner-only socket in place and
    report a healthy broker that the serving gateway cannot reach.
    """
    sock_path = str(tmp_path / "broker.sock")
    broker = broker_mod.OperatorBroker(sock_path, _FakeAuthority())

    def _boom(path, mode):
        raise PermissionError(13, "Permission denied")

    monkeypatch.setattr(broker_mod.os, "chmod", _boom)
    with pytest.raises(RuntimeError) as excinfo:
        broker.start()
    assert "access policy" in str(excinfo.value), (
        "the failure must name the access policy; got %r"
        % excinfo.value)
    assert broker._running is False, (
        "a broker that could not establish its access policy must not "
        "be running")


def test_a_failed_chown_is_fatal(tmp_path, monkeypatch):
    """A chown that fails must stop the broker from starting."""
    sock_path = str(tmp_path / "broker.sock")
    broker = broker_mod.OperatorBroker(sock_path, _FakeAuthority(),
                                       socket_group=os.getgid())

    def _boom(path, uid, gid):
        raise PermissionError(13, "Permission denied")

    monkeypatch.setattr(broker_mod.os, "chown", _boom)
    with pytest.raises(RuntimeError) as excinfo:
        broker.start()
    assert "group" in str(excinfo.value), (
        "the failure must name the socket group; got %r"
        % excinfo.value)
    assert broker._running is False, (
        "a broker that could not establish its access policy must not "
        "be running")


def test_the_production_runner_configures_the_group_accessible_socket():
    """The shipped runner must not fall back to an owner-only socket.

    The defect was in the RUNNER: it constructed the broker without
    overriding the mode, so the deployment got the owner-only default
    while the unit's own comments promised the gateway's group access.
    """
    text = _runner_source()
    assert "socket_mode=" in text, (
        "the production runner must set the socket mode explicitly")
    assert "socket_group=" in text, (
        "the production runner must set the socket group explicitly")
    assert "DEFAULT_SOCKET_MODE" in text, (
        "the production runner must use the broker's default mode "
        "rather than hard-coding one")
    assert "0o600" not in text, (
        "the production runner must not configure an owner-only socket")


def test_the_runner_refuses_to_start_without_an_access_group(monkeypatch):
    """An unresolvable access group must stop the runner.

    Starting without one would produce a broker whose socket keeps the
    owner-only mode, which is the outage the group exists to prevent.
    """
    import importlib.util
    spec = importlib.util.spec_from_file_location(
        "locus_run_operator_broker", RUNNER)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    monkeypatch.delenv(broker_mod.BROKER_SOCKET_GROUP_ENV, raising=False)
    monkeypatch.setattr(module, "_ACCESS_GROUP_NAMES", ())
    with pytest.raises(SystemExit) as excinfo:
        module._resolve_socket_group()
    assert excinfo.value.code == 2, (
        "the runner must exit non-zero when no access group resolves")


def test_the_runner_rejects_a_zero_access_group(monkeypatch):
    """A zero group disables group access, so it is refused."""
    import importlib.util
    spec = importlib.util.spec_from_file_location(
        "locus_run_operator_broker", RUNNER)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    monkeypatch.setenv(broker_mod.BROKER_SOCKET_GROUP_ENV, "0")
    with pytest.raises(SystemExit) as excinfo:
        module._resolve_socket_group()
    assert excinfo.value.code == 2, (
        "the runner must refuse a zero access group")


def test_the_runner_accepts_a_numeric_access_group(monkeypatch):
    """A numeric group is used as given."""
    import importlib.util
    spec = importlib.util.spec_from_file_location(
        "locus_run_operator_broker", RUNNER)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    monkeypatch.setenv(broker_mod.BROKER_SOCKET_GROUP_ENV, "4242")
    assert module._resolve_socket_group() == 4242


def _runner_source() -> str:
    with open(RUNNER, "r", encoding="utf-8") as fh:
        return fh.read()


# ---- the broker must not destroy unrelated files ------------------------
#
# The broker's socket path is a path the broker binds. If startup
# fails to bind because the path already exists, the ONLY safe
# response is to remove a STALE SOCKET -- never an unrelated file.
#
# The defect this pins: the startup path unlinked whatever was at the
# path whenever a connect failed, so an ordinary file was deleted and
# replaced by the broker's socket.


def test_the_broker_refuses_to_replace_a_regular_file(tmp_path):
    """A regular file at the socket path must survive startup."""
    sock_path = str(tmp_path / "broker.sock")
    with open(sock_path, "w", encoding="utf-8") as fh:
        fh.write("important data")

    broker = broker_mod.OperatorBroker(sock_path, _FakeAuthority())
    with pytest.raises(RuntimeError):
        broker.start()

    with open(sock_path, "r", encoding="utf-8") as fh:
        content = fh.read()
    assert content == "important data", (
        "the broker must never delete a file that is not its own stale "
        "socket")


def test_the_broker_refuses_to_replace_a_symlink(tmp_path):
    """A symlink at the socket path must survive startup."""
    target = tmp_path / "target"
    target.write_text("data", encoding="utf-8")
    sock_path = str(tmp_path / "broker.sock")
    os.symlink(str(target), sock_path)

    broker = broker_mod.OperatorBroker(sock_path, _FakeAuthority())
    with pytest.raises(RuntimeError):
        broker.start()

    assert os.path.islink(sock_path), (
        "the broker must never replace a symlink")
    assert target.read_text(encoding="utf-8") == "data", (
        "the symlink's target must survive")


def test_the_broker_refuses_a_live_socket(tmp_path):
    """A socket another broker owns must not be taken over."""
    sock_path = str(tmp_path / "broker.sock")
    owner = broker_mod.OperatorBroker(sock_path, _FakeAuthority())
    try:
        owner.start()
        intruder = broker_mod.OperatorBroker(sock_path, _FakeAuthority())
        with pytest.raises(RuntimeError) as excinfo:
            intruder.start()
        assert "owns" in str(excinfo.value) or "stale" in str(excinfo.value), (
            "the live socket must be reported, not replaced; got %r"
            % excinfo.value)
    finally:
        owner.stop()


def test_the_broker_replaces_a_genuinely_stale_socket(tmp_path):
    """A stale socket -- no server behind it -- IS replaceable."""
    sock_path = str(tmp_path / "broker.sock")
    stale = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    stale.bind(sock_path)
    stale.close()  # the node remains, but nothing is serving it

    broker = broker_mod.OperatorBroker(sock_path, _FakeAuthority())
    try:
        broker.start()
    finally:
        broker.stop()


# ---- the broker's concurrency is really bounded ------------------------
#
# ``max_workers`` was the listen BACKLOG, not a limit on the number of
# request handlers: every accepted connection spawned another thread,
# and finished threads were retained forever.


def test_the_broker_never_exceeds_its_worker_limit(tmp_path):
    """The concurrent handler count must stay within the limit."""
    import threading
    sock_path = str(tmp_path / "broker.sock")
    broker = broker_mod.OperatorBroker(sock_path, _FakeAuthority(),
                                       max_workers=4)
    try:
        broker.start()
        client = broker_mod.OperatorBrokerClient(sock_path)
        # Drive more concurrent work than the limit allows.
        errors = []

        def _call():
            try:
                client.request("authority_snapshot")
            except Exception as exc:
                errors.append(exc)

        threads = [threading.Thread(target=_call) for _ in range(40)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(20.0)
        # The set must never hold more than the configured limit.
        assert len(broker._workers) <= 4, (
            "the broker retained %d handlers with a limit of 4"
            % len(broker._workers))
    finally:
        broker.stop()


def test_finished_handlers_are_not_retained(tmp_path):
    """Completed handlers must not accumulate in the tracking set."""
    sock_path = str(tmp_path / "broker.sock")
    broker = broker_mod.OperatorBroker(sock_path, _FakeAuthority())
    try:
        broker.start()
        client = broker_mod.OperatorBrokerClient(sock_path)
        for _ in range(12):
            client.request("authority_snapshot")
        # Let the handlers finish.
        import time
        deadline = time.time() + 10.0
        while time.time() < deadline and broker._workers:
            time.sleep(0.02)
        assert not broker._workers, (
            "finished handlers must be removed from the tracking set; "
            "retained %d" % len(broker._workers))
    finally:
        broker.stop()


# ---- the request is validated, not coerced ------------------------------
#
# The broker parses untrusted JSON. Coercing a field with bool() would
# make the string "false" TRUE, so a peer could drain the sidecar
# while believing it was not.


def _raw_request(sock_path: str, payload: dict) -> dict:
    """Send one raw request frame and read the response."""
    body = json.dumps(payload).encode("utf-8")
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
        sock.settimeout(10.0)
        sock.connect(sock_path)
        sock.sendall(body + b"\n")
        raw = b""
        while b"\n" not in raw:
            chunk = sock.recv(4096)
            if not chunk:
                break
            raw += chunk
    return json.loads(raw.split(b"\n")[0].decode("utf-8"))


def test_the_string_false_must_not_drain_the_sidecar(tmp_path):
    """A string "false" is not a boolean and must be refused."""
    calls = []

    class _RecordingAuthority(_FakeAuthority):
        def set_drain(self, draining):
            calls.append(draining)
            return {"draining": draining}

    sock_path = str(tmp_path / "broker.sock")
    broker = broker_mod.OperatorBroker(sock_path, _RecordingAuthority())
    try:
        broker.start()
        response = _raw_request(sock_path, {
            "v": broker_mod.BROKER_PROTOCOL_VERSION,
            "operation": "set_drain",
            "draining": "false"})
        assert response.get("ok") is False, (
            "a string drain value must be refused; got %r" % response)
        assert response.get("error") == "invalid_request", response
        assert not calls, (
            "a refused drain must never reach the authority; got %r"
            % calls)
    finally:
        broker.stop()


def test_a_missing_drain_value_is_refused(tmp_path):
    """A missing drain value must be refused, not defaulted."""
    calls = []

    class _RecordingAuthority(_FakeAuthority):
        def set_drain(self, draining):
            calls.append(draining)
            return {"draining": draining}

    sock_path = str(tmp_path / "broker.sock")
    broker = broker_mod.OperatorBroker(sock_path, _RecordingAuthority())
    try:
        broker.start()
        response = _raw_request(sock_path, {
            "v": broker_mod.BROKER_PROTOCOL_VERSION,
            "operation": "set_drain"})
        assert response.get("ok") is False, response
        assert not calls, (
            "a missing drain value must never reach the authority")
    finally:
        broker.stop()


def test_a_null_or_numeric_drain_value_is_refused(tmp_path):
    """null, integers, and lists are not booleans."""
    calls = []

    class _RecordingAuthority(_FakeAuthority):
        def set_drain(self, draining):
            calls.append(draining)
            return {"draining": draining}

    sock_path = str(tmp_path / "broker.sock")
    broker = broker_mod.OperatorBroker(sock_path, _RecordingAuthority())
    try:
        broker.start()
        for value in (None, 1, 0, "true", [], {}):
            response = _raw_request(sock_path, {
                "v": broker_mod.BROKER_PROTOCOL_VERSION,
                "operation": "set_drain",
                "draining": value})
            assert response.get("ok") is False, (
                "the drain value %r must be refused; got %r"
                % (value, response))
        assert not calls, (
            "a refused drain must never reach the authority; got %r"
            % calls)
    finally:
        broker.stop()


def test_a_real_boolean_drain_is_accepted(tmp_path):
    """The exact boolean still works -- the guard is not a blanket ban."""
    calls = []

    class _RecordingAuthority(_FakeAuthority):
        def set_drain(self, draining):
            calls.append(draining)
            return {"draining": draining}

    sock_path = str(tmp_path / "broker.sock")
    broker = broker_mod.OperatorBroker(sock_path, _RecordingAuthority())
    try:
        broker.start()
        for value in (True, False):
            response = _raw_request(sock_path, {
                "v": broker_mod.BROKER_PROTOCOL_VERSION,
                "operation": "set_drain",
                "draining": value})
            assert response.get("ok") is True, response
        assert calls == [True, False], calls
    finally:
        broker.stop()


def test_an_unsupported_protocol_version_is_refused(tmp_path):
    """An unknown version must be refused, not interpreted."""
    calls = []

    class _RecordingAuthority(_FakeAuthority):
        def set_drain(self, draining):
            calls.append(draining)
            return {"draining": draining}

    sock_path = str(tmp_path / "broker.sock")
    broker = broker_mod.OperatorBroker(sock_path, _RecordingAuthority())
    try:
        broker.start()
        for version in (0, 2, 99, None, "1"):
            response = _raw_request(sock_path, {
                "v": version,
                "operation": "set_drain",
                "draining": True})
            assert response.get("ok") is False, (
                "the protocol version %r must be refused; got %r"
                % (version, response))
            assert response.get("error") == "unsupported_protocol_version", (
                response)
        assert not calls, (
            "a request with an unsupported version must never reach the "
            "authority; got %r" % calls)
    finally:
        broker.stop()


def test_a_missing_protocol_version_is_refused(tmp_path):
    """A request without a version must be refused."""
    sock_path = str(tmp_path / "broker.sock")
    broker = broker_mod.OperatorBroker(sock_path, _FakeAuthority())
    try:
        broker.start()
        response = _raw_request(sock_path, {
            "operation": "authority_snapshot"})
        assert response.get("ok") is False, response
        assert response.get("error") == "unsupported_protocol_version", (
            response)
    finally:
        broker.stop()


# ---- a socket the broker may not CONNECT to is not proven dead ----------
#
# The endpoint's state is only known when the connect succeeds or is
# REFUSED. A socket whose path the broker is not allowed to connect to
# may be serving perfectly well to the peer that IS allowed to
# connect, so it must never be unlinked.
#
# The defect this pins: the probe collapsed every connect failure into
# "not live", so a permission error was read as proof that the socket
# was dead, and the broker unlinked a live socket.


def _inject_connect_errno(errno_value):
    """Make the broker's endpoint probe fail with a given errno."""
    real_socket = socket.socket

    class _FailingSocket(real_socket):
        def connect(self, address):
            raise OSError(errno_value, os.strerror(errno_value))

    return _FailingSocket


def _socket_inode(path):
    st = os.lstat(path)
    return (st.st_dev, st.st_ino)


def test_a_permission_denied_socket_is_not_classified_as_stale(tmp_path,
                                                                monkeypatch):
    """EACCES must refuse replacement, and the socket must survive."""
    sock_path = str(tmp_path / "broker.sock")
    # A REAL socket at the path, so the inode is meaningful.
    probe = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    probe.bind(sock_path)
    before = _socket_inode(sock_path)

    monkeypatch.setattr(broker_mod.socket, "socket",
                        _inject_connect_errno(13))  # EACCES
    broker = broker_mod.OperatorBroker(sock_path, _FakeAuthority())
    try:
        with pytest.raises(RuntimeError):
            broker.start()
    finally:
        try:
            probe.close()
        except OSError:
            pass

    assert os.path.exists(sock_path), (
        "a socket the broker could not connect to must not be removed: "
        "it may be serving a peer that IS allowed to connect")
    assert _socket_inode(sock_path) == before, (
        "the socket's inode must be unchanged: the broker unlinked a "
        "live socket it could not prove was dead")


def test_an_operation_not_permitted_socket_is_not_classified_as_stale(
        tmp_path, monkeypatch):
    """EPERM must refuse replacement too."""
    sock_path = str(tmp_path / "broker.sock")
    probe = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    probe.bind(sock_path)
    before = _socket_inode(sock_path)

    monkeypatch.setattr(broker_mod.socket, "socket",
                        _inject_connect_errno(1))  # EPERM
    broker = broker_mod.OperatorBroker(sock_path, _FakeAuthority())
    try:
        with pytest.raises(RuntimeError):
            broker.start()
    finally:
        try:
            probe.close()
        except OSError:
            pass

    assert os.path.exists(sock_path), (
        "an EPERM connect must not authorize removing the socket")
    assert _socket_inode(sock_path) == before, (
        "the socket's inode must be unchanged")


def test_a_connection_refused_socket_is_classified_as_stale(tmp_path,
                                                             monkeypatch):
    """ECONNREFUSED IS the accepted stale-endpoint result.

    A socket that exists with nobody listening on it is exactly the
    stale node the broker may replace.
    """
    sock_path = str(tmp_path / "broker.sock")
    probe = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    probe.bind(sock_path)
    try:
        # The real refusal: the node exists, but nothing accepts.
        stale = broker_mod.OperatorBroker(sock_path, _FakeAuthority())
        assert stale._is_stale_socket(sock_path) is True, (
            "a socket with no listener must be classified as stale")
    finally:
        probe.close()


def test_an_ambiguous_connect_failure_is_not_classified_as_stale(
        tmp_path, monkeypatch):
    """A failure with no errno at all is ambiguous, so it refuses."""
    sock_path = str(tmp_path / "broker.sock")
    probe = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    probe.bind(sock_path)

    class _NoErrnoSocket(socket.socket):
        def connect(self, address):
            raise OSError("an ambiguous failure")

    monkeypatch.setattr(broker_mod.socket, "socket", _NoErrnoSocket)
    broker = broker_mod.OperatorBroker(sock_path, _FakeAuthority())
    try:
        assert broker._is_stale_socket(sock_path) is False, (
            "a connect failure with no errno is ambiguous: the endpoint's "
            "state is unknown, so the socket must not be removed")
    finally:
        try:
            probe.close()
        except OSError:
            pass


def test_the_probe_preserves_the_connection_errno(tmp_path):
    """The probe reports the errno rather than collapsing it."""
    sock_path = str(tmp_path / "broker.sock")
    probe = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    probe.bind(sock_path)
    broker = broker_mod.OperatorBroker(sock_path, _FakeAuthority())
    try:
        live, errno = broker._probe_endpoint(sock_path)
        assert live is False, "nothing is listening on the probe socket"
        assert errno == 111, (  # ECONNREFUSED
            "the probe must preserve the connection errno; got %r" % errno)
    finally:
        probe.close()


# ---- the stale-socket cleanup must not remove a REPLACEMENT -----------
#
# The probe and the unlink are two operations, so the entry at the
# path can CHANGE between them. The identity recorded by the probe is
# therefore re-verified immediately before the unlink: a changed path
# is a different object, and removing it would destroy whatever now
# occupies the path.


def test_a_replaced_path_is_not_removed(tmp_path, monkeypatch):
    """A path replaced between the probe and the unlink must survive."""
    sock_path = str(tmp_path / "broker.sock")
    # A stale socket: a node with nobody listening on it.
    stale = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    stale.bind(sock_path)
    stale.close()

    broker = broker_mod.OperatorBroker(sock_path, _FakeAuthority())
    real_lstat = os.lstat
    state = {"probed": False}

    def _replacing_lstat(path):
        """Replace the path AFTER the stale probe has established it."""
        st = real_lstat(path)
        if str(path) != sock_path:
            return st
        if not state["probed"]:
            # The probe's own lstat: record the identity, but leave
            # the path alone.
            return st
        # The RECHECK's lstat: the path has been replaced since the
        # probe, so the recheck must see a DIFFERENT object.
        try:
            os.unlink(path)
            with open(path, "w", encoding="utf-8") as fh:
                fh.write("replacement content")
        except OSError:
            pass
        state["probed"] = False
        return real_lstat(path)

    # The probe happens inside _stale_socket_identity; the recheck
    # happens in start(). Only the SECOND lstat of the path replaces
    # it, so the replacement lands exactly between the two.
    real_identity = broker._stale_socket_identity

    def _probing_identity(path):
        result = real_identity(path)
        state["probed"] = True
        return result

    monkeypatch.setattr(broker, "_stale_socket_identity", _probing_identity)
    monkeypatch.setattr(broker_mod.os, "lstat", _replacing_lstat)
    with pytest.raises(RuntimeError):
        broker.start()

    # The replacement must NOT have been removed: it is a different
    # object from the stale socket the broker probed.
    with open(sock_path, "r", encoding="utf-8") as fh:
        content = fh.read()
    assert content == "replacement content", (
        "the broker removed a path that was REPLACED after the stale "
        "probe: it must re-verify the identity before cleaning up")


def test_the_startup_lock_is_derived_from_the_socket_path(tmp_path):
    """Cooperating brokers must contend for the SAME lock.

    A per-process lock file would let two brokers take different locks
    and race exactly as before.
    """
    sock_path = str(tmp_path / "broker.sock")
    broker = broker_mod.OperatorBroker(sock_path, _FakeAuthority())
    fd = broker._startup_lock(sock_path)
    try:
        assert fd is not None
        # The lock file is derived from the socket path, so every
        # instance contending for that path uses the same file.
        expected = sock_path + broker_mod.BROKER_START_LOCK_SUFFIX
        assert os.path.exists(expected), (
            "the startup lock must live beside the socket path, at %s"
            % expected)
        # A DIFFERENT socket path gets a DIFFERENT lock: the lock
        # identifies the contended resource, not the process.
        other_path = str(tmp_path / "other.sock")
        other = broker_mod.OperatorBroker(other_path, _FakeAuthority())
        fd2 = other._startup_lock(other_path)
        try:
            assert fd2 is not None
            assert os.path.exists(
                other_path + broker_mod.BROKER_START_LOCK_SUFFIX)
        finally:
            try:
                os.close(fd2)
            except OSError:
                pass
    finally:
        try:
            os.close(fd)
        except OSError:
            pass


def test_the_startup_lock_is_bounded_and_never_hangs(tmp_path):
    """A contended startup lock must fail closed, not hang.

    ``flock`` conflicts per open file description, so a second
    acquisition in the SAME process conflicts too. A blocking acquire
    would therefore hang the startup forever; the wait is bounded and
    the refusal is reported.
    """
    sock_path = str(tmp_path / "broker.sock")
    broker = broker_mod.OperatorBroker(sock_path, _FakeAuthority())
    fd = broker._startup_lock(sock_path)
    assert fd is not None
    try:
        # A second broker on the same path cannot get the lock while
        # this one holds it -- and it must return, not block.
        other = broker_mod.OperatorBroker(sock_path, _FakeAuthority())
        original = broker_mod.BROKER_START_LOCK_TIMEOUT_S
        broker_mod.BROKER_START_LOCK_TIMEOUT_S = 0.2
        try:
            with pytest.raises(
                    broker_mod.OperatorBrokerStartupLockUnavailable):
                other._startup_lock(sock_path)
        finally:
            broker_mod.BROKER_START_LOCK_TIMEOUT_S = original
    finally:
        try:
            os.close(fd)
        except OSError:
            pass


def test_a_live_socket_is_still_refused_with_the_startup_lock(tmp_path):
    """The startup lock must not weaken the live-socket refusal."""
    sock_path = str(tmp_path / "broker.sock")
    owner = broker_mod.OperatorBroker(sock_path, _FakeAuthority())
    try:
        owner.start()
        intruder = broker_mod.OperatorBroker(sock_path, _FakeAuthority())
        with pytest.raises(RuntimeError):
            intruder.start()
        # The owner's socket is intact.
        assert os.path.exists(sock_path)
        import stat as _stat
        assert _stat.S_ISSOCK(os.lstat(sock_path).st_mode), (
            "the live socket must not have been replaced")
    finally:
        owner.stop()


# ---- the broker's peer authorization ------------------------------------
#
# The broker's socket is group-accessible, so WHOEVER IS IN THAT GROUP
# can CONNECT. Connection is not authorization: the set of UIDs
# permitted to invoke the broker's operator mutations must be stated
# EXPLICITLY, and a peer outside it refused.
#
# This is PEER authorization, not APPLICATION authorization. It
# establishes WHO may ask; it does not establish that the request is
# itself an authorized operator ACTION. The application-level
# authorization stays with the gateway's authenticated operator-control
# path, and neither substitutes for the other.


def test_a_peer_outside_the_allow_list_is_refused(tmp_path):
    """A peer that is not on the allow-list cannot invoke an operation."""
    calls = []

    class _RecordingAuthority(_FakeAuthority):
        def set_drain(self, draining):
            calls.append(draining)
            return {"draining": draining}

    sock_path = str(tmp_path / "broker.sock")
    # This process's UID is NOT on the allow-list.
    broker = broker_mod.OperatorBroker(sock_path, _RecordingAuthority(),
                                       allowed_peer_uids=[os.getuid() + 1000])
    try:
        broker.start()
        response = _raw_request(sock_path, {
            "v": broker_mod.BROKER_PROTOCOL_VERSION,
            "operation": "set_drain",
            "draining": True})
        assert response.get("ok") is False, (
            "a peer outside the allow-list must be refused; got %r"
            % response)
        assert response.get("error") == "unauthorized_peer", response
        assert not calls, (
            "an unauthorized peer must never reach the authority; got %r"
            % calls)
    finally:
        broker.stop()


def test_a_peer_on_the_allow_list_is_served(tmp_path):
    """A peer on the allow-list is served normally."""
    sock_path = str(tmp_path / "broker.sock")
    broker = broker_mod.OperatorBroker(sock_path, _FakeAuthority(),
                                       allowed_peer_uids=[os.getuid()])
    try:
        broker.start()
        response = _raw_request(sock_path, {
            "v": broker_mod.BROKER_PROTOCOL_VERSION,
            "operation": "authority_snapshot"})
        assert response.get("ok") is True, (
            "a peer on the allow-list must be served; got %r" % response)
    finally:
        broker.stop()


def test_an_unidentified_peer_is_refused(tmp_path, monkeypatch):
    """A peer whose credentials cannot be read is never authorized."""
    sock_path = str(tmp_path / "broker.sock")
    broker = broker_mod.OperatorBroker(sock_path, _FakeAuthority(),
                                       allowed_peer_uids=[os.getuid()])
    # The kernel's peer credentials are unavailable.
    monkeypatch.setattr(broker_mod, "_peer_uid", lambda conn: None)
    try:
        broker.start()
        response = _raw_request(sock_path, {
            "v": broker_mod.BROKER_PROTOCOL_VERSION,
            "operation": "authority_snapshot"})
        assert response.get("ok") is False, (
            "an unidentified peer must be refused; got %r" % response)
        assert response.get("error") == "unauthorized_peer", response
    finally:
        broker.stop()


def test_no_allow_list_permits_any_peer_that_can_connect(tmp_path):
    """With no explicit policy, the socket's own mode is the boundary.

    That is correct only in the single-identity layout, where the
    socket is owner-only.
    """
    sock_path = str(tmp_path / "broker.sock")
    broker = broker_mod.OperatorBroker(sock_path, _FakeAuthority())
    assert broker._allowed_peer_uids is None, (
        "no explicit allow-list must be represented as None, not as an "
        "empty set that would refuse every peer")
    try:
        broker.start()
        response = _raw_request(sock_path, {
            "v": broker_mod.BROKER_PROTOCOL_VERSION,
            "operation": "authority_snapshot"})
        assert response.get("ok") is True, response
    finally:
        broker.stop()


def test_the_peer_uid_is_read_from_the_kernel(tmp_path):
    """The peer's identity comes from the kernel, not the request."""
    sock_path = str(tmp_path / "broker.sock")
    broker = broker_mod.OperatorBroker(sock_path, _FakeAuthority())
    try:
        broker.start()
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
            sock.settimeout(10.0)
            sock.connect(sock_path)
            uid = broker_mod._peer_uid(sock)
        assert uid == os.getuid(), (
            "the peer UID must be the connecting process's real UID; "
            "got %r, expected %r" % (uid, os.getuid()))
    finally:
        broker.stop()


def test_the_runner_reads_the_allowed_peer_uids(monkeypatch):
    """The shipped runner must apply the allow-list."""
    import importlib.util
    spec = importlib.util.spec_from_file_location(
        "locus_runner_authz", RUNNER)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    monkeypatch.setenv(broker_mod.BROKER_ALLOWED_PEER_UIDS_ENV, "1000,1001")
    assert module._resolve_allowed_peer_uids() == [1000, 1001]

    # An UNSET policy is FATAL: the shipped entrypoint requires an
    # explicit allow-list, because the broker's socket is
    # group-accessible and "can connect" must not silently mean "may
    # drain the sidecar".
    monkeypatch.delenv(broker_mod.BROKER_ALLOWED_PEER_UIDS_ENV)
    with pytest.raises(SystemExit) as excinfo:
        module._resolve_allowed_peer_uids()
    assert excinfo.value.code == 2, (
        "the shipped entrypoint must refuse to start without an "
        "explicit peer allow-list")

    # An unparseable policy is FATAL too, never "everybody permitted".
    monkeypatch.setenv(broker_mod.BROKER_ALLOWED_PEER_UIDS_ENV, "not-a-uid")
    with pytest.raises(SystemExit) as excinfo:
        module._resolve_allowed_peer_uids()
    assert excinfo.value.code == 2, (
        "an unreadable peer policy must fail closed")


def test_the_runner_applies_the_allow_list_to_the_broker(monkeypatch):
    """The runner must pass the policy to the broker it constructs."""
    import importlib.util
    spec = importlib.util.spec_from_file_location(
        "locus_runner_authz2", RUNNER)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    source = _runner_source()
    assert "allowed_peer_uids=" in source, (
        "the shipped runner must pass the peer allow-list to the broker")
    assert "BROKER_ALLOWED_PEER_UIDS_ENV" in source, (
        "the shipped runner must read the peer allow-list from the "
        "environment")
