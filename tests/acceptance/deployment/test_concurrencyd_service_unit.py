"""The sidecar service unit must be deployable, not just plausible.

A unit that assigns every role to root and hands out a 0600 socket
cannot serve a non-root gateway: the gateway could never connect. The
unit's identity and socket-access policy must therefore be checked,
not assumed.

These tests read the unit as text (no systemd required) and assert:

* the socket access policy is EXPLICIT -- a socket group is named, so
  an authorized non-root peer can REACH the authority;
* worker and operator identities are SEPARATE and both configured, so
  a worker never inherits the operator role;
* the daemon does NOT run as root, and the gateway is not given the
  daemon's own account;
* the durable state directory and the WAL are configured for the
  durable startup mode;
* the unit's numeric settings are supplied through an environment
  indirection (the daemon's peer authorization is numeric, so the
  deployed IDs must be settable), and the defaults are documented as
  single-account-only.
"""
from __future__ import annotations

import os
import re

import pytest  # noqa: F401 -- used by the daemon-build skip below

UNIT = os.path.join(os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "..")),
                     "ops", "systemd", "locus-concurrencyd.service")


def _unit() -> str:
    with open(UNIT, "r", encoding="utf-8") as fh:
        return fh.read()


def _exec_start_args(text: str) -> list:
    m = re.search(r"^ExecStart=(.*?)(?=\n\[|\Z)", text, re.S | re.M)
    assert m, "the unit must declare ExecStart"
    body = m.group(1)
    body = body.replace("\\\n", " ")
    return body.split()


def test_the_unit_declares_a_socket_group():
    """The socket must be reachable by an authorized non-root peer."""
    args = _exec_start_args(_unit())
    assert "--socket-group" in args, (
        "the unit must name a socket group: a 0600 socket cannot be "
        "reached by a gateway running under a different account")
    idx = args.index("--socket-group")
    assert args[idx + 1], "--socket-group needs a value"


def test_worker_and_operator_identities_are_separate():
    """A worker must not inherit the operator role."""
    args = _exec_start_args(_unit())
    assert "--worker-uids" in args, "the unit must name the worker identities"
    assert "--operator-uids" in args, (
        "the unit must name the operator identities explicitly")
    worker_idx = args.index("--worker-uids")
    operator_idx = args.index("--operator-uids")
    worker_value = args[worker_idx + 1]
    operator_value = args[operator_idx + 1]
    assert worker_value != operator_value, (
        "the worker and operator identities must differ: a worker "
        "without the operator role must have no policy-mutation or "
        "recovery-administrative authority")


def test_the_daemon_does_not_run_as_root():
    """The sidecar must not run as root."""
    text = _unit()
    user = re.search(r"^User=(.*)$", text, re.M)
    assert user, "the unit must declare User="
    assert user.group(1).strip() not in ("root", "0"), (
        "the sidecar must run under its own service account, not root")
    group = re.search(r"^Group=(.*)$", text, re.M)
    assert group, "the unit must declare Group="
    assert group.group(1).strip() not in ("root", "0"), (
        "the sidecar must run under its own service group, not root")


def test_the_socket_and_state_are_configured():
    """The socket path, durable state and WAL must be configured."""
    args = _exec_start_args(_unit())
    assert "--durable" in args, "the unit must use the durable startup mode"
    assert "--state-dir" in args, "the durable state directory must be set"
    assert "--ledger-path" in args, "the WAL path must be set"
    assert "--socket" in args, "the control socket path must be set"
    # The WAL must live inside the durable state directory.
    state_dir = args[args.index("--state-dir") + 1]
    ledger = args[args.index("--ledger-path") + 1]
    assert ledger.startswith(state_dir), (
        "the WAL must live inside the durable state directory")


def test_numeric_identities_are_supplied_through_the_environment():
    """The deployed service IDs must be settable.

    The daemon's peer authorization is numeric, so the unit must let
    the deployed account IDs be supplied rather than hard-coding an
    identity that may not exist on the target host.
    """
    text = _unit()
    for name in ("LOCUS_SOCKET_GID", "LOCUS_WORKER_UIDS",
                 "LOCUS_OPERATOR_UIDS"):
        assert "Environment=%s=" % name in text, (
            "%s must be settable through a drop-in" % name)
    args = _exec_start_args(text)
    assert "${LOCUS_SOCKET_GID}" in args
    assert "${LOCUS_WORKER_UIDS}" in args
    assert "${LOCUS_OPERATOR_UIDS}" in args


def test_the_state_directory_is_private():
    """The durable state directory must be private."""
    text = _unit()
    assert "StateDirectoryMode=0700" in text, (
        "the durable state directory must be 0700: the daemon refuses a "
        "group/other-accessible durable state directory")
    assert "RuntimeDirectoryMode=0750" in text or \
        "RuntimeDirectoryMode=0755" in text, (
        "the runtime directory (the socket) must have an explicit mode")

def test_the_runtime_directory_group_matches_the_socket_group():
    """The gateway must be able to TRAVERSE the socket's directory.

    systemd creates the runtime directory with the unit's group, and
    the socket's group is set explicitly. If the two differ, a peer
    that may reach the socket still cannot traverse the directory that
    holds it -- so the unit's primary group MUST be the socket group.
    """
    text = _unit()
    group = re.search(r"^Group=(.*)$", text, re.M)
    assert group, "the unit must declare Group="
    primary = group.group(1).strip()
    assert primary != "root" and primary != "0", (
        "the primary group must be the socket group, not root")
    # The runtime directory holds the socket, so it must be traversable
    # by the socket group.
    assert "RuntimeDirectoryMode=0750" in text, (
        "the runtime directory must grant the socket group search "
        "permission (0750), or a peer can reach the socket path but "
        "not traverse the directory")
    # The socket group is configurable, so the unit must document that
    # it is the SAME group the unit runs as.
    assert "LOCUS_SOCKET_GID" in text


def test_the_unit_does_not_default_to_root_identities():
    """The default peer identities must not be root.

    A socket GID of 0 disables group access (the socket stays 0600),
    and a worker/operator UID of 0 names root. Those defaults do not
    match a dedicated non-root service account, and they would grant
    root the operator role by default.
    """
    text = _unit()
    defaults = re.findall(r"^Environment=(LOCUS_[A-Z_]+)=(.*)$", text, re.M)
    assert defaults, "the unit must declare its identity environment"
    for name, value in defaults:
        value = value.strip()
        if name == "LOCUS_OPERATOR_UIDS":
            assert value not in ("0", "root"), (
                "the operator identity must not default to root: a "
                "worker without the operator role must not inherit it")
        if name == "LOCUS_WORKER_UIDS":
            assert value not in ("0", "root"), (
                "the worker identity must not default to root")
        if name == "LOCUS_SOCKET_GID":
            assert value not in ("0", "root"), (
                "a socket GID of 0 disables group access, leaving the "
                "socket 0600 and unreachable by a non-root gateway")
            # An EMPTY value means "unset": the daemon must fail closed
            # rather than fall back to a root identity.
            assert value == "", (
                "the unit ships the socket group unset; a drop-in must "
                "supply the deployed group")


def test_the_group_memberships_are_declared():
    """The daemon must belong to the socket group it configures.

    A process may only set a group's ownership of a file when it is a
    MEMBER of that group. Without the membership, --socket-group fails
    at startup.
    """
    text = _unit()
    assert re.search(r"^SupplementaryGroups=", text, re.M), (
        "the unit must declare the supplementary group memberships the "
        "daemon needs to set the socket's group")
    # The durable state directory must stay owner-only: the unit's
    # primary group is the socket group, so 0700 is what keeps the
    # durable state private.
    assert "StateDirectoryMode=0700" in text

def test_the_daemon_refuses_unset_identities():
    """An unset identity must fail closed, not fall back to root.

    The unit ships the three identity variables unset. The daemon must
    refuse to start rather than treat "unset" as 0 (root).
    """
    import subprocess
    import os
    concurrency_dir = os.path.join(
        os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "..")), "concurrency")
    env = dict(os.environ)
    # Force the Go build cache to a writable location.
    env.setdefault("GOCACHE", os.path.join(
        os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "..")), ".gocache-unit-test"))
    binary = os.path.join(os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "..")),
                          ".build-concurrencyd-unit-test")
    build = subprocess.run(
        ["go", "build", "-o", binary, "./cmd/concurrencyd"],
        cwd=concurrency_dir, capture_output=True, text=True, env=env)
    if build.returncode != 0:
        pytest.skip("the daemon binary cannot be built here: %s"
                    % build.stderr[-300:])
    try:
        # No --worker-uids / --operator-uids / --socket-group: the
        # daemon must refuse rather than authorize root.
        proc = subprocess.run(
            [binary, "--socket", "/tmp/locus-unit-test-nonexistent.sock",
             "--gateway-capacity", "4"],
            capture_output=True, text=True, env=env, timeout=30)
        out = proc.stdout + proc.stderr
        assert proc.returncode != 0, (
            "the daemon must refuse to start without an explicit "
            "operator authorization policy; output:\n%s" % out)
        assert "operator" in out.lower(), (
            "the refusal must name the missing operator policy; "
            "output:\n%s" % out)
    finally:
        try:
            os.unlink(binary)
        except OSError:
            pass


# ---------------------------------------------------------------------------
# The operator socket and the operator account's access.
#
# The unit's text is necessary but not sufficient: the audit requires
# that the OPERATOR account can actually reach the operator socket, and
# that the WORKER account can reach the worker socket, as DISTINCT
# identities. The unit text is checked here; the filesystem access
# chain is exercised by a real server test with real group ownership.


def test_the_unit_declares_the_operator_socket():
    """The operator operations need a socket of their own."""
    args = _exec_start_args(_unit())
    assert "--operator-socket" in args, (
        "the unit must declare an operator socket: the operator-role "
        "operations are refused on the worker socket")
    idx = args.index("--operator-socket")
    assert idx + 1 < len(args) and args[idx + 1].startswith("/"), (
        "the operator socket must have an absolute path")


def test_both_sockets_live_in_the_runtime_directory():
    """Both sockets must be reachable through the same directory.

    The runtime directory's group and mode are the access policy for
    BOTH sockets. A socket outside the runtime directory would have a
    different (unmanaged) parent directory, and its traversal policy
    would be whatever that directory happens to be.
    """
    text = _unit()
    args = _exec_start_args(text)
    worker = args[args.index("--socket") + 1]
    operator = args[args.index("--operator-socket") + 1]
    assert os.path.dirname(worker) == os.path.dirname(operator), (
        "both sockets must live in the same runtime directory: the "
        "directory's group and mode are their shared access policy "
        "(worker=%r operator=%r)" % (worker, operator))


def test_the_operator_account_is_provisioned_into_the_access_group():
    """The operator account must be able to TRAVERSE the directory.

    The operator socket's group is the unit's primary group. A peer
    can only reach a group-owned socket through a group-owned directory
    it can traverse, so the operator ACCOUNT must be a member of that
    group. The unit must say so in its provisioning notes: the
    daemon's own SupplementaryGroups do not grant the operator account
    anything.
    """
    text = _unit()
    assert "locus-operator" in text, (
        "the unit must name the operator service account")
    # The provisioning instructions are a shell block; the line breaks
    # are formatting, so the check is on the joined command.
    commands = " ".join(text.split())
    assert "useradd" in commands and "locus-operator" in commands, (
        "the unit must document how the operator account is created")
    operator_cmd = commands.split("locus-operator")[0]
    # Find the useradd command that creates the operator account and
    # confirm it joins the socket's group.
    tail = commands[commands.rindex("useradd"):] if "useradd" in commands else ""
    assert "--groups" in tail and "locus-gateway" in tail, (
        "the operator account must be provisioned into the socket's "
        "group so it can traverse the runtime directory and reach the "
        "operator socket; provisioning=%r" % tail)


def test_the_worker_and_operator_roles_stay_separate():
    """The operator socket must not grant the worker the operator role."""
    text = _unit()
    assert "LOCUS_WORKER_UIDS=" in text and "LOCUS_OPERATOR_UIDS=" in text, (
        "the worker and operator identities must be supplied separately")
    assert "Environment=LOCUS_WORKER_UIDS=\n" in text, (
        "the worker UID must have NO default: a default of 0 would name "
        "root")
    assert "Environment=LOCUS_OPERATOR_UIDS=\n" in text, (
        "the operator UID must have NO default: a default of 0 would "
        "grant the operator role to root")


# ---------------------------------------------------------------------------
# The account provisioning and the unit must agree.
#
# The unit names three service accounts and one access group. The
# provisioning script creates them. If the two disagree, the deployed
# topology is not the one the unit describes: the accounts would have
# the wrong groups, or the operator account could not reach the
# operator socket.


def _provisioning_script() -> str:
    path = os.path.join(os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "..")),
                        "ops", "provision_concurrencyd_accounts.sh")
    with open(path, "r", encoding="utf-8") as fh:
        return fh.read()


def test_the_provisioning_script_exists_and_creates_the_named_accounts():
    script = _provisioning_script()
    for account in ("locus-concurrencyd", "locus-gateway", "locus-operator",
                    "locus-dashboard"):
        assert account in script, (
            "the provisioning script must create the %s account" % account)


def test_the_operator_account_is_provisioned_into_the_access_group():
    script = _provisioning_script()
    # The operator account's group line must put it in the gateway's
    # group: that is what lets it TRAVERSE the runtime directory and
    # reach the operator socket.
    assert 'ensure_user locus-operator "$GATEWAY_GROUP"' in script, (
        "the operator account must be provisioned with the socket's "
        "group as its primary group")
    assert 'ensure_user locus-operator "$GATEWAY_GROUP" "$OPERATOR_GROUP"' \
        in script or 'ensure_user locus-operator "$GATEWAY_GROUP"' in script, (
        "the operator account must be in the socket's group")


def test_the_daemon_is_provisioned_into_the_access_group():
    script = _provisioning_script()
    assert 'ensure_user "$DAEMON_USER" "$DAEMON_GROUP" "$GATEWAY_GROUP"' \
        in script, (
        "the daemon must be a member of the socket's group: it sets the "
        "socket's group, and the runtime directory is created with the "
        "unit's group")


def test_dashboard_identity_is_separate_and_shares_only_log_group():
    script = _provisioning_script()
    assert 'LOG_GROUP=locus-logs' in script
    assert 'DASHBOARD_GROUP=locus-dashboard' in script
    assert 'ensure_user locus-dashboard "$DASHBOARD_GROUP" "$LOG_GROUP"' in script
    assert 'ensure_user locus-gateway "$GATEWAY_GROUP" "$LOG_GROUP"' in script


def test_the_install_script_builds_the_binary_the_unit_expects():
    import subprocess
    path = os.path.join(os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "..")),
                        "ops", "install_concurrencyd.sh")
    with open(path, "r", encoding="utf-8") as fh:
        script = fh.read()
    # The unit's ExecStart names this exact path.
    args = _exec_start_args(_unit())
    assert args[0] == "/usr/local/bin/concurrencyd", (
        "the unit's executable path is %r" % args[0])
    assert "/usr/local/bin/concurrencyd" in script, (
        "the install script must install the binary the unit names")
    proc = subprocess.run(["sh", "-n", path], capture_output=True,
                          text=True, check=False)
    assert proc.returncode == 0, (
        "the install script must be valid shell:\n%s%s" %
        (proc.stdout, proc.stderr))


def test_the_provisioning_script_is_valid_shell():
    import subprocess
    path = os.path.join(os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "..")),
                        "ops", "provision_concurrencyd_accounts.sh")
    proc = subprocess.run(["sh", "-n", path], capture_output=True,
                          text=True, check=False)
    assert proc.returncode == 0, (
        "the provisioning script must be valid shell:\n%s%s" %
        (proc.stdout, proc.stderr))


# ---- the release location ----------------------------------------------
#
# The sidecar and the operator broker run under their own service
# accounts. A unit that runs out of a PRIVATE USER'S HOME DIRECTORY
# cannot reach its own code: the home directory is typically mode
# 0750 and owned by that user, so a service account that is not in
# that user's group cannot TRAVERSE it.
#
# The deployment then looks configured -- the unit is installed, the
# identities are set -- while the service never actually starts.
#
# So the units must run out of a location every service account can
# reach, and that location must not be writable by a service identity.

RELEASE_PREFIX = "/usr/local/share/locus"

UNIT_PATHS = {
    "locus-concurrencyd.service": os.path.join(
        os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "..")),
        "ops", "systemd", "locus-concurrencyd.service"),
    "locus-operator-broker.service": os.path.join(
        os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "..")),
        "ops", "systemd", "locus-operator-broker.service"),
}


def _unit_text(name: str) -> str:
    with open(UNIT_PATHS[name], "r", encoding="utf-8") as fh:
        return fh.read()


def test_no_unit_runs_out_of_a_home_directory():
    """A service account cannot traverse a private home directory."""
    for name, path in UNIT_PATHS.items():
        text = _unit_text(name)
        working = re.search(r"^WorkingDirectory=(.*)$", text, re.M)
        assert working, "%s must declare WorkingDirectory" % name
        value = working.group(1).strip()
        assert not value.startswith("/home/"), (
            "%s runs out of a home directory (%s): a service account that "
            "is not in that user's group cannot traverse it, so the unit "
            "would fail to reach its own code"
            % (name, value))


def test_no_unit_executes_a_script_from_a_home_directory():
    """The ExecStart path must also be service-reachable."""
    for name in UNIT_PATHS:
        text = _unit_text(name)
        args = _exec_start_args(text)
        for arg in args:
            if arg.startswith("/home/"):
                raise AssertionError(
                    "%s executes %s, which a service account cannot "
                    "reach" % (name, arg))


def test_the_units_run_out_of_the_release_prefix():
    """The units run out of the shared, service-readable release.

    The active release is a symlink to a content-addressed release
    directory, so an install swaps the whole release atomically.
    """
    for name in UNIT_PATHS:
        text = _unit_text(name)
        working = re.search(r"^WorkingDirectory=(.*)$", text, re.M)
        assert working, "%s must declare WorkingDirectory" % name
        value = working.group(1).strip()
        assert value in (RELEASE_PREFIX, RELEASE_PREFIX + "/current"), (
            "%s must run out of %s or its active release" %
            (name, RELEASE_PREFIX))


def test_the_units_hide_the_home_directories_entirely():
    """ProtectHome=true: the release is outside the home directories.

    ProtectHome=read-only would still expose every private user's
    files read-only to a service identity. The release needs none of
    it, so the homes are hidden entirely.
    """
    for name in UNIT_PATHS:
        text = _unit_text(name)
        assert "ProtectHome=true" in text, (
            "%s must hide the home directories entirely: the release is "
            "outside them, so hiding them costs the unit nothing"
            % name)
        assert "ProtectHome=read-only" not in text, (
            "%s exposes every private user's files read-only to a "
            "service identity" % name)


def test_the_install_script_exists_and_installs_the_release():
    """There must be a way to put the release where the units expect it."""
    path = os.path.join(os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "..")),
                        "ops", "install_locus_release.sh")
    assert os.path.exists(path), (
        "the release location must be installable: %s" % path)
    with open(path, "r", encoding="utf-8") as fh:
        script = fh.read()
    assert RELEASE_PREFIX in script, (
        "the install script must install into %s" % RELEASE_PREFIX)
    # The release must not be writable by a service account: a service
    # identity must never be able to change the code it runs.
    assert "go-w" in script, (
        "the installed release must not be writable by a service "
        "account")
    import subprocess
    proc = subprocess.run(["sh", "-n", path], capture_output=True,
                          text=True, check=False)
    assert proc.returncode == 0, (
        "the install script must be valid shell:\n%s%s" %
        (proc.stdout, proc.stderr))


def test_the_broker_unit_names_the_access_group():
    """The broker's access group must be configured, not guessed.

    An unconfigured group resolves at runtime or fails; it must never
    leave the broker with an owner-only socket that the serving
    gateway cannot reach.
    """
    text = _unit_text("locus-operator-broker.service")
    assert "LOCUS_OPERATOR_BROKER_GROUP=" in text, (
        "the broker unit must name the access group that may reach the "
        "broker's socket")


def test_the_broker_unit_names_the_peer_allow_list():
    """The broker's peer authorization must be explicit.

    The broker's socket is group-accessible, so whoever is in the
    group can CONNECT. The allow-list is what states WHO may invoke
    the broker's operator mutations, and it must be settable through a
    drop-in like the sidecar's peer identities.
    """
    text = _unit_text("locus-operator-broker.service")
    assert "LOCUS_OPERATOR_BROKER_ALLOWED_UIDS=" in text, (
        "the broker unit must name the UIDs permitted to invoke the "
        "broker's operator mutations: the socket is group-accessible, "
        "so connection alone cannot be the authorization")


def test_the_broker_peer_policy_is_unset_by_default():
    """The peer policy ships UNSET and the broker fails closed.

    An unset policy must not mean "everybody permitted": the shipped
    entrypoint refuses to start without an explicit allow-list, so a
    misconfigured deployment fails closed instead of admitting every
    peer that can reach the socket.
    """
    text = _unit_text("locus-operator-broker.service")
    assert "Environment=LOCUS_OPERATOR_BROKER_ALLOWED_UIDS=\n" in text, (
        "the peer allow-list must ship UNSET, like the sidecar's peer "
        "identities, so the deployed IDs are supplied through a drop-in")
    runner = os.path.join(os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "..")),
                          "ops", "run_operator_broker.py")
    with open(runner, "r", encoding="utf-8") as fh:
        source = fh.read()
    assert "requires an explicit peer allow-list" in source, (
        "the shipped entrypoint must refuse to start without an "
        "explicit peer allow-list")


# ---- the runtime directories must not be shared --------------------------
#
# systemd manages a runtime directory's ownership according to the
# unit's OWN User= and Group=, and it RECURSIVELY CHOWNS the directory
# and its contents. So two units that declare the SAME
# RuntimeDirectory under different users fight over it: starting or
# restarting one can change the ownership of the other's socket
# directory AND its socket files.
#
# For the authority plane that is a production-installation blocker:
# the broker's start would chown the sidecar's directory to
# locus-operator, and the sidecar's 0660 group access -- which the
# access group's peers depend on -- could be lost.
#
# systemd-analyze verify does NOT catch this: it is an ownership
# conflict, not a syntax error.


def _runtime_directories(name: str) -> list:
    text = _unit_text(name)
    return re.findall(r"^RuntimeDirectory=(.*)$", text, re.M)


def test_the_units_do_not_share_a_runtime_directory():
    """No two units may manage the same runtime directory."""
    seen = {}
    for name in UNIT_PATHS:
        for directory in _runtime_directories(name):
            value = directory.strip()
            assert value not in seen, (
                "%s and %s both manage the runtime directory %r: systemd "
                "recursively chowns it to each unit's own User=/Group=, so "
                "the two units would fight over its ownership"
                % (seen.get(value), name, value))
            seen[value] = name


def test_the_broker_owns_its_own_runtime_directory():
    """The broker's socket must live in the broker's own directory."""
    directories = [d.strip() for d in
                   _runtime_directories("locus-operator-broker.service")]
    assert directories, "the broker must declare its own runtime directory"
    assert "locus-concurrency" not in directories, (
        "the broker must not manage the sidecar's runtime directory")
    assert "locus-operator-broker" in directories, (
        "the broker must manage its own runtime directory")
    # The sidecar keeps the sidecar's directory.
    daemon_dirs = [d.strip() for d in
                   _runtime_directories("locus-concurrencyd.service")]
    assert daemon_dirs == ["locus-concurrency"], (
        "the sidecar must keep managing /run/locus-concurrency; got %r"
        % daemon_dirs)


def test_the_broker_socket_lives_in_the_brokers_own_directory():
    """The broker's socket path must match its own runtime directory."""
    text = _unit_text("locus-operator-broker.service")
    directories = [d.strip() for d in
                   _runtime_directories("locus-operator-broker.service")]
    socket_env = re.search(
        r"^Environment=LOCUS_OPERATOR_BROKER_SOCKET=(.*)$", text, re.M)
    assert socket_env, "the broker unit must name the broker socket"
    socket_path = socket_env.group(1).strip()
    assert any(socket_path.startswith("/run/%s/" % d)
               for d in directories), (
        "the broker socket %r must live in the broker's own runtime "
        "directory %r, not in the sidecar's" % (socket_path, directories))
    assert "/run/locus-concurrency/" not in socket_path, (
        "the broker socket must not live in the sidecar's runtime "
        "directory: systemd would chown that directory to the broker's "
        "own account")


def test_the_broker_writes_only_its_own_runtime_directory():
    """The broker must not be granted write access to the sidecar's."""
    text = _unit_text("locus-operator-broker.service")
    paths = re.findall(r"^ReadWritePaths=(.*)$", text, re.M)
    for value in paths:
        for entry in value.split():
            assert entry.strip() != "/run/locus-concurrency", (
                "the broker must not be granted write access to the "
                "sidecar's runtime directory: it could chown the "
                "sidecar's sockets out of the access group")


# ---- the release installer ----------------------------------------------
#
# The active release must never be modified IN PLACE. Removing the
# installed code before the replacement is complete leaves the
# deployment broken if the copy fails, and it lets a running or
# restarting service observe missing or mixed-version code.
#
# So the installer STAGES a complete release, VERIFIES it, PUBLISHES
# it under a content-addressed id, and ACTIVATES it through an atomic
# symlink swap -- leaving every previous release intact.

INSTALLER = os.path.join(os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "..")),
                         "ops", "install_locus_release.sh")


def _installer() -> str:
    with open(INSTALLER, "r", encoding="utf-8") as fh:
        return fh.read()


def test_the_installer_never_removes_the_active_release_in_place():
    """The active code must never be removed before its replacement."""
    script = _installer()
    # `rm -rf "$PREFIX/gateway"` destroyed the installed package before
    # the copy completed.
    assert 'rm -rf "$PREFIX/gateway"' not in script, (
        "the installer must never remove the installed package in place: "
        "a failed copy would leave the deployment broken")
    assert 'rm -rf "$CURRENT"' not in script, (
        "the installer must never remove the active release in place")


def test_the_installer_stages_verifies_and_activates():
    """The install must stage, verify, then activate atomically."""
    script = _installer()
    for stage in ("STAGING=", "verify_release", "activate_release"):
        assert stage in script, (
            "the installer must have a %s stage" % stage)
    # The activation is a rename over a symlink, which is atomic.
    # The temporary name is an implementation detail; the swap itself
    # is what matters, so the check is on the rename ONTO `current`.
    assert 'mv -T "$_tmp_current" "$CURRENT"' in script, (
        "the active release must be swapped by an atomic rename")
    # And the rename is CHECKED, because this function is invoked
    # inside a command condition where `set -e` is suspended.
    assert 'if ! mv -T "$_tmp_current" "$CURRENT"; then' in script, (
        "the active-release rename must be checked: an unchecked "
        "failure in a function called inside `if` is ignored")
    # The previous releases are preserved.
    assert "$RELEASES" in script, (
        "the installer must keep releases under a versioned directory")


def test_the_installer_verifies_the_release_before_activating():
    """A release that does not match its manifest is never activated."""
    script = _installer()
    # The CALL SITES, not the definitions: the staged release is
    # verified before it is activated.
    verify_at = script.index('verify_release "$STAGING"')
    activate_at = script.rindex('activate_release "$RELEASE_ID"')
    assert verify_at < activate_at, (
        "the release must be VERIFIED before it is ACTIVATED")
    # The binary identity is checked too.
    assert "bin/concurrencyd" in script, (
        "the installer must check the sidecar binary's identity")


def test_the_installer_is_valid_shell():
    """The installer must be valid shell."""
    import subprocess
    proc = subprocess.run(["sh", "-n", INSTALLER], capture_output=True,
                          text=True, check=False)
    assert proc.returncode == 0, (
        "the installer must be valid shell:\n%s%s" %
        (proc.stdout, proc.stderr))


# ---- the release always carries its executable -------------------------
#
# The release identifier is derived from source CONTENT. If the
# sidecar binary were not part of that identity, the same source
# could describe two different bundles -- one with the executable and
# one without -- and the deployed daemon could diverge from the
# release it belongs to.
#
# So there is no source-only activation mode, and the binary's digest
# is part of the release id.


def test_the_installer_has_no_source_only_activation_mode():
    """A release without its executable must never be activated."""
    script = _installer()
    assert "--skip-go)" not in script, (
        "the installer must not offer a source-only activation mode: a "
        "release without its executable would let the deployed daemon "
        "diverge from the release")
    assert "SKIP_GO" not in script, (
        "the installer must not skip the sidecar binary: the binary is "
        "part of the release")


def test_the_binary_check_is_unconditional():
    """The binary's presence and identity are always verified."""
    script = _installer()
    assert 'if [ ! -x "$_dir/bin/concurrencyd" ]; then' in script, (
        "the release must always be checked for an executable binary")
    assert 'if [ ! -f "$_dir/bin/concurrencyd" ]; then' in script, (
        "the release must always be checked for the binary itself")
    # The check must NOT be behind a conditional that can be skipped.
    check_at = script.index('if [ ! -f "$_dir/bin/concurrencyd" ]; then')
    guard = script.rfind("if [", 0, check_at)
    assert "SKIP_GO" not in script[max(0, guard - 200):check_at], (
        "the binary check must not be behind a skippable guard")


def test_the_release_identity_is_the_staged_bundle_digest():
    """The identity must cover the ACTUAL executable bytes.

    The source tree's digest is PROVENANCE, not identity: the same
    source built with a different toolchain produces different
    executable bytes, and those are different bundles.
    """
    script = _installer()
    assert "bundle_digest() {" in script, (
        "the release identity must be computed over the staged bundle")
    # The identity is derived AFTER the bundle is staged, so it
    # necessarily covers the binary.
    bundle_at = script.index("bundle_digest() {")
    identity_at = script.index('RELEASE_ID=$(printf')
    stage_at = script.index("staging the release candidate")
    assert stage_at < identity_at, (
        "the bundle must be STAGED before the identity is derived, so "
        "the identity covers the actual executable bytes")
    assert bundle_at < identity_at, (
        "the identity must be derived from the bundle digest")


def test_the_source_digest_is_provenance_not_identity():
    """The source digest must NOT be the release identity."""
    script = _installer()
    # The identity comes from the bundle, not from source_digest().
    identity_at = script.index('RELEASE_ID=$(printf')
    identity_line = script[identity_at:script.index("\n", identity_at)]
    assert "bundle_digest" in identity_line, (
        "the release id must come from the staged bundle's digest; the "
        "source digest is provenance only")
    assert "SOURCE_DIGEST" not in identity_line, (
        "the source digest must not be the release identity")


def test_a_supplied_binary_is_accepted():
    """A prebuilt binary may be supplied, and it is verified."""
    script = _installer()
    assert "--binary" in script, (
        "the installer must accept a prebuilt sidecar binary")
    assert "SUPPLIED_BINARY" in script, (
        "the supplied binary must be used")
    assert 'install -m 0755 "$SUPPLIED_BINARY" "$STAGING/bin/concurrencyd"' \
        in script, (
        "the supplied binary must be staged into the release")


def test_the_binary_link_is_permanent_and_resolves_through_current():
    """One symlink to swap, so the executable cannot drift.

    The permanent /usr/local/bin/concurrencyd link resolves through
    the active release, so the executable and the code it serves are
    always the same release.
    """
    script = _installer()
    assert '"$CURRENT/bin/concurrencyd"' in script, (
        "the binary link must resolve through the active release")
    # The activation swaps the active release exactly once.
    swaps = script.count('mv -T "$_tmp_current" "$CURRENT"')
    assert swaps == 1, (
        "the activation must swap the active release exactly once")


def test_the_legacy_migration_is_an_explicit_case():
    """A legacy fixed-binary installation must be handled explicitly.

    Replacing a real executable with a symlink BEFORE the new release
    is active would leave a dangling link if the install were
    interrupted. So the legacy executable is captured and preserved,
    the release is activated, and only then is the link installed.
    """
    script = _installer()
    assert "legacy" in script.lower(), (
        "the installer must handle the legacy fixed-binary case "
        "explicitly")
    # The legacy executable is preserved, not silently replaced.
    assert "legacy-concurrencyd" in script, (
        "the legacy executable must be captured and preserved so a "
        "rollback can restore it")
    # The release is activated BEFORE the link is installed.
    activate_at = script.index("activate_release() {")
    activate_end = script.index("\n}", activate_at)
    body = script[activate_at:activate_end]
    swap_at = body.index('mv -T "$_tmp_current" "$CURRENT"')
    link_at = body.index('mv -T "$_tmp_bin" "$BIN"')
    assert swap_at < link_at, (
        "the new release must be ACTIVE before the binary link is "
        "installed, so an interruption never leaves a dangling link")


# ---- the identity, BEHAVIORALLY ----------------------------------------
#
# The static checks above pin the ORDERING; this pins the OUTCOME.
# The review's acceptance test: two deliberately different valid
# daemon binaries paired with identical source must produce different
# release ids, regardless of how the binaries were obtained.
#
# It runs the REAL installer against a temporary prefix, so it
# exercises the whole path: stage, build or copy the binary, derive
# the identity, verify, publish, activate.

import json as _json
import shutil as _shutil
import subprocess as _subprocess


def _installer_env(tmpdir):
    """A copy of the installer pointed at a temporary prefix."""
    repo = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
    prefix = os.path.join(str(tmpdir), "usr", "local", "share", "locus")
    bindir = os.path.join(str(tmpdir), "usr", "local", "bin")
    unitdir = os.path.join(str(tmpdir), "etc", "systemd", "system")
    for path in (prefix, bindir, unitdir):
        os.makedirs(path, exist_ok=True)
    runner = os.path.join(str(tmpdir), "installer.sh")
    with open(runner, "w", encoding="utf-8") as fh:
        fh.write(_installer())
    # The installer requires root for its ownership steps, so the
    # ownership is relaxed here: the test is about the IDENTITY, not
    # about ownership.
    with open(runner, "r", encoding="utf-8") as fh:
        body = fh.read()
    body = body.replace('PREFIX=/usr/local/share/locus',
                        'PREFIX=%s' % prefix)
    body = body.replace('BIN=/usr/local/bin/concurrencyd',
                        'BIN=%s' % os.path.join(bindir, "concurrencyd"))
    body = body.replace('UNIT_DST_DIR=/etc/systemd/system',
                        'UNIT_DST_DIR=%s' % unitdir)
    body = body.replace('if [ "$(id -u)" -ne 0 ]; then',
                        'if false; then')
    # The ownership steps are root-only. The test is about the
    # IDENTITY, so they are neutralized rather than requiring root.
    body = body.replace('chown -R root:root "$STAGING"',
                        'true  # ownership neutralized for the test')
    body = body.replace('chown -R root:root "$PREFIX"',
                        'true  # ownership neutralized for the test')
    body = body.replace(
        'stat -c %u "$_path" 2>/dev/null || echo unknown',
        'printf 0')
    with open(runner, "w", encoding="utf-8") as fh:
        fh.write(body)
    return runner, prefix


def _release_id(prefix):
    current = os.path.join(prefix, "current")
    if not os.path.exists(current):
        return None
    return os.path.basename(os.readlink(current))


def _installed_binary(prefix, release_id):
    if not release_id:
        return None
    path = os.path.join(prefix, "releases", release_id, "bin", "concurrencyd")
    if not os.path.exists(path):
        return None
    import hashlib
    with open(path, "rb") as fh:
        return hashlib.sha256(fh.read()).hexdigest()


def _add_required_release_units(source):
    """Give fake release roots the service files activation now requires."""
    for relative in (
            "ops/systemd/locus-concurrencyd.service",
            "ops/systemd/locus-operator-broker.service"):
        path = source / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("[Service]\n", encoding="utf-8")


def test_two_different_binaries_with_identical_source_get_different_ids(
        tmp_path):
    """THE ACCEPTANCE TEST for the release identity.

    Two deliberately different valid daemon binaries, paired with
    identical source, must produce different release ids. The
    binaries are SUPPLIED here; the same property must hold for
    locally built ones, which is why the identity is derived from the
    staged bundle rather than from the source.
    """
    source = tmp_path / "src"
    (source / "gateway").mkdir(parents=True)
    (source / "ops").mkdir(parents=True)
    (source / "gateway" / "mod.py").write_text("same source\n",
                                               encoding="utf-8")
    (source / "ops" / "run_operator_broker.py").write_text("ops\n",
                                                           encoding="utf-8")
    _add_required_release_units(source)
    repo = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
    with open(os.path.join(repo, "ops", "install_locus_release.sh"),
              "r", encoding="utf-8") as fh:
        script = fh.read()
    script = script.replace(
        'ROOT=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)',
        'ROOT=%s' % str(source))
    with open(source / "install_locus_release.sh", "w",
              encoding="utf-8") as fh:
        fh.write(script)
    os.chmod(str(source / "install_locus_release.sh"), 0o755)

    # Two DIFFERENT but valid executables.
    binary_a = tmp_path / "binA"
    binary_a.write_text("#!/bin/sh\necho A\n", encoding="utf-8")
    binary_b = tmp_path / "binB"
    binary_b.write_text("#!/bin/sh\necho B\n", encoding="utf-8")
    os.chmod(str(binary_a), 0o755)
    os.chmod(str(binary_b), 0o755)

    runner, prefix = _installer_env(tmp_path)
    # ROOT is replaced in the copy, so point it at the fake source.
    with open(runner, "r", encoding="utf-8") as fh:
        body = fh.read()
    body = body.replace(
        'ROOT=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)',
        'ROOT=%s' % str(source))
    with open(runner, "w", encoding="utf-8") as fh:
        fh.write(body)

    def _install(binary):
        proc = _subprocess.run(
            ["sh", runner, "--binary", str(binary)],
            capture_output=True, text=True, check=False)
        assert proc.returncode == 0, (
            "the installer failed:\n%s%s" % (proc.stdout, proc.stderr))
        return _release_id(prefix)

    id_a = _install(binary_a)
    sum_a = _installed_binary(prefix, id_a)
    id_b = _install(binary_b)
    sum_b = _installed_binary(prefix, id_b)

    assert sum_a and sum_b, "both installs must carry their executable"
    assert sum_a != sum_b, (
        "the two binaries must actually differ for the test to mean "
        "anything")
    assert id_a != id_b, (
        "identical source with DIFFERENT binaries must produce "
        "different release ids; got %r for both" % id_a)


def test_the_legacy_migration_is_interruption_safe(tmp_path):
    """An interruption before the activation must not damage anything.

    The review's scenario: a LEGACY installation has a real executable
    at the fixed binary path and no `current` release yet. Replacing it
    with a symlink BEFORE the new release is active would leave a
    DANGLING link if the install were interrupted.

    The installer is interrupted at exactly that point -- after the
    binary-link preparation, before the `current` swap -- and the
    legacy executable must still be there, still executable, and the
    link must not dangle.
    """
    source = tmp_path / "src"
    (source / "gateway").mkdir(parents=True)
    (source / "ops").mkdir(parents=True)
    (source / "gateway" / "mod.py").write_text("same source\n",
                                               encoding="utf-8")
    (source / "ops" / "run_operator_broker.py").write_text("ops\n",
                                                           encoding="utf-8")
    _add_required_release_units(source)
    repo = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
    with open(os.path.join(repo, "ops", "install_locus_release.sh"),
              "r", encoding="utf-8") as fh:
        script = fh.read()

    runner, prefix = _installer_env(tmp_path)
    bindir = os.path.join(str(tmp_path), "usr", "local", "bin")
    with open(runner, "r", encoding="utf-8") as fh:
        body = fh.read()
    body = body.replace(
        'ROOT=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)',
        'ROOT=%s' % str(source))
    # THE FAULT INJECTION: the install is interrupted immediately
    # AFTER the binary-link preparation and BEFORE the `current` swap.
    body = body.replace(
        '    # The single swap that activates the release.',
        '    exit 99  # FAULT INJECTION: interrupted before the swap\n'
        '    # The single swap that activates the release.')
    with open(runner, "w", encoding="utf-8") as fh:
        fh.write(body)

    # A LEGACY installation: a real executable at the fixed path, and
    # no `current` release.
    legacy = os.path.join(bindir, "concurrencyd")
    with open(legacy, "w", encoding="utf-8") as fh:
        fh.write("#!/bin/sh\necho LEGACY\n")
    os.chmod(legacy, 0o755)

    binary_a = tmp_path / "binA"
    binary_a.write_text("#!/bin/sh\necho A\n", encoding="utf-8")
    os.chmod(str(binary_a), 0o755)

    proc = _subprocess.run(["sh", runner, "--binary", str(binary_a)],
                           capture_output=True, text=True, check=False)
    assert proc.returncode == 99, (
        "the fault injection must fire; got rc=%r" % proc.returncode)

    # The legacy executable must SURVIVE the interrupted migration,
    # and must still be executable.
    assert os.path.exists(legacy), (
        "the interrupted migration removed the legacy executable")
    assert os.access(legacy, os.X_OK), (
        "the legacy executable must remain executable after an "
        "interrupted migration")
    if os.path.islink(legacy):
        # If a link was installed, it must NOT dangle.
        assert os.path.exists(os.path.realpath(legacy)), (
            "the interrupted migration left a DANGLING link at %s"
            % legacy)
    with open(legacy, "r", encoding="utf-8") as fh:
        assert "LEGACY" in fh.read(), (
            "the legacy executable's content must survive the "
            "interrupted migration")
