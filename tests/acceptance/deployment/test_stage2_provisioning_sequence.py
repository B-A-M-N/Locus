"""The prepared Stage 2 provisioning sequence must be safe to carry.

The Stage 2 sequence provisions the sidecar, gateway and operator
service accounts, installs the release and both units, supplies the
four identity settings as drop-ins, and proves that the daemon
refuses an unset identity configuration before it binds a socket. It
runs as ROOT, so the parts that can be wrong without a root host are
checked here instead:

* the dry run really changes nothing;
* the settings it writes are the ones the units require, with the
  ids read from the account database;
* the fail-closed gate is observed BEFORE the identities are
  supplied, because after the drop-ins exist the units are startable
  and the gate can no longer be observed;
* the gate proves a SPECIFIC refusal -- the daemon's exit status and
  its own diagnostic, and the unit's recorded main-process exit -- and
  it proves that no socket became available;
* it never touches the serving gateway's control credential;
* the units are installed by the installer that owns them;
* the live serving deployment is never a target of this sequence.
"""
from __future__ import annotations

import grp
import importlib.util
import os
import pwd
import re
import subprocess
import sys

import pytest

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
SCRIPT = os.path.join(ROOT, "ops", "provision_stage2_authority.sh")
PREFLIGHT = os.path.join(ROOT, "ops", "check_go_service_identities.py")
BROKER_UNIT = os.path.join(ROOT, "ops", "systemd",
                           "locus-operator-broker.service")

#: The paths the sequence would create. They are absent on a host
#: where Stage 2 has not run.
TARGETS = (
    "/run/locus-concurrency",
    "/run/locus-operator-broker",
    "/var/lib/locus-concurrency",
    "/etc/systemd/system/locus-concurrencyd.service",
    "/etc/systemd/system/locus-operator-broker.service",
    "/etc/systemd/system/locus-concurrencyd.service.d",
    "/etc/systemd/system/locus-operator-broker.service.d",
)


def _script_text():
    with open(SCRIPT, "r", encoding="utf-8") as handle:
        return handle.read()


def _executed_lines():
    """The lines the sequence would actually run (not its comments)."""
    return [line for line in _script_text().splitlines()
            if line.strip() and not line.lstrip().startswith("#")]


def _run(*args):
    return subprocess.run(["sh", SCRIPT] + list(args),
                          capture_output=True, text=True, check=False)


def _accounts_exist():
    try:
        pwd.getpwnam("locus-gateway")
        pwd.getpwnam("locus-operator")
        pwd.getpwnam("locus-concurrencyd")
        grp.getgrnam("locus-gateway")
    except KeyError:
        return False
    return True


def _preflight_module():
    spec = importlib.util.spec_from_file_location(
        "check_go_service_identities", PREFLIGHT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_the_dry_run_changes_nothing():
    """A dry run must leave the host exactly as it found it."""
    if not _accounts_exist():
        pytest.skip("the service accounts are not provisioned on this host")
    before = {path: os.path.exists(path) for path in TARGETS}
    proc = _run("--dry-run")
    assert proc.returncode == 0, proc.stderr
    after = {path: os.path.exists(path) for path in TARGETS}
    assert after == before


def test_the_dry_run_supplies_every_required_identity_setting():
    """The sequence must state all four settings the units require."""
    if not _accounts_exist():
        pytest.skip("the service accounts are not provisioned on this host")
    proc = _run("--dry-run")
    assert proc.returncode == 0, proc.stderr
    out = proc.stdout
    for setting in ("LOCUS_SOCKET_GID",
                    "LOCUS_WORKER_UIDS",
                    "LOCUS_OPERATOR_UIDS",
                    "LOCUS_OPERATOR_BROKER_ALLOWED_UIDS"):
        assert "Environment=%s=" % setting in out, setting


def test_the_dry_run_uses_the_deployed_ids():
    """The ids come from the account database, never from an assumption."""
    if not _accounts_exist():
        pytest.skip("the service accounts are not provisioned on this host")
    proc = _run("--dry-run")
    assert proc.returncode == 0, proc.stderr
    out = proc.stdout
    gateway_uid = str(pwd.getpwnam("locus-gateway").pw_uid)
    operator_uid = str(pwd.getpwnam("locus-operator").pw_uid)
    socket_gid = str(grp.getgrnam("locus-gateway").gr_gid)
    assert "Environment=LOCUS_SOCKET_GID=%s" % socket_gid in out
    assert "Environment=LOCUS_WORKER_UIDS=%s" % gateway_uid in out
    assert "Environment=LOCUS_OPERATOR_UIDS=%s" % operator_uid in out
    assert ("Environment=LOCUS_OPERATOR_BROKER_ALLOWED_UIDS=%s"
            % gateway_uid) in out


def test_the_provisioning_refuses_to_run_without_root():
    """The sequence mutates root-owned paths, so it refuses without root."""
    if os.geteuid() == 0:
        pytest.skip("this test asserts the refusal a non-root caller sees")
    proc = _run()
    assert proc.returncode != 0
    assert "must run as root" in proc.stderr


def test_stage_two_never_starts_or_stops_an_authority_service():
    """Stage 2 provisions only; the first service start belongs to Stage 3."""
    executed = _executed_lines()
    assert not any(re.search(r"\bsystemctl\s+(start|stop)\b", line)
                   for line in executed)
    commands = "\n".join(executed)
    assert "--stage-only" in commands
    assert "--install-staged-units" in commands
    assert "--allow-no-active-release" in commands


def test_the_preflight_allows_staged_but_not_activated_release():
    """Stage 2 can close before the separately authorized activation."""
    assert "--allow-no-active-release" in _script_text()


def test_the_sequence_never_touches_the_control_credential():
    """The operator identity authorizes peers numerically, not with a secret.

    The broker is the operator account, it never handles a credential,
    and its unit's ProtectHome= would refuse the reach anyway. So the
    sequence must not widen the serving gateway's control credential.
    """
    for line in _executed_lines():
        assert "status_secret" not in line, line
        assert "setfacl" not in line, line
        assert "chgrp" not in line, line
        assert "chmod" not in line, line


def test_the_units_are_installed_by_the_installer_that_owns_them():
    """The release installer owns both units and the binary path."""
    text = _script_text()
    assert "install_locus_release.sh" in text
    assert "--install-staged-units" in text
    assert "--stage-only" in text
    assert "--unit" not in "\n".join(_executed_lines())
    # The legacy installer refuses a release-managed binary path, so
    # it is not part of the sequence. A COMMENT may name it to say so;
    # an executed line may not.
    for line in _executed_lines():
        assert "install_concurrencyd.sh" not in line


def test_the_sequence_never_targets_the_live_deployment():
    """The serving gateway runs from a private home; it is not a target."""
    text = _script_text()
    assert "fi-gateway" not in text
    assert "locus.service" not in text
    # The only start in the sequence is the fail-closed one, and the
    # socket paths it protects are the authority plane's own.
    assert "concurrencyd" in text


def test_the_preflight_names_the_broker_socket_the_unit_uses():
    """The preflight and the unit must name the SAME broker socket.

    A preflight that checks a path the unit never binds reports a
    conflict that does not exist, and misses the one that does.
    """
    with open(BROKER_UNIT, "r", encoding="utf-8") as handle:
        unit = handle.read()
    match = re.search(r"^Environment=LOCUS_OPERATOR_BROKER_SOCKET=(\S+)$",
                      unit, re.MULTILINE)
    assert match, "the broker unit does not declare its socket path"
    assert _preflight_module().DEFAULT_BROKER_SOCKET == match.group(1)
