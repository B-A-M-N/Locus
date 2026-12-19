"""The service-identity preflight must report the truth, and change nothing.

The migration to separated service identities is authorized by NUMERIC
UIDs. Before it runs, the operator needs to know which prerequisites
are unmet: a migration that starts with a missing account, a state
directory another identity can read, or a unit that already carries
its identities fails in ways that look like authority problems.

The preflight is READ ONLY, so the tests assert both halves of that:
it reports the state it finds, and it leaves the host untouched.
"""
from __future__ import annotations

import json
import os
import grp
import pwd
import shutil
import subprocess
import sys

import pytest

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
VERIFIER = os.path.join(ROOT, "ops", "check_go_service_identities.py")
UNIT_SRC = os.path.join(ROOT, "ops", "systemd")
#: The account the fixture pretends to be the daemon. The test cannot
#: change the ownership of a file to another account, so the fixture
#: uses the account that actually owns it.
OWN_USER = pwd.getpwuid(os.getuid()).pw_name
#: The access group the fixture pretends to exist.
OWN_GROUP = grp.getgrgid(os.getgid()).gr_name


def _run(args):
    proc = subprocess.run([sys.executable, VERIFIER] + list(args),
                          capture_output=True, text=True, check=False)
    return proc


def _fixture(tmp_path):
    """A filesystem root shaped like a migrated deployment."""
    root = tmp_path / "root"
    (root / "etc" / "systemd" / "system").mkdir(parents=True)
    (root / "run" / "locus-concurrency").mkdir(parents=True)
    (root / "var" / "lib" / "locus-concurrency").mkdir(parents=True)
    (root / "usr" / "local" / "share" / "locus" / "releases" / "rel-1").mkdir(
        parents=True)
    for name in ("locus-concurrencyd.service", "locus-operator-broker.service"):
        src = os.path.join(UNIT_SRC, name)
        if os.path.exists(src):
            shutil.copy(src, str(root / "etc" / "systemd" / "system" / name))
    return root


def _json_report(tmp_path, *extra):
    proc = _run(["--root", str(tmp_path), "--json"] + list(extra))
    return proc, json.loads(proc.stdout)


def _check(report, name):
    for entry in report["checks"]:
        if entry["check"] == name:
            return entry
    raise AssertionError("the report has no check named %r" % name)


def test_a_missing_account_is_reported_as_a_failure(tmp_path):
    """An account that does not exist fails the check that needs it."""
    proc, report = _json_report(tmp_path, "--gateway-user",
                                "locus-gateway-does-not-exist")
    assert proc.returncode == 1, proc.stdout
    entry = _check(report, "account-gateway-exists")
    assert entry["ok"] is False
    assert "does not exist" in entry["detail"]
    assert "provision_concurrencyd_accounts.sh" in entry["detail"], (
        "the report must name the script that creates the account")


def test_the_report_is_a_failure_while_prerequisites_are_missing(tmp_path):
    """The exit status is the gate: 1 while a required check fails."""
    proc = _run(["--root", str(tmp_path)])
    assert proc.returncode == 1
    assert "required check(s) failed" in proc.stdout


def test_staged_release_can_be_reported_before_activation(tmp_path):
    """The provisioning gate accepts installed artifacts with no current link."""
    root = _fixture(tmp_path)
    proc, report = _json_report(root, "--allow-no-active-release")
    assert proc.returncode == 1  # Other identity prerequisites remain absent.
    installed = _check(report, "the-release-is-installed")
    assert installed["ok"] is True
    active = _check(report, "the-active-release-is-known")
    assert active["ok"] is True and active["required"] is False
    assert "intentionally absent" in active["detail"]


def test_a_group_readable_state_directory_is_refused(tmp_path):
    """A state directory another identity can read is not durable.

    The sidecar refuses to start on such a directory: a ledger that a
    second identity can read or write is not an authority.
    """
    root = _fixture(tmp_path)
    state = root / "var" / "lib" / "locus-concurrency"
    os.chmod(str(state), 0o775)
    proc, report = _json_report(root, "--daemon-user", OWN_USER)
    entry = _check(report, "state-directory-is-private-and-owned")
    assert entry["ok"] is False, report
    assert "group- or world-accessible" in entry["detail"]


def test_a_private_state_directory_owned_by_the_daemon_passes(tmp_path):
    """A private state directory owned by the daemon account passes."""
    root = _fixture(tmp_path)
    state = root / "var" / "lib" / "locus-concurrency"
    os.chmod(str(state), 0o700)
    proc, report = _json_report(root, "--daemon-user", OWN_USER)
    entry = _check(report, "state-directory-is-private-and-owned")
    assert entry["ok"] is True, report
    assert "mode 0700" in entry["detail"]


def test_the_shipped_unit_is_reported_as_failing_closed(tmp_path):
    """The shipped unit leaves its identities unset: it fails closed."""
    root = _fixture(tmp_path)
    proc, report = _json_report(root)
    entry = _check(report, "the-shipped-unit-fails-closed")
    assert entry["ok"] is True, report
    assert "unset" in entry["detail"]
    # The same shipped unit means the IDENTITY checks fail: they are
    # what a migration must satisfy before the unit may start.
    entry = _check(report, "the-worker-uid-is-set")
    assert entry["ok"] is False, report


def test_identity_dropins_that_match_the_accounts_pass(tmp_path):
    """A drop-in that names the accounts' real UIDs satisfies the checks."""
    root = _fixture(tmp_path)
    dropin = root / "etc" / "systemd" / "system" / "locus-concurrencyd.service.d"
    dropin.mkdir()
    (dropin / "identities.conf").write_text(
        "[Service]\n"
        "Environment=LOCUS_WORKER_UIDS=%d\n"
        "Environment=LOCUS_OPERATOR_UIDS=%d\n"
        "Environment=LOCUS_SOCKET_GID=%d\n"
        % (os.getuid(), os.getuid(), os.getgid()), encoding="utf-8")
    proc, report = _json_report(root, "--daemon-user", OWN_USER,
                                "--gateway-user", OWN_USER,
                                "--operator-user", OWN_USER,
                                "--gateway-group", OWN_GROUP)
    entry = _check(report, "the-worker-uid-is-set")
    assert entry["ok"] is True, report
    entry = _check(report, "the-operator-uid-is-set")
    assert entry["ok"] is True, report
    entry = _check(report, "the-socket-group-is-set")
    assert entry["ok"] is True, report


def test_a_shared_worker_and_operator_uid_is_refused(tmp_path):
    """One identity in two roles is not a separation."""
    root = _fixture(tmp_path)
    dropin = root / "etc" / "systemd" / "system" / "locus-concurrencyd.service.d"
    dropin.mkdir()
    (dropin / "identities.conf").write_text(
        "[Service]\n"
        "Environment=LOCUS_WORKER_UIDS=%d\n"
        "Environment=LOCUS_OPERATOR_UIDS=%d\n"
        "Environment=LOCUS_SOCKET_GID=%d\n"
        % (os.getuid(), os.getuid(), os.getgid()), encoding="utf-8")
    proc, report = _json_report(root, "--daemon-user", OWN_USER,
                                "--gateway-user", OWN_USER,
                                "--operator-user", OWN_USER)
    entry = _check(report, "the-worker-and-operator-uids-differ")
    assert entry["ok"] is False, report
    assert "not a separation" in entry["detail"]


def test_the_preflight_changes_nothing(tmp_path):
    """The preflight is read only: it leaves the inspected tree alone."""
    root = _fixture(tmp_path)
    before = sorted(str(p) for p in root.rglob("*"))
    before_state = {p: os.stat(p).st_mode for p in before}
    proc = _run(["--root", str(root)])
    # It RAN: a report was produced. An argparse error would exit 2 and
    # this case would pass without the preflight having done anything.
    assert proc.returncode in (0, 1), proc.stderr
    after = sorted(str(p) for p in root.rglob("*"))
    assert after == before, "the preflight created or removed a file"
    for path in before:
        assert os.stat(path).st_mode == before_state[path], (
            "the preflight changed the mode of %s" % path)


def test_the_preflight_does_not_check_the_control_credential(tmp_path):
    """The credential is not a prerequisite of this migration.

    The process that holds the operator identity is the operator
    broker, which authorizes its peers by NUMERIC UID and never
    handles a credential. A check that demanded the operator account
    read the serving gateway's control credential would describe a
    deployment this one does not have.
    """
    root = _fixture(tmp_path)
    proc, report = _json_report(tmp_path, "--root", str(root))
    names = [entry["check"] for entry in report["checks"]]
    assert not any("credential" in name for name in names), names
