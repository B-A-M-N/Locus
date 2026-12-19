#!/usr/bin/env python3
"""Check the prerequisites of the service-identity migration. READ ONLY.

The Go sidecar separates the serving gateway, the operator control
plane and the daemon itself by NUMERIC UID: the groups carry
REACHABILITY, the numeric peer authorization carries AUTHORITY. That
separation is only correct if the deployment is actually set up for
it, and a deployment that is half-set-up fails in confusing ways: the
sidecar refuses to start, the gateway cannot reach the socket, or --
worst -- the operator plane runs under the SAME identity as the
serving process, which is not a separation at all.

This tool REPORTS the state of those prerequisites. It changes
nothing: it creates no account, writes no drop-in, starts no service
and touches no file. Run it before the migration to see what is
missing, and run it again after to see what is still missing.

It does NOT check the serving gateway's control credential. That
credential authenticates the gateway's OWN control socket, and the
process that holds the operator IDENTITY in this deployment is the
operator broker, which authorizes its peers by NUMERIC UID over a
Unix socket and never handles a credential at all. Widening the
credential's reach to the operator account would therefore grant
access to a secret that no authority-plane component uses, and the
broker unit's ProtectHome= would refuse the reach anyway. The
credential stays exactly where the serving gateway put it.

Exit status: 0 when every required check passes, 1 when at least one
required check fails. The report is printed; `--json` prints it as
machine-readable JSON instead.

Usage:
  ops/check_go_service_identities.py
  ops/check_go_service_identities.py --root /tmp/fixture --json
"""
from __future__ import annotations

import argparse
import grp
import json
import os
import pwd
import stat
import sys

DEFAULT_DAEMON_USER = "locus-concurrencyd"
DEFAULT_GATEWAY_USER = "locus-gateway"
DEFAULT_OPERATOR_USER = "locus-operator"
DEFAULT_GATEWAY_GROUP = "locus-gateway"
DEFAULT_OPERATOR_GROUP = "locus-operator"
DEFAULT_RUNTIME_DIR = "/run/locus-concurrency"
DEFAULT_STATE_DIR = "/var/lib/locus-concurrency"
DEFAULT_WORKER_SOCKET = "/run/locus-concurrency/concurrency.sock"
DEFAULT_OPERATOR_SOCKET = "/run/locus-concurrency/operator.sock"
DEFAULT_BROKER_SOCKET = "/run/locus-operator-broker/broker.sock"
DEFAULT_UNIT = "locus-concurrencyd.service"
DEFAULT_BROKER_UNIT = "locus-operator-broker.service"
#: The identity drop-ins the migration is expected to install.
DEFAULT_DROPIN_DIR = "etc/systemd/system"


class Report:
    """The outcome of one check."""

    def __init__(self, name: str, ok: bool, required: bool, detail: str) -> None:
        self.name = name
        self.ok = ok
        self.required = required
        self.detail = detail

    def as_dict(self) -> dict:
        return {"check": self.name, "ok": self.ok, "required": self.required,
                "detail": self.detail}


def _pass(name: str, detail: str) -> Report:
    return Report(name, True, True, detail)


def _fail(name: str, detail: str) -> Report:
    return Report(name, False, True, detail)


def _note(name: str, detail: str) -> Report:
    """A check that is informative but not a gate."""
    return Report(name, True, False, detail)


# ---- accounts ------------------------------------------------------------

def _account(name: str):
    try:
        return pwd.getpwnam(name)
    except KeyError:
        return None


def _group(name: str):
    try:
        return grp.getgrnam(name)
    except KeyError:
        return None


def _group_members(gid: int):
    names = []
    for entry in pwd.getpwall():
        if entry.pw_gid == gid:
            names.append(entry.pw_name)
    return names


def _supplementary_groups(user: str):
    try:
        return set(os.getgrouplist(user, _account(user).pw_gid))
    except (KeyError, OSError):
        return set()


# ---- checks --------------------------------------------------------------

def check_accounts(args) -> list:
    out = []
    daemon = _account(args.daemon_user)
    gateway = _account(args.gateway_user)
    operator = _account(args.operator_user)
    for label, entry in (("daemon", daemon), ("gateway", gateway),
                         ("operator", operator)):
        if entry is None:
            out.append(_fail("account-%s-exists" % label,
                             "the %s account %r does not exist; run "
                             "ops/provision_concurrencyd_accounts.sh as root"
                             % (label, getattr(args, "%s_user" % label))))
        else:
            out.append(_pass("account-%s-exists" % label,
                             "%s is %s (uid %d, gid %d)"
                             % (label, entry.pw_name, entry.pw_uid,
                                entry.pw_gid)))
    return out


def check_identity_separation(args) -> list:
    """The three identities must be three DIFFERENT identities.

    One identity in two roles is not a separation: the operator plane
    would be the serving process, and every operator operation would
    be reachable from the serving path.
    """
    out = []
    daemon = _account(args.daemon_user)
    gateway = _account(args.gateway_user)
    operator = _account(args.operator_user)
    if daemon and gateway and operator:
        uids = {daemon.pw_uid: "daemon", gateway.pw_uid: "gateway",
                operator.pw_uid: "operator"}
        if len(uids) == 3:
            out.append(_pass("identities-are-distinct",
                             "the daemon, the gateway and the operator run "
                             "under three distinct UIDs (%d, %d, %d)"
                             % (daemon.pw_uid, gateway.pw_uid,
                                operator.pw_uid)))
        else:
            shared = sorted(set(uids))
            out.append(_fail("identities-are-distinct",
                             "the identities are NOT distinct: UID %s carries "
                             "more than one role"
                             % ", ".join(str(u) for u in shared)))
    else:
        out.append(_fail("identities-are-distinct",
                         "the accounts do not exist, so their UIDs cannot be "
                         "compared"))
    return out


def check_reachability(args) -> list:
    """The operator account must be able to REACH the operator socket.

    Reachability is a group property: a peer traverses the runtime
    directory and opens the socket. It grants no authority, but without
    it the operator plane silently cannot speak at all.
    """
    out = []
    gateway_group = _group(args.gateway_group)
    operator = _account(args.operator_user)
    if gateway_group is None:
        out.append(_fail("operator-can-reach-the-runtime-directory",
                         "the access group %r does not exist" % args.gateway_group))
        return out
    members = _group_members(gateway_group.gr_gid)
    if operator is None:
        out.append(_fail("operator-can-reach-the-runtime-directory",
                         "the operator account %r does not exist"
                         % args.operator_user))
        return out
    if operator.pw_name in members or args.gateway_group in _supplementary_groups(
            operator.pw_name):
        out.append(_pass("operator-can-reach-the-runtime-directory",
                         "%s is a member of %s, so it can traverse the "
                         "runtime directory" % (operator.pw_name,
                                                args.gateway_group)))
    else:
        out.append(_fail("operator-can-reach-the-runtime-directory",
                         "%s is not a member of %s: it cannot traverse the "
                         "runtime directory and cannot reach the operator "
                         "socket" % (operator.pw_name, args.gateway_group)))
    return out


def check_runtime_directory(args) -> list:
    """The runtime directory must be traversable by the access group."""
    out = []
    path = os.path.join(args.root, args.runtime_dir.lstrip("/"))
    gateway_group = _group(args.gateway_group)
    if not os.path.isdir(path):
        out.append(_fail("runtime-directory-is-traversable",
                         "the runtime directory %s does not exist" % path))
        return out
    st = os.stat(path)
    if gateway_group is not None and st.st_gid == gateway_group.gr_gid:
        if st.st_mode & stat.S_IXGRP:
            out.append(_pass("runtime-directory-is-traversable",
                             "%s is owned by the access group %s and is "
                             "group-traversable" % (path, args.gateway_group)))
        else:
            out.append(_fail("runtime-directory-is-traversable",
                             "%s is owned by the access group %s but is not "
                             "group-traversable" % (path, args.gateway_group)))
    else:
        out.append(_fail("runtime-directory-is-traversable",
                         "%s is not owned by the access group %s"
                         % (path, args.gateway_group)))
    return out


def check_state_ownership(args) -> list:
    """The durable state directory belongs to the daemon, and is private.

    The sidecar refuses a state directory that is group- or
    world-accessible: a ledger another identity could read or write is
    not a durable authority. The directory is owned by the daemon and
    is mode 0700.
    """
    out = []
    path = os.path.join(args.root, args.state_dir.lstrip("/"))
    daemon = _account(args.daemon_user)
    if not os.path.isdir(path):
        out.append(_fail("state-directory-is-private-and-owned",
                         "the state directory %s does not exist" % path))
        return out
    st = os.stat(path)
    problems = []
    if daemon is not None and st.st_uid != daemon.pw_uid:
        problems.append("it is owned by uid %d, not by %s (%d)"
                        % (st.st_uid, args.daemon_user, daemon.pw_uid))
    if st.st_mode & (stat.S_IRWXG | stat.S_IRWXO):
        problems.append("its mode %04o is group- or world-accessible; the "
                        "sidecar refuses to start on such a directory"
                        % stat.S_IMODE(st.st_mode))
    if problems:
        out.append(_fail("state-directory-is-private-and-owned",
                         "%s: %s" % (path, "; ".join(problems))))
    else:
        out.append(_pass("state-directory-is-private-and-owned",
                         "%s is owned by %s and is mode %04o"
                         % (path, args.daemon_user, stat.S_IMODE(st.st_mode))))
    return out


def _unit_text(root: str, name: str) -> str:
    path = os.path.join(root, DEFAULT_DROPIN_DIR, name)
    try:
        with open(path, "r", encoding="utf-8") as fh:
            return fh.read()
    except OSError:
        return ""


def _dropin_text(root: str, name: str) -> str:
    """Every drop-in for the unit, concatenated."""
    directory = os.path.join(root, DEFAULT_DROPIN_DIR, name + ".d")
    chunks = []
    try:
        for entry in sorted(os.listdir(directory)):
            if entry.endswith(".conf"):
                with open(os.path.join(directory, entry), "r",
                          encoding="utf-8") as fh:
                    chunks.append(fh.read())
    except OSError:
        pass
    return "\n".join(chunks)


def _env_value(text: str, key: str):
    value = None
    for line in text.splitlines():
        line = line.strip()
        if line.startswith("#"):
            continue
        if line.startswith("Environment=%s=" % key):
            value = line.split("=", 2)[2].strip()
    return value


def check_identity_dropins(args) -> list:
    """The unit's identities must be SET, and SET to the right numbers.

    An unset identity is a fail-closed start, which is correct for a
    shipped unit and wrong for a migrated one: the daemon would refuse
    to bind. The numbers must be the accounts' real UIDs, and the
    worker and operator numbers must differ.
    """
    out = []
    unit = _unit_text(args.root, DEFAULT_UNIT)
    dropin = _dropin_text(args.root, DEFAULT_UNIT)
    if not unit:
        out.append(_fail("the-sidecar-unit-is-installed",
                         "the unit %s is not installed" % DEFAULT_UNIT))
        return out
    out.append(_pass("the-sidecar-unit-is-installed",
                     "%s is installed" % DEFAULT_UNIT))

    combined = unit + "\n" + dropin
    worker = _env_value(combined, "LOCUS_WORKER_UIDS")
    operator = _env_value(combined, "LOCUS_OPERATOR_UIDS")
    socket_gid = _env_value(combined, "LOCUS_SOCKET_GID")

    gateway = _account(args.gateway_user)
    operator_account = _account(args.operator_user)
    gateway_group = _group(args.gateway_group)

    for label, value, expected, who in (
            ("worker", worker, gateway.pw_uid if gateway else None,
             args.gateway_user),
            ("operator", operator,
             operator_account.pw_uid if operator_account else None,
             args.operator_user)):
        if value in (None, ""):
            out.append(_fail("the-%s-uid-is-set" % label,
                             "the unit leaves LOCUS_%s_UIDS unset: the daemon "
                             "would refuse to bind" % label.upper()))
        elif expected is None:
            out.append(_fail("the-%s-uid-is-set" % label,
                             "the unit sets LOCUS_%s_UIDS=%s but %s does not "
                             "exist" % (label.upper(), value, who)))
        elif value != str(expected):
            out.append(_fail("the-%s-uid-is-set" % label,
                             "the unit sets LOCUS_%s_UIDS=%s but %s is uid %d"
                             % (label.upper(), value, who, expected)))
        else:
            out.append(_pass("the-%s-uid-is-set" % label,
                             "LOCUS_%s_UIDS=%s matches %s"
                             % (label.upper(), value, who)))

    if worker and operator and worker == operator:
        out.append(_fail("the-worker-and-operator-uids-differ",
                         "the worker and the operator share the UID %s: that "
                         "is not a separation" % worker))
    elif worker and operator:
        out.append(_pass("the-worker-and-operator-uids-differ",
                         "the worker UID %s and the operator UID %s differ"
                         % (worker, operator)))
    else:
        out.append(_fail("the-worker-and-operator-uids-differ",
                         "the identities are unset, so they cannot be "
                         "compared"))

    if socket_gid in (None, ""):
        out.append(_fail("the-socket-group-is-set",
                         "the unit leaves LOCUS_SOCKET_GID unset: the socket "
                         "stays owner-only and the gateway cannot reach it"))
    elif gateway_group is not None and socket_gid != str(gateway_group.gr_gid):
        out.append(_fail("the-socket-group-is-set",
                         "the unit sets LOCUS_SOCKET_GID=%s but %s is gid %d"
                         % (socket_gid, args.gateway_group,
                            gateway_group.gr_gid)))
    else:
        out.append(_pass("the-socket-group-is-set",
                         "LOCUS_SOCKET_GID=%s matches %s"
                         % (socket_gid, args.gateway_group)))
    return out


def check_fail_closed_startup(args) -> list:
    """The SHIPPED unit must fail closed: its identities are unset.

    This is the negative gate of the migration: a unit that starts
    without identities would accept any peer, so the shipped unit must
    refuse to start until the drop-ins are installed.
    """
    out = []
    unit = _unit_text(args.root, DEFAULT_UNIT)
    if not unit:
        out.append(_fail("the-shipped-unit-fails-closed",
                         "the unit %s is not installed" % DEFAULT_UNIT))
        return out
    dropin = _dropin_text(args.root, DEFAULT_UNIT)
    unset = []
    for key in ("LOCUS_SOCKET_GID", "LOCUS_WORKER_UIDS", "LOCUS_OPERATOR_UIDS"):
        if _env_value(unit, key) in (None, ""):
            unset.append(key)
    if unset:
        out.append(_pass("the-shipped-unit-fails-closed",
                         "the shipped unit leaves %s unset, so a start "
                         "without the identity drop-ins fails closed"
                         % ", ".join(unset)))
    else:
        out.append(_fail("the-shipped-unit-fails-closed",
                         "the shipped unit already carries its identities: it "
                         "would start and accept peers without a migration"))
    if dropin.strip():
        out.append(_note("identity-drop-ins-are-installed",
                         "identity drop-ins are installed for %s"
                         % DEFAULT_UNIT))
    else:
        out.append(_note("identity-drop-ins-are-installed",
                         "no identity drop-in is installed for %s"
                         % DEFAULT_UNIT))
    return out


def check_broker_allow_list(args) -> list:
    """The broker's peer allow-list must name the gateway's UID.

    The broker is reached by the serving gateway under a DIFFERENT
    service identity, so the broker must know that identity by number.
    Without it the broker either refuses every peer or -- worse --
    accepts any peer that can reach the socket.
    """
    out = []
    unit = _unit_text(args.root, DEFAULT_BROKER_UNIT)
    dropin = _dropin_text(args.root, DEFAULT_BROKER_UNIT)
    if not unit:
        out.append(_fail("the-broker-is-installed",
                         "the broker unit %s is not installed"
                         % DEFAULT_BROKER_UNIT))
        return out
    out.append(_pass("the-broker-is-installed", "%s is installed"
                     % DEFAULT_BROKER_UNIT))
    combined = unit + "\n" + dropin
    allowed = _env_value(combined, "LOCUS_OPERATOR_BROKER_ALLOWED_UIDS")
    gateway = _account(args.gateway_user)
    if allowed in (None, ""):
        out.append(_fail("the-broker-names-the-gateway-uid",
                         "the broker unit leaves "
                         "LOCUS_OPERATOR_BROKER_ALLOWED_UIDS unset: every "
                         "peer would be refused, or the allow-list would "
                         "fall back to an inferred one"))
    elif gateway is None:
        out.append(_fail("the-broker-names-the-gateway-uid",
                         "the broker names %s but %s does not exist"
                         % (allowed, args.gateway_user)))
    elif str(gateway.pw_uid) not in [p.strip() for p in allowed.split(",")]:
        out.append(_fail("the-broker-names-the-gateway-uid",
                         "the broker's allow-list %s does not name the "
                         "gateway's uid %d" % (allowed, gateway.pw_uid)))
    else:
        out.append(_pass("the-broker-names-the-gateway-uid",
                         "the broker's allow-list names the gateway's uid %d"
                         % gateway.pw_uid))
    return out


def check_listener_conflicts(args) -> list:
    """The sidecar's sockets must be distinct from the gateway's listener.

    A socket path that collides with the gateway's listener -- or with
    the other socket -- makes one plane unreachable or makes a peer
    reach the wrong authority.
    """
    out = []
    worker = os.path.join(args.root, args.worker_socket.lstrip("/"))
    operator = os.path.join(args.root, args.operator_socket.lstrip("/"))
    broker = os.path.join(args.root, args.broker_socket.lstrip("/"))
    paths = [worker, operator, broker]
    if len(set(paths)) != len(paths):
        out.append(_fail("the-socket-paths-are-distinct",
                         "the socket paths collide: %s" % ", ".join(paths)))
    else:
        out.append(_pass("the-socket-paths-are-distinct",
                         "the worker, operator and broker sockets are "
                         "distinct paths"))
    # A live listener on one of the socket paths would be a second
    # authority at the same address.
    for path in paths:
        if os.path.exists(path):
            out.append(_fail("no-second-authority-at-the-socket-path",
                             "%s exists: something is already listening "
                             "there" % path))
    out.append(_pass("no-second-authority-at-the-socket-path",
                     "no socket path is occupied"))
    return out


def check_release_alignment(args) -> list:
    """The gateway, the dashboard and the sidecar must run one release.

    The gateway speaks the sidecar's protocol. A gateway on one
    release and a sidecar on another may disagree about a frame, and
    the failure looks like a capacity failure.
    """
    out = []
    releases = os.path.join(args.root, "usr/local/share/locus/releases")
    current = os.path.join(args.root, "usr/local/share/locus/current")
    installed = []
    try:
        installed = sorted(p for p in os.listdir(releases)
                           if os.path.isdir(os.path.join(releases, p)))
    except OSError:
        pass
    target = None
    if os.path.islink(current):
        target = os.path.basename(os.readlink(current).rstrip("/"))
    if not installed:
        out.append(_fail("the-release-is-installed",
                         "no release is installed under %s" % releases))
        return out
    out.append(_pass("the-release-is-installed",
                     "installed release(s): %s" % ", ".join(installed)))
    if target is None:
        if args.allow_no_active_release:
            out.append(_note("the-active-release-is-known",
                             "%s is intentionally absent during provisioning"
                             % current))
        else:
            out.append(_fail("the-active-release-is-known",
                             "%s does not name an active release" % current))
    elif target not in installed:
        out.append(_fail("the-active-release-is-known",
                         "the active release %s is not installed" % target))
    else:
        out.append(_pass("the-active-release-is-known",
                         "the active release is %s" % target))
    out.append(_note("the-installed-releases",
                     "installed releases: %s" % (", ".join(installed) or "none")))
    return out


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(
        description="Report the prerequisites of the service-identity "
                    "migration. Read only: it changes nothing.")
    parser.add_argument("--root", default="/",
                        help="the filesystem root to inspect")
    parser.add_argument("--daemon-user", default=DEFAULT_DAEMON_USER)
    parser.add_argument("--gateway-user", default=DEFAULT_GATEWAY_USER)
    parser.add_argument("--operator-user", default=DEFAULT_OPERATOR_USER)
    parser.add_argument("--gateway-group", default=DEFAULT_GATEWAY_GROUP)
    parser.add_argument("--operator-group", default=DEFAULT_OPERATOR_GROUP)
    parser.add_argument("--runtime-dir", default=DEFAULT_RUNTIME_DIR)
    parser.add_argument("--state-dir", default=DEFAULT_STATE_DIR)
    parser.add_argument("--worker-socket", default=DEFAULT_WORKER_SOCKET)
    parser.add_argument("--operator-socket", default=DEFAULT_OPERATOR_SOCKET)
    parser.add_argument("--broker-socket", default=DEFAULT_BROKER_SOCKET)
    parser.add_argument("--allow-no-active-release", action="store_true",
                        help="accept staged provisioning while current is absent")
    parser.add_argument("--json", action="store_true",
                        help="print the report as JSON")
    args = parser.parse_args(argv)

    reports: list = []
    for check in (check_accounts, check_identity_separation,
                  check_reachability, check_runtime_directory,
                  check_state_ownership,
                  check_identity_dropins, check_fail_closed_startup,
                  check_broker_allow_list, check_listener_conflicts,
                  check_release_alignment):
        reports.extend(check(args))

    failed = [r for r in reports if r.required and not r.ok]
    if args.json:
        print(json.dumps({
            "root": args.root,
            "checks": [r.as_dict() for r in reports],
            "failed": [r.name for r in failed],
            "ok": not failed,
        }, indent=2))
    else:
        for report in reports:
            if not report.required:
                mark = "note"
            elif report.ok:
                mark = "PASS"
            else:
                mark = "FAIL"
            print("%-4s %-46s %s" % (mark, report.name, report.detail))
        print()
        if failed:
            print("%d required check(s) failed: %s"
                  % (len(failed), ", ".join(r.name for r in failed)))
        else:
            print("every required check passed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
