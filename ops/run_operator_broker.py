#!/usr/bin/env python3
"""Run the Locus operator broker as a SEPARATE process.

The broker holds the OPERATOR identity and performs the capacity
policy publication on behalf of the serving gateway. It runs as its
own service account (``locus-operator``), so the serving gateway --
which runs as the WORKER account ``locus-gateway`` -- never holds
operator authority on the sidecar's operator socket.

The broker speaks a small, constrained protocol: a peer may request
one of the broker's bounded operations (policy publication, drain,
authority snapshot) and nothing else. It never accepts a socket path,
a credential, or prompt/response content from its peer.

Usage:
    python3 ops/run_operator_broker.py [--socket PATH]
"""
from __future__ import annotations

import argparse
import os
import signal
import sys
import threading

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from gateway.runtime.operator_broker import (  # noqa: E402
    BROKER_ALLOWED_PEER_UIDS_ENV,
    BROKER_SOCKET_ENV,
    BROKER_SOCKET_GROUP_ENV,
    BROKER_SOCKET_MODE_ENV,
    DEFAULT_SOCKET_MODE,
    OperatorBroker,
)


def _resolve_socket_group() -> int:
    """The numeric GID that may REACH the broker's socket.

    The broker is reached by the serving gateway, which runs as a
    DIFFERENT service identity. The socket's group carries that
    reachability -- and only that: what a peer may DO is decided by
    the broker's operation allow-list and by the sidecar's numeric
    peer authorization, never by the socket's mode.

    The group is the SAME access group the sidecar's sockets use, so
    one deployment variable names the access group for the whole
    authority plane. It is resolved by NAME here because the deployed
    GID is not known until the accounts are provisioned.

    An unresolvable group is FATAL. Starting a broker whose socket
    keeps the default owner-only mode would look healthy while the
    serving gateway could never connect to it.
    """
    raw = (os.environ.get(BROKER_SOCKET_GROUP_ENV, "") or "").strip()
    if raw:
        # A NAMED group is resolved through the group database. The name
        # is the deployment's stable identity; the GID is not, and it is
        # not known until the accounts are provisioned.
        #
        # The shipped unit names the group, so a numeric-only parser
        # would refuse the deployment's OWN configuration: the unit
        # said "locus-gateway" and the parser demanded an integer.
        # Both forms are therefore accepted, and a NAME that does not
        # resolve is FATAL rather than a silent fallback.
        if raw.isdigit():
            gid = int(raw)
            if gid <= 0:
                print("operator broker socket group must be a real group "
                      "id (got %d); a zero group disables group access"
                      % gid, file=sys.stderr)
                raise SystemExit(2)
            return gid
        resolved = _resolve_group_name(raw)
        if resolved is None:
            print("operator broker could not resolve the access group %r; "
                  "provision the accounts or set %s to a numeric gid"
                  % (raw, BROKER_SOCKET_GROUP_ENV), file=sys.stderr)
            raise SystemExit(2)
        return resolved
    # No override: resolve the named access group. The name is the
    # deployment's stable identity; the GID is not.
    for name in _ACCESS_GROUP_NAMES:
        resolved = _resolve_group_name(name)
        if resolved is not None:
            return resolved
    print("operator broker could not resolve an access group; set %s to a "
          "numeric gid" % BROKER_SOCKET_GROUP_ENV, file=sys.stderr)
    raise SystemExit(2)


def _resolve_group_name(name: str):
    """The GID of a named group, or None when it cannot be resolved.

    A group that does not exist on this host is NOT silently replaced by
    another group: an access policy that names a group the deployment
    does not have must fail closed, because a broker that guessed a
    different group would either be unreachable by the serving gateway
    or reachable by the wrong peers.
    """
    try:
        import grp
    except Exception:
        return None
    try:
        entry = grp.getgrnam(name)
    except Exception:
        return None
    if entry is None:
        return None
    try:
        gid = int(entry.gr_gid)
    except Exception:
        return None
    if gid <= 0:
        return None
    return gid


#: The access-group names the broker falls back to, in order. The
#: first is the deployment's access group for the authority plane.
_ACCESS_GROUP_NAMES = ("locus-gateway",)


def _resolve_allowed_peer_uids():
    """The UIDs permitted to invoke the broker's operations.

    The shipped entrypoint REQUIRES an explicit allow-list and FAILS
    CLOSED without one. The broker's socket is group-accessible, so
    whoever is in that group can connect; without an allow-list,
    "can connect" would silently mean "may drain the sidecar and
    replace the capacity policy". The broker process exists only to
    serve the separated identities, so the single-identity layout
    never runs it -- it publishes directly instead.

    This mirrors the sidecar, whose unit also ships its peer
    identities UNSET and whose daemon refuses to start until they are
    supplied. An unparseable value is FATAL for the same reason: a
    policy that cannot be read must not degrade into "everybody
    permitted".
    """
    raw = os.environ.get(BROKER_ALLOWED_PEER_UIDS_ENV, "") or ""
    if not raw.strip():
        print("operator broker requires an explicit peer allow-list; set "
              "%s to the numeric UIDs permitted to invoke it"
              % BROKER_ALLOWED_PEER_UIDS_ENV, file=sys.stderr)
        raise SystemExit(2)
    uids = []
    for part in raw.replace(",", " ").split():
        try:
            uid = int(part)
        except ValueError:
            print("operator broker allowed peer UIDs must be numeric: %r"
                  % part, file=sys.stderr)
            raise SystemExit(2)
        if uid < 0:
            print("operator broker allowed peer UID must not be negative: "
                  "%d" % uid, file=sys.stderr)
            raise SystemExit(2)
        uids.append(uid)
    if not uids:
        print("operator broker allowed peer UIDs must name at least one "
              "UID", file=sys.stderr)
        raise SystemExit(2)
    return uids


def _build_authority():
    """The sidecar client the broker publishes through.

    The broker is the operator identity, so it uses the sidecar's
    OPERATOR socket for the operator operations. The client routes
    them there automatically.
    """
    from gateway.runtime.capacity_registry import (
        shared_go_operator_authority,
    )
    return shared_go_operator_authority()


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(
        description="Run the Locus operator broker.")
    parser.add_argument(
        "--socket", default=os.environ.get(BROKER_SOCKET_ENV, ""),
        help="path of the broker's Unix socket")
    parser.add_argument(
        "--capacity-socket", default="",
        help="the sidecar's worker socket path (informational)")
    args = parser.parse_args(argv)

    socket_path = args.socket or ""
    if not socket_path:
        print("operator broker socket path is required "
              "(--socket or %s)" % BROKER_SOCKET_ENV, file=sys.stderr)
        return 2

    try:
        authority = _build_authority()
    except Exception as exc:
        print("operator broker could not reach the sidecar: %s"
              % type(exc).__name__, file=sys.stderr)
        return 1

    socket_group = _resolve_socket_group()
    socket_mode = DEFAULT_SOCKET_MODE
    raw_mode = os.environ.get(BROKER_SOCKET_MODE_ENV, "") or ""
    if raw_mode.strip():
        try:
            socket_mode = int(raw_mode.strip(), 8)
        except ValueError:
            print("operator broker socket mode must be octal: %r" % raw_mode,
                  file=sys.stderr)
            return 2

    allowed_peer_uids = _resolve_allowed_peer_uids()

    broker = OperatorBroker(socket_path, authority,
                            socket_mode=socket_mode,
                            socket_group=socket_group,
                            allowed_peer_uids=allowed_peer_uids)
    try:
        broker.start()
    except Exception as exc:
        print("operator broker could not start: %s" % type(exc).__name__,
              file=sys.stderr)
        return 1

    stopping = threading.Event()

    def _stop(_signum, _frame):
        stopping.set()

    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            signal.signal(sig, _stop)
        except (ValueError, OSError):
            pass

    print("operator broker listening on %s" % socket_path, file=sys.stderr)
    try:
        while not stopping.wait(0.5):
            pass
    finally:
        broker.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
