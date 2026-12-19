"""Narrowly scoped human-operator Unix-socket control adapter (LOC-R19-03).

Provides an explicitly authorized local human-operator access boundary for
system-service Locus deployments without weakening service-account isolation:
- Authenticates connecting Unix peers strictly via ``SO_PEERCRED`` (PID/UID/GID).
- Authorizes only explicitly delegated UIDs or members of an explicitly
  configured operator group (fail-closed when neither is configured).
- Enforces command-specific permission allowlists and rejects arbitrary
  commands or filesystem access.
- Forwards authorized commands to the existing ``ControlHandlers`` via
  ``ControlServer.dispatch_authorized`` without ever disclosing the gateway's
  ``status_secret`` or granting authority-socket access.
- Preserves ``operator_action_id`` / mutation identifiers and uncertain-outcome
  semantics.
"""
from __future__ import annotations

from dataclasses import dataclass
import grp
import json
import os
import pwd
import socket
import stat
import struct
import threading
from typing import Any, Callable, Dict, FrozenSet, Iterable, Optional

from gateway.control.server import (
    ControlError,
    ControlServer,
    MAX_REQUEST_BYTES,
    READ_DEADLINE_S,
    _error,
    _is_owned_socket,
)

OPERATOR_CONTROL_SOCKET_ENV = "LOCUS_OPERATOR_CONTROL_SOCKET"
OPERATOR_ALLOWED_UIDS_ENV = "LOCUS_OPERATOR_ALLOWED_UIDS"
OPERATOR_GROUP_ENV = "LOCUS_OPERATOR_GROUP"
OPERATOR_PERMISSIONS_ENV = "LOCUS_OPERATOR_PERMISSIONS"
OPERATOR_ALLOWED_COMMANDS_ENV = "LOCUS_OPERATOR_ALLOWED_COMMANDS"

OPERATOR_PERMISSIONS: Dict[str, FrozenSet[str]] = {
    "observe": frozenset({"status", "credentials", "capacity_inspect"}),
    "operate": frozenset({"drain", "undrain"}),
    "route_admin": frozenset({"disable_route", "enable_route"}),
    "capacity_admin": frozenset({
        "capacity_freeze",
        "capacity_override",
        "capacity_override_clear",
        "capacity_reconcile",
    }),
    "lifecycle_admin": frozenset({"stop"}),
}

DEFAULT_OPERATOR_PERMISSIONS: FrozenSet[str] = frozenset({"observe", "operate"})

READ_ONLY_OPERATOR_COMMANDS: FrozenSet[str] = OPERATOR_PERMISSIONS["observe"]

ALL_HUMAN_OPERATOR_COMMANDS: FrozenSet[str] = frozenset().union(*OPERATOR_PERMISSIONS.values())

# LOC-R20-09: Narrow least-privilege default (observe + operate only; excludes stop,
# route administration, and capacity administration unless explicitly granted).
DEFAULT_HUMAN_OPERATOR_COMMANDS: FrozenSet[str] = (
    OPERATOR_PERMISSIONS["observe"] | OPERATOR_PERMISSIONS["operate"]
)

_MAX_WORKERS = 4


@dataclass(frozen=True)
class PeerIdentity:
    """Verified kernel-provided Unix domain socket peer credentials."""

    pid: int
    uid: int
    gid: int


@dataclass(frozen=True)
class HumanOperatorPolicy:
    """Fail-closed authorization policy for the human-operator control socket."""

    allowed_uids: FrozenSet[int] = frozenset()
    allowed_group: Optional[str] = None
    allowed_gid: Optional[int] = None
    allowed_commands: FrozenSet[str] = DEFAULT_HUMAN_OPERATOR_COMMANDS
    permissions: FrozenSet[str] = DEFAULT_OPERATOR_PERMISSIONS

    def resolved_allowed_gid(self) -> Optional[int]:
        if self.allowed_gid is not None:
            return self.allowed_gid
        if self.allowed_group:
            try:
                return grp.getgrnam(self.allowed_group).gr_gid
            except KeyError:
                return None
        return None

    def is_peer_authorized(self, peer: PeerIdentity) -> bool:
        """Return True iff the peer UID/GID is explicitly delegated by deployment policy."""
        if peer.uid in self.allowed_uids:
            return True
        expected_gid = self.resolved_allowed_gid()
        if expected_gid is not None:
            if peer.gid == expected_gid:
                return True
            if self.allowed_group:
                try:
                    group_entry = grp.getgrgid(expected_gid)
                    user_entry = pwd.getpwuid(peer.uid)
                except KeyError:
                    return False
                if user_entry.pw_gid == expected_gid:
                    return True
                if user_entry.pw_name in group_entry.gr_mem:
                    return True
        return False

    def is_command_allowed(self, command: str) -> bool:
        return isinstance(command, str) and command in self.allowed_commands


def read_peer_credentials(conn: socket.socket) -> PeerIdentity:
    """Extract ``(pid, uid, gid)`` via ``SO_PEERCRED``; fail closed if unavailable."""
    peer_option = getattr(socket, "SO_PEERCRED", None)
    if peer_option is None:
        raise ControlError("peercred_unsupported", "SO_PEERCRED is unavailable on this platform")
    try:
        raw = conn.getsockopt(socket.SOL_SOCKET, peer_option, struct.calcsize("3i"))
        pid, uid, gid = struct.unpack("3i", raw)
    except OSError as exc:
        raise ControlError("peercred_failed", "unable to verify peer credentials") from exc
    if pid <= 0 or uid < 0 or gid < 0:
        raise ControlError("peercred_invalid", "invalid peer credentials")
    return PeerIdentity(pid=pid, uid=uid, gid=gid)


def parse_allowed_uids(raw: str) -> FrozenSet[int]:
    """Parse a comma-separated list of non-negative numeric UIDs."""
    uids: set[int] = set()
    for part in str(raw or "").split(","):
        token = part.strip()
        if not token:
            continue
        if not token.isdigit():
            raise ValueError(f"invalid UID in {OPERATOR_ALLOWED_UIDS_ENV}: {token!r}")
        uids.add(int(token))
    return frozenset(uids)


def parse_allowed_permissions(raw: str) -> FrozenSet[str]:
    """Parse a comma-separated permission set (observe, operate, route_admin, capacity_admin, lifecycle_admin)."""
    if not str(raw or "").strip():
        return DEFAULT_OPERATOR_PERMISSIONS
    perms: set[str] = set()
    for part in str(raw).split(","):
        perm = part.strip()
        if not perm:
            continue
        if perm not in OPERATOR_PERMISSIONS:
            raise ValueError(f"unsupported operator permission in {OPERATOR_PERMISSIONS_ENV}: {perm!r}")
        perms.add(perm)
    return frozenset(perms)


def commands_for_permissions(permissions: Iterable[str]) -> FrozenSet[str]:
    """Expand explicit permission roles into their exact command allowlist."""
    cmds: set[str] = set()
    for perm in permissions:
        if perm not in OPERATOR_PERMISSIONS:
            raise ValueError(f"unsupported operator permission: {perm!r}")
        cmds.update(OPERATOR_PERMISSIONS[perm])
    return frozenset(cmds)


def parse_allowed_commands(raw: str) -> FrozenSet[str]:
    """Parse a comma-separated command allowlist (subset of ALL_HUMAN_OPERATOR_COMMANDS)."""
    if not str(raw or "").strip():
        return DEFAULT_HUMAN_OPERATOR_COMMANDS
    commands: set[str] = set()
    for part in str(raw).split(","):
        cmd = part.strip()
        if not cmd:
            continue
        if cmd not in ALL_HUMAN_OPERATOR_COMMANDS:
            raise ValueError(f"unsupported operator command in allowlist: {cmd!r}")
        commands.add(cmd)
    return frozenset(commands)


def policy_from_environment() -> HumanOperatorPolicy:
    """Build a fail-closed ``HumanOperatorPolicy`` from canonical environment vars."""
    uids = parse_allowed_uids(os.environ.get(OPERATOR_ALLOWED_UIDS_ENV, ""))
    group = (os.environ.get(OPERATOR_GROUP_ENV) or "").strip() or None
    allowed_gid: Optional[int] = None
    if group:
        try:
            allowed_gid = grp.getgrnam(group).gr_gid
        except KeyError:
            allowed_gid = None
    raw_perms = (os.environ.get(OPERATOR_PERMISSIONS_ENV) or "").strip()
    raw_cmds = (os.environ.get(OPERATOR_ALLOWED_COMMANDS_ENV) or "").strip()
    perms = parse_allowed_permissions(raw_perms)
    if raw_cmds:
        commands = parse_allowed_commands(raw_cmds)
    else:
        commands = commands_for_permissions(perms)
    return HumanOperatorPolicy(
        allowed_uids=uids,
        allowed_group=group,
        allowed_gid=allowed_gid,
        allowed_commands=commands,
        permissions=perms,
    )


class HumanOperatorControlServer:
    """Dedicated Unix-socket adapter authenticating human operators via SO_PEERCRED."""

    def __init__(
        self,
        socket_path: str,
        control_server: ControlServer,
        policy: HumanOperatorPolicy,
        *,
        peer_cred_fn: Optional[Callable[[socket.socket], PeerIdentity]] = None,
        socket_mode: int = 0o660,
        audit_fn: Optional[Callable[[str, PeerIdentity, str, bool], None]] = None,
    ) -> None:
        if not socket_path:
            raise ControlError("bad_socket_path", "human-operator socket path is required")
        self.socket_path = socket_path
        self._control_server = control_server
        self._policy = policy
        self._peer_cred_fn = peer_cred_fn or read_peer_credentials
        self._socket_mode = socket_mode
        self._audit_fn = audit_fn
        self._sock: Optional[socket.socket] = None
        self._thread: Optional[threading.Thread] = None
        self._lock = threading.Lock()
        self._workers_lock = threading.Lock()
        self._workers: set[threading.Thread] = set()
        self._running = False
        self._slots = threading.Semaphore(_MAX_WORKERS)
        self._bound_identity: Optional[tuple[int, int]] = None
        self._owns_path = False

    def start(self) -> str:
        """Bind and serve the human-operator socket."""
        with self._lock:
            if self._running:
                raise ControlError("already_running", "human-operator control server is running")
            path = self.socket_path
            parent = os.path.dirname(path)
            if parent:
                os.makedirs(parent, exist_ok=True)
            sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            try:
                try:
                    sock.bind(path)
                except OSError:
                    if ControlServer._probe_live(path):
                        raise ControlError(
                            "socket_in_use",
                            f"another operator control server owns {path}",
                        )
                    if not _is_owned_socket(path):
                        raise ControlError(
                            "socket_path_blocked",
                            f"not an owned socket: {path}",
                        )
                    os.unlink(path)
                    sock.bind(path)
                expected_gid = self._policy.resolved_allowed_gid()
                if self._policy.allowed_group and expected_gid is None:
                    raise ControlError(
                        "operator_group_missing",
                        f"configured operator group does not exist: {self._policy.allowed_group!r}",
                    )
                mode = self._socket_mode if (self._policy.allowed_group or self._policy.allowed_uids) else 0o600
                try:
                    st_pre = os.lstat(path)
                except OSError as exc:
                    raise ControlError("socket_stat_failed", f"cannot stat bound socket {path}") from exc
                if expected_gid is not None and st_pre.st_gid != expected_gid:
                    try:
                        os.chown(path, -1, expected_gid)
                    except OSError as exc:
                        raise ControlError(
                            "socket_group_failed",
                            f"cannot set operator socket group {self._policy.allowed_group!r} (gid {expected_gid}) on {path}",
                        ) from exc
                try:
                    os.chmod(path, mode)
                except OSError as exc:
                    raise ControlError(
                        "socket_chmod_failed",
                        f"cannot set mode {oct(mode)} on operator socket {path}",
                    ) from exc

                # LOC-R20-09: Verify final socket owner, group, and mode before reporting startup success.
                try:
                    st_final = os.lstat(path)
                except OSError as exc:
                    raise ControlError("socket_verify_failed", f"cannot verify operator socket {path}") from exc
                if not stat.S_ISSOCK(st_final.st_mode):
                    raise ControlError("socket_type_invalid", f"{path} is not a Unix socket")
                if st_final.st_uid != os.geteuid():
                    raise ControlError(
                        "socket_owner_invalid",
                        f"operator socket {path} uid={st_final.st_uid} != expected {os.geteuid()}",
                    )
                if expected_gid is not None and st_final.st_gid != expected_gid:
                    raise ControlError(
                        "socket_group_invalid",
                        f"operator socket {path} gid={st_final.st_gid} != expected {expected_gid}",
                    )
                if stat.S_IMODE(st_final.st_mode) != mode:
                    raise ControlError(
                        "socket_mode_invalid",
                        f"operator socket {path} mode={oct(stat.S_IMODE(st_final.st_mode))} != expected {oct(mode)}",
                    )
                sock.listen(8)
            except Exception:
                try:
                    sock.close()
                except OSError:
                    pass
                try:
                    if os.path.exists(path) and _is_owned_socket(path):
                        os.unlink(path)
                except OSError:
                    pass
                raise
            self._sock = sock
            self._owns_path = True
            try:
                st = os.lstat(path)
                self._bound_identity = (st.st_dev, st.st_ino) if stat.S_ISSOCK(st.st_mode) else None
            except OSError:
                self._bound_identity = None
            self._running = True
            thread = threading.Thread(
                target=self._serve, name="human-operator-control", daemon=True
            )
            self._thread = thread
            thread.start()
            return path

    def stop(self) -> None:
        """Stop serving and remove the socket if owned by this instance."""
        with self._lock:
            self._running = False
            sock, self._sock = self._sock, None
            identity, owns = self._bound_identity, self._owns_path
            self._bound_identity, self._owns_path = None, False
        if sock is not None:
            try:
                try:
                    sock.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
            finally:
                try:
                    sock.close()
                except OSError:
                    pass
        thread = self._thread
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=5.0)
        with self._workers_lock:
            workers = tuple(self._workers)
        for worker in workers:
            if worker is threading.current_thread():
                continue
            worker.join(timeout=5.0)
        if owns:
            try:
                info = os.lstat(self.socket_path)
                if stat.S_ISSOCK(info.st_mode) and (info.st_dev, info.st_ino) == identity:
                    os.unlink(self.socket_path)
            except OSError:
                pass

    def _serve(self) -> None:
        sock = self._sock
        while self._running and sock is not None:
            try:
                conn, _ = sock.accept()
            except OSError:
                break
            if not self._slots.acquire(blocking=False):
                try:
                    ControlServer._reply(conn, _error("busy", "try again"))
                except OSError:
                    pass
                try:
                    conn.close()
                except OSError:
                    pass
                continue
            worker = threading.Thread(
                target=self._serve_one, args=(conn,),
                name="human-operator-worker", daemon=True,
            )
            with self._workers_lock:
                self._workers.add(worker)
            worker.start()

    def _serve_one(self, conn: socket.socket) -> None:
        try:
            self._handle(conn)
        except Exception:
            pass
        finally:
            try:
                conn.close()
            except OSError:
                pass
            try:
                self._slots.release()
            except Exception:
                pass
            with self._workers_lock:
                self._workers.discard(threading.current_thread())

    def _emit_audit(self, event: str, peer: PeerIdentity, command: str, ok: bool, action_id: Optional[str] = None) -> None:
        if self._audit_fn is None:
            return
        try:
            try:
                self._audit_fn(event, peer, command, ok, action_id)  # type: ignore[misc]
            except TypeError:
                self._audit_fn(event, peer, command, ok)
        except Exception:
            pass

    def _handle(self, conn: socket.socket) -> None:
        try:
            try:
                peer = self._peer_cred_fn(conn)
            except ControlError as exc:
                ControlServer._reply(conn, _error(exc.code, exc.detail))
                return

            if not self._policy.is_peer_authorized(peer):
                self._emit_audit("peer_denied", peer, "", False)
                ControlServer._reply(
                    conn,
                    _error("unauthorized", "unix peer is not an authorized Locus operator"),
                )
                return

            try:
                frame = self._control_server._read_frame(conn)
            except ControlError as exc:
                ControlServer._reply(conn, _error(exc.code, exc.detail))
                return
            try:
                request = json.loads(frame.decode("utf-8"))
            except Exception:
                ControlServer._reply(conn, _error("bad_request", "not a JSON object"))
                return
            if not isinstance(request, dict):
                ControlServer._reply(conn, _error("bad_request", "not a JSON object"))
                return

            # Reject unexpected top-level keys (no secret smuggling or arbitrary fields).
            allowed_keys = {"command", "arguments", "token"}
            if set(request) - allowed_keys:
                ControlServer._reply(conn, _error("bad_request", "unexpected request fields"))
                return

            command = request.get("command", "")
            arguments = request.get("arguments", {})
            if not isinstance(command, str) or not command:
                ControlServer._reply(conn, _error("bad_request", "command is required"))
                return
            if not isinstance(arguments, dict):
                ControlServer._reply(conn, _error("bad_request", "arguments must be an object"))
                return
            raw_action_id = arguments.get("operator_action_id") or arguments.get("action_id")
            action_id = str(raw_action_id).strip()[:64] if isinstance(raw_action_id, str) and raw_action_id.strip() else None
            if not self._policy.is_command_allowed(command):
                self._emit_audit("command_denied", peer, command, False, action_id)
                ControlServer._reply(
                    conn,
                    _error("forbidden", "operator command is not permitted on this boundary"),
                )
                return

            response = self._control_server.dispatch_authorized(command, arguments)
            if response.get("ok") is True:
                response.setdefault("control_peer_pid", os.getpid())
                response["operator_boundary"] = "human_peercred"
                response["operator_peer_uid"] = peer.uid
                if self._control_server._process_identity_fn is not None:
                    try:
                        identity = self._control_server._process_identity_fn()
                        if isinstance(identity, dict):
                            response.setdefault("deployment_identity", identity)
                    except Exception:
                        pass
            self._emit_audit("command_executed", peer, command, response.get("ok") is True, action_id)
        except Exception:
            response = _error("internal", "control failed")
        try:
            ControlServer._reply(conn, response)
        except OSError:
            pass


__all__ = [
    "ALL_HUMAN_OPERATOR_COMMANDS",
    "DEFAULT_HUMAN_OPERATOR_COMMANDS",
    "DEFAULT_OPERATOR_PERMISSIONS",
    "HumanOperatorControlServer",
    "HumanOperatorPolicy",
    "OPERATOR_ALLOWED_COMMANDS_ENV",
    "OPERATOR_ALLOWED_UIDS_ENV",
    "OPERATOR_CONTROL_SOCKET_ENV",
    "OPERATOR_GROUP_ENV",
    "OPERATOR_PERMISSIONS",
    "OPERATOR_PERMISSIONS_ENV",
    "PeerIdentity",
    "READ_ONLY_OPERATOR_COMMANDS",
    "commands_for_permissions",
    "parse_allowed_commands",
    "parse_allowed_permissions",
    "parse_allowed_uids",
    "policy_from_environment",
    "read_peer_credentials",
]
