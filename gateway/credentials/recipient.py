"""Local SeqPass recipient socket for the gateway's managed key store."""

from __future__ import annotations

import json
import os
import re
import socket
import socketserver
import stat
import struct
import threading
from collections.abc import Callable
from pathlib import Path
from typing import Iterable, Mapping

from gateway.credentials.manager import CredentialManager
from gateway.credentials.store import (
    ConflictingOperationError, CredentialValidationRequired,
)

MAX_REQUEST_BYTES = 24 * 1024
_IDENTIFIER = re.compile(r"[a-z0-9][a-z0-9._-]{0,63}\Z")
_OPERATION_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,127}\Z")


#: Environment variable carrying the explicit installable-destination
#: allowlist for the SeqPass recipient, as comma-separated
#: ``provider:account`` pairs. Unset or blank means no destination
#: restriction beyond peer-UID allowlisting.
CREDENTIAL_TARGETS_ENV = "LOCUS_CREDENTIAL_TARGETS"


def allowed_targets_from_env(
    environ: Mapping[str, str] | None = None,
) -> frozenset[tuple[str, str]] | None:
    """Parse the recipient destination allowlist from the environment.

    Returns None when the variable is unset or blank (unrestricted
    destinations). A malformed value raises ValueError so the launcher
    fails closed instead of silently running unrestricted. No secret
    material is read or returned — only provider/account identities.
    """
    source = os.environ if environ is None else environ
    from gateway.environment import gateway_env
    raw = (gateway_env(CREDENTIAL_TARGETS_ENV, "", environ=source) or "").strip()
    if not raw:
        return None
    targets = set()
    for item in raw.split(","):
        pair = item.strip().split(":", 1)
        if len(pair) != 2 or not pair[0].strip() or not pair[1].strip():
            raise ValueError(
                f"{CREDENTIAL_TARGETS_ENV} must be provider:account "
                "pairs separated by commas"
            )
        targets.add((pair[0].strip(), pair[1].strip()))
    return frozenset(targets)


def _peer_uid(connection: socket.socket) -> int:
    """Read Linux SO_PEERCRED; refuse platforms without kernel peer identity."""
    option = getattr(socket, "SO_PEERCRED", None)
    if option is None:
        raise PermissionError("credential receiver requires Unix peer credentials")
    raw = connection.getsockopt(socket.SOL_SOCKET, option, struct.calcsize("3i"))
    _pid, uid, _gid = struct.unpack("3i", raw)
    return uid


def _trusted_dir_info(path: Path, info: os.stat_result) -> None:
    """Ownership/mode check for one already-lstat'ed directory component."""
    sticky_safe_tmp = (
        path == Path("/tmp")
        and info.st_uid in (0, 65534)
        and bool(info.st_mode & 0o1000)
    )
    if ((info.st_uid not in (0, os.geteuid()) and not sticky_safe_tmp)
            or (info.st_mode & 0o022 and not sticky_safe_tmp)):
        raise ValueError("credential receiver socket parent is not trusted")


def _validate_parent(path: Path) -> None:
    if not path.is_absolute():
        raise ValueError("credential receiver socket path must be absolute")
    parent = path.parent
    current = Path("/")
    for part in parent.parts[1:]:
        current = current / part
        try:
            info = current.lstat()
        except FileNotFoundError:
            raise ValueError("credential receiver socket parent is missing") from None
        if stat.S_ISLNK(info.st_mode) or not stat.S_ISDIR(info.st_mode):
            raise ValueError("credential receiver socket parent is not a real directory")
        _trusted_dir_info(current, info)


def _unlink_if_own_socket(socket_path: Path) -> None:
    """Remove `socket_path` only when it is our own socket node.

    The lstat (no symlink following) must show a socket owned by this UID;
    anything else — regular file, symlink, foreign UID — is left alone.
    """
    try:
        info = os.lstat(socket_path)
    except OSError:
        return
    if stat.S_ISSOCK(info.st_mode) and info.st_uid == os.geteuid():
        try:
            os.unlink(socket_path)
        except OSError:
            pass


class _CredentialHandler(socketserver.StreamRequestHandler):
    manager: CredentialManager
    allowed_uids: frozenset[int]
    allowed_targets: frozenset[tuple[str, str]] | None
    require_provider_validation: Callable[[], bool] | bool
    rotation_policy_for: Callable[[str, str], object] | None

    def handle(self) -> None:
        self.connection.settimeout(5.0)
        try:
            uid = _peer_uid(self.connection)
            if uid not in self.allowed_uids:
                self._reply({"ok": False, "error": "unauthorized_peer"})
                return
            raw = self.rfile.readline(MAX_REQUEST_BYTES + 1)
            if len(raw) > MAX_REQUEST_BYTES or not raw.endswith(b"\n"):
                self._reply({"ok": False, "error": "invalid_request"})
                return
            request = json.loads(raw.decode("utf-8"))
            result = self._dispatch(request)
            self._reply(result)
        except Exception:
            # Do not reflect parser, storage, or credential content in the
            # response; the channel is an administrative boundary.
            self._reply({"ok": False, "error": "request_failed"})

    def _dispatch(self, request: object) -> dict:
        if not isinstance(request, dict):
            return {"ok": False, "error": "invalid_request"}
        if request == {"op": "probe"}:
            return {"ok": True, "available": True}
        op = request.get("op")
        provider = request.get("provider")
        account = request.get("account")
        operation_id = request.get("operation_id")
        credential = request.get("credential")
        if (op not in ("apply", "reconcile", "rotate")
                or not isinstance(provider, str) or not _IDENTIFIER.fullmatch(provider)
                or not isinstance(account, str) or not _IDENTIFIER.fullmatch(account)
                or (op in ("apply", "reconcile") and
                    (not isinstance(operation_id, str)
                     or not _OPERATION_ID.fullmatch(operation_id)))
                or not isinstance(credential, str) or not credential
                or len(credential.encode("utf-8")) > 16 * 1024
                or any(ch in credential for ch in "\x00\r\n")):
            return {"ok": False, "error": "invalid_request"}
        allowed = self.allowed_targets
        if allowed is not None and (provider, account) not in allowed:
            return {"ok": False, "error": "unauthorized_destination"}
        try:
            if op == "apply":
                require_validation = self.require_provider_validation
                if callable(require_validation):
                    require_validation = require_validation()
                (record, applied, changed,
                 replayed) = self.manager.install_active_idempotent(
                    operation_id, provider, account, credential,
                    actor="seqpass-recipient",
                    require_provider_validation=bool(require_validation),
                )
                if record is None:
                    return {"ok": True, "applied": applied,
                            "replayed": replayed}
                return _record_response(
                    record, applied=applied, changed=changed,
                    replayed=replayed,
                )
            if op == "rotate":
                require_validation = self.require_provider_validation
                if callable(require_validation):
                    require_validation = require_validation()
                policy = None
                if callable(self.rotation_policy_for):
                    policy = self.rotation_policy_for(provider, account)
                    require_validation = bool(
                        require_validation
                        or getattr(policy, "require_validation", False))
                outcome = self.manager.rotate(
                    provider, account, credential,
                    actor="dashboard-native-bridge",
                    require_provider_validation=bool(require_validation),
                    validation_timeout_s=getattr(
                        policy, "validation_timeout_seconds", None),
                    drain_timeout_s=getattr(policy, "drain_timeout_seconds", None),
                    require_provider_revocation=bool(getattr(
                        policy, "require_provider_revocation", False)),
                    max_age_seconds=getattr(policy, "max_age_seconds", None),
                    retired_secret_retention_seconds=getattr(
                        policy, "retired_secret_retention_seconds", 0),
                )
                return {
                    "ok": bool(outcome.success),
                    "success": bool(outcome.success),
                    "validation_performed": bool(outcome.validation_performed),
                    "provider_revocation_performed": bool(
                        outcome.provider_revocation_performed),
                    "provider_revocation_status": str(
                        getattr(outcome, "provider_revocation_status", "unknown")
                        or "unknown"),
                    "failure_reason": "rotation rejected" if not outcome.success else "",
                    "credential": _safe_rotation_record(outcome.promoted),
                }
            record, matched, replayed = self.manager.reconcile_operation(
                operation_id, provider, account, credential
            )
        except ConflictingOperationError:
            return {"ok": False, "error": "conflicting_operation"}
        except CredentialValidationRequired:
            return {"ok": False, "error": "provider_validation_required"}
        if record is None:
            return {"ok": True, "applied": False, "replayed": replayed}
        return _record_response(
            record, applied=matched, changed=False, replayed=replayed
        )

    def _reply(self, payload: dict) -> None:
        try:
            self.wfile.write(json.dumps(payload, separators=(",", ":")).encode("utf-8") + b"\n")
            self.wfile.flush()
        except Exception:
            pass


def _record_response(
    record, *, applied: bool, changed: bool, replayed: bool = False
) -> dict:
    return {
        "ok": True,
        "applied": applied,
        "changed": changed,
        "replayed": replayed,
        "credential_id": record.credential_id,
        "version": record.version,
        "provider": record.provider,
        "account": record.account,
        "fingerprint": record.fingerprint,
    }


def _safe_rotation_record(record) -> dict | None:
    if record is None:
        return None
    return {key: getattr(record, key, None) for key in (
        "credential_id", "provider", "account", "version", "status",
        "fingerprint", "expires_at")}


def _discard_partial_socket(
    socket_path: Path, parent_fd: int,
    server: socketserver.ThreadingUnixStreamServer,
) -> None:
    """Tear down a bind that failed post-bind revalidation.

    Closes the listener and removes the socket node only where it is our
    own UID-owned socket — either at the (possibly swapped) path or under
    the pinned parent directory. Never follows symlinks.
    """
    try:
        server.server_close()
    except Exception:
        pass
    _unlink_if_own_socket(socket_path)
    try:
        stashed = os.stat(
            socket_path.name, dir_fd=parent_fd, follow_symlinks=False)
    except OSError:
        pass
    else:
        if stat.S_ISSOCK(stashed.st_mode) and stashed.st_uid == os.geteuid():
            try:
                os.unlink(socket_path.name, dir_fd=parent_fd)
            except OSError:
                pass
    try:
        os.close(parent_fd)
    except OSError:
        pass


class CredentialRecipient:
    """Threaded same-host receiver, restricted by kernel-authenticated UID.

    Loopback-local threat model: the listener is an AF_UNIX socket (same
    host only, never TCP), every connection is authenticated with the
    kernel-reported SO_PEERCRED UID, and only UIDs in the explicit
    non-empty `allowed_uids` set are served. The parent directory is
    validated before bind, pinned with an O_NOFOLLOW directory fd, and
    revalidated after bind, so a symlink swap or mode downgrade between
    validation and bind fails closed instead of serving an unsafe path.
    """

    def __init__(
        self,
        manager: CredentialManager,
        path: str,
        allowed_uids: Iterable[int],
        allowed_targets: Iterable[tuple[str, str]] | None = None,
        require_provider_validation: Callable[[], bool] | bool = False,
        rotation_policy_for: Callable[[str, str], object] | None = None,
    ):
        socket_path = Path(path)
        _validate_parent(socket_path)
        candidates = list(allowed_uids)
        allowed = set()
        for uid in candidates:
            if isinstance(uid, bool) or not isinstance(uid, int) or uid < 0:
                raise ValueError(
                    "credential receiver needs an explicit non-negative UID allowlist")
            allowed.add(uid)
        if not allowed:
            raise ValueError("credential receiver needs an explicit allowed UID")
        allowed = frozenset(allowed)
        targets = (
            frozenset((str(provider), str(account)) for provider, account in allowed_targets)
            if allowed_targets is not None
            else None
        )
        policy_callback = require_provider_validation
        if callable(policy_callback):
            # Functions stored on a dynamic handler class become bound
            # methods; keep the zero-argument runtime policy callback static.
            policy_callback = staticmethod(policy_callback)
        rotation_callback = rotation_policy_for
        if callable(rotation_callback):
            rotation_callback = staticmethod(rotation_callback)

        handler_type = type(
            "BoundCredentialHandler", (_CredentialHandler,),
            {"manager": manager, "allowed_uids": allowed,
             "allowed_targets": targets,
             "require_provider_validation": policy_callback,
             "rotation_policy_for": rotation_callback},
        )
        parent_fd = os.open(
            socket_path.parent,
            os.O_RDONLY | os.O_DIRECTORY | getattr(os, "O_NOFOLLOW", 0),
        )
        try:
            pre = os.fstat(parent_fd)
            _trusted_dir_info(socket_path.parent, pre)
            try:
                os.stat(
                    socket_path.name, dir_fd=parent_fd, follow_symlinks=False)
            except FileNotFoundError:
                pass
            else:
                raise FileExistsError(
                    "credential receiver socket path already exists")
            server = socketserver.ThreadingUnixStreamServer(
                str(socket_path), handler_type)
        except BaseException:
            try:
                os.close(parent_fd)
            except OSError:
                pass
            raise
        try:
            post = os.fstat(parent_fd)
            if (post.st_dev, post.st_ino) != (pre.st_dev, pre.st_ino):
                raise ValueError(
                    "credential receiver socket parent changed during bind")
            _validate_parent(socket_path)
            info = os.lstat(socket_path)
            if not stat.S_ISSOCK(info.st_mode) or info.st_uid != os.geteuid():
                raise ValueError(
                    "credential receiver socket was not created safely")
            os.chmod(socket_path, 0o600)
            info = os.lstat(socket_path)
            if (not stat.S_ISSOCK(info.st_mode)
                    or info.st_uid != os.geteuid()
                    or stat.S_IMODE(info.st_mode) != 0o600):
                raise ValueError(
                    "credential receiver socket was not created safely")
        except BaseException:
            _discard_partial_socket(socket_path, parent_fd, server)
            raise
        try:
            os.close(parent_fd)
        except OSError:
            pass
        self.path = socket_path
        self.server = server
        self.server.daemon_threads = True
        self.allowed_uids = allowed
        self._socket_dev = info.st_dev
        self._socket_inode = info.st_ino
        self._thread = threading.Thread(
            target=self.server.serve_forever, name="locus-credential-recipient", daemon=True
        )
        self._thread.start()

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self._thread.join(timeout=5)
        try:
            info = os.lstat(self.path)
            if ((info.st_dev, info.st_ino)
                    != (self._socket_dev, self._socket_inode)):
                return
            if not stat.S_ISSOCK(info.st_mode) or info.st_uid != os.geteuid():
                return
            self.path.unlink()
        except FileNotFoundError:
            pass
