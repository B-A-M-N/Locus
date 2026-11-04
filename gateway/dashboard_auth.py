"""Local dashboard administrator credentials and server-side sessions.

The dashboard's gateway status credential authenticates dashboard-to-gateway
control calls. This module owns a separate human administrator password and
the dashboard browser session lifecycle.
"""
from __future__ import annotations

import base64
from collections import deque
from contextlib import contextmanager
import errno
import fcntl
import hashlib
import hmac
import json
import os
from pathlib import Path
import re
import secrets
import stat
import tempfile
import threading
import time
from datetime import datetime, timezone
from typing import Any, Deque, Dict, Optional, Tuple

from gateway.observability.redaction import scrub_structure


_SCHEMA = 1
_SCRYPT_N = 1 << 14
_SCRYPT_R = 8
_SCRYPT_P = 1
_SCRYPT_MAXMEM = 64 * 1024 * 1024
_USERNAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.@-]{0,63}$")
_SESSION_ABSOLUTE_SECONDS = 8 * 60 * 60
_SESSION_IDLE_SECONDS = 30 * 60
_SESSION_LIMIT = 256
_LOGIN_WINDOW_SECONDS = 300
_LOGIN_LOCK_SECONDS = 60
_LOGIN_FAILURE_LIMIT = 5
_LOGIN_KEY_LIMIT = 1024


def default_admin_path() -> str:
    explicit = os.environ.get("LOCUS_DASHBOARD_ADMIN_FILE", "").strip()
    if explicit:
        return os.path.abspath(os.path.expanduser(explicit))
    state_home = os.environ.get("XDG_STATE_HOME", "").strip()
    base = os.path.expanduser(state_home) if state_home else os.path.expanduser(
        "~/.local/state")
    return os.path.join(base, "locus", "dashboard-admin.json")


def validate_username(username: str) -> str:
    if not isinstance(username, str):
        raise ValueError("Username must contain 1–64 letters, numbers, or ._@-.")
    value = username.strip()
    if not _USERNAME.fullmatch(value):
        raise ValueError("Username must contain 1–64 letters, numbers, or ._@-.")
    return value


def validate_password(password: str) -> str:
    if not isinstance(password, str) or len(password) > 1024:
        raise ValueError("Password must be between 15 and 1024 characters.")
    if len(password) < 15 or not password.strip():
        raise ValueError("Use a password or passphrase with at least 15 characters.")
    categories = sum((any(ch.islower() for ch in password),
                      any(ch.isupper() for ch in password),
                      any(ch.isdigit() for ch in password),
                      any(not ch.isalnum() and not ch.isspace()
                          for ch in password)))
    if categories < 2:
        raise ValueError(
            "Use a 15-character passphrase with at least two character types.")
    return password


def _derive(password: str, salt: bytes) -> bytes:
    return hashlib.scrypt(
        password.encode("utf-8"), salt=salt, n=_SCRYPT_N,
        r=_SCRYPT_R, p=_SCRYPT_P, dklen=32, maxmem=_SCRYPT_MAXMEM)


class AdminAccountStore:
    """One local administrator account stored as a bounded scrypt verifier."""

    def __init__(self, path: Optional[str] = None) -> None:
        self.path = os.path.abspath(os.path.expanduser(path or default_admin_path()))
        self._lock = threading.RLock()

    @property
    def exists(self) -> bool:
        try:
            os.lstat(self.path)
            return True
        except FileNotFoundError:
            return False

    def create(self, username: str, password: str) -> None:
        username = validate_username(username)
        password = validate_password(password)
        with self._lock, self._file_lock():
            if self.exists:
                raise FileExistsError("A dashboard administrator is already enrolled.")
            self._write_account(username, password)

    def change_password(self, username: str, password: str) -> None:
        username = validate_username(username)
        password = validate_password(password)
        with self._lock, self._file_lock():
            current = self._read_account()
            if current is None:
                raise FileNotFoundError(
                    "No dashboard administrator is enrolled. Run 'locus admin create'.")
            if current["username"].casefold() != username.casefold():
                raise ValueError("The local administrator account was not found.")
            self._write_account(username, password)

    def authenticate(self, username: str, password: str) -> Tuple[bool, str]:
        """Return (accepted, account revision), using constant-time comparison."""
        valid_name = isinstance(username, str) and bool(_USERNAME.fullmatch(
            username.strip()))
        supplied = password if isinstance(password, str) else ""
        if len(supplied) > 1024:
            supplied = supplied[:1024]
        try:
            account = self._read_account()
        except (OSError, ValueError, TypeError, json.JSONDecodeError):
            account = None
        if account is None:
            # Keep un-enrolled and unknown-user checks close to password-check
            # cost so login timing does not reveal enrollment state.
            salt = bytes(16)
            expected = bytes(32)
            revision = ""
            expected_user = ""
        else:
            salt = base64.b64decode(account["salt"], validate=True)
            expected = base64.b64decode(account["verifier"], validate=True)
            revision = account["revision"]
            expected_user = account["username"]
        actual = _derive(supplied, salt)
        user_match = hmac.compare_digest(
            (username.strip().casefold() if isinstance(username, str) else ""),
            expected_user.casefold())
        password_match = hmac.compare_digest(actual, expected)
        accepted = bool(account is not None and valid_name
                        and user_match and password_match)
        return accepted, revision if accepted else ""

    def current_revision(self) -> str:
        account = self._read_account()
        return account["revision"] if account else ""

    def record_audit(self, action: str, *, actor: str = "anonymous",
                     outcome: str = "success", target: str = "") -> None:
        """Append a bounded, secret-free dashboard security event.

        The account directory is private and the same cross-process lock used
        for account updates serializes appends. Actor and target values are
        metadata only; callers must never pass request bodies or credentials.
        """
        actions = {
            "login_success", "login_failure", "logout", "authorization_failure",
            "settings_change", "route_change", "credential_rotation",
            "credential_creation", "batch_cancel", "admin_created",
            "password_changed", "client_api_key_create",
            "client_api_key_rotate", "client_api_key_revoke",
        }
        if action not in actions or outcome not in {"success", "failure"}:
            raise ValueError("unsupported dashboard audit event")
        actor_value = str(actor)[:64] or "anonymous"
        target_value = str(target)[:96]
        record = scrub_structure({
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "action": action,
            "actor": actor_value,
            "outcome": outcome,
            "target": target_value,
        })
        line = (json.dumps(record, separators=(",", ":"), sort_keys=True)
                + "\n").encode("utf-8")
        path = self.path + ".audit.jsonl"
        with self._lock, self._file_lock():
            fd = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT |
                         getattr(os, "O_NOFOLLOW", 0), 0o600)
            try:
                info = os.fstat(fd)
                if (not stat.S_ISREG(info.st_mode)
                        or info.st_uid != os.geteuid()
                        or stat.S_IMODE(info.st_mode) & 0o077):
                    raise PermissionError(
                        "Dashboard audit file is not private and regular.")
                view = memoryview(line)
                while view:
                    written = os.write(fd, view)
                    if written <= 0:
                        raise OSError("short dashboard audit write")
                    view = view[written:]
                os.fsync(fd)
            finally:
                os.close(fd)

    def _read_account(self) -> Optional[Dict[str, Any]]:
        try:
            fd = os.open(self.path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
        except FileNotFoundError:
            return None
        except OSError as exc:
            if exc.errno == errno.ELOOP:
                raise PermissionError(
                    "Dashboard administrator file may not be a symlink.") from exc
            raise
        info = os.fstat(fd)
        if (stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode)
                or info.st_uid != os.geteuid()
                or stat.S_IMODE(info.st_mode) & 0o077
                or info.st_size > 4096):
            os.close(fd)
            raise PermissionError("Dashboard administrator file is not private and regular.")
        info = os.fstat(fd)
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
                or stat.S_IMODE(info.st_mode) & 0o077 or info.st_size > 4096):
            os.close(fd)
            raise PermissionError("Dashboard administrator file is not private and regular.")
        with os.fdopen(fd, "r", encoding="utf-8") as handle:
            raw = handle.read(4097)
        if len(raw) > 4096:
            raise ValueError("Dashboard administrator file is oversized.")
        account = json.loads(raw)
        required = {"schema", "username", "salt", "verifier", "revision",
                    "scrypt_n", "scrypt_r", "scrypt_p"}
        if (not isinstance(account, dict) or set(account) != required
                or account.get("schema") != _SCHEMA
                or account.get("scrypt_n") != _SCRYPT_N
                or account.get("scrypt_r") != _SCRYPT_R
                or account.get("scrypt_p") != _SCRYPT_P):
            raise ValueError("Dashboard administrator file has an unsupported schema.")
        validate_username(account["username"])
        if not isinstance(account["revision"], str) or len(account["revision"]) != 32:
            raise ValueError("Dashboard administrator revision is invalid.")
        salt = base64.b64decode(account["salt"], validate=True)
        verifier = base64.b64decode(account["verifier"], validate=True)
        if len(salt) != 16 or len(verifier) != 32:
            raise ValueError("Dashboard administrator verifier is invalid.")
        return account

    @contextmanager
    def _file_lock(self):
        parent = os.path.dirname(self.path)
        os.makedirs(parent, mode=0o700, exist_ok=True)
        parent_info = os.lstat(parent)
        if (stat.S_ISLNK(parent_info.st_mode)
                or not stat.S_ISDIR(parent_info.st_mode)
                or parent_info.st_uid != os.geteuid()
                or stat.S_IMODE(parent_info.st_mode) & 0o077):
            raise PermissionError("Dashboard administrator directory must be private.")
        lock_path = self.path + ".lock"
        flags = os.O_CREAT | os.O_RDWR | getattr(os, "O_NOFOLLOW", 0)
        fd = os.open(lock_path, flags, 0o600)
        try:
            info = os.fstat(fd)
            if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
                    or stat.S_IMODE(info.st_mode) & 0o077):
                raise PermissionError("Dashboard administrator lock is not private.")
            fcntl.flock(fd, fcntl.LOCK_EX)
            yield
        finally:
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            finally:
                os.close(fd)

    def _write_account(self, username: str, password: str) -> None:
        parent = os.path.dirname(self.path)
        os.makedirs(parent, mode=0o700, exist_ok=True)
        parent_info = os.lstat(parent)
        if (stat.S_ISLNK(parent_info.st_mode)
                or not stat.S_ISDIR(parent_info.st_mode)
                or parent_info.st_uid != os.geteuid()
                or stat.S_IMODE(parent_info.st_mode) & 0o077):
            raise PermissionError("Dashboard administrator directory must be private.")
        os.chmod(parent, 0o700)
        salt = secrets.token_bytes(16)
        account = {
            "schema": _SCHEMA,
            "username": username,
            "salt": base64.b64encode(salt).decode("ascii"),
            "verifier": base64.b64encode(_derive(password, salt)).decode("ascii"),
            "revision": secrets.token_hex(16),
            "scrypt_n": _SCRYPT_N,
            "scrypt_r": _SCRYPT_R,
            "scrypt_p": _SCRYPT_P,
        }
        data = (json.dumps(account, separators=(",", ":"), sort_keys=True)
                + "\n").encode("utf-8")
        fd, temp_path = tempfile.mkstemp(prefix=".dashboard-admin-", dir=parent)
        try:
            os.fchmod(fd, 0o600)
            with os.fdopen(fd, "wb") as handle:
                handle.write(data)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temp_path, self.path)
            dir_fd = os.open(parent, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
            try:
                os.fsync(dir_fd)
            finally:
                os.close(dir_fd)
        finally:
            try:
                os.unlink(temp_path)
            except FileNotFoundError:
                pass


class SessionStore:
    """Bounded server-side dashboard sessions indexed by token digest."""

    def __init__(self, *, clock=time.monotonic) -> None:
        self._clock = clock
        self._lock = threading.Lock()
        self._sessions: Dict[str, Tuple[float, float, str, str]] = {}

    @staticmethod
    def _digest(token: str) -> str:
        return hashlib.sha256(token.encode("ascii", "ignore")).hexdigest()

    def create(self, revision: str, actor: str = "") -> str:
        token = secrets.token_urlsafe(32)
        now = self._clock()
        with self._lock:
            self._expire(now)
            if len(self._sessions) >= _SESSION_LIMIT:
                oldest = min(self._sessions, key=lambda key: self._sessions[key][1])
                self._sessions.pop(oldest, None)
            self._sessions[self._digest(token)] = (
                now, now, revision, str(actor)[:64])
        return token

    def validate(self, token: str, revision: str) -> bool:
        if not isinstance(token, str) or not 40 <= len(token) <= 128:
            return False
        now = self._clock()
        digest = self._digest(token)
        with self._lock:
            self._expire(now)
            record = self._sessions.get(digest)
            if record is None or not revision or record[2] != revision:
                self._sessions.pop(digest, None)
                return False
            created, _last_seen, _revision, actor = record
            self._sessions[digest] = (created, now, revision, actor)
            return True

    def actor(self, token: str, revision: str) -> str:
        if not isinstance(token, str) or not 40 <= len(token) <= 128:
            return ""
        with self._lock:
            record = self._sessions.get(self._digest(token))
            if record is None or not revision or record[2] != revision:
                return ""
            return record[3]

    def revoke(self, token: str) -> None:
        if isinstance(token, str):
            with self._lock:
                self._sessions.pop(self._digest(token), None)

    def revoke_all(self) -> None:
        with self._lock:
            self._sessions.clear()

    def _expire(self, now: float) -> None:
        expired = [key for key, (created, last_seen, _revision, _actor)
                   in self._sessions.items()
                   if now - created >= _SESSION_ABSOLUTE_SECONDS
                   or now - last_seen >= _SESSION_IDLE_SECONDS]
        for key in expired:
            self._sessions.pop(key, None)


class LoginLimiter:
    """Bounded per-peer/account failure window for local dashboard login."""

    def __init__(self, *, clock=time.monotonic) -> None:
        self._clock = clock
        self._lock = threading.Lock()
        self._failures: Dict[str, Deque[float]] = {}
        self._locked_until: Dict[str, float] = {}

    def blocked_for(self, key: str) -> float:
        now = self._clock()
        with self._lock:
            self._prune(now)
            return max(0.0, self._locked_until.get(key, 0.0) - now)

    def failure(self, key: str) -> float:
        now = self._clock()
        with self._lock:
            self._prune(now)
            if key not in self._failures and len(self._failures) >= _LOGIN_KEY_LIMIT:
                oldest = min(self._failures, key=lambda item: self._failures[item][-1])
                self._failures.pop(oldest, None)
                self._locked_until.pop(oldest, None)
            failures = self._failures.setdefault(key, deque())
            failures.append(now)
            if len(failures) >= _LOGIN_FAILURE_LIMIT:
                self._locked_until[key] = now + _LOGIN_LOCK_SECONDS
            return max(0.0, self._locked_until.get(key, 0.0) - now)

    def success(self, key: str) -> None:
        with self._lock:
            self._failures.pop(key, None)
            self._locked_until.pop(key, None)

    def _prune(self, now: float) -> None:
        for key, failures in list(self._failures.items()):
            while failures and now - failures[0] >= _LOGIN_WINDOW_SECONDS:
                failures.popleft()
            if not failures:
                self._failures.pop(key, None)
                self._locked_until.pop(key, None)
        for key, deadline in list(self._locked_until.items()):
            if deadline <= now:
                self._locked_until.pop(key, None)
