"""Persistent, verifier-only store for Locus application API keys.

The key grants an existing authenticated client identity. Permissions and
quotas remain owned by ``PrincipalResolver``; this store adds only key
issuance, verification, environment scope, rotation, and revocation.
"""
from __future__ import annotations

import fcntl
import hashlib
import hmac
import json
import os
import re
import secrets
import tempfile
import threading
import time
import uuid
from dataclasses import asdict, dataclass, field
from pathlib import Path
from threading import Lock
from typing import Dict, Iterable, Optional, Tuple

from gateway.config_clients import _valid_client_name
from gateway.security.secrets import credential_fingerprint

_KEY_RE = re.compile(r"^locus_([0-9a-f]{32})_([A-Za-z0-9_-]{43})$")
_MAX_KEY_RECORDS = 1000
_MAX_STORE_BYTES = 1024 * 1024


class ClientAPIKeyError(ValueError):
    """A safe, operator-actionable application-key error."""


class ClientAPIKeyStoreUnavailable(ClientAPIKeyError):
    """The persistent verifier store is corrupt or cannot be read."""


@dataclass(frozen=True)
class ClientAPIKey:
    key_id: str
    name: str
    verifier: str = field(repr=False)
    environments: Tuple[str, ...]
    created_at: float
    revoked_at: Optional[float] = None
    created_by: str = "dashboard"
    revoked_by: Optional[str] = None
    # The applications this credential serves. An APPLICATION credential
    # serves exactly one: ``applications == (name,)``, and its principal and
    # quota bucket are its own. A SHARED credential serves several
    # applications from ONE secret, so it resolves to ONE shared principal and
    # ONE shared quota bucket keyed by ``name`` -- the shared identity -- and
    # is managed independently of the application credentials it fronts.
    applications: Tuple[str, ...] = ()

    @property
    def shared(self) -> bool:
        """Whether this credential is shared across several applications.

        An APPLICATION credential serves exactly the client named ``name``,
        so its application set is ``(name,)``. A SHARED credential owns its
        own identity and fronts other applications, so its identity is not
        among them.
        """
        return tuple(self.applications) != (self.name,)

    def public_dict(self) -> dict:
        return {
            "key_id": self.key_id,
            "name": self.name,
            "environments": list(self.environments),
            "applications": list(self.applications),
            "shared": self.shared,
            "created_at": self.created_at,
            "revoked": self.revoked_at is not None,
            "revoked_at": self.revoked_at,
            "created_by": self.created_by,
            "revoked_by": self.revoked_by,
        }


def _verifier(secret: str, salt: bytes) -> str:
    return salt.hex() + hmac.new(salt, salt + secret.encode("utf-8"),
                                 hashlib.sha256).hexdigest()


def _matches(secret: str, verifier: str) -> bool:
    try:
        if len(verifier) != 128:
            return False
        salt = bytes.fromhex(verifier[:64])
        expected = bytes.fromhex(verifier[64:])
        actual = hmac.new(salt, salt + secret.encode("utf-8"),
                          hashlib.sha256).digest()
        return hmac.compare_digest(actual, expected)
    except (TypeError, ValueError):
        return False


def _new_secret(key_id: str) -> str:
    # token_urlsafe(32) carries 256 random bits and has 43 URL-safe chars.
    return f"locus_{key_id}_{secrets.token_urlsafe(32)}"


class ClientAPIKeyStore:
    """Atomic, process-safe API key store with no plaintext key persistence."""

    def __init__(self, path: str | os.PathLike[str]):
        self.path = Path(path).expanduser()
        self.lock_path = self.path.with_name(self.path.name + ".lock")
        self._thread_lock = threading.RLock()
        self._cache_lock = threading.Lock()
        self._cache_signature = None
        self._cache_records = None
        self.path.parent.mkdir(parents=True, exist_ok=True)
        if not self.path.exists():
            self._write_initial()
        self._tighten_permissions(self.path)

    @staticmethod
    def _tighten_permissions(path: Path) -> None:
        if path.is_symlink() or not path.is_file():
            raise ClientAPIKeyStoreUnavailable(
                "client API key store must be a regular file")
        path.chmod(0o600)

    def _write_initial(self) -> None:
        try:
            fd = os.open(self.path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        except FileExistsError:
            return
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write('{"version":1,"keys":[] }\n')
            handle.flush()
            os.fsync(handle.fileno())

    def _lock(self):
        self.lock_path.parent.mkdir(parents=True, exist_ok=True)
        flags = os.O_CREAT | os.O_RDWR | getattr(os, "O_NOFOLLOW", 0)
        try:
            fd = os.open(self.lock_path, flags, 0o600)
        except OSError:
            raise ClientAPIKeyStoreUnavailable(
                "client API key lock is unavailable") from None
        os.fchmod(fd, 0o600)
        fcntl.flock(fd, fcntl.LOCK_EX)
        return fd

    def _read(self) -> Dict[str, ClientAPIKey]:
        try:
            if self.path.stat().st_size > _MAX_STORE_BYTES:
                raise ValueError
            with self.path.open("r", encoding="utf-8") as handle:
                document = json.load(handle)
            if not isinstance(document, dict) or document.get("version") != 1 \
                    or not isinstance(document.get("keys"), list) \
                    or len(document["keys"]) > _MAX_KEY_RECORDS:
                raise ValueError
            records = {}
            for raw in document["keys"]:
                if not isinstance(raw, dict):
                    raise ValueError
                key = ClientAPIKey(
                    key_id=str(raw["key_id"]), name=str(raw["name"]),
                    verifier=str(raw["verifier"]),
                    environments=tuple(str(v) for v in raw["environments"]),
                    created_at=float(raw["created_at"]),
                    revoked_at=(float(raw["revoked_at"])
                                if raw.get("revoked_at") is not None else None),
                    created_by=str(raw.get("created_by", "dashboard")),
                    revoked_by=(str(raw["revoked_by"])
                                if raw.get("revoked_by") is not None else None),
                    applications=tuple(str(v) for v in raw.get(
                        "applications", (raw["name"],))),
                )
                if not re.fullmatch(r"[0-9a-f]{32}", key.key_id) \
                        or not _valid_client_name(key.name) \
                        or len(key.verifier) != 128 or not key.environments:
                    raise ValueError
                if not key.applications or any(
                        not _valid_client_name(application)
                        for application in key.applications):
                    raise ValueError
                if key.key_id in records:
                    raise ValueError
                records[key.key_id] = key
            return records
        except (OSError, ValueError, TypeError, KeyError, json.JSONDecodeError):
            raise ClientAPIKeyStoreUnavailable(
                "client API key store is unreadable or malformed") from None

    def _write(self, records: Dict[str, ClientAPIKey]) -> None:
        payload = json.dumps({
            "version": 1,
            "keys": [asdict(key) for key in records.values()],
        }, separators=(",", ":"), sort_keys=True) + "\n"
        fd, temp_name = tempfile.mkstemp(prefix=f".{self.path.name}.",
                                         dir=str(self.path.parent))
        temp_path = Path(temp_name)
        try:
            os.fchmod(fd, 0o600)
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                handle.write(payload)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temp_path, self.path)
            dir_fd = os.open(self.path.parent, os.O_RDONLY)
            try:
                os.fsync(dir_fd)
            finally:
                os.close(dir_fd)
        finally:
            try:
                temp_path.unlink()
            except FileNotFoundError:
                pass

    @staticmethod
    def _scope(environments: Iterable[str], allowed: Iterable[str]) -> Tuple[str, ...]:
        if isinstance(environments, (str, bytes)) or isinstance(allowed, (str, bytes)):
            raise ClientAPIKeyError("environment scope must be a list of route names")
        raw_values = tuple(environments)
        if any(not isinstance(value, str) for value in raw_values):
            raise ClientAPIKeyError("environment scope must contain route names")
        values = tuple(sorted(set(raw_values)))
        if not values or any(not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}", v)
                             for v in values):
            raise ClientAPIKeyError("at least one valid environment is required")
        permitted = set(allowed)
        if not permitted or any(value not in permitted or value.lower() == "staging"
                                for value in values):
            raise ClientAPIKeyError(
                "client API keys may only be scoped to configured production environments")
        return values

    def list_keys(self) -> Tuple[ClientAPIKey, ...]:
        with self._thread_lock:
            fd = self._lock()
            try:
                return tuple(sorted(self._read().values(),
                                    key=lambda item: (item.name, item.created_at)))
            finally:
                fcntl.flock(fd, fcntl.LOCK_UN)
                os.close(fd)

    def _read_cached(self) -> Dict[str, ClientAPIKey]:
        try:
            info = self.path.stat()
            signature = (info.st_ino, info.st_mtime_ns, info.st_size)
        except OSError:
            raise ClientAPIKeyStoreUnavailable(
                "client API key store is unreadable or malformed") from None
        if signature == self._cache_signature and self._cache_records is not None:
            return self._cache_records
        with self._cache_lock:
            try:
                info = self.path.stat()
                signature = (info.st_ino, info.st_mtime_ns, info.st_size)
            except OSError:
                raise ClientAPIKeyStoreUnavailable(
                    "client API key store is unreadable or malformed") from None
            if signature != self._cache_signature or self._cache_records is None:
                self._cache_records = self._read()
                self._cache_signature = signature
            return self._cache_records

    def create(self, name: str, environments: Iterable[str],
               production_environments: Iterable[str],
               applications: Optional[Iterable[str]] = None
               ) -> tuple[ClientAPIKey, str]:
        """Issue a credential for one application, or for several.

        With no ``applications`` this is an APPLICATION credential: it serves
        exactly the client named ``name``, with its own principal, quota
        bucket, audit identity, revocation and rotation.

        With several ``applications`` this is a SHARED credential: ONE secret
        is accepted for all of them and resolves to ONE shared principal and
        ONE shared quota bucket keyed by ``name``. The shared credential is
        managed independently of the application credentials it fronts, so
        revoking or rotating it never touches those application credentials.
        """
        if not isinstance(name, str) or not _valid_client_name(name):
            raise ClientAPIKeyError("invalid client name")
        scope = self._scope(environments, production_environments)
        served = self._applications(name, applications)
        with self._thread_lock:
            fd = self._lock()
            try:
                records = self._read()
                if any(k.name == name and k.revoked_at is None
                       for k in records.values()):
                    raise ClientAPIKeyError(
                        "an active key already exists for this client; rotate it")
                return self._insert(records, name, scope, served)
            finally:
                fcntl.flock(fd, fcntl.LOCK_UN)
                os.close(fd)

    @staticmethod
    def _applications(name: str,
                      applications: Optional[Iterable[str]]) -> Tuple[str, ...]:
        """Validate the applications a credential serves.

        An APPLICATION credential serves exactly the client named ``name``.
        A SHARED credential names the applications it fronts, and its OWN
        name is the shared identity that owns the one shared principal and
        the one shared quota bucket. The shared identity must therefore
        differ from every application it serves: otherwise the shared
        credential and that application's own credential would claim the same
        principal, and revoking one would silently revoke the other.
        """
        if applications is None:
            return (name,)
        if isinstance(applications, (str, bytes)):
            raise ClientAPIKeyError(
                "applications must be a list of client names")
        served = [value for value in applications if isinstance(value, str)]
        if len(served) != len(list(applications)):
            raise ClientAPIKeyError("applications must contain client names")
        if not served:
            raise ClientAPIKeyError(
                "a shared credential must serve at least one application")
        if any(not _valid_client_name(application) for application in served):
            raise ClientAPIKeyError("invalid application name")
        if len(set(served)) != len(served):
            raise ClientAPIKeyError("duplicate application name")
        if name in served:
            raise ClientAPIKeyError(
                "a shared credential identity must differ from the "
                "applications it serves")
        return tuple(sorted(served))

    def rotate(self, name: str, production_environments: Iterable[str]
               ) -> tuple[ClientAPIKey, str]:
        with self._thread_lock:
            fd = self._lock()
            try:
                records = self._read()
                active = [k for k in records.values()
                          if k.name == name and k.revoked_at is None]
                if len(active) != 1:
                    raise ClientAPIKeyError("no unique active key exists for this client")
                scope = self._scope(active[0].environments, production_environments)
                revoked_at = time.time()
                records[active[0].key_id] = ClientAPIKey(
                    **{**asdict(active[0]), "revoked_at": revoked_at,
                       "revoked_by": "dashboard"})
                return self._insert(records, name, scope, active[0].applications)
            finally:
                fcntl.flock(fd, fcntl.LOCK_UN)
                os.close(fd)

    def revoke(self, name: str) -> ClientAPIKey:
        with self._thread_lock:
            fd = self._lock()
            try:
                records = self._read()
                active = [k for k in records.values()
                          if k.name == name and k.revoked_at is None]
                if len(active) != 1:
                    raise ClientAPIKeyError("no unique active key exists for this client")
                revoked = ClientAPIKey(
                    **{**asdict(active[0]), "revoked_at": time.time(),
                       "revoked_by": "dashboard"})
                records[revoked.key_id] = revoked
                self._write(records)
                return revoked
            finally:
                fcntl.flock(fd, fcntl.LOCK_UN)
                os.close(fd)

    def _insert(self, records: Dict[str, ClientAPIKey], name: str,
                scope: Tuple[str, ...],
                applications: Tuple[str, ...] = ()) -> tuple[ClientAPIKey, str]:
        if len(records) >= _MAX_KEY_RECORDS:
            raise ClientAPIKeyError("client API key store has reached its record limit")
        key_id = uuid.uuid4().hex
        secret = _new_secret(key_id)
        key = ClientAPIKey(key_id, name,
                           _verifier(secret, secrets.token_bytes(32)),
                           scope, time.time(),
                           applications=applications or (name,))
        records[key_id] = key
        self._write(records)
        return key, secret

    def verify(self, token: str) -> Optional[ClientAPIKey]:
        match = _KEY_RE.fullmatch(token or "")
        if match is None:
            return None
        key_id = match.group(1)
        # Writers use atomic replace, so readers see either the prior complete
        # JSON document or the new one. Avoid putting every inference request
        # behind a cross-process file lock.
        key = self._read_cached().get(key_id)
        if key is None or key.revoked_at is not None:
            return None
        return key if _matches(token, key.verifier) else None


_STORE_CACHE: Dict[str, ClientAPIKeyStore] = {}
_STORE_CACHE_LOCK = Lock()


def client_api_key_store(path: str) -> Optional[ClientAPIKeyStore]:
    """Return the process-local facade for a configured store path."""
    if not path:
        return None
    canonical = str(Path(path).expanduser().resolve(strict=False))
    with _STORE_CACHE_LOCK:
        store = _STORE_CACHE.get(canonical)
        if store is None:
            store = ClientAPIKeyStore(canonical)
            _STORE_CACHE[canonical] = store
        return store

