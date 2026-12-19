"""Persistent, verifier-only store for Locus application API keys.

The key grants an existing authenticated client identity. Permissions and
quotas remain owned by ``PrincipalResolver``; this store adds only key
issuance, verification, environment scope, rotation, and revocation.
"""
from __future__ import annotations

import fcntl
import errno
import hashlib
import hmac
import json
import math
import os
import re
import secrets
import stat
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


class ClientAPIKeyStoreCommitUncertain(ClientAPIKeyStoreUnavailable):
    """A write may be visible but commit or durability was not confirmed.

    For create/rotate, the generated one-time result is attached as attributes
    so an authenticated issuer can receive it with an explicit warning. The
    exception message and repr never contain the secret.
    """

    def __init__(self, key: ClientAPIKey | None = None, secret: str | None = None):
        super().__init__(
            "client API key store write may be visible but durability is uncertain"
        )
        self.key = key
        self.secret = secret


@dataclass(frozen=True)
class ClientAPIKey:
    key_id: str
    name: str
    verifier: str = field(repr=False)
    environments: Tuple[str, ...]
    created_at: float
    expires_at: Optional[float] = None
    rotation_due_at: Optional[float] = None
    revoked_at: Optional[float] = None
    created_by: str = "dashboard"
    revoked_by: Optional[str] = None
    # The applications this credential serves. An APPLICATION credential
    # serves exactly one: ``applications == (name,)``, and its principal and
    # quota bucket are its own. A SHARED credential serves several
    # applications from ONE secret, so it resolves to ONE shared principal and
    # ONE shared quota bucket keyed by ``principal_id`` -- the shared identity -- and
    # is managed independently of the application credentials it fronts.
    applications: Tuple[str, ...] = ()
    # Key-level scope restrictions (upper bounds intersecting principal grants):
    models: Tuple[str, ...] = ()
    providers: Tuple[str, ...] = ()
    accounts: Tuple[str, ...] = ()
    # Rotation lineage is durable metadata. ``family_id`` stays anchored to
    # the first key in the family; predecessor/successor form one chain.
    key_family_id: str = ""
    predecessor_key_id: Optional[str] = None
    successor_key_id: Optional[str] = None
    # The transaction that introduced this key as a rotation successor.
    rotation_id: Optional[str] = None
    # Authorization/quota owner is independent from the operator-facing
    # credential label. Legacy records default to their prior name.
    principal_id: Optional[str] = None

    def __post_init__(self):
        if self.principal_id is None:
            object.__setattr__(self, "principal_id", self.name)

    @property
    def shared(self) -> bool:
        """Whether this credential is shared across several applications.

        An application credential's application set matches its principal.
        A shared credential owns its own principal and fronts other applications,
        so its identity is not
        among them.
        """
        return tuple(self.applications) != (self.principal_id,)

    def public_dict(self) -> dict:
        return {
            "key_id": self.key_id,
            "key_family_id": self.key_family_id or self.key_id,
            "predecessor_key_id": self.predecessor_key_id,
            "successor_key_id": self.successor_key_id,
            "rotation_id": self.rotation_id,
            "name": self.name,
            "principal_id": self.principal_id,
            "environments": list(self.environments),
            "applications": list(self.applications),
            "models": list(self.models),
            "providers": list(self.providers),
            "accounts": list(self.accounts),
            "shared": self.shared,
            "created_at": self.created_at,
            "expires_at": self.expires_at,
            "rotation_due_at": self.rotation_due_at,
            "rotation_due": (
                self.revoked_at is None and self.rotation_due_at is not None
                and self.rotation_due_at <= time.time()),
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
        self.path = Path(os.path.abspath(os.fspath(Path(path).expanduser())))
        self.lock_path = self.path.with_name(self.path.name + ".lock")
        self._thread_lock = threading.RLock()
        self._cache_lock = threading.Lock()
        self._cache_signature = None
        self._cache_records = None
        directory_fd = None
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            directory_fd = os.open(
                self.path.parent,
                os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
                | getattr(os, "O_NOFOLLOW", 0),
            )
            directory_info = os.fstat(directory_fd)
        except OSError:
            if directory_fd is not None:
                os.close(directory_fd)
            raise ClientAPIKeyStoreUnavailable(
                "client API key store directory is unavailable") from None
        if (not stat.S_ISDIR(directory_info.st_mode)
                or directory_info.st_uid != os.geteuid()
                or directory_info.st_mode & (stat.S_IWGRP | stat.S_IWOTH)):
            os.close(directory_fd)
            raise ClientAPIKeyStoreUnavailable(
                "client API key store directory must be owned by the current user "
                "and not writable by group or others")
        self._directory_fd = directory_fd
        try:
            lock_fd = self._lock()
        except BaseException:
            os.close(self._directory_fd)
            raise
        initialized = False
        try:
            self._cleanup_orphaned_temps()
            try:
                fd = self._open_store_fd(os.O_RDONLY)
            except FileNotFoundError:
                self._write_initial()
            else:
                os.close(fd)
            self._tighten_permissions(self._directory_fd, self.path.name)
            initialized = True
        finally:
            fcntl.flock(lock_fd, fcntl.LOCK_UN)
            os.close(lock_fd)
            if not initialized:
                os.close(self._directory_fd)

    def _cleanup_orphaned_temps(self) -> None:
        """Remove private incomplete replacements left by a killed writer.

        Writers hold the process lock while creating and replacing a temp file,
        so any matching file seen here after acquiring that lock is orphaned.
        Only this store's exact temp-name format and singly-linked files owned
        by this process user are removed.
        """
        prefix = f".{self.path.name}."
        try:
            names = os.listdir(self._directory_fd)
        except OSError:
            raise ClientAPIKeyStoreUnavailable(
                "client API key store directory is unavailable") from None
        for name in names:
            if (not name.startswith(prefix) or not name.endswith(".tmp")
                    or not re.fullmatch(
                        r"[0-9a-f]{24}", name[len(prefix):-len(".tmp")])):
                continue
            try:
                info = os.stat(name, dir_fd=self._directory_fd,
                               follow_symlinks=False)
            except FileNotFoundError:
                continue
            if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1
                    or info.st_uid != os.geteuid()
                    or stat.S_IMODE(info.st_mode) & 0o077):
                continue
            try:
                os.unlink(name, dir_fd=self._directory_fd)
            except FileNotFoundError:
                continue
            except OSError:
                raise ClientAPIKeyStoreUnavailable(
                    "client API key store directory is unavailable") from None

    @staticmethod
    def _tighten_permissions(directory_fd: int, name: str) -> None:
        try:
            fd = os.open(name, os.O_RDONLY | getattr(os, "O_NONBLOCK", 0)
                         | getattr(os, "O_NOFOLLOW", 0),
                         dir_fd=directory_fd)
        except OSError:
            raise ClientAPIKeyStoreUnavailable(
                "client API key store must be a regular file") from None
        try:
            info = os.fstat(fd)
            if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                raise ClientAPIKeyStoreUnavailable(
                    "client API key store must be a singly linked regular file")
            os.fchmod(fd, 0o600)
        finally:
            os.close(fd)

    def _open_store_fd(self, flags: int = os.O_RDONLY) -> int:
        try:
            before = os.stat(
                self.path.name, dir_fd=self._directory_fd,
                follow_symlinks=False,
            )
        except OSError as exc:
            if exc.errno == errno.ENOENT:
                raise FileNotFoundError from None
            raise ClientAPIKeyStoreUnavailable(
                "client API key store is unreadable or malformed") from None
        if (not stat.S_ISREG(before.st_mode) or before.st_nlink != 1):
            raise ClientAPIKeyStoreUnavailable(
                "client API key store must be a singly linked regular file")
        try:
            fd = os.open(self.path.name,
                         flags | getattr(os, "O_NONBLOCK", 0)
                         | getattr(os, "O_NOFOLLOW", 0),
                         dir_fd=self._directory_fd)
        except OSError as exc:
            if exc.errno == errno.ENOENT:
                raise FileNotFoundError from None
            raise ClientAPIKeyStoreUnavailable(
                "client API key store is unreadable or malformed") from None
        after = os.fstat(fd)
        if (not stat.S_ISREG(after.st_mode) or after.st_nlink != 1
                or (before.st_dev, before.st_ino)
                != (after.st_dev, after.st_ino)):
            os.close(fd)
            raise ClientAPIKeyStoreUnavailable(
                "client API key store changed or is not a singly linked regular file")
        return fd

    def _write_initial(self) -> None:
        try:
            fd = os.open(
                self.path.name,
                os.O_CREAT | os.O_EXCL | os.O_WRONLY
                | getattr(os, "O_NOFOLLOW", 0),
                0o600, dir_fd=self._directory_fd)
        except FileExistsError:
            return
        except OSError:
            raise ClientAPIKeyStoreUnavailable(
                "client API key store cannot be initialized") from None
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write('{"version":1,"keys":[] }\n')
            handle.flush()
            os.fsync(handle.fileno())
        try:
            os.fsync(self._directory_fd)
        except OSError:
            raise ClientAPIKeyStoreUnavailable(
                "client API key store initialization durability is uncertain") from None

    def _lock(self):
        self.lock_path.parent.mkdir(parents=True, exist_ok=True)
        flags = (os.O_CREAT | os.O_RDWR | getattr(os, "O_NONBLOCK", 0)
                 | getattr(os, "O_NOFOLLOW", 0))
        try:
            fd = os.open(self.lock_path.name, flags, 0o600,
                         dir_fd=self._directory_fd)
        except OSError:
            raise ClientAPIKeyStoreUnavailable(
                "client API key lock is unavailable") from None
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            os.close(fd)
            raise ClientAPIKeyStoreUnavailable(
                "client API key lock is unavailable")
        os.fchmod(fd, 0o600)
        fcntl.flock(fd, fcntl.LOCK_EX)
        return fd

    def _read(self, fd: Optional[int] = None) -> Dict[str, ClientAPIKey]:
        try:
            if fd is None:
                fd = self._open_store_fd()
            if os.fstat(fd).st_size > _MAX_STORE_BYTES:
                raise ValueError
            with os.fdopen(fd, "r", encoding="utf-8") as handle:
                fd = None
                document = json.load(handle)
            if not isinstance(document, dict) or document.get("version") != 1 \
                    or not isinstance(document.get("keys"), list) \
                    or len(document["keys"]) > _MAX_KEY_RECORDS:
                raise ValueError
            records = {}
            for raw in document["keys"]:
                if not isinstance(raw, dict):
                    raise ValueError
                if ("principal_id" in raw
                        and not isinstance(raw["principal_id"], str)):
                    raise ValueError
                if ("rotation_id" in raw
                        and raw["rotation_id"] is not None
                        and not isinstance(raw["rotation_id"], str)):
                    raise ValueError
                key = ClientAPIKey(
                    key_id=str(raw["key_id"]), name=str(raw["name"]),
                    verifier=str(raw["verifier"]),
                    environments=tuple(str(v) for v in raw["environments"]),
                    created_at=float(raw["created_at"]),
                    expires_at=(float(raw["expires_at"])
                                if raw.get("expires_at") is not None else None),
                    rotation_due_at=(float(raw["rotation_due_at"])
                                     if raw.get("rotation_due_at") is not None else None),
                    revoked_at=(float(raw["revoked_at"])
                                if raw.get("revoked_at") is not None else None),
                    created_by=str(raw.get("created_by", "dashboard")),
                    revoked_by=(str(raw["revoked_by"])
                                if raw.get("revoked_by") is not None else None),
                    applications=tuple(str(v) for v in raw.get(
                        "applications", (raw["name"],))),
                    models=tuple(str(v) for v in raw.get("models", ())),
                    providers=tuple(str(v) for v in raw.get("providers", ())),
                    accounts=tuple(str(v) for v in raw.get("accounts", ())),
                    key_family_id=str(
                        raw.get("key_family_id") or raw["key_id"]),
                    predecessor_key_id=(
                        str(raw["predecessor_key_id"])
                        if raw.get("predecessor_key_id") is not None else None),
                    successor_key_id=(
                        str(raw["successor_key_id"])
                        if raw.get("successor_key_id") is not None else None),
                    rotation_id=(
                        raw["rotation_id"] if "rotation_id" in raw
                        else (str(raw["key_id"])
                              if raw.get("predecessor_key_id") is not None
                              else None)),
                    principal_id=(raw["principal_id"]
                                 if "principal_id" in raw else None),
                )
                if not re.fullmatch(r"[0-9a-f]{32}", key.key_id) \
                        or not _valid_client_name(key.name) \
                        or not _valid_client_name(key.principal_id) \
                        or len(key.verifier) != 128 or not key.environments:
                    raise ValueError
                for timestamp in (key.expires_at, key.rotation_due_at):
                    if timestamp is not None and not math.isfinite(timestamp):
                        raise ValueError
                if (key.expires_at is not None and key.rotation_due_at is not None
                        and not (key.created_at <= key.rotation_due_at
                                 <= key.expires_at)):
                    raise ValueError
                if not key.applications or any(
                        not _valid_client_name(application)
                        for application in key.applications):
                    raise ValueError
                if any(not v or not isinstance(v, str) for v in key.models + key.providers + key.accounts):
                    raise ValueError
                if key.key_id in records:
                    raise ValueError
                records[key.key_id] = key
            self._validate_rotation_lineage(records)
            return records
        except (OSError, ValueError, TypeError, KeyError, json.JSONDecodeError):
            raise ClientAPIKeyStoreUnavailable(
                "client API key store is unreadable or malformed") from None
        finally:
            if fd is not None:
                os.close(fd)

    @staticmethod
    def _validate_rotation_lineage(
            records: Dict[str, ClientAPIKey]) -> None:
        families: Dict[str, Dict[str, ClientAPIKey]] = {}
        rotation_ids = set()
        for key in records.values():
            if not re.fullmatch(r"[0-9a-f]{32}", key.key_family_id):
                raise ValueError("invalid key family")
            for related in (key.predecessor_key_id, key.successor_key_id):
                if related is not None and (
                        not re.fullmatch(r"[0-9a-f]{32}", related)
                        or related == key.key_id):
                    raise ValueError("invalid key lineage")
            cancelled_candidate = (
                key.revoked_at is not None
                and key.revoked_by == "rotation_cancelled"
                and key.predecessor_key_id is not None
                and key.successor_key_id is None)
            if key.predecessor_key_id is None:
                if key.key_id != key.key_family_id or key.rotation_id is not None:
                    raise ValueError("key family root is missing")
            else:
                if not isinstance(key.rotation_id, str) or not re.fullmatch(
                        r"[0-9a-f]{32}", key.rotation_id):
                    raise ValueError("invalid key rotation id")
                if key.rotation_id in rotation_ids:
                    raise ValueError("duplicate key rotation id")
                rotation_ids.add(key.rotation_id)
                predecessor = records.get(key.predecessor_key_id)
                if (predecessor is None
                        or predecessor.name != key.name
                        or predecessor.principal_id != key.principal_id
                        or predecessor.key_family_id != key.key_family_id
                        or (predecessor.successor_key_id != key.key_id
                            and not cancelled_candidate)):
                    raise ValueError("broken key predecessor link")
            if key.successor_key_id is not None:
                successor = records.get(key.successor_key_id)
                if (successor is None or successor.name != key.name
                        or successor.principal_id != key.principal_id
                        or successor.key_family_id != key.key_family_id
                        or successor.predecessor_key_id != key.key_id):
                    raise ValueError("broken key successor link")
            families.setdefault(key.key_family_id, {})[key.key_id] = key

        for family_id, members in families.items():
            root = members.get(family_id)
            if root is None or root.predecessor_key_id is not None:
                raise ValueError("key family root is missing")
            visited = set()
            current = root
            while current is not None:
                if current.key_id in visited:
                    raise ValueError("cyclic key rotation lineage")
                is_cancelled = (current.revoked_at is not None
                                and current.revoked_by == "rotation_cancelled")
                if not is_cancelled:
                    visited.add(current.key_id)
                elif current.successor_key_id is not None:
                    raise ValueError("cancelled rotation has a successor")
                if is_cancelled:
                    break
                current = (records.get(current.successor_key_id)
                           if current.successor_key_id is not None else None)
            required = {
                key_id for key_id, key in members.items()
                if not (key.revoked_at is not None
                        and key.revoked_by == "rotation_cancelled")
            }
            if visited != required:
                raise ValueError("disconnected key rotation lineage")
            for key in members.values():
                if (key.revoked_by == "rotation_cancelled"
                        and (key.revoked_at is None
                             or key.predecessor_key_id is None)):
                    raise ValueError("invalid cancelled rotation record")

    @staticmethod
    def _family_rotation_pending(
            records: Dict[str, ClientAPIKey], family_id: str) -> bool:
        return any(
            key.key_family_id == family_id
            and key.revoked_at is None
            and (successor := records.get(key.successor_key_id or "")) is not None
            and successor.revoked_at is None
            for key in records.values())

    def _write(self, records: Dict[str, ClientAPIKey]) -> None:
        payload = json.dumps({
            "version": 1,
            "keys": [asdict(key) for key in records.values()],
        }, separators=(",", ":"), sort_keys=True) + "\n"
        if len(payload.encode("utf-8")) > _MAX_STORE_BYTES:
            raise ClientAPIKeyError(
                "client API key store has reached its size limit")
        temp_name = f".{self.path.name}.{secrets.token_hex(12)}.tmp"
        try:
            fd = os.open(
                temp_name,
                os.O_CREAT | os.O_EXCL | os.O_WRONLY
                | getattr(os, "O_NOFOLLOW", 0),
                0o600, dir_fd=self._directory_fd)
        except OSError:
            raise ClientAPIKeyStoreUnavailable(
                "client API key store cannot be updated") from None
        replaced = False
        try:
            os.fchmod(fd, 0o600)
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                handle.write(payload)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temp_name, self.path.name,
                       src_dir_fd=self._directory_fd,
                       dst_dir_fd=self._directory_fd)
            replaced = True
            os.fsync(self._directory_fd)
        except OSError:
            if replaced:
                raise ClientAPIKeyStoreCommitUncertain() from None
            raise ClientAPIKeyStoreUnavailable(
                "client API key store cannot be updated") from None
        finally:
            try:
                os.unlink(temp_name, dir_fd=self._directory_fd)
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
            fd = self._open_store_fd()
            info = os.fstat(fd)
            signature = (info.st_ino, info.st_mtime_ns, info.st_size)
        except OSError:
            raise ClientAPIKeyStoreUnavailable(
                "client API key store is unreadable or malformed") from None
        if signature == self._cache_signature and self._cache_records is not None:
            os.close(fd)
            return self._cache_records
        os.close(fd)
        with self._cache_lock:
            try:
                fd = self._open_store_fd()
                info = os.fstat(fd)
                signature = (info.st_ino, info.st_mtime_ns, info.st_size)
            except OSError:
                raise ClientAPIKeyStoreUnavailable(
                    "client API key store is unreadable or malformed") from None
            if signature == self._cache_signature and self._cache_records is not None:
                os.close(fd)
            else:
                self._cache_records = self._read(fd)
                self._cache_signature = signature
            return self._cache_records

    @staticmethod
    def _normalize_restrictions(items: Optional[Iterable[str]],
                                field_name: str) -> Tuple[str, ...]:
        if items is None:
            return ()
        if isinstance(items, (str, bytes)):
            raise ClientAPIKeyError(f"{field_name} must be a list of strings")
        values = tuple(str(v).strip() for v in items)
        if any(not v for v in values):
            raise ClientAPIKeyError(f"{field_name} must contain non-empty strings")
        return tuple(sorted(set(values)))

    def create(self, name: str, environments: Iterable[str],
               production_environments: Iterable[str],
               applications: Optional[Iterable[str]] = None,
               allow_multiple: bool = False,
               models: Optional[Iterable[str]] = None,
               providers: Optional[Iterable[str]] = None,
               accounts: Optional[Iterable[str]] = None,
               principal_id: Optional[str] = None,
               max_age_seconds: Optional[int] = None,
               renew_before_seconds: int = 0,
               ) -> tuple[ClientAPIKey, str]:
        """Issue a credential for one application, or for several.

        ``name`` is the operator-facing credential label. ``principal_id``
        (defaulting to ``name``) selects authorization and quota ownership.
        With no ``applications`` the key is associated with that principal.

        With several ``applications`` this is a SHARED credential: ONE secret
        is accepted for all of them and resolves to ONE shared principal and
        ONE shared quota bucket keyed by ``principal_id``. The shared credential is
        managed independently of the application credentials it fronts, so
        revoking or rotating it never touches those application credentials.
        """
        if not isinstance(name, str) or not _valid_client_name(name):
            raise ClientAPIKeyError("invalid client name")
        principal_id = name if principal_id is None else principal_id
        if not isinstance(principal_id, str) or not _valid_client_name(principal_id):
            raise ClientAPIKeyError("invalid principal id")
        scope = self._scope(environments, production_environments)
        served = self._applications(principal_id, applications)
        key_models = self._normalize_restrictions(models, "models")
        key_providers = self._normalize_restrictions(providers, "providers")
        key_accounts = self._normalize_restrictions(accounts, "accounts")
        with self._thread_lock:
            fd = self._lock()
            try:
                records = self._read()
                if not allow_multiple and any(
                        k.name == name and k.revoked_at is None
                        for k in records.values()):
                    raise ClientAPIKeyError(
                        "an active key already exists for this client; rotate it")
                return self._insert(
                    records, name, scope, served,
                    models=key_models, providers=key_providers, accounts=key_accounts,
                    principal_id=principal_id,
                    max_age_seconds=max_age_seconds,
                    renew_before_seconds=renew_before_seconds)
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

    def stage_rotation(self, name: str, production_environments: Iterable[str],
                       key_id: Optional[str] = None,
                       models: Optional[Iterable[str]] = None,
                       providers: Optional[Iterable[str]] = None,
                       accounts: Optional[Iterable[str]] = None,
                       max_age_seconds: Optional[int] = None,
                       renew_before_seconds: int = 0,
                       ) -> tuple[ClientAPIKey, str]:
        """Stage a candidate key for zero-downtime rotation.

        Issues a replacement key while keeping the existing key active so
        callers can distribute and verify the candidate key before retiring
        the old one.
        """
        with self._thread_lock:
            fd = self._lock()
            try:
                records = self._read()
                if key_id is not None:
                    target = records.get(key_id)
                    if target is None or target.name != name or target.revoked_at is not None:
                        raise ClientAPIKeyError(
                            "no active key with the requested id exists for this client")
                else:
                    active = [k for k in records.values()
                              if k.name == name and k.revoked_at is None]
                    if not active:
                        raise ClientAPIKeyError(
                            "no unique active key exists for this client")
                    if len(active) > 1:
                        raise ClientAPIKeyError(
                            "multiple active keys exist for this client; "
                            "specify key_id")
                    target = active[0]
                successor = records.get(target.successor_key_id or "")
                if (successor is not None
                        and not (successor.revoked_at is not None
                                 and successor.revoked_by == "rotation_cancelled")):
                    raise ClientAPIKeyError(
                        "this key already has a rotation successor")
                if self._family_rotation_pending(
                        records, target.key_family_id or target.key_id):
                    raise ClientAPIKeyError(
                        "a rotation is already in progress for this key family")
                scope = self._scope(target.environments, production_environments)
                key_models = target.models if models is None else self._normalize_restrictions(models, "models")
                key_providers = target.providers if providers is None else self._normalize_restrictions(providers, "providers")
                key_accounts = target.accounts if accounts is None else self._normalize_restrictions(accounts, "accounts")
                return self._insert(
                    records, name, scope, target.applications,
                    models=key_models, providers=key_providers, accounts=key_accounts,
                    max_age_seconds=max_age_seconds,
                    renew_before_seconds=renew_before_seconds,
                    rotation_from=target, principal_id=target.principal_id)
            finally:
                fcntl.flock(fd, fcntl.LOCK_UN)
                os.close(fd)

    def rotate(self, name: str, production_environments: Iterable[str],
               key_id: Optional[str] = None,
               models: Optional[Iterable[str]] = None,
               providers: Optional[Iterable[str]] = None,
               accounts: Optional[Iterable[str]] = None,
               max_age_seconds: Optional[int] = None,
               renew_before_seconds: int = 0,
               ) -> tuple[ClientAPIKey, str]:
        with self._thread_lock:
            fd = self._lock()
            try:
                records = self._read()
                if key_id is not None:
                    target = records.get(key_id)
                    if target is None or target.name != name or target.revoked_at is not None:
                        raise ClientAPIKeyError(
                            "no active key with the requested id exists for this client")
                else:
                    active = [k for k in records.values()
                              if k.name == name and k.revoked_at is None]
                    if not active:
                        raise ClientAPIKeyError(
                            "no unique active key exists for this client")
                    if len(active) > 1:
                        raise ClientAPIKeyError(
                            "multiple active keys exist for this client; specify key_id")
                    target = active[0]
                successor = records.get(target.successor_key_id or "")
                if (successor is not None
                        and not (successor.revoked_at is not None
                                 and successor.revoked_by == "rotation_cancelled")):
                    raise ClientAPIKeyError(
                        "this key already has a rotation successor")
                if self._family_rotation_pending(
                        records, target.key_family_id or target.key_id):
                    raise ClientAPIKeyError(
                        "a rotation is already in progress for this key family")
                scope = self._scope(target.environments, production_environments)
                key_models = target.models if models is None else self._normalize_restrictions(models, "models")
                key_providers = target.providers if providers is None else self._normalize_restrictions(providers, "providers")
                key_accounts = target.accounts if accounts is None else self._normalize_restrictions(accounts, "accounts")
                revoked_at = time.time()
                records[target.key_id] = ClientAPIKey(
                    **{**asdict(target), "revoked_at": revoked_at,
                       "revoked_by": "dashboard"})
                return self._insert(
                    records, name, scope, target.applications,
                    models=key_models, providers=key_providers, accounts=key_accounts,
                    max_age_seconds=max_age_seconds,
                    renew_before_seconds=renew_before_seconds,
                    rotation_from=target, principal_id=target.principal_id)
            finally:
                fcntl.flock(fd, fcntl.LOCK_UN)
                os.close(fd)

    def revoke(self, name: str, key_id: Optional[str] = None) -> ClientAPIKey:
        with self._thread_lock:
            fd = self._lock()
            try:
                records = self._read()
                if key_id is not None:
                    target = records.get(key_id)
                    if target is None or target.name != name or target.revoked_at is not None:
                        raise ClientAPIKeyError(
                            "no active key with the requested id exists for this client")
                else:
                    active = [k for k in records.values()
                              if k.name == name and k.revoked_at is None]
                    if not active:
                        raise ClientAPIKeyError(
                            "no unique active key exists for this client")
                    if len(active) > 1:
                        raise ClientAPIKeyError(
                            "multiple active keys exist for this client; specify key_id")
                    target = active[0]
                revoked_by = "dashboard"
                if target.predecessor_key_id is not None:
                    predecessor = records.get(target.predecessor_key_id)
                    if (predecessor is not None
                            and predecessor.revoked_at is None
                            and predecessor.successor_key_id == target.key_id):
                        revoked_by = "rotation_cancelled"
                revoked = ClientAPIKey(
                    **{**asdict(target), "revoked_at": time.time(),
                       "revoked_by": revoked_by})
                records[revoked.key_id] = revoked
                self._write(records)
                return revoked
            finally:
                fcntl.flock(fd, fcntl.LOCK_UN)
                os.close(fd)

    def retire_rotation(self, name: str, predecessor_key_id: str,
                        successor_secret: str) -> ClientAPIKey:
        """Revoke a staged predecessor after proving successor possession.

        The successor was committed by ``stage_rotation`` before this
        revocation is journaled, so SQLite journal replay cannot revoke the
        only usable credential if the later database write is interrupted.
        """
        match = _KEY_RE.fullmatch(successor_secret or "")
        if match is None:
            raise ClientAPIKeyError("replacement key proof is invalid")
        with self._thread_lock:
            fd = self._lock()
            try:
                records = self._read()
                predecessor = records.get(predecessor_key_id)
                if predecessor is None or predecessor.name != name:
                    raise ClientAPIKeyError(
                        "no rotation predecessor exists for this client")
                successor_id = predecessor.successor_key_id
                successor = records.get(successor_id or "")
                retired_at = time.time()
                if (successor is None or successor.name != name
                        or successor.key_family_id != predecessor.key_family_id
                        or successor.predecessor_key_id != predecessor.key_id
                        or successor.revoked_at is not None
                        or (successor.expires_at is not None
                            and successor.expires_at <= retired_at)
                        or match.group(1) != successor.key_id
                        or not _matches(successor_secret, successor.verifier)):
                    raise ClientAPIKeyError(
                        "replacement key proof does not match the staged successor")
                if predecessor.revoked_at is not None:
                    return predecessor
                revoked = ClientAPIKey(**{
                    **asdict(predecessor), "revoked_at": retired_at,
                    "revoked_by": "rotation",
                })
                records[revoked.key_id] = revoked
                self._write(records)
                return revoked
            finally:
                fcntl.flock(fd, fcntl.LOCK_UN)
                os.close(fd)

    def _insert(self, records: Dict[str, ClientAPIKey], name: str,
                scope: Tuple[str, ...],
                applications: Tuple[str, ...] = (),
                models: Tuple[str, ...] = (),
                providers: Tuple[str, ...] = (),
                accounts: Tuple[str, ...] = (),
                max_age_seconds: Optional[int] = None,
                renew_before_seconds: int = 0,
                rotation_from: Optional[ClientAPIKey] = None,
                principal_id: Optional[str] = None,
                ) -> tuple[ClientAPIKey, str]:
        if len(records) >= _MAX_KEY_RECORDS:
            raise ClientAPIKeyError("client API key store has reached its record limit")
        key_id = uuid.uuid4().hex
        secret = _new_secret(key_id)
        created_at = time.time()
        if (max_age_seconds is not None
                and (isinstance(max_age_seconds, bool)
                     or not isinstance(max_age_seconds, int)
                     or max_age_seconds <= 0)):
            raise ClientAPIKeyError("maximum key age must be positive")
        if (isinstance(renew_before_seconds, bool)
                or not isinstance(renew_before_seconds, int)
                or renew_before_seconds < 0) or (
                max_age_seconds is not None
                and renew_before_seconds >= max_age_seconds):
            raise ClientAPIKeyError("renew-before must be less than maximum key age")
        if max_age_seconds is None and renew_before_seconds:
            raise ClientAPIKeyError("renew-before requires a maximum key age")
        expires_at = (created_at + max_age_seconds
                      if max_age_seconds is not None else None)
        rotation_due_at = (
            expires_at - renew_before_seconds
            if expires_at is not None else None)
        key_family_id = (rotation_from.key_family_id or rotation_from.key_id
                         if rotation_from is not None else key_id)
        resolved_principal_id = (
            rotation_from.principal_id if rotation_from is not None
            else (principal_id or name))
        key = ClientAPIKey(key_id, name,
                           _verifier(secret, secrets.token_bytes(32)),
                           scope, created_at,
                           expires_at=expires_at,
                           rotation_due_at=rotation_due_at,
                           applications=applications or (name,),
                           models=tuple(models),
                           providers=tuple(providers),
                           accounts=tuple(accounts),
                           key_family_id=key_family_id,
                           predecessor_key_id=(
                               rotation_from.key_id
                               if rotation_from is not None else None),
                           rotation_id=(uuid.uuid4().hex
                                        if rotation_from is not None else None),
                           principal_id=resolved_principal_id)
        if rotation_from is not None:
            records[rotation_from.key_id] = ClientAPIKey(**{
                **asdict(records[rotation_from.key_id]),
                "successor_key_id": key_id})
        records[key_id] = key
        try:
            self._write(records)
        except ClientAPIKeyStoreCommitUncertain:
            raise ClientAPIKeyStoreCommitUncertain(key, secret) from None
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
        if (key is None or key.revoked_at is not None
                or (key.expires_at is not None
                    and key.expires_at <= time.time())):
            return None
        return key if _matches(token, key.verifier) else None


_STORE_CACHE: Dict[str, ClientAPIKeyStore] = {}
_STORE_CACHE_LOCK = Lock()


def client_api_key_store(path: str) -> Optional[ClientAPIKeyStore]:
    """Return a process-local verifier store selected by its file suffix.

    ``.sqlite3`` opts into the transactional backend. All existing paths keep
    the JSON backend and its compatibility semantics.
    """
    if not path:
        return None
    canonical = os.path.abspath(os.fspath(Path(path).expanduser()))
    with _STORE_CACHE_LOCK:
        store = _STORE_CACHE.get(canonical)
        if store is None:
            if Path(canonical).suffix.lower() in {".sqlite", ".sqlite3", ".db"}:
                from gateway.credentials.sqlite_client_api_keys import (
                    SqliteClientAPIKeyStore,
                )
                store = SqliteClientAPIKeyStore(canonical)
            else:
                store = ClientAPIKeyStore(canonical)
            _STORE_CACHE[canonical] = store
        return store

