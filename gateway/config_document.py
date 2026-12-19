"""Atomic updates to the canonical TOML configuration document.

This module owns file-level edits to declarations that cannot safely be
published through an in-memory policy reload. It deliberately preserves the
existing document bytes and appends only explicitly selected model records;
the current TOML parser remains the schema and validation authority.
"""

from __future__ import annotations

import hashlib
import errno
import json
import os
import stat
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping, Sequence

from gateway.config import build_config_from_file


class ConfigDocumentError(ValueError):
    """A canonical configuration document could not be safely updated."""


class ConfigDocumentConflict(ConfigDocumentError):
    """The source changed since the operator reviewed its current digest."""


def config_document_digest(path: str | os.PathLike[str]) -> str:
    """Return the SHA-256 digest of a regular, non-symlink TOML source."""
    raw, _info, _xattrs = _read_regular_file(
        Path(path), label="configuration source")
    return hashlib.sha256(raw).hexdigest()


def _read_xattrs(fd: int, *, label: str) -> tuple[tuple[str, bytes], ...]:
    """Read inode metadata that atomic replacement would otherwise lose."""
    if not all(callable(getattr(os, name, None)) for name in (
            "listxattr", "getxattr")):
        return ()
    try:
        return tuple((name, os.getxattr(fd, name)) for name in os.listxattr(fd))
    except OSError as exc:
        if exc.errno in {errno.ENOTSUP, getattr(errno, "EOPNOTSUPP", errno.ENOTSUP)}:
            return ()
        raise ConfigDocumentError(
            f"{label} metadata cannot be preserved ({type(exc).__name__})"
        ) from None


def _read_regular_file(path: Path, *, label: str):
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(path, flags)
    except OSError as exc:
        raise ConfigDocumentError(
            f"{label} is unavailable ({type(exc).__name__})") from None
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode):
            raise ConfigDocumentError(
                f"{label} must be a regular non-symlink file")
        xattrs = _read_xattrs(fd, label=label)
        with os.fdopen(fd, "rb") as handle:
            fd = -1
            raw = handle.read()
        return raw, info, xattrs
    finally:
        if fd >= 0:
            os.close(fd)


def _tomllib():
    try:
        import tomllib
    except ModuleNotFoundError:  # pragma: no cover - Python < 3.11
        import tomli as tomllib  # type: ignore
    return tomllib


def _model_record(record: Mapping[str, Any]) -> dict[str, str]:
    allowed = {"id", "provider", "account", "upstream_model_id"}
    if not isinstance(record, Mapping) or set(record) - allowed:
        raise ConfigDocumentError(
            "selected model records contain unsupported fields")
    model_id = record.get("id")
    provider = record.get("provider")
    account = record.get("account")
    upstream_model_id = record.get("upstream_model_id", model_id)
    values = {
        "id": model_id,
        "provider": provider,
        "account": account,
        "upstream_model_id": upstream_model_id,
    }
    if any(not isinstance(value, str) or not value.strip()
           for value in values.values()):
        raise ConfigDocumentError(
            "selected model records need nonempty string id, provider, "
            "account, and upstream_model_id")
    return values  # type: ignore[return-value]


def _toml_string(value: str) -> str:
    # JSON basic-string escapes are a valid subset of TOML basic strings.
    return json.dumps(value, ensure_ascii=False)


def _append_model_records(
    raw: bytes,
    additions: Sequence[Mapping[str, Any]],
) -> tuple[bytes, tuple[str, ...]]:
    try:
        text = raw.decode("utf-8", errors="strict")
        document = _tomllib().loads(text)
    except (UnicodeDecodeError, ValueError) as exc:
        raise ConfigDocumentError(
            f"configuration source is not valid UTF-8 TOML ({type(exc).__name__})"
        ) from None
    models = document.get("models", []) if isinstance(document, dict) else None
    if not isinstance(models, list) or any(not isinstance(item, dict)
                                           for item in models):
        raise ConfigDocumentError(
            "configuration [[models]] declarations are malformed")

    existing = {item.get("id"): item for item in models}
    normalized: list[dict[str, str]] = []
    seen: set[str] = set()
    for addition in additions:
        model = _model_record(addition)
        model_id = model["id"]
        if model_id in seen:
            raise ConfigDocumentError(
                f"duplicate selected model id {model_id!r}")
        seen.add(model_id)
        prior = existing.get(model_id)
        if prior is not None:
            identity = (
                prior.get("provider", ""), prior.get("account", ""),
                prior.get("upstream_model_id", model_id))
            selected = (model["provider"], model["account"],
                        model["upstream_model_id"])
            if identity != selected:
                raise ConfigDocumentConflict(
                    f"model id {model_id!r} is already bound to another target")
            continue
        normalized.append(model)

    if not normalized:
        return raw, ()
    newline = "\r\n" if b"\r\n" in raw else "\n"
    suffix = []
    for model in normalized:
        suffix.extend((
            "[[models]]",
            f"id = {_toml_string(model['id'])}",
            f"provider = {_toml_string(model['provider'])}",
            f"account = {_toml_string(model['account'])}",
            f"upstream_model_id = {_toml_string(model['upstream_model_id'])}",
            "",
        ))
    text = raw.decode("utf-8")
    if text and not text.endswith(("\n", "\r")):
        text += newline
    text += newline.join(suffix)
    return text.encode("utf-8"), tuple(
        model["id"] for model in normalized)


@dataclass
class PreparedModelDocumentUpdate:
    """Validated candidate bytes awaiting a source-digest-checked commit."""

    source_path: Path
    candidate_path: Path
    source_digest: str
    candidate_digest: str
    added_model_ids: tuple[str, ...]
    source_mode: int
    source_uid: int
    source_gid: int
    source_xattrs: tuple[tuple[str, bytes], ...]
    committed: bool = False
    durability_confirmed: bool = True

    def commit(self) -> None:
        """Atomically replace the source if its reviewed digest still matches."""
        if self.committed:
            return
        parent = self.source_path.parent
        try:
            import fcntl
        except ImportError:  # pragma: no cover - non-POSIX hosts
            raise ConfigDocumentError(
                "atomic config updates require POSIX directory locking") from None
        flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
        try:
            directory_fd = os.open(parent, flags)
        except OSError as exc:
            raise ConfigDocumentError(
                f"configuration directory cannot be locked ({type(exc).__name__})"
            ) from None
        try:
            directory_info = os.fstat(directory_fd)
            if (not stat.S_ISDIR(directory_info.st_mode)
                    or directory_info.st_mode & (stat.S_IWGRP | stat.S_IWOTH)):
                raise ConfigDocumentError(
                    "configuration directory must not be group- or world-writable")
            fcntl.flock(directory_fd, fcntl.LOCK_EX)
            current_digest = config_document_digest(self.source_path)
            if current_digest != self.source_digest:
                raise ConfigDocumentConflict(
                    "configuration source changed after model selection")
            try:
                candidate_fd = os.open(
                    self.candidate_path,
                    os.O_RDWR | getattr(os, "O_NOFOLLOW", 0),
                )
            except OSError:
                raise ConfigDocumentConflict(
                    "prepared configuration candidate is unavailable") from None
            try:
                candidate_info = os.fstat(candidate_fd)
                if not stat.S_ISREG(candidate_info.st_mode):
                    raise ConfigDocumentConflict(
                        "prepared configuration candidate is not a regular file")
                with os.fdopen(candidate_fd, "r+b") as candidate_file:
                    candidate_fd = -1
                    candidate_bytes = candidate_file.read()
                    if hashlib.sha256(candidate_bytes).hexdigest() != self.candidate_digest:
                        raise ConfigDocumentConflict(
                            "prepared configuration candidate changed after validation")
                    if (candidate_info.st_uid, candidate_info.st_gid) != (
                            self.source_uid, self.source_gid):
                        try:
                            os.fchown(candidate_file.fileno(),
                                      self.source_uid, self.source_gid)
                        except OSError as exc:
                            raise ConfigDocumentError(
                                "configuration owner metadata cannot be preserved "
                                f"({type(exc).__name__})") from None
                    os.fchmod(candidate_file.fileno(), self.source_mode)
                    for name, value in self.source_xattrs:
                        try:
                            os.setxattr(candidate_file.fileno(), name, value)
                        except OSError as exc:
                            raise ConfigDocumentError(
                                "configuration extended metadata cannot be preserved "
                                f"({type(exc).__name__})") from None
                    candidate_file.flush()
                    os.fsync(candidate_file.fileno())
                current_candidate_info = self.candidate_path.lstat()
                if (stat.S_ISLNK(current_candidate_info.st_mode)
                        or not stat.S_ISREG(current_candidate_info.st_mode)
                        or (current_candidate_info.st_dev,
                            current_candidate_info.st_ino)
                        != (candidate_info.st_dev, candidate_info.st_ino)):
                    raise ConfigDocumentConflict(
                        "prepared configuration candidate changed before commit")
            except OSError as exc:
                raise ConfigDocumentConflict(
                    "prepared configuration candidate is unavailable") from None
            finally:
                if candidate_fd >= 0:
                    os.close(candidate_fd)
            os.replace(
                self.candidate_path.name, self.source_path.name,
                src_dir_fd=directory_fd, dst_dir_fd=directory_fd)
            self.committed = True
            try:
                os.fsync(directory_fd)
            except OSError:
                # The rename is already visible and must be followed by the
                # matching runtime install. Preserve that consistency while
                # exposing the weaker crash-durability evidence to callers.
                self.durability_confirmed = False
        except ConfigDocumentError:
            raise
        except OSError as exc:
            raise ConfigDocumentError(
                f"configuration source could not be committed ({type(exc).__name__})"
            ) from None
        finally:
            try:
                fcntl.flock(directory_fd, fcntl.LOCK_UN)
            finally:
                os.close(directory_fd)

    def close(self) -> None:
        """Remove an uncommitted candidate file."""
        if not self.committed:
            try:
                self.candidate_path.unlink()
            except FileNotFoundError:
                pass

    def __enter__(self) -> "PreparedModelDocumentUpdate":
        return self

    def __exit__(self, _kind, _value, _traceback) -> None:
        self.close()


def prepare_model_document_update(
    path: str | os.PathLike[str],
    additions: Sequence[Mapping[str, Any]],
    *,
    expected_digest: str,
) -> PreparedModelDocumentUpdate:
    """Build and validate an additive model update without changing the source.

    The full candidate is passed through ``build_config_from_file`` before it
    is returned. The caller can then prepare and validate the runtime
    generation, and call ``commit`` from the generation install transaction.
    """
    source = Path(path)
    if not expected_digest:
        raise ConfigDocumentError("a reviewed source digest is required")
    try:
        raw, info, xattrs = _read_regular_file(
            source, label="configuration source")
    except ConfigDocumentError:
        raise
    source_digest = hashlib.sha256(raw).hexdigest()
    if source_digest != expected_digest:
        raise ConfigDocumentConflict(
            "configuration source changed after model selection")
    candidate, added_model_ids = _append_model_records(raw, additions)
    fd, temp_name = tempfile.mkstemp(
        prefix=f".{source.name}.locus-", suffix=".toml",
        dir=str(source.parent))
    candidate_path = Path(temp_name)
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "wb") as handle:
            handle.write(candidate)
            handle.flush()
            os.fsync(handle.fileno())
        build_config_from_file(str(candidate_path))
    except Exception as exc:
        try:
            candidate_path.unlink()
        except OSError:
            pass
        if isinstance(exc, ConfigDocumentError):
            raise
        raise ConfigDocumentError(
            f"selected models do not produce a valid configuration "
            f"({type(exc).__name__})") from None
    return PreparedModelDocumentUpdate(
        source_path=source,
        candidate_path=candidate_path,
        source_digest=source_digest,
        candidate_digest=hashlib.sha256(candidate).hexdigest(),
        added_model_ids=added_model_ids,
        source_mode=stat.S_IMODE(info.st_mode),
        source_uid=info.st_uid,
        source_gid=info.st_gid,
        source_xattrs=xattrs,
    )


__all__ = [
    "ConfigDocumentConflict",
    "ConfigDocumentError",
    "PreparedModelDocumentUpdate",
    "config_document_digest",
    "prepare_model_document_update",
]
