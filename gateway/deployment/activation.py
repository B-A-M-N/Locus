"""Safe rendering and atomic publication of a paused gateway override."""

from __future__ import annotations

import hashlib
import json
from contextlib import contextmanager
import fcntl
import os
from pathlib import Path
import re
import stat
import tempfile


_CREDENTIAL_DIRECTIVES = {
    "LoadCredential",
    "LoadCredentialEncrypted",
    "ImportCredential",
}
_CHECKPOINT_ID = re.compile(r"^[A-Za-z0-9._:-]{1,160}$")
_SHA256 = re.compile(r"^[a-f0-9]{64}$")
_MAX_OVERRIDE_BYTES = 4 * 1024 * 1024


def _validate_release_root(release_root: str | os.PathLike[str]) -> str:
    root = os.fspath(release_root)
    if (not isinstance(root, str) or not root.startswith("/")
            or any(character.isspace() or ord(character) < 32 for character in root)
            or any(character in root for character in "\\\x7f%$\"'")
            or any(part in {".", ".."} for part in root.split("/"))
            or not root.rstrip("/")):
        raise ValueError("release root must be an absolute, systemd-safe path")
    return root.rstrip("/") or "/"


def _validate_credential_directive(line: str) -> str:
    if not isinstance(line, str) or any(
            character in line for character in ("\n", "\r", "\x00")):
        raise ValueError("credential directive must be one line")
    key, separator, value = line.strip().partition("=")
    if not separator or key not in _CREDENTIAL_DIRECTIVES or not value.strip():
        raise ValueError("unsupported systemd credential directive")
    return f"{key}={value.strip()}"


@contextmanager
def _directory_locks(*paths: Path):
    """Serialize cooperating override/checkpoint changes by parent directory."""
    directories = sorted({path.parent for path in paths}, key=lambda item: str(item))
    descriptors = []
    try:
        for directory in directories:
            flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
            fd = os.open(directory, flags)
            fcntl.flock(fd, fcntl.LOCK_EX)
            descriptors.append(fd)
        yield
    finally:
        for fd in reversed(descriptors):
            fcntl.flock(fd, fcntl.LOCK_UN)
            os.close(fd)


def candidate_dropin(
    release_root: str | os.PathLike[str], *,
    credential_directives: tuple[str, ...] = (),
) -> str:
    """Render a paused candidate override, retaining only credential sources."""
    root = _validate_release_root(release_root)
    credentials = "".join(
        _validate_credential_directive(line) + "\n"
        for line in credential_directives
    )
    return (
        "[Service]\n"
        f"{credentials}"
        "ExecStart=\n"
        f"ExecStart={root}/venv/bin/python {root}/ops/launch_locus.py --port 18769\n"
        "Environment=LOCUS_START_PAUSED=1\n"
    )


def _render_candidate_bytes(existing: bytes, release_root: str | os.PathLike[str]) -> bytes:
    try:
        existing_lines = existing.decode("utf-8").splitlines()
    except UnicodeDecodeError as exc:
        raise ValueError("active override is not valid UTF-8") from exc
    credentials = []
    for line in existing_lines:
        key, separator, _ = line.strip().partition("=")
        if separator and key in _CREDENTIAL_DIRECTIVES:
            credentials.append(_validate_credential_directive(line))
    return candidate_dropin(
        release_root, credential_directives=tuple(credentials)).encode("utf-8")


def _candidate_override_bytes(target: Path, release_root: str | os.PathLike[str]) -> bytes:
    existing, _ = _read_override_bytes(target)
    return _render_candidate_bytes(existing, release_root)


def _candidate_digests(existing: bytes,
                      primary_root: str | os.PathLike[str],
                      additional_roots: tuple[str, ...]) -> list[str]:
    if not isinstance(additional_roots, tuple) or any(
            not isinstance(root, str) for root in additional_roots):
        raise ValueError("additional activation candidate roots must be a tuple of paths")
    digests = []
    for root in (primary_root, *additional_roots):
        digest = hashlib.sha256(_render_candidate_bytes(existing, root)).hexdigest()
        if digest not in digests:
            digests.append(digest)
    return digests


def _checkpoint_metadata(*, identifier: str, source: Path, exists: bool,
                         digest: str | None, size: int,
                         candidate_digests: list[str], mode: int | None,
                         uid: int | None, gid: int | None) -> dict:
    if not candidate_digests:
        raise ValueError("activation checkpoint requires a candidate state")
    metadata = {
        "schema": 1 if len(candidate_digests) == 1 else 2,
        "checkpoint_id": identifier,
        "source_path": str(source),
        "exists": exists,
        "sha256": digest,
        "size": size,
        "mode": mode,
        "uid": uid,
        "gid": gid,
    }
    if len(candidate_digests) == 1:
        metadata["candidate_sha256"] = candidate_digests[0]
    else:
        metadata["candidate_sha256s"] = candidate_digests
    return metadata


def _read_override_bytes(target: Path) -> tuple[bytes, os.stat_result | None]:
    try:
        source_info = target.lstat()
    except FileNotFoundError:
        return b"", None
    else:
        if not stat.S_ISREG(source_info.st_mode) or stat.S_ISLNK(source_info.st_mode):
            raise ValueError("active override must be a regular non-symlink file")
        existing, _ = _read_regular_file(target, maximum_bytes=_MAX_OVERRIDE_BYTES)
        return existing, source_info


def write_candidate_dropin(
    path: str | os.PathLike[str], release_root: str | os.PathLike[str],
) -> None:
    """Atomically replace an override, preserving only credential references."""
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    with _directory_locks(target):
        _write_candidate_dropin_locked(target, release_root)


def _write_candidate_dropin_locked(
    target: Path, release_root: str | os.PathLike[str],
) -> None:
    original, original_info = _read_override_bytes(target)
    content = _render_candidate_bytes(original, release_root)

    fd, temporary = tempfile.mkstemp(prefix=target.name + ".", dir=target.parent)
    try:
        os.fchmod(fd, 0o644)
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(content.decode("utf-8"))
            handle.flush()
            os.fsync(handle.fileno())
        # Recheck before replacement so a target swapped to a symlink during
        # rendering is not silently replaced.
        try:
            current = target.lstat()
        except FileNotFoundError:
            current = None
        if current is not None and (target.is_symlink() or not target.is_file()):
            raise ValueError("candidate override changed to a non-regular file")
        if original_info is None:
            if current is not None:
                raise ValueError("candidate override appeared while rendering")
        else:
            if current is None or (current.st_dev, current.st_ino) != (
                    original_info.st_dev, original_info.st_ino):
                raise ValueError("candidate override changed while rendering")
            latest, latest_info = _read_regular_file(
                target, maximum_bytes=_MAX_OVERRIDE_BYTES)
            if (latest != original
                    or (latest_info.st_dev, latest_info.st_ino) != (
                        original_info.st_dev, original_info.st_ino)):
                raise ValueError("candidate override changed while rendering")
        os.replace(temporary, target)
        directory_fd = os.open(target.parent, os.O_RDONLY)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)
    finally:
        try:
            os.unlink(temporary)
        except FileNotFoundError:
            pass


def _private_checkpoint_directory(path: Path, *, create: bool) -> Path:
    directory = path.parent
    if create:
        directory.mkdir(parents=True, mode=0o700, exist_ok=True)
    try:
        info = directory.lstat()
    except OSError as exc:
        raise ValueError("activation checkpoint directory is unavailable") from exc
    if (not stat.S_ISDIR(info.st_mode) or stat.S_ISLNK(info.st_mode)
            or info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) & 0o077):
        raise ValueError("activation checkpoint directory must be private and owned")
    return directory


def _read_regular_file(path: Path, *, maximum_bytes: int) -> tuple[bytes, os.stat_result]:
    try:
        before = path.lstat()
    except OSError as exc:
        raise ValueError("activation checkpoint file is unavailable") from exc
    if not stat.S_ISREG(before.st_mode) or stat.S_ISLNK(before.st_mode):
        raise ValueError("activation checkpoint file must be a regular file")
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(path, flags)
    except OSError as exc:
        raise ValueError("activation checkpoint file could not be opened safely") from exc
    try:
        opened = os.fstat(fd)
        if (opened.st_dev, opened.st_ino) != (before.st_dev, before.st_ino):
            raise ValueError("activation checkpoint file changed while opening")
        if opened.st_size > maximum_bytes:
            raise ValueError("activation checkpoint file exceeds its size limit")
        chunks = []
        total = 0
        while True:
            block = os.read(fd, min(65536, maximum_bytes + 1 - total))
            if not block:
                break
            chunks.append(block)
            total += len(block)
            if total > maximum_bytes:
                raise ValueError("activation checkpoint file exceeds its size limit")
        after = os.fstat(fd)
        if (after.st_size, after.st_mtime_ns) != (opened.st_size, opened.st_mtime_ns):
            raise ValueError("activation checkpoint file changed while reading")
        return b"".join(chunks), opened
    finally:
        os.close(fd)


def _atomic_private_write(path: Path, content: bytes, *, mode: int = 0o600,
                          uid: int | None = None, gid: int | None = None,
                          create_only: bool = False) -> None:
    path.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
    try:
        existing = path.lstat()
    except FileNotFoundError:
        existing = None
    if existing is not None and (
            not stat.S_ISREG(existing.st_mode) or stat.S_ISLNK(existing.st_mode)):
        raise ValueError("activation checkpoint destination is not a regular file")
    if create_only and existing is not None:
        raise FileExistsError("activation checkpoint already exists")
    if create_only:
        temporary = path.with_name("." + path.name + ".locus-pending")
        try:
            pending_info = temporary.lstat()
        except FileNotFoundError:
            pending_info = None
        if pending_info is not None:
            if (not stat.S_ISREG(pending_info.st_mode)
                    or stat.S_ISLNK(pending_info.st_mode)
                    or pending_info.st_uid != os.geteuid()
                    or stat.S_IMODE(pending_info.st_mode) & 0o077):
                raise ValueError("activation checkpoint pending file is not owned")
            temporary.unlink()
        fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL |
                     getattr(os, "O_NOFOLLOW", 0), 0o600)
    else:
        fd, temporary_name = tempfile.mkstemp(prefix="." + path.name + ".",
                                              dir=path.parent)
        temporary = Path(temporary_name)
    try:
        if uid is not None and gid is not None:
            os.fchown(fd, uid, gid)
        os.fchmod(fd, mode)
        with os.fdopen(fd, "wb") as handle:
            handle.write(content)
            handle.flush()
            os.fsync(handle.fileno())
        if create_only:
            os.link(temporary, path, follow_symlinks=False)
            temporary.unlink()
        else:
            os.replace(temporary, path)
        directory_fd = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)
    finally:
        try:
            temporary.unlink()
        except FileNotFoundError:
            pass


def checkpoint_override(
    source_path: str | os.PathLike[str],
    checkpoint_manifest: str | os.PathLike[str],
    *,
    checkpoint_id: str,
    candidate_release_root: str | os.PathLike[str],
    candidate_release_roots: tuple[str, ...] = (),
) -> dict:
    """Persist a private, content-free rollback reference for one override.

    Override bytes can contain credential sources or other sensitive unit
    settings. They are kept in a mode-0600 sibling file; the returned receipt
    contains only the caller's stable transaction ID and manifest path for the
    journal. Repeating the call with that ID safely reuses a verified checkpoint.
    ``candidate_release_roots`` approves additional exact paused drop-in states
    that may be encountered during a rollback; restoration rejects any other
    intermediate override digest.
    """
    source = Path(os.path.abspath(os.fspath(source_path)))
    manifest_path = Path(os.path.abspath(os.fspath(checkpoint_manifest)))
    _private_checkpoint_directory(manifest_path, create=True)
    identifier = checkpoint_id
    if not isinstance(identifier, str) or not _CHECKPOINT_ID.fullmatch(identifier):
        raise ValueError("activation checkpoint ID is invalid")
    with _directory_locks(source, manifest_path):
        _private_checkpoint_directory(manifest_path, create=False)
        return _checkpoint_override_locked(
            source, manifest_path, identifier, candidate_release_root,
            candidate_release_roots)


def _checkpoint_override_locked(
    source: Path,
    manifest_path: Path,
    identifier: str,
    candidate_release_root: str | os.PathLike[str],
    candidate_release_roots: tuple[str, ...] = (),
) -> dict:
    content_path = manifest_path.with_suffix(manifest_path.suffix + ".content")
    if source in {manifest_path, content_path}:
        raise ValueError("activation checkpoint paths must not overwrite the active override")
    if manifest_path.exists() or manifest_path.is_symlink():
        return _reuse_verified_checkpoint(
            source, manifest_path, content_path, identifier, candidate_release_root,
            candidate_release_roots)
    _remove_incomplete_checkpoint_files(manifest_path, content_path)

    try:
        source_info = source.lstat()
    except FileNotFoundError:
        source_info = None
    if source_info is not None:
        if not stat.S_ISREG(source_info.st_mode) or stat.S_ISLNK(source_info.st_mode):
            raise ValueError("active override must be a regular non-symlink file")
        content, opened = _read_regular_file(source, maximum_bytes=_MAX_OVERRIDE_BYTES)
        if (opened.st_dev, opened.st_ino) != (source_info.st_dev, source_info.st_ino):
            raise ValueError("active override changed while checkpointing")
        current_info = source.lstat()
        if (current_info.st_dev, current_info.st_ino) != (
                source_info.st_dev, source_info.st_ino):
            raise ValueError("active override changed while checkpointing")
        digest = hashlib.sha256(content).hexdigest()
        candidate_digests = _candidate_digests(
            content, candidate_release_root, candidate_release_roots)
        metadata = _checkpoint_metadata(
            identifier=identifier, source=source, exists=True,
            digest=digest, size=len(content), candidate_digests=candidate_digests,
            mode=stat.S_IMODE(source_info.st_mode), uid=source_info.st_uid,
            gid=source_info.st_gid)
        _atomic_private_write(content_path, content, create_only=True)
    else:
        candidate_digests = _candidate_digests(
            b"", candidate_release_root, candidate_release_roots)
        if source.exists() or source.is_symlink():
            raise ValueError("active override appeared while checkpointing")
        metadata = _checkpoint_metadata(
            identifier=identifier, source=source, exists=False,
            digest=None, size=0, candidate_digests=candidate_digests,
            mode=None, uid=None, gid=None)
    encoded = (json.dumps(metadata, sort_keys=True, separators=(",", ":"))
               + "\n").encode("utf-8")
    _atomic_private_write(manifest_path, encoded, create_only=True)
    # Verify both private files before the caller can journal the checkpoint.
    persisted, manifest_info = _read_regular_file(manifest_path, maximum_bytes=8192)
    if stat.S_IMODE(manifest_info.st_mode) != 0o600 or persisted != encoded:
        raise ValueError("activation checkpoint manifest did not persist exactly")
    if source_info is not None:
        saved, saved_info = _read_regular_file(
            content_path, maximum_bytes=_MAX_OVERRIDE_BYTES)
        if (stat.S_IMODE(saved_info.st_mode) != 0o600
                or hashlib.sha256(saved).hexdigest() != metadata["sha256"]):
            raise ValueError("activation checkpoint content failed verification")
    return {"verified": True, "evidence_id": identifier,
            "recovery_reference": str(manifest_path)}


def _reuse_verified_checkpoint(source: Path, manifest_path: Path,
                               content_path: Path, identifier: str,
                               candidate_release_root: str | os.PathLike[str],
                               candidate_release_roots: tuple[str, ...] = ()) -> dict:
    raw, manifest_info = _read_regular_file(manifest_path, maximum_bytes=8192)
    if stat.S_IMODE(manifest_info.st_mode) != 0o600:
        raise ValueError("activation checkpoint manifest permissions are invalid")
    try:
        metadata = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError("activation checkpoint manifest is unreadable") from exc
    if (not isinstance(metadata, dict)
            or metadata.get("schema") not in {1, 2}
            or metadata.get("checkpoint_id") != identifier
            or metadata.get("source_path") != str(source)
            or type(metadata.get("exists")) is not bool):
        raise FileExistsError("existing activation checkpoint does not match this transaction")
    if metadata["schema"] == 1:
        if (set(metadata) != {"schema", "checkpoint_id", "source_path", "exists",
                              "sha256", "size", "candidate_sha256", "mode",
                              "uid", "gid"}
                or not isinstance(metadata.get("candidate_sha256"), str)
                or not _SHA256.fullmatch(metadata["candidate_sha256"])):
            raise FileExistsError("existing activation checkpoint does not match this transaction")
        stored_digests = [metadata["candidate_sha256"]]
    else:
        stored_digests = metadata.get("candidate_sha256s")
        if (set(metadata) != {"schema", "checkpoint_id", "source_path", "exists",
                              "sha256", "size", "candidate_sha256s", "mode",
                              "uid", "gid"}
                or not isinstance(stored_digests, list) or not stored_digests
                or any(not isinstance(item, str) or not _SHA256.fullmatch(item)
                       for item in stored_digests)
                or len(set(stored_digests)) != len(stored_digests)):
            raise FileExistsError("existing activation checkpoint does not match this transaction")
    try:
        source_info = source.lstat()
    except FileNotFoundError:
        source_info = None
    if source_info is None:
        current = b""
    else:
        if not stat.S_ISREG(source_info.st_mode) or stat.S_ISLNK(source_info.st_mode):
            raise ValueError("active override must be a regular non-symlink file")
        current, _ = _read_regular_file(source, maximum_bytes=_MAX_OVERRIDE_BYTES)
    candidate_digests = _candidate_digests(
        current, candidate_release_root, candidate_release_roots)
    if candidate_digests != stored_digests:
        raise ValueError("active override changed since its checkpoint")
    if metadata["exists"]:
        saved, backup_info = _read_regular_file(
            content_path, maximum_bytes=_MAX_OVERRIDE_BYTES)
        if (stat.S_IMODE(backup_info.st_mode) != 0o600
                or len(saved) != metadata.get("size")
                or hashlib.sha256(saved).hexdigest() != metadata.get("sha256")):
            raise ValueError("activation checkpoint content failed verification")
    elif content_path.exists() or content_path.is_symlink():
        raise ValueError("unexpected content exists for an absent override checkpoint")
    return {"verified": True, "evidence_id": identifier,
            "recovery_reference": str(manifest_path)}


def _remove_incomplete_checkpoint_files(manifest_path: Path,
                                        content_path: Path) -> None:
    """Clean private orphan files left before a checkpoint manifest committed."""
    candidates = [
        content_path,
        manifest_path.with_name("." + manifest_path.name + ".locus-pending"),
        content_path.with_name("." + content_path.name + ".locus-pending"),
    ]
    removed = False
    for candidate in candidates:
        try:
            info = candidate.lstat()
        except FileNotFoundError:
            continue
        if (not stat.S_ISREG(info.st_mode) or stat.S_ISLNK(info.st_mode)
                or info.st_uid != os.geteuid()
                or stat.S_IMODE(info.st_mode) & 0o077):
            raise ValueError("incomplete activation checkpoint contains a non-regular file")
        candidate.unlink()
        removed = True
    if removed:
        _fsync_directory(manifest_path.parent)


def restore_override(
    target_path: str | os.PathLike[str],
    recovery_reference: str | os.PathLike[str],
) -> dict:
    """Restore exact prior bytes and metadata, or restore prior absence."""
    target = Path(os.path.abspath(os.fspath(target_path)))
    manifest_path = Path(os.path.abspath(os.fspath(recovery_reference)))
    _private_checkpoint_directory(manifest_path, create=False)
    with _directory_locks(target, manifest_path):
        _private_checkpoint_directory(manifest_path, create=False)
        return _restore_override_locked(target, manifest_path)


def _restore_override_locked(target: Path, manifest_path: Path) -> dict:
    raw_manifest, manifest_info = _read_regular_file(manifest_path, maximum_bytes=8192)
    if stat.S_IMODE(manifest_info.st_mode) != 0o600:
        raise ValueError("activation checkpoint manifest permissions are invalid")
    try:
        metadata = json.loads(raw_manifest)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError("activation checkpoint manifest is unreadable") from exc
    if (not isinstance(metadata, dict)
            or metadata.get("schema") not in {1, 2}
            or not isinstance(metadata.get("checkpoint_id"), str)
            or not _CHECKPOINT_ID.fullmatch(metadata["checkpoint_id"])
            or metadata.get("source_path") != str(target)
            or type(metadata.get("exists")) is not bool):
        raise ValueError("activation checkpoint does not identify this override")
    if metadata["schema"] == 1:
        if (set(metadata) != {"schema", "checkpoint_id", "source_path", "exists",
                              "sha256", "size", "candidate_sha256", "mode",
                              "uid", "gid"}
                or not isinstance(metadata.get("candidate_sha256"), str)
                or not _SHA256.fullmatch(metadata["candidate_sha256"])):
            raise ValueError("activation checkpoint does not identify this override")
        allowed_candidate_digests = {metadata["candidate_sha256"]}
    else:
        digests = metadata.get("candidate_sha256s")
        if (set(metadata) != {"schema", "checkpoint_id", "source_path", "exists",
                              "sha256", "size", "candidate_sha256s", "mode",
                              "uid", "gid"}
                or not isinstance(digests, list) or not digests
                or any(not isinstance(item, str) or not _SHA256.fullmatch(item)
                       for item in digests)
                or len(set(digests)) != len(digests)):
            raise ValueError("activation checkpoint does not identify this override")
        allowed_candidate_digests = set(digests)
    try:
        current = target.lstat()
    except FileNotFoundError:
        current = None
    if current is not None and (
            not stat.S_ISREG(current.st_mode) or stat.S_ISLNK(current.st_mode)):
        raise ValueError("override target must be a regular non-symlink file")
    expected_info = None
    expected_digest = None
    if current is not None:
        current_bytes, current_info = _read_regular_file(
            target, maximum_bytes=_MAX_OVERRIDE_BYTES)
        current_digest = hashlib.sha256(current_bytes).hexdigest()
        expected_info = current_info
        expected_digest = current_digest
        if metadata["exists"] and current_digest == metadata.get("sha256"):
            original_metadata_matches = (
                stat.S_IMODE(current_info.st_mode) == metadata.get("mode")
                and current_info.st_uid == metadata.get("uid")
                and current_info.st_gid == metadata.get("gid"))
            if original_metadata_matches:
                return {"verified": True, "exists": True,
                        "sha256": metadata.get("sha256"), "already_restored": True}
        if current_digest not in allowed_candidate_digests:
            raise ValueError("override changed after checkpoint; refusing to overwrite it")
    if not metadata["exists"]:
        _assert_override_state(target, expected_info, expected_digest)
        if expected_info is not None:
            target.unlink()
            _fsync_directory(target.parent)
        return {"verified": True, "exists": False}

    content_path = manifest_path.with_suffix(manifest_path.suffix + ".content")
    content, content_info = _read_regular_file(
        content_path, maximum_bytes=_MAX_OVERRIDE_BYTES)
    if (stat.S_IMODE(content_info.st_mode) != 0o600
            or len(content) != metadata.get("size")
            or hashlib.sha256(content).hexdigest() != metadata.get("sha256")):
        raise ValueError("activation checkpoint content failed verification")
    mode, uid, gid = (metadata.get(name) for name in ("mode", "uid", "gid"))
    if (type(mode) is not int or mode < 0 or mode > 0o7777
            or type(uid) is not int or uid < 0
            or type(gid) is not int or gid < 0):
        raise ValueError("activation checkpoint file metadata is invalid")
    target.parent.mkdir(parents=True, exist_ok=True)
    _assert_override_state(target, expected_info, expected_digest)
    _atomic_private_write(target, content, mode=mode, uid=uid, gid=gid)
    restored, restored_info = _read_regular_file(
        target, maximum_bytes=_MAX_OVERRIDE_BYTES)
    if (restored != content or stat.S_IMODE(restored_info.st_mode) != mode
            or restored_info.st_uid != uid or restored_info.st_gid != gid):
        raise ValueError("restored override failed identity verification")
    return {"verified": True, "exists": True,
            "sha256": metadata["sha256"]}


def _assert_override_state(target: Path, expected_info: os.stat_result | None,
                           expected_digest: str | None) -> None:
    try:
        current = target.lstat()
    except FileNotFoundError:
        current = None
    if expected_info is None:
        if current is not None:
            raise ValueError("override appeared during restore; refusing to overwrite it")
        return
    if (current is None or not stat.S_ISREG(current.st_mode)
            or stat.S_ISLNK(current.st_mode)
            or (current.st_dev, current.st_ino) != (
                expected_info.st_dev, expected_info.st_ino)):
        raise ValueError("override changed during restore; refusing to overwrite it")
    latest, latest_info = _read_regular_file(target, maximum_bytes=_MAX_OVERRIDE_BYTES)
    if (hashlib.sha256(latest).hexdigest() != expected_digest
            or (latest_info.st_dev, latest_info.st_ino) != (
                expected_info.st_dev, expected_info.st_ino)):
        raise ValueError("override changed during restore; refusing to overwrite it")


def _fsync_directory(path: Path) -> None:
    directory_fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(directory_fd)
    finally:
        os.close(directory_fd)
