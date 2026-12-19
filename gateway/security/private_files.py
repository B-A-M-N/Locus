"""Private filesystem handling for local SQLite databases holding sensitive data.

Small shared utility (stdlib only, no business logic). Policy:

* A *newly created* parent directory is ``0700``. An *existing* parent is never
  blindly ``chmod``-ed (it may be shared with other applications); it is only
  refused when another user could replace the database entry (group/other
  writable without the sticky bit) or when it is not owned by this user and is
  writable by anyone else.
* A new database file is created ``0600`` regardless of the process umask,
  without following symlinks.
* An existing database file must be a regular file (not a symlink) owned by the
  current user. Permissive modes are migrated to ``0600`` in place -- the only
  migration policy: the owner may always tighten its own file.
* SQLite ``-wal``/``-shm``/``-journal`` companions are tightened to ``0600``.

Content is never read or truncated; existing databases are not reinitialized.
"""

from __future__ import annotations

import os
import sqlite3
import stat
from pathlib import Path
from typing import Union

_NOFOLLOW = getattr(os, "O_NOFOLLOW", 0)
SQLITE_COMPANION_SUFFIXES = ("-wal", "-shm", "-journal")


class PrivateFileError(sqlite3.OperationalError, OSError):
    """The target path violates the private-storage policy."""


def _check_parent(parent: Path) -> None:
    info = os.stat(parent)
    if not stat.S_ISDIR(info.st_mode):
        raise PrivateFileError("parent of private database is not a directory")
    writable_by_others = info.st_mode & (stat.S_IWGRP | stat.S_IWOTH)
    sticky = info.st_mode & stat.S_ISVTX
    if writable_by_others and not sticky:
        raise PrivateFileError(
            "refusing private database in a directory writable by other users")
    if hasattr(os, "geteuid") and info.st_uid not in (os.geteuid(), 0) \
            and writable_by_others:
        raise PrivateFileError(
            "refusing private database in a directory owned by another user")


def _ensure_parent(parent: Path) -> None:
    if str(parent) in ("", "."):
        return
    if parent.is_symlink() and not parent.exists():
        raise PrivateFileError("parent of private database is a dangling symlink")
    if parent.exists():
        _check_parent(parent)
        return
    # Create missing ancestors; every directory THIS call creates is 0700.
    missing = []
    probe = parent
    while not probe.exists():
        missing.append(probe)
        if probe.parent == probe:
            break
        probe = probe.parent
    for directory in reversed(missing):
        try:
            os.mkdir(directory, 0o700)
        except FileExistsError:
            continue
        os.chmod(directory, 0o700)


def _tighten_existing(path: Path) -> None:
    info = os.lstat(path)
    if stat.S_ISLNK(info.st_mode):
        raise PrivateFileError("refusing symlinked private database path")
    if not stat.S_ISREG(info.st_mode):
        raise PrivateFileError("private database path is not a regular file")
    if hasattr(os, "geteuid") and info.st_uid != os.geteuid():
        raise PrivateFileError("private database is owned by another user")
    if stat.S_IMODE(info.st_mode) & 0o077:
        fd = os.open(path, os.O_RDONLY | _NOFOLLOW)
        try:
            os.fchmod(fd, 0o600)
        finally:
            os.close(fd)


def prepare_private_sqlite_path(path: Union[str, Path]) -> str:
    """Validate/create the parent and database file; return the path string.

    Call before ``sqlite3.connect``. Raises :class:`PrivateFileError` on a
    policy violation. An existing file's contents are left untouched.
    """
    target = Path(path)
    _ensure_parent(target.parent)
    try:
        _tighten_existing(target)
    except FileNotFoundError:
        try:
            fd = os.open(
                target, os.O_CREAT | os.O_EXCL | os.O_RDWR | _NOFOLLOW, 0o600)
        except FileExistsError:
            _tighten_existing(target)
        else:
            try:
                os.fchmod(fd, 0o600)
            finally:
                os.close(fd)
    for suffix in SQLITE_COMPANION_SUFFIXES:
        _tighten_companion(Path(str(target) + suffix))
    return str(target)


def _tighten_companion(companion: Path) -> None:
    try:
        _tighten_existing(companion)
    except FileNotFoundError:
        pass


def secure_sqlite_companions(path: Union[str, Path]) -> None:
    """Tighten WAL/SHM/journal files after SQLite has created them."""
    for suffix in SQLITE_COMPANION_SUFFIXES:
        _tighten_companion(Path(str(path) + suffix))


__all__ = [
    "PrivateFileError",
    "SQLITE_COMPANION_SUFFIXES",
    "prepare_private_sqlite_path",
    "secure_sqlite_companions",
]
