"""Transactional verifier-only SQLite store for Locus application keys.

This backend implements the same narrow API as ``ClientAPIKeyStore``. It
persists only salted verifiers and public key metadata; plaintext keys are
returned once by the inherited create/rotation operations.
"""
from __future__ import annotations

import fcntl
import json
import math
import os
import re
from contextlib import contextmanager
import sqlite3
import stat
from dataclasses import asdict
from pathlib import Path
from typing import Dict

from gateway.credentials.client_api_keys import (
    ClientAPIKey, ClientAPIKeyStore, ClientAPIKeyStoreCommitUncertain,
    ClientAPIKeyStoreUnavailable,
)
from gateway.security.private_files import (
    prepare_private_sqlite_path, secure_sqlite_companions,
)
from gateway.config_clients import _valid_client_name


class SqliteClientAPIKeyStore(ClientAPIKeyStore):
    """Transactional SQLite persistence with append-only revocation records."""

    def __init__(self, path: str | os.PathLike[str]):
        import threading

        self.path = Path(os.path.abspath(os.fspath(Path(path).expanduser())))
        self.lock_path = self.path.with_name(self.path.name + ".lock")
        self._thread_lock = threading.RLock()
        self._cache_lock = threading.Lock()
        self._cache_signature = None
        self._cache_records = None
        lock_fd = None
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            directory_fd = os.open(
                self.path.parent,
                os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
                | getattr(os, "O_NOFOLLOW", 0),
            )
            info = os.fstat(directory_fd)
            if (not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid()
                    or info.st_mode & (stat.S_IWGRP | stat.S_IWOTH)):
                os.close(directory_fd)
                raise OSError("unsafe key-store directory")
            self._directory_fd = directory_fd
            # Serialize schema/journal reconciliation with every operation
            # that can advance either persistence owner.
            lock_fd = self._lock()
            prepare_private_sqlite_path(self.path)
            self.revocation_path = Path(str(self.path) + ".revocations")
            self._ensure_revocation_journal()
            with self._connection() as connection:
                connection.execute("PRAGMA journal_mode=WAL")
                connection.execute("PRAGMA synchronous=FULL")
                connection.executescript("""
                    CREATE TABLE IF NOT EXISTS client_keys (
                        key_id TEXT PRIMARY KEY,
                        name TEXT NOT NULL,
                        verifier TEXT NOT NULL,
                        environments TEXT NOT NULL,
                        created_at REAL NOT NULL,
                        expires_at REAL,
                        rotation_due_at REAL,
                        revoked_at REAL,
                        created_by TEXT NOT NULL,
                        revoked_by TEXT,
                        applications TEXT NOT NULL,
                        models TEXT NOT NULL,
                        providers TEXT NOT NULL,
                        accounts TEXT NOT NULL,
                        key_family_id TEXT NOT NULL DEFAULT '',
                        predecessor_key_id TEXT,
                        successor_key_id TEXT,
                        principal_id TEXT NOT NULL DEFAULT '',
                        rotation_id TEXT
                    );
                    CREATE TABLE IF NOT EXISTS revocations (
                        key_id TEXT PRIMARY KEY,
                        revoked_at REAL NOT NULL,
                        revoked_by TEXT NOT NULL
                    );
                    CREATE TABLE IF NOT EXISTS store_state (
                        singleton INTEGER PRIMARY KEY CHECK(singleton=1),
                        generation INTEGER NOT NULL
                    );
                    INSERT OR IGNORE INTO store_state(singleton,generation)
                        VALUES(1,0);
                """)
                columns = {row[1] for row in connection.execute(
                    "PRAGMA table_info(client_keys)")}
                migrate_principal_id = "principal_id" not in columns
                for column, declaration in (
                    ("key_family_id", "TEXT NOT NULL DEFAULT ''"),
                    ("predecessor_key_id", "TEXT"),
                    ("successor_key_id", "TEXT"),
                    ("principal_id", "TEXT NOT NULL DEFAULT ''"),
                    ("rotation_id", "TEXT"),
                ):
                    if column not in columns:
                        connection.execute(
                            f"ALTER TABLE client_keys ADD COLUMN {column} "
                            f"{declaration}")
                connection.execute(
                    "UPDATE client_keys SET key_family_id=key_id "
                    "WHERE key_family_id='' OR key_family_id IS NULL")
                if migrate_principal_id:
                    connection.execute(
                        "UPDATE client_keys SET principal_id=name "
                        "WHERE principal_id='' OR principal_id IS NULL")
                if "rotation_id" not in columns:
                    connection.execute(
                        "UPDATE client_keys SET rotation_id=key_id "
                        "WHERE predecessor_key_id IS NOT NULL")
                db_row = connection.execute(
                    "SELECT generation FROM store_state WHERE singleton=1"
                ).fetchone()
                db_generation = int(db_row[0]) if db_row else 0
                self._recover_incomplete_journal_tail(db_generation)
                journal_generation, _ = self._read_revocation_journal()
                # _write fsyncs the journal before committing SQLite. A
                # journal-ahead state can therefore be an interrupted write;
                # a database-ahead state means the append-only journal was
                # rolled back or lost and cannot prove the current lineage.
                if db_generation > journal_generation:
                    raise ValueError("database generation exceeds journal")
                connection.execute(
                    "UPDATE store_state SET generation=MAX(generation, ?) "
                    "WHERE singleton=1", (journal_generation,))
            os.chmod(self.path, 0o600)
            secure_sqlite_companions(self.path)
        except Exception:
            if getattr(self, "_directory_fd", None) is not None:
                os.close(self._directory_fd)
            raise ClientAPIKeyStoreUnavailable(
                "client API key SQLite store is unavailable") from None
        finally:
            if lock_fd is not None:
                fcntl.flock(lock_fd, fcntl.LOCK_UN)
                os.close(lock_fd)

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(os.fspath(self.path), timeout=3.0)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA foreign_keys=ON")
        connection.execute("PRAGMA busy_timeout=3000")
        return connection

    @contextmanager
    def _connection(self):
        connection = self._connect()
        try:
            with connection:
                yield connection
        finally:
            connection.close()

    def _ensure_revocation_journal(self) -> None:
        try:
            fd = os.open(
                self.revocation_path,
                os.O_CREAT | os.O_RDWR | getattr(os, "O_NOFOLLOW", 0), 0o600)
            try:
                info = os.fstat(fd)
                if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1
                        or info.st_uid != os.geteuid()):
                    raise OSError("unsafe revocation journal")
                os.fchmod(fd, 0o600)
            finally:
                os.close(fd)
        except OSError:
            raise ClientAPIKeyStoreUnavailable(
                "client API key revocation journal is unavailable") from None

    def _recover_incomplete_journal_tail(self, db_generation: int) -> None:
        """Discard only a torn EOF suffix while holding the store lock.

        Journal appends are fsynced before the corresponding SQLite mutation.
        A suffix without its terminating newline therefore cannot represent a
        committed operation. Complete prefix records still carry their usual
        revocation meaning and must validate before any truncation occurs.
        """
        fd = None
        try:
            fd = os.open(
                self.revocation_path,
                os.O_RDWR | getattr(os, "O_NOFOLLOW", 0))
            info = os.fstat(fd)
            if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1
                    or info.st_uid != os.geteuid()
                    or info.st_size > 1024 * 1024):
                raise ValueError("invalid revocation journal file")
            chunks = []
            while True:
                part = os.read(fd, 65536)
                if not part:
                    break
                chunks.append(part)
            content = b"".join(chunks)
            if not content or content.endswith(b"\n"):
                return
            prefix_end = content.rfind(b"\n") + 1
            prefix_generation, _ = self._decode_revocation_journal(
                content[:prefix_end])
            if db_generation > prefix_generation:
                raise ValueError(
                    "database generation exceeds complete journal prefix")
            os.ftruncate(fd, prefix_end)
            os.fsync(fd)
        except (OSError, ValueError, TypeError, json.JSONDecodeError):
            raise ClientAPIKeyStoreUnavailable(
                "client API key revocation journal is unreadable or malformed") from None
        finally:
            if fd is not None:
                os.close(fd)

    def _read_revocation_journal(
            self) -> tuple[int, Dict[str, tuple[float, str, str | None]]]:
        try:
            fd = os.open(
                self.revocation_path,
                os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
            try:
                info = os.fstat(fd)
                if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1
                        or info.st_uid != os.geteuid() or info.st_size > 1024 * 1024):
                    raise ValueError("invalid revocation journal file")
                chunks = []
                while True:
                    part = os.read(fd, 65536)
                    if not part:
                        break
                    chunks.append(part)
            finally:
                os.close(fd)
            return self._decode_revocation_journal(b"".join(chunks))
        except (OSError, ValueError, TypeError, json.JSONDecodeError):
            raise ClientAPIKeyStoreUnavailable(
                "client API key revocation journal is unreadable or malformed") from None

    @staticmethod
    def _decode_revocation_journal(
            content: bytes) -> tuple[int, Dict[str, tuple[float, str, str | None]]]:
        if content and not content.endswith(b"\n"):
            raise ValueError("truncated revocation journal")
        generation = 0
        revoked: Dict[str, tuple[float, str, str | None]] = {}
        for line in content.splitlines():
            item = json.loads(line)
            if not isinstance(item, dict):
                raise ValueError("invalid revocation journal record")
            if item.get("kind") == "generation":
                value = item.get("generation")
                if (isinstance(value, bool) or not isinstance(value, int)
                        or value <= generation):
                    raise ValueError("non-monotonic store generation")
                generation = value
            elif item.get("kind") == "revocation":
                key_id = item.get("key_id")
                when = item.get("revoked_at")
                by = item.get("revoked_by")
                successor_key_id = item.get("successor_key_id")
                if (not isinstance(key_id, str)
                        or not re.fullmatch(r"[0-9a-f]{32}", key_id)
                        or isinstance(when, bool)
                        or not isinstance(when, (int, float))
                        or not math.isfinite(float(when))
                        or not isinstance(by, str) or not by
                        or (successor_key_id is not None
                            and (by != "rotation"
                                 or not isinstance(successor_key_id, str)
                                 or not re.fullmatch(
                                     r"[0-9a-f]{32}", successor_key_id)))):
                    raise ValueError("invalid revocation journal entry")
                prior = revoked.get(key_id)
                value = (float(when), by, successor_key_id)
                if (prior is not None and float(when) == prior[0]
                        and value != prior):
                    raise ValueError("conflicting revocation journal entry")
                if prior is None or float(when) < prior[0]:
                    revoked[key_id] = value
            else:
                raise ValueError("unknown revocation journal record")
        return generation, revoked

    def _append_journal(self, generation: int,
                        revoked: Dict[str, ClientAPIKey]) -> None:
        _, existing = self._read_revocation_journal()
        revocation_lines = []
        for key in revoked.values():
            prior = existing.get(key.key_id)
            if prior is None or key.revoked_at < prior[0]:
                record = {
                    "kind": "revocation", "key_id": key.key_id,
                    "revoked_at": key.revoked_at,
                    "revoked_by": key.revoked_by or "dashboard",
                }
                if key.revoked_by == "rotation":
                    if (not isinstance(key.successor_key_id, str)
                            or not re.fullmatch(
                                r"[0-9a-f]{32}", key.successor_key_id)):
                        raise ClientAPIKeyStoreUnavailable(
                            "client API key rotation lineage is unavailable")
                    record["successor_key_id"] = key.successor_key_id
                revocation_lines.append(json.dumps(
                    record, sort_keys=True, separators=(",", ":")) + "\n")

        def append(lines):
            payload = "".join(lines).encode("utf-8")
            if not payload:
                return
            fd = os.open(
                self.revocation_path,
                os.O_WRONLY | os.O_APPEND | getattr(os, "O_NOFOLLOW", 0))
            try:
                info = os.fstat(fd)
                if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1
                        or info.st_uid != os.geteuid()):
                    raise OSError("unsafe revocation journal")
                os.fchmod(fd, 0o600)
                if os.write(fd, payload) != len(payload):
                    raise OSError("partial revocation journal append")
                os.fsync(fd)
            finally:
                os.close(fd)

        try:
            # Commit revocation intent first. A crash during a partial
            # append leaves a malformed final line and disables the store;
            # it can never leave a valid generation advance without its
            # required tombstone.
            append(revocation_lines)
            append([json.dumps(
                {"kind": "generation", "generation": generation},
                sort_keys=True, separators=(",", ":")) + "\n"])
        except OSError:
            raise ClientAPIKeyStoreUnavailable(
                "client API key revocation journal cannot be committed") from None

    @staticmethod
    def _from_row(row: sqlite3.Row) -> ClientAPIKey:
        principal_id = row["principal_id"]
        if not isinstance(principal_id, str):
            raise ValueError("invalid application-key principal")
        return ClientAPIKey(
            key_id=row["key_id"], name=row["name"], verifier=row["verifier"],
            environments=tuple(json.loads(row["environments"])),
            created_at=float(row["created_at"]), expires_at=row["expires_at"],
            rotation_due_at=row["rotation_due_at"], revoked_at=row["revoked_at"],
            created_by=row["created_by"], revoked_by=row["revoked_by"],
            applications=tuple(json.loads(row["applications"])),
            models=tuple(json.loads(row["models"])),
            providers=tuple(json.loads(row["providers"])),
            accounts=tuple(json.loads(row["accounts"])),
            key_family_id=(row["key_family_id"] or row["key_id"]),
            predecessor_key_id=row["predecessor_key_id"],
            successor_key_id=row["successor_key_id"],
            rotation_id=row["rotation_id"],
            principal_id=principal_id,
        )

    def _read(self, fd=None) -> Dict[str, ClientAPIKey]:
        try:
            with self._connection() as connection:
                rows = connection.execute("SELECT * FROM client_keys").fetchall()
                revoked = {
                    row["key_id"]: (float(row["revoked_at"]), row["revoked_by"])
                    for row in connection.execute(
                        "SELECT key_id,revoked_at,revoked_by FROM revocations")
                }
                _, journal_revoked = self._read_revocation_journal()
                for key_id, value in journal_revoked.items():
                    prior = revoked.get(key_id)
                    if prior is None or value[0] < prior[0]:
                        revoked[key_id] = value
            records = {}
            for row in rows:
                key = self._from_row(row)
                if (len(records) >= 1000
                        or not re.fullmatch(r"[0-9a-f]{32}", key.key_id)
                        or not _valid_client_name(key.name)
                        or not _valid_client_name(key.principal_id)
                        or not re.fullmatch(r"[0-9a-f]{128}", key.verifier)
                        or not key.environments or not key.applications
                        or not math.isfinite(key.created_at)
                        or any(not isinstance(value, str) or not value
                               for values in (key.environments, key.applications,
                                              key.models, key.providers, key.accounts)
                               for value in values)):
                    raise ValueError("invalid application-key row")
                for timestamp in (key.expires_at, key.rotation_due_at, key.revoked_at):
                    if timestamp is not None and not math.isfinite(float(timestamp)):
                        raise ValueError("invalid application-key timestamp")
                if (key.expires_at is not None and key.rotation_due_at is not None
                        and not key.created_at <= key.rotation_due_at <= key.expires_at):
                    raise ValueError("invalid application-key expiry interval")
                tombstone = revoked.get(key.key_id)
                if tombstone and (key.revoked_at is None
                                  or tombstone[0] < key.revoked_at):
                    key = ClientAPIKey(**{
                        **asdict(key), "revoked_at": tombstone[0],
                        "revoked_by": tombstone[1],
                    })
                records[key.key_id] = key
            self._validate_rotation_lineage(records)
            for predecessor_id, (revoked_at, revoked_by, expected_successor) in journal_revoked.items():
                if revoked_by != "rotation":
                    continue
                predecessor = records.get(predecessor_id)
                if (predecessor is None
                        or predecessor.revoked_at is None
                        or predecessor.revoked_by != "rotation"
                        or predecessor.successor_key_id is None
                        or (expected_successor is not None
                            and predecessor.successor_key_id != expected_successor)):
                    raise ValueError("rotation journal successor is missing or mismatched")
                successor = records.get(predecessor.successor_key_id)
                if (successor is None
                        or successor.predecessor_key_id != predecessor_id
                        or successor.key_family_id != predecessor.key_family_id
                        or successor.name != predecessor.name
                        or (successor.expires_at is not None
                            and successor.expires_at <= revoked_at)):
                    raise ValueError("rotation journal successor is not valid at retirement")
            return records
        except (OSError, sqlite3.Error, ValueError, TypeError, KeyError):
            raise ClientAPIKeyStoreUnavailable(
                "client API key SQLite store is unreadable or malformed") from None

    def _write(self, records: Dict[str, ClientAPIKey]) -> None:
        commit_attempted = False
        try:
            with self._connection() as connection:
                row = connection.execute(
                    "SELECT generation FROM store_state WHERE singleton=1").fetchone()
                db_generation = int(row[0]) if row else 0
            journal_generation, journal_revoked = self._read_revocation_journal()
            next_generation = max(db_generation, journal_generation) + 1
            for key_id, value in journal_revoked.items():
                key = records.get(key_id)
                if key is not None and (key.revoked_at is None
                                        or value[0] < key.revoked_at):
                    records[key_id] = ClientAPIKey(**{
                        **asdict(key), "revoked_at": value[0],
                        "revoked_by": value[1],
                    })
            self._append_journal(
                next_generation,
                {key.key_id: key for key in records.values()
                 if key.revoked_at is not None},
            )
            with self._connection() as connection:
                connection.execute("BEGIN IMMEDIATE")
                for key in records.values():
                    tombstone = connection.execute(
                        "SELECT revoked_at,revoked_by FROM revocations WHERE key_id=?",
                        (key.key_id,),
                    ).fetchone()
                    if tombstone and key.revoked_at is None:
                        key = ClientAPIKey(**{
                            **asdict(key), "revoked_at": float(tombstone[0]),
                            "revoked_by": tombstone[1],
                        })
                    values = (
                        key.key_id, key.name, key.verifier,
                        json.dumps(key.environments, separators=(",", ":")),
                        key.created_at, key.expires_at, key.rotation_due_at,
                        key.revoked_at, key.created_by, key.revoked_by,
                        json.dumps(key.applications, separators=(",", ":")),
                        json.dumps(key.models, separators=(",", ":")),
                        json.dumps(key.providers, separators=(",", ":")),
                        json.dumps(key.accounts, separators=(",", ":")),
                        key.key_family_id or key.key_id,
                        key.predecessor_key_id,
                        key.successor_key_id,
                        key.principal_id,
                        key.rotation_id,
                    )
                    connection.execute("""
                        INSERT INTO client_keys (
                            key_id,name,verifier,environments,created_at,
                            expires_at,rotation_due_at,revoked_at,created_by,
                            revoked_by,applications,models,providers,accounts,
                            key_family_id,predecessor_key_id,successor_key_id
                            ,principal_id,rotation_id
                        ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                        ON CONFLICT(key_id) DO UPDATE SET
                            name=excluded.name, verifier=excluded.verifier,
                            environments=excluded.environments,
                            created_at=excluded.created_at,
                            expires_at=excluded.expires_at,
                            rotation_due_at=excluded.rotation_due_at,
                            revoked_at=excluded.revoked_at,
                            created_by=excluded.created_by,
                            revoked_by=excluded.revoked_by,
                            applications=excluded.applications,
                            models=excluded.models, providers=excluded.providers,
                            accounts=excluded.accounts,
                            key_family_id=excluded.key_family_id,
                            predecessor_key_id=excluded.predecessor_key_id,
                            successor_key_id=excluded.successor_key_id,
                            principal_id=excluded.principal_id,
                            rotation_id=excluded.rotation_id
                    """, values)
                    if key.revoked_at is not None:
                        connection.execute("""
                            INSERT INTO revocations(key_id,revoked_at,revoked_by)
                            VALUES(?,?,?) ON CONFLICT(key_id) DO UPDATE SET
                                revoked_at=MIN(revocations.revoked_at,
                                               excluded.revoked_at),
                                revoked_by=CASE
                                    WHEN excluded.revoked_at < revocations.revoked_at
                                    THEN excluded.revoked_by ELSE revocations.revoked_by END
                        """, (key.key_id, key.revoked_at,
                              key.revoked_by or "dashboard"))
                connection.execute(
                    "UPDATE store_state SET generation=? WHERE singleton=1",
                    (next_generation,))
                # If commit raises, SQLite may still have made the transaction
                # visible. Keep the one-time result available for reconciliation.
                commit_attempted = True
                connection.commit()
            os.chmod(self.path, 0o600)
            secure_sqlite_companions(self.path)
        except (OSError, sqlite3.Error):
            if commit_attempted:
                raise ClientAPIKeyStoreCommitUncertain() from None
            raise ClientAPIKeyStoreUnavailable(
                "client API key SQLite store cannot be updated") from None

    def _read_cached(self) -> Dict[str, ClientAPIKey]:
        # SQLite owns cross-process cache invalidation and revocation fencing;
        # authenticate from the current transaction snapshot on every lookup.
        return self._read()

    def rotate(self, name, production_environments, key_id=None, models=None,
               providers=None, accounts=None, max_age_seconds=None,
               renew_before_seconds=0):
        """Persist the successor before journaling predecessor retirement.

        SQLite and its append-only revocation journal cannot commit atomically
        together. The staged write guarantees a candidate verifier and
        lineage exist before retirement intent can invalidate the old key.
        If retirement cannot be confirmed, expose the already-created
        one-time result with an explicit uncertain outcome.
        """
        candidate, secret = self.stage_rotation(
            name, production_environments, key_id=key_id, models=models,
            providers=providers, accounts=accounts,
            max_age_seconds=max_age_seconds,
            renew_before_seconds=renew_before_seconds)
        try:
            self.retire_rotation(
                name, candidate.predecessor_key_id or "", secret)
        except ClientAPIKeyStoreUnavailable:
            raise ClientAPIKeyStoreCommitUncertain(candidate, secret) from None
        return candidate, secret


def migrate_json_client_api_key_store(source: str, destination: str) -> int:
    """Copy verifier records into a new SQLite store without plaintext keys.

    The source remains untouched. The destination must be empty so migration
    cannot overwrite or roll back an existing revocation history.
    """
    source_path = Path(source).expanduser().resolve()
    destination_path = Path(destination).expanduser().resolve()
    if source_path == destination_path or not source_path.is_file():
        raise ClientAPIKeyStoreUnavailable(
            "client API key migration source is missing or aliases its destination")
    source_store = ClientAPIKeyStore(source_path)
    target_store = SqliteClientAPIKeyStore(destination_path)
    lock_fd = target_store._lock()
    try:
        with target_store._connection() as connection:
            count = connection.execute(
                "SELECT COUNT(*) FROM client_keys").fetchone()[0]
        if count:
            raise ClientAPIKeyStoreUnavailable(
                "client API key SQLite migration target is not empty")
        records = {key.key_id: key for key in source_store.list_keys()}
        target_store._write(records)
        return len(records)
    finally:
        fcntl.flock(lock_fd, fcntl.LOCK_UN)
        os.close(lock_fd)


__all__ = ["SqliteClientAPIKeyStore", "migrate_json_client_api_key_store"]
