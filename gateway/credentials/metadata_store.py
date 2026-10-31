"""Credential metadata, operation records, and audit persistence."""
from __future__ import annotations

import os
import sqlite3
import threading
from typing import Any, Dict, List, Sequence, Tuple

from gateway.credentials.store import (
    CredentialRecord, _check_immutable_fields,
)


class MetadataStore:
    """Abstract interface for credential-record metadata and audit rows.

    NO implementation of this interface may store secret VALUES.
    """

    def put_record(self, record: CredentialRecord) -> None:
        raise NotImplementedError

    def get_record(
        self, credential_id: str, version: int
    ) -> CredentialRecord | None:
        raise NotImplementedError

    def put_operation(self, operation: Dict[str, Any]) -> None:
        """Persist a credential-install operation record (idempotent log).

        The record maps ``operation_id`` to its target provider/account,
        credential fingerprint, status and result. It never carries secret
        material. The default implementation raises; durable backends
        override this.
        """
        raise NotImplementedError

    def get_operation(self, operation_id: str) -> Dict[str, Any] | None:
        """Return the recorded operation for ``operation_id``, if any."""
        raise NotImplementedError

    def list_records(self) -> List[CredentialRecord]:
        raise NotImplementedError

    def append_audit(self, event: "object") -> None:
        raise NotImplementedError

    def read_audit(self, limit: int) -> List[dict]:
        raise NotImplementedError


class MemoryMetadataStore(MetadataStore):
    """In-memory metadata store for tests and ephemeral use."""

    def __init__(self) -> None:
        self._records: Dict[Tuple[str, int], CredentialRecord] = {}
        self._operations: Dict[str, Dict[str, Any]] = {}
        self._audit: List[dict] = []
        self._lock = threading.Lock()

    def put_record(self, record: CredentialRecord) -> None:
        key = (record.credential_id, record.version)
        with self._lock:
            existing = self._records.get(key)
            if existing is not None:
                _check_immutable_fields(existing, record)
            self._records[key] = record

    def get_record(
        self, credential_id: str, version: int
    ) -> CredentialRecord | None:
        with self._lock:
            return self._records.get((credential_id, version))

    def list_records(self) -> List[CredentialRecord]:
        with self._lock:
            return list(self._records.values())

    def put_operation(self, operation: Dict[str, Any]) -> None:
        with self._lock:
            self._operations[str(operation["operation_id"])] = dict(operation)

    def get_operation(self, operation_id: str) -> Dict[str, Any] | None:
        with self._lock:
            found = self._operations.get(operation_id)
            return dict(found) if found is not None else None

    def append_audit(self, event: dict) -> None:
        with self._lock:
            self._audit.append(dict(event))

    def read_audit(self, limit: int) -> List[dict]:
        with self._lock:
            return [dict(e) for e in self._audit[-limit:]]


class SqliteMetadataStore(MetadataStore):
    """SQLite-backed metadata, versions and audit rows.

    Suitable for METADATA ONLY: credential records, versions, references
    and audit rows. Secret VALUES are never written to these tables —
    records carry opaque `secret_ref` handles into the secret backend.
    Writes are serialised with a lock (SQLite connections are not safe
    for concurrent use from threads).
    """

    def __init__(self, path: str | os.PathLike[str]) -> None:
        self._path = str(path)
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(self._path, check_same_thread=False)
        with self._lock:
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS credential_records (
                    credential_id TEXT NOT NULL,
                    version INTEGER NOT NULL,
                    provider TEXT NOT NULL,
                    account TEXT NOT NULL,
                    status TEXT NOT NULL,
                    created_at REAL NOT NULL,
                    expires_at REAL,
                    fingerprint TEXT NOT NULL DEFAULT '',
                    parent_version INTEGER,
                    secret_ref TEXT NOT NULL DEFAULT '',
                    PRIMARY KEY (credential_id, version)
                )
                """
            )
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS credential_audit (
                    seq INTEGER PRIMARY KEY AUTOINCREMENT,
                    ts REAL NOT NULL,
                    action TEXT NOT NULL,
                    credential_id TEXT NOT NULL DEFAULT '',
                    version INTEGER,
                    provider TEXT NOT NULL DEFAULT '',
                    account TEXT NOT NULL DEFAULT '',
                    actor TEXT NOT NULL DEFAULT '',
                    detail TEXT NOT NULL DEFAULT ''
                )
                """
            )
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS credential_operations (
                    operation_id TEXT PRIMARY KEY,
                    provider TEXT NOT NULL,
                    account TEXT NOT NULL,
                    fingerprint TEXT NOT NULL,
                    status TEXT NOT NULL,
                    created_at REAL NOT NULL,
                    credential_id TEXT NOT NULL DEFAULT '',
                    version INTEGER,
                    actor TEXT NOT NULL DEFAULT ''
                )
                """
            )
            self._conn.commit()

    def put_operation(self, operation: Dict[str, Any]) -> None:
        with self._lock:
            self._conn.execute(
                """
                INSERT OR REPLACE INTO credential_operations
                    (operation_id, provider, account, fingerprint, status,
                     created_at, credential_id, version, actor)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    operation["operation_id"],
                    operation.get("provider", ""),
                    operation.get("account", ""),
                    operation.get("fingerprint", ""),
                    operation.get("status", ""),
                    operation.get("created_at", 0.0),
                    operation.get("credential_id", ""),
                    operation.get("version"),
                    operation.get("actor", ""),
                ),
            )
            self._conn.commit()

    def get_operation(self, operation_id: str) -> Dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                """
                SELECT operation_id, provider, account, fingerprint, status,
                       created_at, credential_id, version, actor
                FROM credential_operations WHERE operation_id=?
                """,
                (operation_id,),
            ).fetchone()
        if row is None:
            return None
        return {
            "operation_id": row[0],
            "provider": row[1],
            "account": row[2],
            "fingerprint": row[3],
            "status": row[4],
            "created_at": row[5],
            "credential_id": row[6],
            "version": row[7],
            "actor": row[8],
        }

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def put_record(self, record: CredentialRecord) -> None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM credential_records WHERE credential_id=? AND version=?",
                (record.credential_id, record.version),
            ).fetchone()
            if row is not None:
                existing = self._row_to_record(row)
                _check_immutable_fields(existing, record)
            self._conn.execute(
                """
                INSERT OR REPLACE INTO credential_records
                    (credential_id, version, provider, account, status,
                     created_at, expires_at, fingerprint, parent_version,
                     secret_ref)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    record.credential_id,
                    record.version,
                    record.provider,
                    record.account,
                    record.status,
                    record.created_at,
                    record.expires_at,
                    record.fingerprint,
                    record.parent_version,
                    record.secret_ref,
                ),
            )
            self._conn.commit()

    @staticmethod
    def _row_to_record(row: Sequence[object]) -> CredentialRecord:
        return CredentialRecord(
            credential_id=row[0],  # type: ignore[arg-type]
            version=row[1],  # type: ignore[arg-type]
            provider=row[2],  # type: ignore[arg-type]
            account=row[3],  # type: ignore[arg-type]
            status=row[4],  # type: ignore[arg-type]
            created_at=row[5],  # type: ignore[arg-type]
            expires_at=row[6],  # type: ignore[assignment]
            fingerprint=row[7],  # type: ignore[arg-type]
            parent_version=row[8],  # type: ignore[assignment]
            secret_ref=row[9],  # type: ignore[arg-type]
        )

    def get_record(
        self, credential_id: str, version: int
    ) -> CredentialRecord | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM credential_records WHERE credential_id=? AND version=?",
                (credential_id, version),
            ).fetchone()
        return self._row_to_record(row) if row else None

    def list_records(self) -> List[CredentialRecord]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM credential_records ORDER BY created_at, credential_id, version"
            ).fetchall()
        return [self._row_to_record(row) for row in rows]

    def append_audit(self, event: dict) -> None:
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO credential_audit
                    (ts, action, credential_id, version, provider, account,
                     actor, detail)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    event["ts"],
                    event["action"],
                    event.get("credential_id", ""),
                    event.get("version"),
                    event.get("provider", ""),
                    event.get("account", ""),
                    event.get("actor", ""),
                    event.get("detail", ""),
                ),
            )
            self._conn.commit()

    def read_audit(self, limit: int) -> List[dict]:
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT ts, action, credential_id, version, provider,
                       account, actor, detail
                FROM credential_audit ORDER BY seq DESC LIMIT ?
                """,
                (limit,),
            ).fetchall()
        out = [
            {
                "ts": r[0],
                "action": r[1],
                "credential_id": r[2],
                "version": r[3],
                "provider": r[4],
                "account": r[5],
                "actor": r[6],
                "detail": r[7],
            }
            for r in reversed(rows)
        ]
        return out


