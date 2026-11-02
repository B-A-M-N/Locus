"""Durable SQLite implementation of the spend ledger interface."""
from __future__ import annotations

import os
from pathlib import Path
from typing import Any, Union

from gateway.accounting.ledger_support import (
    _EXCLUSIVE_HOLDERS, _EXCLUSIVE_HOLDERS_LOCK,
)
from gateway.accounting.sqlite_connection import SqliteConnectionMixin
from gateway.accounting.sqlite_attempts import SqliteAttemptsMixin
from gateway.accounting.sqlite_records import SqliteRecordsMixin


class SqliteSpendLedger(SqliteConnectionMixin, SqliteAttemptsMixin, SqliteRecordsMixin):
    """Durable SQLite-backed spend ledger.

    Same interface as :class:`SpendLedger` (``record``,
    ``record_observation``, ``record_idempotent``, ``entries``,
    ``sum_spend``, ``sum_spend_including_wasted``, ``__len__``) plus an
    idempotent ``close()``.

    Storage rules: money is stored as exact Decimal text (never float);
    datetimes as ISO-8601 UTC text; ``cost=None`` as SQL NULL (skipped by
    sums, rows retained); observations are never serialized with secrets —
    only identity fields are stored, mirroring ``to_json`` (no
    ``raw_usage``, no credential value). ``attempt_id`` is stored as NULL
    when empty so the UNIQUE constraint dedupes only attributed attempts.

    Thread-safety: one lock guards a single shared connection opened with
    ``check_same_thread=False``. The database runs in WAL mode.
    """


    _SCHEMA = (
        "CREATE TABLE IF NOT EXISTS spend_entries ("
        "id INTEGER PRIMARY KEY AUTOINCREMENT, "
        "attempt_id TEXT UNIQUE, "
        "provider TEXT NOT NULL, "
        "account TEXT NOT NULL, "
        "model TEXT NOT NULL, "
        "route_id TEXT NOT NULL, "
        "client_identity TEXT NOT NULL, "
        "credential_id TEXT NOT NULL, "
        "credential_version TEXT NOT NULL, "
        "attempt INTEGER NOT NULL, "
        "wasted INTEGER NOT NULL, "
        "cost TEXT, "
        "priced INTEGER NOT NULL, "
        "price_version TEXT NOT NULL, "
        "recorded_at TEXT NOT NULL, "
        "usage_detail TEXT, "
        "logical_id TEXT"
        ")"
    )

    _COLUMNS = (
        "attempt_id, provider, account, model, route_id, client_identity, "
        "credential_id, credential_version, attempt, wasted, cost, priced, "
        "price_version, recorded_at, usage_detail, logical_id"
    )

    _INSERT = (
        "INSERT INTO spend_entries (attempt_id, provider, account, model, "
        "route_id, client_identity, credential_id, credential_version, "
        "attempt, wasted, cost, priced, price_version, recorded_at, "
        "usage_detail, logical_id) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
    )

    _LIFECYCLE_SCHEMA = (
        "CREATE TABLE IF NOT EXISTS attempt_lifecycle ("
        "attempt_id TEXT PRIMARY KEY, "
        "state TEXT NOT NULL, "
        "updated_at TEXT NOT NULL, "
        "provider TEXT, "
        "account TEXT, "
        "model TEXT, "
        "estimate_usd TEXT, "
        "price_version TEXT, "
        "client_identity TEXT, "
        "logical_id TEXT, "
        "estimated_input_tokens INTEGER, "
        "created_at TEXT"
        ")"
    )

    _LIFECYCLE_META_COLUMNS = (
        "provider",
        "account",
        "model",
        "estimate_usd",
        "price_version",
        "client_identity",
        "logical_id",
        "estimated_input_tokens",
        "created_at",
    )

    _PROCESS_LOCK_SCHEMA = (
        "CREATE TABLE IF NOT EXISTS gateway_process_lock ("
        "id INTEGER PRIMARY KEY CHECK (id = 1), "
        "pid INTEGER NOT NULL, started_at TEXT NOT NULL, "
        "claim TEXT, proc_start TEXT)"
    )

    def __new__(
        cls,
        path: Union[str, Path, None] = None,
        *,
        in_memory: bool = False,
        audit_log: Any = None,
        exclusive: bool = False,
    ) -> "SqliteSpendLedger":
        if not (exclusive and not (
            in_memory or path is None or str(path) == ":memory:"
        )):
            return super().__new__(cls)
        key = os.path.realpath(os.fspath(path))
        with _EXCLUSIVE_HOLDERS_LOCK:
            ref = _EXCLUSIVE_HOLDERS.get(key)
            inst = ref() if ref is not None else None
            if inst is not None:
                try:
                    inst_lock = inst._lock
                except AttributeError:
                    if _EXCLUSIVE_HOLDERS.get(key) is ref:
                        del _EXCLUSIVE_HOLDERS[key]
                else:
                    # Registry-then-instance order: registry lock is
                    # held here, instance lock nested inside it.
                    with inst_lock:
                        if (not getattr(inst, "_closed", True)
                                and getattr(inst, "_conn", None)
                                is not None
                                and getattr(inst, "_creator_pid", None)
                                == os.getpid()):
                            inst._shared_refcount += 1
                            inst._shared_reused = True
                            return inst
                    # Stale (closed, dead conn, or fork-stale creator
                    # pid): drop the entry so a fresh holder is built
                    # below. The fresh claim fails closed against a
                    # live foreign owner's claim row.
                    if _EXCLUSIVE_HOLDERS.get(key) is ref:
                        del _EXCLUSIVE_HOLDERS[key]
            elif ref is not None:
                del _EXCLUSIVE_HOLDERS[key]
            # No live holder: run full construction while still
            # holding the registry lock, so concurrent exclusive
            # opens serialize here instead of racing a split
            # __new__/__init__ claim.
            fresh = super().__new__(cls)
            try:
                fresh._run_open(
                    path, audit_log=audit_log, exclusive=True)
            except Exception:
                try:
                    cur = _EXCLUSIVE_HOLDERS.get(key)
                    if cur is not None and cur() is fresh:
                        del _EXCLUSIVE_HOLDERS[key]
                except Exception:
                    pass
                raise
            return fresh

    def __init__(
        self,
        path: Union[str, Path, None] = None,
        *,
        in_memory: bool = False,
        audit_log: Any = None,
        exclusive: bool = False,
    ) -> None:
        """Open (creating if needed) the ledger database at ``path``.

        Pass ``in_memory=True`` (or ``path=":memory:"``) for a transient
        in-memory database with the same semantics. ``audit_log`` is an
        optional audit sink for idempotency conflicts (see
        :func:`_audit_conflict`); it never affects accounting behavior.

        ``exclusive=True`` claims single-process ownership of a FILE
        ledger: in-process spend holds are invisible to other processes
        sharing the file, so enforced multi-process operation would
        silently split limits. A second live process opening the same
        file exclusively fails closed instead. A dead holder's row is
        taken over (crash recovery then marks its dispatches uncertain
        through the normal reconcile path). A second exclusive open of
        the same file in the SAME process shares the live holder
        (reference counted) instead of splitting enforcement.
        Non-exclusive opens are unaffected.
        """
        if getattr(self, "_shared_reused", False):
            # __new__ attached us to the live same-process holder:
            # __init__ must not touch the shared connection.
            self._shared_reused = False
            return
        if getattr(self, "_constructed", False):
            # __new__ already ran full exclusive construction.
            return
        if exclusive and not (
            in_memory or path is None or str(path) == ":memory:"
        ):
            # Unreachable via normal construction (__new__ builds
            # file-exclusive holders atomically). Serialize here as
            # well so a manually split __new__/__init__ cannot race
            # a live holder's claim.
            with _EXCLUSIVE_HOLDERS_LOCK:
                self._run_open(
                    path, in_memory=in_memory, audit_log=audit_log,
                    exclusive=exclusive)
            return
        self._run_open(
            path, in_memory=in_memory, audit_log=audit_log,
            exclusive=exclusive)

