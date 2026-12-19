from __future__ import annotations

from gateway.accounting.ledger_support import *
from gateway.accounting.ledger_support import (
    _EXCLUSIVE_HOLDERS, _EXCLUSIVE_HOLDERS_LOCK
)

from gateway.security.private_files import (
    prepare_private_sqlite_path, secure_sqlite_companions,
)


class SqliteConnectionMixin:
    @staticmethod
    def _proc_start_time(pid: Any) -> Optional[str]:
        """Opaque process-start evidence for ``pid`` (``/proc`` based).

        Returns the raw starttime field so two observations of the same
        PID can be distinguished across PID reuse. ``None`` when the
        platform (or the target process) does not expose it; callers
        fall back to signal-based liveness in that case.
        """
        try:
            with open("/proc/%d/stat" % int(pid), "rb") as handle:
                data = handle.read()
        except (OSError, ValueError, OverflowError):
            return None
        rparen = data.rfind(b")")
        if rparen < 0:
            return None
        fields = data[rparen + 2:].split()
        if len(fields) < 20:
            return None
        try:
            return fields[19].decode("ascii")
        except (UnicodeDecodeError, ValueError):
            return None


    def _run_open(
        self,
        path: Union[str, Path, None] = None,
        *,
        in_memory: bool = False,
        audit_log: Any = None,
        exclusive: bool = False,
    ) -> None:
        """Run full construction: open, WAL, schema/migrations, claim.

        File-exclusive callers must hold ``_EXCLUSIVE_HOLDERS_LOCK``;
        the registry insert below assumes it (no nested acquire).
        The connection is private and unpublished until the insert,
        so no instance lock is held during the claim section.
        """
        self._shared_reused = False
        self._shared_refcount = 1
        self._audit_log = audit_log
        self._lock = threading.RLock()
        self._exclusive_path: Optional[str] = None
        self._exclusive_key: Optional[str] = None
        self._claim_token: Optional[str] = None
        self._conn: Optional[sqlite3.Connection] = None
        self._closed = True
        self._constructed = False
        self._creator_pid = os.getpid()
        # Contention telemetry: lock-wait and per-operation latency.
        # Updated only while holding the instance lock, so the counters
        # stay exact without the GIL. Read via diagnostics().
        self._lock_wait_total_s = 0.0
        self._lock_wait_count = 0
        self._lock_wait_max_s = 0.0
        self._op_total_s: Dict[str, float] = {}
        self._op_count: Dict[str, int] = {}
        self._op_max_s: Dict[str, float] = {}
        if in_memory or path is None or str(path) == ":memory:":
            name = ":memory:"
        else:
            # Spend history is confidential: private directory/file policy
            # (0700 new parent, 0600 file, no symlinks) before SQLite opens.
            name = prepare_private_sqlite_path(Path(path))
        self._in_memory = name == ":memory:"
        conn = sqlite3.connect(name, check_same_thread=False)
        self._conn = conn
        try:
            # SQLite may return BUSY immediately while another connection is
            # switching a new database into WAL, even with its busy timeout.
            # Retry only this idempotent setup operation, within a fixed bound.
            deadline = time.monotonic() + 5.0
            while True:
                try:
                    conn.execute("PRAGMA journal_mode=WAL;")
                    break
                except sqlite3.OperationalError as exc:
                    code = getattr(exc, "sqlite_errorcode", None)
                    busy = ((code & 0xff) in {sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED}
                            if code is not None else str(exc) in {
                                "database is locked", "database table is locked"})
                    if not busy:
                        raise
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise
                    time.sleep(min(0.02, remaining))
            conn.execute(self._SCHEMA)
            conn.execute(self._LIFECYCLE_SCHEMA)
            conn.execute(
                "CREATE INDEX IF NOT EXISTS spend_client_recorded "
                "ON spend_entries(client_identity, recorded_at)")
            # Migrate pre-usage-detail databases: old rows keep working
            # (NULL detail reads back as identity-only observations).
            columns = {
                row[1] for row in
                conn.execute("PRAGMA table_info(spend_entries)")
            }
            if "usage_detail" not in columns:
                conn.execute(
                    "ALTER TABLE spend_entries "
                    "ADD COLUMN usage_detail TEXT")
            if "logical_id" not in columns:
                conn.execute(
                    "ALTER TABLE spend_entries "
                    "ADD COLUMN logical_id TEXT")
            lifecycle_columns = {
                row[1] for row in
                conn.execute("PRAGMA table_info(attempt_lifecycle)")
            }
            for meta_col in self._LIFECYCLE_META_COLUMNS:
                if meta_col not in lifecycle_columns:
                    conn.execute(
                        "ALTER TABLE attempt_lifecycle "
                        f"ADD COLUMN {meta_col} TEXT")
            conn.execute(
                "CREATE INDEX IF NOT EXISTS lifecycle_client_state_created "
                "ON attempt_lifecycle(client_identity, state, created_at)")
            conn.execute(
                "CREATE INDEX IF NOT EXISTS lifecycle_client_created "
                "ON attempt_lifecycle(client_identity, created_at)")
            conn.commit()
            if name != ":memory:":
                secure_sqlite_companions(name)
            if exclusive and name != ":memory:":
                self._claim_exclusive_locked(name)
        except Exception:
            # A refused claim must not leak the connection the
            # failed constructor opened.
            try:
                conn.close()
            except Exception:
                pass
            self._conn = None
            raise
        self._closed = False
        self._constructed = True


    @staticmethod
    def _process_alive(pid: Any) -> bool:
        """True when ``pid`` names a running process (ESRCH-safe)."""
        try:
            pid_int = int(pid)
        except (TypeError, ValueError):
            return False
        if pid_int <= 0:
            return False
        try:
            os.kill(pid_int, 0)
        except ProcessLookupError:
            return False
        except PermissionError:
            return True
        except OSError:
            return False
        return True


    def _claim_exclusive_locked(self, name: str) -> None:
        """Claim single-process ownership of this ledger file.

        Caller holds ``_EXCLUSIVE_HOLDERS_LOCK`` (from ``__new__``
        or the ``__init__`` fallback) and holds no instance lock:
        the connection is still private and unpublished. The claim
        runs as one ``BEGIN IMMEDIATE`` transaction: concurrent
        claimants serialize on the database lock instead of racing a
        read-then-write. Ownership carries a unique claim token plus
        process-start evidence, so PID reuse can never be mistaken
        for a live holder, and ``close()`` only releases the row
        carrying our own token. The registry insert assumes the
        registry lock is held (no nested acquire).
        """
        assert self._conn is not None
        self._conn.execute(self._PROCESS_LOCK_SCHEMA)
        lock_columns = {
            row[1] for row in self._conn.execute(
                "PRAGMA table_info(gateway_process_lock)")
        }
        for missing in ("claim", "proc_start"):
            if missing not in lock_columns:
                self._conn.execute(
                    "ALTER TABLE gateway_process_lock "
                    f"ADD COLUMN {missing} TEXT")
        self._conn.commit()
        my_pid = os.getpid()
        my_start = self._proc_start_time(my_pid)
        my_claim = "%d:%s:%s" % (my_pid, my_start or "-", uuid.uuid4().hex)
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            row = self._conn.execute(
                "SELECT pid, claim, proc_start FROM gateway_process_lock "
                "WHERE id = 1"
            ).fetchone()
            if row is not None:
                holder_pid, _holder_claim, holder_start = row
                if self._holder_is_live(
                        holder_pid, holder_start, my_pid, my_start):
                    self._conn.execute("ROLLBACK")
                    raise RuntimeError(
                        "spend ledger %r is already owned by live process "
                        "%s; enforced multi-process operation is not "
                        "supported (spend holds are process-local)"
                        % (name, holder_pid))
            self._conn.execute(
                "INSERT OR REPLACE INTO gateway_process_lock "
                "(id, pid, started_at, claim, proc_start) VALUES (1, ?, "
                "strftime('%Y-%m-%dT%H:%M:%fZ', 'now'), ?, ?)",
                (my_pid, my_claim, my_start),
            )
            self._conn.commit()
        except Exception:
            try:
                self._conn.execute("ROLLBACK")
            except Exception:
                pass
            raise
        self._exclusive_path = name
        self._exclusive_key = os.path.realpath(name)
        self._claim_token = my_claim
        # Caller holds _EXCLUSIVE_HOLDERS_LOCK: direct insert, no
        # nested acquire (registry-then-instance order preserved).
        assert self._exclusive_key is not None
        _EXCLUSIVE_HOLDERS[self._exclusive_key] = weakref.ref(self)


    def _holder_is_live(
        self,
        holder_pid: Any,
        holder_start: Any,
        my_pid: int,
        my_start: Optional[str],
    ) -> bool:
        """True when the lock row names a process that is still us/other-live.

        Process-start evidence defeats PID reuse: a row whose recorded
        start differs from the named PID's current start is a dead
        holder even when the PID itself is alive again. Rows without
        start evidence (pre-token databases) fall back to signal-based
        liveness, as does unreadable /proc evidence for a recorded
        start (ambiguous liveness refuses takeover). Our own PID is
        always live — same-process reopens
        share the holder through the registry instead of racing here.
        """
        try:
            holder_int = int(holder_pid)
        except (TypeError, ValueError):
            return False
        if holder_int == my_pid:
            # A live same-process holder is always reached through the
            # claim registry, never through a fresh claim. Our own PID
            # here means a stale row (previous unclean shutdown whose
            # PID number got recycled onto us, or a collected handle),
            # so only positively matching start evidence counts as live.
            return (holder_start is not None and my_start is not None
                    and str(holder_start) == str(my_start))
        if holder_start is not None:
            current_start = self._proc_start_time(holder_int)
            if current_start is None:
                # Unreadable /proc: liveness is ambiguous, so fall back to
                # signal-based liveness — alive-or-denied means live
                # (refuse takeover), ESRCH-dead means takeover is allowed.
                return self._process_alive(holder_int)
            if str(current_start) != str(holder_start):
                return False
            return self._process_alive(holder_int)
        return self._process_alive(holder_int)


    @contextmanager
    def _timed(self, kind: str):
        """Serialize on the instance lock while timing the wait and op.

        Lock-wait latency exposes contention; per-kind operation latency
        exposes slow transactions (including WAL commit and durable
        settlement). Counter updates happen while holding the lock, so
        they are exact with or without the GIL. Never nests: timed
        public methods call only plain (already-locked or lock-free)
        helpers, never another timed method.
        """
        acquire_start = time.monotonic()
        self._lock.acquire()
        waited = time.monotonic() - acquire_start
        op_start = time.monotonic()
        try:
            yield
        finally:
            elapsed = time.monotonic() - op_start
            self._lock_wait_total_s += waited
            self._lock_wait_count += 1
            if waited > self._lock_wait_max_s:
                self._lock_wait_max_s = waited
            self._op_total_s[kind] = (
                self._op_total_s.get(kind, 0.0) + elapsed)
            self._op_count[kind] = self._op_count.get(kind, 0) + 1
            if elapsed > self._op_max_s.get(kind, 0.0):
                self._op_max_s[kind] = elapsed
            self._lock.release()


    def diagnostics(self) -> Dict[str, Any]:
        """Contention snapshot for status views and benchmarks.

        Reports lock-wait totals/max and per-operation latency
        totals/max/counts. Content-free: counts and timings only, no
        spend content or credential material.
        """
        with self._lock:
            ops = {
                kind: {
                    "count": self._op_count.get(kind, 0),
                    "total_s": self._op_total_s.get(kind, 0.0),
                    "max_s": self._op_max_s.get(kind, 0.0),
                }
                for kind in self._op_count
            }
            return {
                "lock_wait_total_s": self._lock_wait_total_s,
                "lock_wait_count": self._lock_wait_count,
                "lock_wait_max_s": self._lock_wait_max_s,
                "operations": ops,
            }


    def durability_health(self) -> Dict[str, str]:
        """Boundedly verify the configured SQLite durability posture.

        This is a content-free connection/configuration probe. It does not
        scan ledger rows or claim that storage hardware cannot lose data.
        """
        if getattr(self, "_in_memory", False):
            return {"state": "NOT_CONFIGURED", "evidence": "sqlite_memory"}
        try:
            with self._timed("durability_health"):
                self._ensure_open()
                assert self._conn is not None
                journal = self._conn.execute("PRAGMA journal_mode").fetchone()
                synchronous = self._conn.execute("PRAGMA synchronous").fetchone()
                readable = self._conn.execute(
                    "SELECT sql FROM sqlite_master "
                    "WHERE type = 'table' AND name = 'spend_entries' "
                    "LIMIT 1").fetchone()
                if (not journal or str(journal[0]).lower() != "wal"
                        or not synchronous or int(synchronous[0]) < 2
                        or not readable or not isinstance(readable[0], str)):
                    return {"state": "FAIL", "evidence": "sqlite_posture_invalid"}
        except Exception:
            return {"state": "FAIL", "evidence": "sqlite_probe_failed"}
        return {"state": "PASS", "evidence": "sqlite_wal_full_sync_readable"}


    def _ensure_open(self) -> None:
        if (getattr(self, "_creator_pid", None) is not None
                and self._creator_pid != os.getpid()):
            raise RuntimeError(
                "SqliteSpendLedger handle was inherited across fork "
                "(created in process %s, now in process %s); handles "
                "cannot be shared across fork"
                % (self._creator_pid, os.getpid()))
        if self._closed or self._conn is None:
            raise RuntimeError("SqliteSpendLedger is closed")


    def close(self) -> None:
        """Close the database connection. Idempotent.

        Exclusive holders are reference counted: closing one shared
        same-process handle only releases the database when the last
        handle closes. The ownership row is deleted only when it still
        carries our claim token — a takeover row from a newer owner is
        never removed by a stale closer. A handle inherited across fork
        only detaches locally (marked closed, connection dropped) and
        never touches the database, the claim row, or the registry.
        """
        if (getattr(self, "_creator_pid", None) is not None
                and self._creator_pid != os.getpid()):
            self._conn = None
            self._closed = True
            return
        # Decide under the instance lock; registry removal happens
        # after releasing it (never nested reverse). Lock order is
        # registry-then-instance only.
        with self._timed("close"):
            if self._closed or self._conn is None:
                self._conn = None
                self._closed = True
                return
            if (self._exclusive_key is not None
                    and getattr(self, "_shared_refcount", 1) > 1):
                self._shared_refcount -= 1
                return
            conn = self._conn
            key = self._exclusive_key
            token = self._claim_token
            has_lock_table = (
                self._exclusive_path is not None
                and token is not None)
            self._conn = None
            self._exclusive_key = None
            self._claim_token = None
            self._closed = True
        if conn is not None:
            try:
                if has_lock_table:
                    try:
                        conn.execute(
                            "DELETE FROM gateway_process_lock "
                            "WHERE id = 1 AND claim = ?",
                            (token,),
                        )
                    except Exception:
                        pass
                try:
                    conn.commit()
                except Exception:
                    pass
            finally:
                try:
                    conn.close()
                except Exception:
                    pass
        if key is not None:
            with _EXCLUSIVE_HOLDERS_LOCK:
                try:
                    ref = _EXCLUSIVE_HOLDERS.get(key)
                except Exception:
                    ref = None
                if ref is not None and ref() is self:
                    del _EXCLUSIVE_HOLDERS[key]


    def __enter__(self) -> "SqliteSpendLedger":
        return self


    def __exit__(self, *exc_info) -> None:
        self.close()


