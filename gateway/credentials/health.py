"""Credential-health record: per-key dispatch eligibility (no secrets).

Tracks the upstream-observed health of one CREDENTIAL IDENTITY (an opaque
string such as ``"env:FI_GW_JEV_API_KEY"`` or a managed record id) --
never the key material itself. A provider rejection that proves a key
is exhausted or invalid marks THAT key unavailable for new dispatches;
a different key -- even for the same provider -- is unaffected, and two
environment labels sharing one key share that key's health (they cannot
evade it).

States: ``AVAILABLE``, ``RATE_LIMITED`` (transient, expires by
cooldown), ``QUOTA_EXHAUSTED`` / ``AUTH_FAILED`` / ``QUARANTINED`` /
``RETIRED`` (sticky until operator requalification), ``UNKNOWN``
(initial: dispatchable, recorded on first observation).
"""

from __future__ import annotations

import json
import os
import threading
import time
from typing import Any, Dict, Optional

AVAILABLE = "available"
RATE_LIMITED = "rate_limited"
QUOTA_EXHAUSTED = "quota_exhausted"
AUTH_FAILED = "auth_failed"
QUARANTINED = "quarantined"
RETIRED = "retired"
UNKNOWN = "unknown"

#: States that fail closed for new dispatches.
_BLOCKING_STATES = frozenset({
    QUOTA_EXHAUSTED, AUTH_FAILED, QUARANTINED, RETIRED,
})

#: States cleared automatically (cooldown expiry or any success).
_TRANSIENT_STATES = frozenset({RATE_LIMITED})

#: Load-outcome categories for :func:`classify_health_load`. ``ok``
#: means durable exclusions were restored; ``fresh`` means no durable
#: state exists yet (missing file or an empty table -- a normal first
#: start); ``stale`` means the file predates already-applied state and
#: was ignored; ``corrupt`` means the snapshot could not be trusted
#: (unreadable bytes, bad envelope, permission failure); and
#: ``unconfigured`` means durability was never opted into.
LOAD_OK = "ok"
LOAD_FRESH = "fresh"
LOAD_STALE = "stale"
LOAD_CORRUPT = "corrupt"
LOAD_UNCONFIGURED = "unconfigured"


def classify_health_load(loaded: int, error: Optional[str]) -> str:
    """Map a :meth:`CredentialHealthRegistry.load` result to a category.

    Pure function over the recorded (identities_loaded, error) pair so
    candidate validation and readiness share one definition of what a
    load outcome means. Never raises.
    """
    try:
        if error is None:
            return LOAD_OK if (loaded or 0) > 0 else LOAD_FRESH
        text = str(error)
        if text.startswith("stale snapshot"):
            return LOAD_STALE
        if text.startswith("no persistence path"):
            return LOAD_UNCONFIGURED
        return LOAD_CORRUPT
    except Exception:
        return LOAD_CORRUPT


class CredentialHealthRegistry:
    """Process-local credential health. Thread-safe. No secrets stored."""

    def __init__(self, *, clock=None):
        self._lock = threading.Lock()
        self._clock = clock or time.monotonic
        self._states = {}
        #: Optional durable snapshot path. When set, every mutation
        #: best-effort persists the table (atomic replace) so a
        #: restart restores sticky exclusions instead of silently
        #: re-enabling an exhausted/quarantined key. Single-writer
        #: assumption: one gateway process owns the file.
        self._persist_path: Optional[str] = None
        #: Serializes snapshot+write+replace across threads; tmp names
        #: additionally carry pid/thread/counter so two writers can
        #: never share a temp file even across processes.
        self._write_lock = threading.Lock()
        self._write_seq = 0
        #: Monotonic state revision: bumped on every mutation under
        #: ``_lock`` and embedded in each snapshot. A writer skips its
        #: replace when a newer revision already hit the file, and a
        #: load ignores snapshots older than what is already applied --
        #: older decisions can never overwrite newer ones.
        self._rev = 0
        self._applied_rev = 0
        self._written_rev = 0
        #: Last persistence failure, if any. A strict credential
        #: exclusion that exists only in memory while operators assume
        #: it is durable is a degraded-readiness condition, not a
        #: silent best-effort skip: reporters expose it via
        #: :meth:`persistence_status` instead of dropping it.
        self._persist_error: Optional[str] = None
        self._persist_error_at_wall: float = 0.0
        #: Last snapshot-load outcome: (category, error, wall time).
        #: Recorded by :meth:`note_load_result` (and by
        #: :func:`activate_credential_health`), so readiness can
        #: distinguish "no durable state yet" from "durability failed".
        #: Load failures never raise: ``load`` leaves current state
        #: untouched and the outcome is reported here instead.
        self._last_load_category: str = LOAD_UNCONFIGURED
        self._last_load_error: Optional[str] = None
        self._last_load_at_wall: float = 0.0

    def _entry(self, identity: str) -> dict:
        entry = self._states.get(identity)
        if entry is None:
            entry = {"state": UNKNOWN, "reason": "", "reset_hint": "",
                     "updated_at": 0.0, "not_before": 0.0,
                     "credential_version": None}
            self._states[identity] = entry
        return entry

    @staticmethod
    def _versioned_identity(identity: str,
                            credential_version: Optional[object]) -> str:
        if credential_version is None or str(credential_version) == "":
            return identity
        return "%s#credential-version=%s" % (identity, credential_version)

    # -- durable snapshot -------------------------------------------------

    def set_persistence_path(self, path: Optional[str]) -> None:
        """Enable (or clear) best-effort persistence of this table."""
        with self._lock:
            self._persist_path = path or None

    def _envelope_locked(self) -> dict:
        """Build the snapshot envelope. Caller must hold ``_lock``.

        Transient cooldowns are translated to wall-clock deadlines:
        monotonic clocks reset across host reboots, so only the
        wall-clock expiry is durable. ``updated_at`` is monotonic and
        therefore only meaningful within a boot (see ``load``).
        """
        now_mono = self._clock()
        now_wall = time.time()
        identities = {}
        for identity, entry in self._states.items():
            record = {"state": entry["state"],
                      "reason": entry["reason"],
                      "reset_hint": entry["reset_hint"],
                      "updated_at": entry["updated_at"],
                      "not_before": entry["not_before"],
                      "wall_not_before": 0.0}
            if entry.get("credential_version") is not None:
                record["credential_version"] = entry["credential_version"]
            if (entry["state"] in _TRANSIENT_STATES
                    and entry["not_before"] > 0.0):
                record["wall_not_before"] = (
                    now_wall + max(0.0, entry["not_before"] - now_mono))
            identities[identity] = record
        return {"rev": self._rev, "saved_at_wall": now_wall,
                "identities": identities}

    def _write_envelope(self, path: str, rev: int,
                        payload: bytes) -> Optional[str]:
        """Serialized atomic replace. Skips stale writers.

        Returns None on success, else a short machine-readable failure
        token (never key material, never file contents).
        """
        with self._write_lock:
            if rev < self._written_rev:
                return None
            self._write_seq += 1
            tmp = "%s.tmp.%d.%d.%d" % (
                path, os.getpid(), threading.get_ident(),
                self._write_seq)
            try:
                with open(tmp, "wb") as handle:
                    handle.write(payload)
                    handle.flush()
                    os.fsync(handle.fileno())
                os.replace(tmp, path)
            except Exception as exc:
                try:
                    os.unlink(tmp)
                except Exception:
                    pass
                return "snapshot_write_failed:%s" % type(exc).__name__
            self._written_rev = rev
            return None

    def _note_persist_result(self, error: Optional[str]) -> None:
        """Record (or clear) the last persistence failure. Lock-protected."""
        with self._lock:
            if error is None:
                self._persist_error = None
                self._persist_error_at_wall = 0.0
            elif self._persist_error != error:
                self._persist_error = error
                self._persist_error_at_wall = time.time()

    def note_load_result(self, loaded: int,
                         error: Optional[str]) -> str:
        """Record a snapshot-load outcome. Returns its category.

        Lock-protected. Load failures are reported here (and via
        :meth:`persistence_status`) instead of raising: a corrupt or
        unreadable snapshot leaves current state untouched, but
        operators must be able to see that durable exclusions are
        unknown rather than assuming a clean bill of health.
        """
        category = classify_health_load(loaded, error)
        with self._lock:
            self._last_load_category = category
            self._last_load_error = error
            self._last_load_at_wall = time.time()
        return category

    def persistence_status(self) -> Dict[str, Any]:
        """Durability readiness for operators and status views.

        ``configured`` is False when no snapshot path is set (memory
        only). ``last_error`` is None after a successful write; a
        non-None value means the latest sticky exclusion may exist only
        in memory -- degraded readiness for policy-critical routes.
        ``last_load_category`` is one of ok/fresh/stale/corrupt/
        unconfigured and ``last_load_error`` carries the sanitized
        load failure (no paths, no file contents, no secrets).
        """
        with self._lock:
            return {
                "configured": self._persist_path is not None,
                "path_configured": self._persist_path is not None,
                "last_error": self._persist_error,
                "last_error_at_wall": self._persist_error_at_wall,
                "last_load_category": self._last_load_category,
                "last_load_error": self._last_load_error,
                "last_load_at_wall": self._last_load_at_wall,
                "written_rev": self._written_rev,
                "applied_rev": self._applied_rev,
                "degraded": (self._persist_path is not None
                             and (self._persist_error is not None
                                  or self._last_load_category
                                  == LOAD_CORRUPT)),
            }

    def _persist(self) -> None:
        """Best-effort atomic snapshot. Never raises; never blocks.

        Failures are recorded for :meth:`persistence_status` instead of
        vanishing: memory-only exclusions must be visible.
        """
        path = self._persist_path
        if not path:
            return
        try:
            with self._lock:
                rev = self._rev
                payload = json.dumps(
                    self._envelope_locked()).encode("utf-8")
            error = self._write_envelope(path, rev, payload)
        except Exception as exc:
            error = "snapshot_encode_failed:%s" % type(exc).__name__
        self._note_persist_result(error)

    def save(self, path: Optional[str] = None) -> bool:
        """Persist the table now. Returns True on success."""
        if path:
            self.set_persistence_path(path)
        if not self._persist_path:
            return False
        try:
            with self._lock:
                rev = self._rev
                payload = json.dumps(
                    self._envelope_locked()).encode("utf-8")
            error = self._write_envelope(self._persist_path, rev, payload)
        except Exception as exc:
            error = "snapshot_encode_failed:%s" % type(exc).__name__
        self._note_persist_result(error)
        return error is None

    def load(self, path: Optional[str] = None) -> "tuple[int, Optional[str]]":
        """Restore a snapshot. Returns (identities_loaded, error).

        Unknown/corrupt files yield (0, reason) and leave current
        state untouched -- a fresh start behaves exactly as before.
        Snapshots older than the newest applied revision are ignored,
        so a stale file can never roll back newer decisions.
        Monotonic timestamps do not survive a host reboot, so
        transient cooldowns are reconstructed from their durable
        wall-clock deadlines; records without one fail open
        (expired). ``updated_at`` is reset to the restore point:
        cross-boot success ordering restarts here, while the
        wall-clock expiry remains authoritative for blocking.
        """
        target = path or self._persist_path
        if not target:
            return 0, "no persistence path configured"
        try:
            with open(target, "rb") as handle:
                raw = handle.read(1 << 20)
            data = json.loads(raw.decode("utf-8"))
        except FileNotFoundError:
            return 0, None
        except Exception as exc:
            return 0, "unreadable snapshot: %s" % type(exc).__name__
        if not isinstance(data, dict):
            return 0, "unreadable snapshot: bad envelope"
        identities = data.get("identities")
        if not isinstance(identities, dict):
            return 0, "unreadable snapshot: bad identities"
        try:
            file_rev = int(data.get("rev", 0))
        except (TypeError, ValueError):
            file_rev = 0
        with self._lock:
            if file_rev < self._applied_rev or (
                    file_rev == self._applied_rev
                    and self._applied_rev > 0):
                return 0, "stale snapshot: already applied a newer revision"
            now_mono = self._clock()
            now_wall = time.time()
            loaded = 0
            for identity, record in identities.items():
                if not isinstance(identity, str) or not identity:
                    continue
                if not isinstance(record, dict):
                    continue
                state = record.get("state")
                if state not in _BLOCKING_STATES | _TRANSIENT_STATES | {AVAILABLE}:
                    continue
                if state in _TRANSIENT_STATES:
                    try:
                        wall = float(record.get("wall_not_before", 0.0))
                    except (TypeError, ValueError):
                        wall = 0.0
                    not_before = (now_mono + max(0.0, wall - now_wall)
                                   if wall > 0.0 else 0.0)
                else:
                    not_before = 0.0
                self._states[identity] = {
                    "state": state,
                    "reason": str(record.get("reason", ""))[:200],
                    "reset_hint": str(record.get("reset_hint", ""))[:200],
                    "updated_at": now_mono,
                    "not_before": not_before,
                    # Snapshots written before version scoping omit this
                    # field. Such exclusions remain identity-wide because
                    # their original credential version is unknowable.
                    "credential_version": (
                        str(record["credential_version"])
                        if record.get("credential_version") is not None
                        else None),
                }
                loaded += 1
            self._applied_rev = max(self._applied_rev, file_rev)
            self._rev = max(self._rev, file_rev)
        return loaded, None

    def mark_exhausted(self, identity: str, reason: str = "",
                       reset_hint: str = "",
                       credential_version: Optional[object] = None) -> None:
        """Record provider-confirmed quota exhaustion. Sticky."""
        if not identity:
            return
        state_identity = self._versioned_identity(identity, credential_version)
        with self._lock:
            self._rev += 1
            entry = self._entry(state_identity)
            entry.update(state=QUOTA_EXHAUSTED, reason=reason[:200],
                         reset_hint=reset_hint[:200],
                         updated_at=self._clock(), not_before=0.0,
                         credential_version=(
                             str(credential_version)
                             if credential_version is not None else None))

        self._persist()

    def mark_auth_failed(self, identity: str, reason: str = "",
                         credential_version: Optional[object] = None) -> None:
        """Record provider-confirmed credential rejection. Sticky."""
        if not identity:
            return
        state_identity = self._versioned_identity(identity, credential_version)
        with self._lock:
            self._rev += 1
            entry = self._entry(state_identity)
            entry.update(state=AUTH_FAILED, reason=reason[:200],
                         reset_hint="", updated_at=self._clock(),
                         not_before=0.0,
                         credential_version=(
                             str(credential_version)
                             if credential_version is not None else None))

        self._persist()
    def mark_rate_limited(self, identity: str,
                          retry_after_s: float = 60.0,
                          credential_version: Optional[object] = None) -> None:
        """Record a cooldown. Expires automatically; never sticky."""
        if not identity:
            return
        state_identity = self._versioned_identity(identity, credential_version)
        try:
            delay = max(1.0, float(retry_after_s))
        except (TypeError, ValueError):
            delay = 60.0
        now = self._clock()
        with self._lock:
            self._rev += 1
            entry = self._entry(state_identity)
            if entry["state"] in _BLOCKING_STATES:
                return
            entry.update(state=RATE_LIMITED, reason="provider rate limit",
                         updated_at=now, not_before=now + delay,
                         credential_version=(
                             str(credential_version)
                             if credential_version is not None else None))
        self._persist()

    def note_success(self, identity: str,
                     observed_at: Optional[float] = None,
                     credential_version: Optional[object] = None) -> bool:
        """A successful dispatch clears transient limits, never sticky ones.

        ``observed_at`` is the monotonic timestamp the successful
        attempt *started*. An older in-flight success must not
        prematurely clear a newer cooldown, so the clear applies only
        when the observation is at least as recent as the last state
        change. ``None`` means "now" (ordering unknown — clear).
        Returns True when a transient state was cleared.
        """
        if not identity:
            return False
        state_identity = self._versioned_identity(identity, credential_version)
        observed = self._clock() if observed_at is None else observed_at
        with self._lock:
            self._rev += 1
            entry = self._states.get(state_identity)
            if entry is None or entry["state"] not in _TRANSIENT_STATES:
                return False
            if observed < entry.get("updated_at", 0.0):
                return False
            entry.update(state=AVAILABLE, reason="", reset_hint="",
                         updated_at=self._clock(), not_before=0.0)
            cleared = True
        if cleared:
            self._persist()
        return cleared

    def quarantine(self, identity: str, reason: str = "") -> None:
        """Operator/investigation hold. Sticky until requalified."""
        if not identity:
            return
        with self._lock:
            self._rev += 1
            entry = self._entry(identity)
            entry.update(state=QUARANTINED, reason=reason[:200],
                         updated_at=self._clock(), not_before=0.0)
        self._persist()

    def requalify(self, identity: str, actor: str = "operator") -> bool:
        """Operator reset back to AVAILABLE. Returns False if unknown."""
        if not identity:
            return False
        with self._lock:
            self._rev += 1
            entry = self._states.get(identity)
            if entry is None:
                return False
            entry.update(state=AVAILABLE, reason="requalified by %s" % actor,
                         reset_hint="", updated_at=self._clock(),
                         not_before=0.0)
        self._persist()
        return True

    def dispatchable(self, identity: str,
                     credential_version: Optional[object] = None
                     ) -> "tuple[bool, str, str]":
        """Whether a new dispatch may use this identity.

        Returns ``(ok, state, detail)``. Unknown identities are
        dispatchable (first observation pending).
        """
        if not identity:
            return True, UNKNOWN, "no credential identity recorded"
        now = self._clock()
        with self._lock:
            state_identity = self._versioned_identity(
                identity, credential_version)
            entry = self._states.get(state_identity)
            # Old snapshots and pre-version-aware callers use the stable
            # credential id as key. Preserve those exclusions for every
            # version because their original version cannot be recovered.
            if entry is None and state_identity != identity:
                entry = self._states.get(identity)
            if entry is None and credential_version is None:
                # Version-agnostic diagnostic/legacy callers ask whether
                # this logical credential is healthy at all. A block on
                # any persisted version remains visible to that query.
                prefix = identity + "#credential-version="
                version_entries = [
                    value for key, value in self._states.items()
                    if key.startswith(prefix)
                ]
                blocking = next((value for value in version_entries
                                 if value["state"] in _BLOCKING_STATES), None)
                if blocking is not None:
                    entry = blocking
                elif version_entries:
                    entry = version_entries[-1]
            if entry is None:
                return True, UNKNOWN, "unobserved identity"
            state = entry["state"]
            if state in _TRANSIENT_STATES and now >= entry["not_before"]:
                entry.update(state=AVAILABLE, reason="", reset_hint="",
                             updated_at=now, not_before=0.0)
                return True, AVAILABLE, "cooldown expired"
            if state in _BLOCKING_STATES or (
                    state in _TRANSIENT_STATES and now < entry["not_before"]):
                return False, state, entry["reason"] or state
            return True, state, entry["reason"]

    def snapshot(self) -> dict:
        """Identity records only: state plus timing, never secrets."""
        with self._lock:
            return {identity: {"state": entry["state"],
                               "reason": entry["reason"],
                               "reset_hint": entry["reset_hint"],
                               "updated_at": entry["updated_at"],
                               "not_before": entry["not_before"],
                               "credential_version": entry.get(
                                   "credential_version")}
                    for identity, entry in self._states.items()}

    def reset(self) -> None:
        """Clear all recorded health state.

        Primarily test isolation: the process-local singleton would
        otherwise leak a deliberately provoked 401/429 from one test
        into the next. Production uses per-identity
        :meth:`requalify` instead.
        """
        with self._lock:
            self._states.clear()


_registry = CredentialHealthRegistry()


def default_registry() -> CredentialHealthRegistry:
    """Process-local registry shared by resolution and dispatch."""
    return _registry


#: Environment variable opting into durable credential-health
#: exclusions. When set, sticky exclusions (exhausted/quarantined
#: keys) survive restarts; candidate validation then requires the
#: snapshot to load, and readiness reports durability.
CREDENTIAL_HEALTH_FILE_ENV = "FI_GW_CREDENTIAL_HEALTH_FILE"


def activate_credential_health(
        path: Optional[str] = None) -> "tuple[int, Optional[str], str]":
    """Load durable exclusions into the process-global registry.

    Called once the generation candidate that requested durability
    has been constructed (startup) or installed (reload) -- never
    during candidate preparation, so a rejected candidate cannot
    redirect or pollute the live registry. Records the outcome on
    the registry via :meth:`note_load_result` and returns
    ``(identities_loaded, error, category)``. With no path
    configured this is a no-op returning ``(0, None, "unconfigured")``.
    Never raises.
    """
    registry = default_registry()
    try:
        target = (path or os.environ.get(
            CREDENTIAL_HEALTH_FILE_ENV, "") or "").strip()
        if not target:
            registry.note_load_result(0, None)
            return 0, None, LOAD_UNCONFIGURED
        registry.set_persistence_path(target)
        loaded, error = registry.load(target)
        category = registry.note_load_result(loaded, error)
        return loaded, error, category
    except Exception as exc:
        error = "activation failed: %s" % type(exc).__name__
        category = registry.note_load_result(0, error)
        return 0, error, category
