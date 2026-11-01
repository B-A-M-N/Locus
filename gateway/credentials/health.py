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

import os
import threading
import time
from typing import Any, Dict, Optional

from gateway.credentials.health_types import (
    AVAILABLE, AUTH_FAILED, LOAD_CORRUPT, LOAD_FRESH, LOAD_OK, LOAD_STALE,
    LOAD_UNCONFIGURED, QUARANTINED, QUOTA_EXHAUSTED, RATE_LIMITED, RETIRED,
    UNKNOWN, _BLOCKING_STATES, _TRANSIENT_STATES, classify_health_load,
)
from gateway.credentials.health_persistence import (
    CredentialHealthPersistenceMixin,
)


class CredentialHealthRegistry(CredentialHealthPersistenceMixin):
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
CREDENTIAL_HEALTH_FILE_ENV = "LOCUS_CREDENTIAL_HEALTH_FILE"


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
        from gateway.environment import gateway_env
        target = (path or gateway_env(CREDENTIAL_HEALTH_FILE_ENV, "") or "").strip()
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
