"""Durable snapshot persistence for credential health registry state."""
from __future__ import annotations

import json
import os
import threading
import time
from typing import Any, Dict, Optional

from gateway.credentials.health_types import (
    AVAILABLE, LOAD_CORRUPT, _BLOCKING_STATES, _TRANSIENT_STATES,
    classify_health_load,
)


class CredentialHealthPersistenceMixin:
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

