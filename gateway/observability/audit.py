"""Durable audit records for gateway operational events.

Three first-class event classes plus a generic one:

- CONFIGURATION CHANGE   (action ``configuration.change``)
- CREDENTIAL ROTATION    (action ``credential.rotation``)
- ACCESS POLICY UPDATE   (action ``access_policy.update``)
- generic                (any caller-supplied category)

Each record: ISO-8601 UTC timestamp, monotonic sequence number, actor,
action, target, detail. Durability: every record is appended as one JSON
line to a file whose path is injectable (default under the repo's audit
location); records can be read back in sequence order. A re-entrant-free
``threading.Lock`` guards sequence allocation AND file append together,
so concurrent appends never interleave partial lines.

Secret hygiene is enforced at TWO layers:
1. construction — a secret-shaped value passed as the detail (or nested
   inside it) is redacted via :mod:`gateway.observability.redaction`
   before it ever reaches the record;
2. denial — a caller who tries to smuggle a secret under a key like
   ``api_key`` gets ``[redacted]`` in the stored record, and registered
   secret VALUES never appear in serialized output.
Prompts and authorization headers are likewise scrubbed (prompt-like
fields are dropped entirely).
"""

from __future__ import annotations

import json
import os
import threading
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from gateway.observability.redaction import scrub_structure, scrub_value
from gateway.state_paths import locus_state_paths, state_dir_is_configured

__all__ = [
    "CATEGORY_CONFIGURATION",
    "CATEGORY_CREDENTIAL_ROTATION",
    "CATEGORY_ACCESS_POLICY",
    "CATEGORY_GENERIC",
    "DEFAULT_AUDIT_PATH",
    "default_audit_path",
    "OperationalAuditRecord",
    "OperationalAuditLog",
]

CATEGORY_CONFIGURATION = "configuration.change"
CATEGORY_CREDENTIAL_ROTATION = "credential.rotation"
CATEGORY_ACCESS_POLICY = "access_policy.update"
CATEGORY_GENERIC = "generic"

_DEFAULT_DIR = os.path.join(
    os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))),
    "audit",
)
DEFAULT_AUDIT_PATH = os.path.join(_DEFAULT_DIR, "operational-audit.jsonl")


def default_audit_path() -> str:
    """Use private service state when an explicit system state root is set."""
    if state_dir_is_configured():
        return str(locus_state_paths().state_dir / "operational-audit.jsonl")
    return DEFAULT_AUDIT_PATH


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


class OperationalAuditRecord:
    """One immutable audit record (dict-shaped, JSON-serializable)."""

    __slots__ = ("seq", "timestamp", "actor", "action", "target", "detail")

    def __init__(
        self,
        seq: int,
        timestamp: str,
        actor: str,
        action: str,
        target: str,
        detail: Dict[str, Any],
    ) -> None:
        self.seq = seq
        self.timestamp = timestamp
        self.actor = actor
        self.action = action
        self.target = target
        self.detail = detail

    def to_dict(self) -> Dict[str, Any]:
        return {
            "seq": self.seq,
            "timestamp": self.timestamp,
            "actor": self.actor,
            "action": self.action,
            "target": self.target,
            "detail": self.detail,
        }

    def to_json_line(self) -> str:
        return json.dumps(self.to_dict(), sort_keys=True, separators=(",", ":"))

    @classmethod
    def from_dict(cls, data: Mapping_like) -> "OperationalAuditRecord":
        return cls(
            seq=int(data["seq"]),
            timestamp=str(data["timestamp"]),
            actor=str(data["actor"]),
            action=str(data["action"]),
            target=str(data["target"]),
            detail=dict(data.get("detail") or {}),
        )


# Local alias to avoid importing typing.Mapping (dict suffices at runtime).
Mapping_like = Dict[str, Any]


class OperationalAuditLog:
    """Durable, concurrency-safe, sequence-numbered audit log."""

    def __init__(self, path: Optional[str] = None) -> None:
        self._path = path or default_audit_path()
        self._lock = threading.Lock()
        self._seq = 0
        parent = os.path.dirname(self._path)
        if parent:
            os.makedirs(parent, exist_ok=True)
        # Resume the sequence from existing durable records.
        existing = self._read_file()
        if existing:
            self._seq = max(int(rec.get("seq", 0)) for rec in existing)

    # -- writing -----------------------------------------------------------

    def record(
        self,
        action: str,
        actor: str = "system",
        target: str = "",
        detail: Optional[Dict[str, Any]] = None,
        category: str = CATEGORY_GENERIC,
    ) -> OperationalAuditRecord:
        """Append one audit record; returns the stored (scrubbed) record.

        ``action`` should be one of the CATEGORY_* constants for the three
        audited event classes; arbitrary categories fall under GENERIC
        semantics. Any secret-shaped content in `detail` is redacted
        before serialization, and registered secret VALUES can never
        survive into the file.
        """
        clean_detail = scrub_structure(dict(detail or {}))
        clean_detail["category"] = action if action else category
        with self._lock:
            self._seq += 1
            record = OperationalAuditRecord(
                seq=self._seq,
                timestamp=_utc_now_iso(),
                actor=scrub_value(str(actor)),
                action=action,
                target=scrub_value(str(target)),
                detail=clean_detail,
            )
            line = record.to_json_line() + "\n"
            with open(self._path, "a", encoding="utf-8") as fh:
                fh.write(line)
                fh.flush()
                os.fsync(fh.fileno())
        return record

    def record_configuration_change(self, actor: str, target: str,
                                    detail: Optional[Dict[str, Any]] = None
                                    ) -> OperationalAuditRecord:
        return self.record(CATEGORY_CONFIGURATION, actor=actor, target=target,
                           detail=detail)

    def record_credential_rotation(self, actor: str, target: str,
                                   detail: Optional[Dict[str, Any]] = None
                                   ) -> OperationalAuditRecord:
        return self.record(CATEGORY_CREDENTIAL_ROTATION, actor=actor,
                           target=target, detail=detail)

    def record_access_policy_update(self, actor: str, target: str,
                                    detail: Optional[Dict[str, Any]] = None
                                    ) -> OperationalAuditRecord:
        return self.record(CATEGORY_ACCESS_POLICY, actor=actor, target=target,
                           detail=detail)

    # -- reading -----------------------------------------------------------

    def read_all(self) -> List[OperationalAuditRecord]:
        """Return all durable records, sorted by sequence number."""
        with self._lock:
            raw = self._read_file()
        raw.sort(key=lambda rec: int(rec.get("seq", 0)))
        return [OperationalAuditRecord.from_dict(rec) for rec in raw]

    def _read_file(self) -> List[Dict[str, Any]]:
        records: List[Dict[str, Any]] = []
        try:
            with open(self._path, "r", encoding="utf-8") as fh:
                for line in fh:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        records.append(json.loads(line))
                    except json.JSONDecodeError:
                        continue  # tolerate a torn final line
        except FileNotFoundError:
            pass
        return records

    @property
    def path(self) -> str:
        return self._path
