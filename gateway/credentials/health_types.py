"""Credential health states and durable load result categories."""
from __future__ import annotations

from typing import Optional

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

