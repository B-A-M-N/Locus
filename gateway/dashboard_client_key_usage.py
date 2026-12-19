"""Last-success read model for Locus application-key versions.

This module reads only the dashboard's sanitized, indexed request history.
It never writes key-verifier state or runs on the inference path.
"""
from __future__ import annotations

import re
from typing import Any, Dict, Iterable, Mapping


_KEY_ID = re.compile(r"[0-9a-f]{32}\Z")
_UNKNOWN = {"state": "unknown", "timestamp": None}
_IDS_PER_QUERY = 400


def _timestamp(value: Any):
    if isinstance(value, bool):
        return None
    try:
        result = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return result if result > 0 else None


def _history_is_current_and_verified(completeness: Mapping[str, Any]) -> bool:
    """Require positive evidence before presenting absence as meaningful."""
    return bool(
        completeness.get("available") is True
        and completeness.get("partial") is False
        and completeness.get("backlog") is False
        and completeness.get("lost_rotated_sources") == 0
        and completeness.get("malformed_records") == 0
        and completeness.get("dropped_records") == 0
        and completeness.get("history_coverage_invalid") is False
        and completeness.get("verification_state") == "verified"
        and completeness.get("verification_failures") == []
        and completeness.get("gateway_source_match") is True
    )


def last_successful_use(index: Any, keys: Iterable[Mapping[str, Any]],
                        completeness: Mapping[str, Any]) -> Dict[str, Dict[str, Any]]:
    """Return per-version success evidence; absence is conservative.

    A hit means an indexed request ended as ``verified_success``. A no-hit is
    always ``unknown`` because this index does not retain a provable
    source-coverage start time for every historical log. Unknown completeness
    or copy-truncation also blocks even a positive but possibly stale hit.
    """
    items = list(keys)
    result: Dict[str, Dict[str, Any]] = {
        str(item.get("key_id", "")): dict(_UNKNOWN)
        for item in items if isinstance(item, Mapping)
    }
    if not _history_is_current_and_verified(completeness):
        return result

    valid_ids = []
    seen = set()
    for item in items:
        if not isinstance(item, Mapping):
            continue
        key_id = item.get("key_id")
        if (isinstance(key_id, str) and _KEY_ID.fullmatch(key_id)
                and key_id not in seen):
            seen.add(key_id)
            valid_ids.append(key_id)

    observed: Dict[str, float] = {}
    try:
        for start in range(0, len(valid_ids), _IDS_PER_QUERY):
            chunk = valid_ids[start:start + _IDS_PER_QUERY]
            marks = ",".join("?" for _ in chunk)
            rows = index.query(
                "SELECT client_key_id AS key_id, "
                "MAX(completed) AS last_successful_use_at FROM requests "
                "WHERE outcome_category='verified_success' "
                "AND client_key_id IN (" + marks + ") "
                "GROUP BY client_key_id",
                chunk,
            )
            for row in rows:
                key_id = row.get("key_id")
                timestamp = _timestamp(row.get("last_successful_use_at"))
                if isinstance(key_id, str) and timestamp is not None:
                    observed[key_id] = timestamp
    except Exception:
        # SQLite/JSON support or the index may be unavailable. A dashboard
        # read failure must not turn into a false no-use claim.
        return result

    for item in items:
        if not isinstance(item, Mapping):
            continue
        key_id = item.get("key_id")
        if not isinstance(key_id, str) or key_id not in result:
            continue
        timestamp = observed.get(key_id)
        if timestamp is not None:
            result[key_id] = {"state": "observed", "timestamp": timestamp}
    return result
