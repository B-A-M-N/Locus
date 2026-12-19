"""Read-only projection of application-key rotation state and actions.

The verifier store remains the authority for lineage and mutation. This module
projects its validated public rows for operator interfaces; it never treats
last-use telemetry as proof that a key is safe to retire.
"""
from __future__ import annotations

import math
import time
from typing import Any, Iterable, Mapping


def project_rotation_state(
        keys: Iterable[Any], *, now: float | None = None) -> dict[str, dict]:
    """Return a state and allowed-action projection indexed by key ID.

    ``keys`` may be store records or their ``public_dict`` mappings. Broken or
    incomplete relationships project as ``unknown`` and expose no mutations.
    """
    instant = time.time() if now is None else float(now)
    rows = []
    for item in keys:
        if isinstance(item, Mapping):
            row = dict(item)
        else:
            public = getattr(item, "public_dict", None)
            if not callable(public):
                continue
            row = public()
        if isinstance(row, dict):
            rows.append(row)

    by_id = {row.get("key_id"): row for row in rows
             if isinstance(row.get("key_id"), str)}
    if len(by_id) != len(rows):
        return {str(row.get("key_id") or ""): _unknown()
                for row in rows}

    pending_families = set()
    for row in rows:
        successor = by_id.get(row.get("successor_key_id"))
        if (not row.get("revoked") and successor is not None
                and not successor.get("revoked")
                and successor.get("predecessor_key_id") == row.get("key_id")):
            pending_families.add(row.get("key_family_id") or row.get("key_id"))

    result: dict[str, dict] = {}
    for row in rows:
        key_id = row.get("key_id")
        if not isinstance(key_id, str):
            continue
        result[key_id] = _project_one(row, by_id, pending_families, instant)
    return result


def _project_one(row, by_id, pending_families, now):
    key_id = row.get("key_id")
    predecessor_id = row.get("predecessor_key_id")
    successor_id = row.get("successor_key_id")
    predecessor = by_id.get(predecessor_id) if predecessor_id else None
    successor = by_id.get(successor_id) if successor_id else None
    # A cancelled candidate remains in family history after a later stage;
    # its predecessor then points at the newer candidate. The store validates
    # this exception to the current reciprocal-successor link.
    if row.get("revoked") and row.get("revoked_by") == "rotation_cancelled":
        if (predecessor is None or successor_id is not None
                or predecessor.get("key_family_id") != row.get("key_family_id")
                or predecessor.get("name") != row.get("name")
                or predecessor.get("principal_id") != row.get("principal_id")):
            return _unknown()
        return _projection("rotation cancelled", "cancelled", {})
    if predecessor_id and (predecessor is None
                           or predecessor.get("successor_key_id") != key_id):
        return _unknown()
    if successor_id and (successor is None
                         or successor.get("predecessor_key_id") != key_id):
        return _unknown()

    family_id = row.get("key_family_id") or key_id
    if predecessor_id is None and family_id != key_id:
        return _unknown()
    if row.get("revoked"):
        if row.get("revoked_by") == "rotation_cancelled":
            state = "rotation cancelled"
            cli_state = "cancelled"
        elif row.get("revoked_by") == "rotation":
            state = "predecessor retired"
            cli_state = "revoked"
        elif successor_id:
            state = "predecessor revoked"
            cli_state = "revoked"
        else:
            state = "revoked"
            cli_state = "revoked"
        return _projection(state, cli_state, {})

    expired = _expired(row.get("expires_at"), now)
    if predecessor is not None:
        if expired:
            if predecessor.get("revoked"):
                return _projection("staged replacement expired",
                                   "expired_after_commit", {})
            return _projection(
                "staged replacement expired", "expired",
                {"cancel": True, "revoke": True})
        if predecessor.get("revoked"):
            if predecessor.get("revoked_by") == "rotation":
                return _projection("replacement active", "committed",
                                   {})
            return _projection("replacement active", "predecessor_revoked", {})
        return _projection("staged replacement", "staged",
                           {"cancel": True, "commit": True, "revoke": True})

    if expired:
        actions = {"revoke": True}
        if (successor is not None and not successor.get("revoked")
                and not _expired(successor.get("expires_at"), now)):
            actions["retire"] = True
        return _projection("expired", "expired", actions)
    if successor is not None:
        if successor.get("revoked"):
            if successor.get("revoked_by") == "rotation_cancelled":
                return _projection("rotation cancelled", "active",
                                   {"stage": True, "rotate": True,
                                    "revoke": True})
            return _projection("replacement revoked", "active",
                               {"stage": True, "rotate": True,
                                "revoke": True})
        if _expired(successor.get("expires_at"), now):
            return _projection("replacement expired", "active",
                               {"stage": True, "rotate": True,
                                "revoke": True})
        return _projection("predecessor active", "active",
                           {"revoke": True, "retire": True})

    actions = {"revoke": True}
    if family_id not in pending_families:
        actions.update(stage=True, rotate=True)
    return _projection("no staged rotation", "active", actions)


def _expired(value, now):
    if value is None:
        return False
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return True
    return not math.isfinite(float(value)) or float(value) <= now


def _unknown():
    return _projection("rotation state unknown", "unknown", {})


def _projection(state, cli_state, actions):
    allowed = {name: False for name in ("stage", "rotate", "revoke",
                                          "cancel", "commit", "retire")}
    allowed.update(actions)
    if cli_state == "staged":
        allowed["retire"] = False
    return {"state": state, "cli_state": cli_state, "actions": allowed}


__all__ = ["project_rotation_state"]
