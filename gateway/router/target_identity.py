"""Canonical identity for a pinned executable provider target."""
from __future__ import annotations

import json
from dataclasses import dataclass

from gateway.routing import canonical_model_id


@dataclass(frozen=True)
class TargetIdentity:
    provider: str = ""
    account: str = ""
    environment: str = ""
    model: str = ""
    endpoint: str = ""


class TargetIdentityMismatch(ValueError):
    """An explicitly supplied identity conflicts with a pinned target."""


def serialize_target_identity(identity: TargetIdentity) -> str:
    """Serialize a pinned executable identity without delimiter ambiguity.

    Keep the full values here: this is an internal identity key, not a log
    projection. Log fields must be bounded separately at their output edge.
    """
    fields = [
        str(identity.provider or "").strip(),
        str(identity.account or "").strip(),
        str(identity.environment or "").strip(),
        str(identity.model or "").strip(),
        str(identity.endpoint or "").strip(),
    ]
    # Preserve byte-for-byte keys for the historical common case. Upgrade
    # only identities the delimiter format cannot represent without loss.
    if all(":" not in part and len(part) <= 128 for part in fields):
        return ":".join(fields)
    payload = json.dumps(fields, ensure_ascii=False, separators=(",", ":"))
    return "ti1." + payload


def parse_target_identity(value: str) -> TargetIdentity:
    raw = str(value or "").strip()
    if raw.startswith("ti1."):
        payload = raw[4:]
        if not payload:
            raise ValueError("invalid_target_identity")
        try:
            decoded = json.loads(payload)
        except (TypeError, ValueError, json.JSONDecodeError) as exc:
            raise ValueError("invalid_target_identity") from exc
        if (not isinstance(decoded, list) or len(decoded) != 5
                or any(not isinstance(part, str) for part in decoded)):
            raise ValueError("invalid_target_identity")
        return TargetIdentity(*decoded)

    # Compatibility for old, unambiguous five-field keys. A legacy key with
    # extra separators cannot be parsed safely and must not be guessed.
    parts = raw.split(":")
    if len(parts) == 4:
        parts.append("")
    if len(parts) != 5 or raw.count(":") > 4:
        raise ValueError("invalid_target_identity")
    return TargetIdentity(*parts)


def validate_pinned_target(
    target_key: str,
    *,
    provider: str = "",
    account: str = "",
    model: str = "",
    endpoint: str = "",
) -> TargetIdentity:
    pinned = parse_target_identity(target_key)
    comparisons = (
        ("provider", provider, pinned.provider),
        ("account", account, pinned.account),
        ("endpoint", endpoint, pinned.endpoint),
    )
    for name, supplied, expected in comparisons:
        if supplied and str(supplied).strip() != expected:
            raise TargetIdentityMismatch(f"target_identity_mismatch:{name}")
    if model and canonical_model_id(model) != canonical_model_id(pinned.model):
        raise TargetIdentityMismatch("target_identity_mismatch:model")
    return pinned
