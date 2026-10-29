"""Durable audit records for every credential action.

Why this module exists: credential actions (registration, selection,
promotion, rotation, revocation, quarantine, expiry) are exactly the
events an operator must be able to answer "who did what to which key, and
when" for. Every record captures the action, credential id and version,
provider, account, actor and a timestamp.

The one thing an audit record must NEVER contain is a secret value. This
is enforced twice:

- by construction — events are built from metadata fields only; and
- defensively — `AuditTrail.append` REFUSES `SecretValue` instances in
  any field, so a future caller that tries to smuggle a secret into the
  audit trail fails loudly instead of silently persisting it.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, List

from gateway.credentials.store import CredentialStore, SecretValue

# ---------------------------------------------------------------------------
# Canonical action names (audit vocabulary).
# ---------------------------------------------------------------------------

ACTION_REGISTERED = "registered"
ACTION_SELECTED = "selected"
ACTION_PROMOTED = "promoted"
ACTION_DISABLED = "disabled"
ACTION_ROTATED = "rotated"
ACTION_ROTATE_FAILED = "rotate_failed"
ACTION_REVOKED = "revoked"
ACTION_QUARANTINED = "quarantined"
ACTION_EXPIRED = "expired"
ACTION_PURGED = "purged"

#: Detail strings are provider/actor-controlled text; keep them bounded so
#: a chatty provider adapter cannot bloat the durable audit table.
MAX_DETAIL_LENGTH = 512


@dataclass(frozen=True)
class AuditEvent:
    """One credential action. Metadata only — never a secret value."""

    ts: float
    action: str
    credential_id: str
    version: int | None
    provider: str
    account: str
    actor: str
    detail: str

    def as_dict(self) -> Dict[str, object]:
        return {
            "ts": self.ts,
            "action": self.action,
            "credential_id": self.credential_id,
            "version": self.version,
            "provider": self.provider,
            "account": self.account,
            "actor": self.actor,
            "detail": self.detail,
        }


def _sanitize_detail(detail: str) -> str:
    detail = str(detail)
    if len(detail) > MAX_DETAIL_LENGTH:
        detail = detail[:MAX_DETAIL_LENGTH] + "…"
    return detail


def _check_field(name: str, value: object) -> None:
    """Refuse secret material (and other non-metadata types) in audit fields.

    `SecretValue` is rejected explicitly — not coerced — so a programming
    error surfaces immediately instead of persisting (a marker for) a
    secret where it does not belong. The check runs BEFORE any string
    coercion, so a SecretValue can never be laundered into "[redacted]".
    """
    if isinstance(value, SecretValue):
        raise TypeError(
            f"audit field {name!r} must never carry secret material "
            "(got a SecretValue); pass metadata such as the fingerprint "
            "instead"
        )
    if value is not None and not isinstance(value, (str, int, float, bool)):
        raise TypeError(
            f"audit field {name!r} must be a metadata scalar, "
            f"got {type(value).__name__}"
        )


class AuditTrail:
    """Appends credential audit events to the durable store and reads them
    back. The trail is append-only: there is no update or delete API."""

    def __init__(self, store: CredentialStore) -> None:
        self._store = store

    def append(
        self,
        *,
        ts: float,
        action: str,
        credential_id: str = "",
        version: int | None = None,
        provider: str = "",
        account: str = "",
        actor: str = "",
        detail: str = "",
    ) -> AuditEvent:
        for name, value in (
            ("action", action),
            ("credential_id", credential_id),
            ("version", version),
            ("provider", provider),
            ("account", account),
            ("actor", actor),
            ("detail", detail),
        ):
            _check_field(name, value)
        event = AuditEvent(
            ts=ts,
            action=action,
            credential_id=credential_id,
            version=version,
            provider=provider,
            account=account,
            actor=actor,
            detail=_sanitize_detail(detail),
        )
        self._store.append_audit(event.as_dict())
        return event

    def read(self, limit: int = 200) -> List[Dict[str, object]]:
        """Return the most recent `limit` events, oldest first."""
        if limit <= 0:
            return []
        return list(self._store.read_audit(limit))
