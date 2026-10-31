"""Credential binding values and typed local resolution failures."""
from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from gateway.credentials.manager import CredentialLease


@dataclass(frozen=True)
class CredentialBinding:
    """Resolved upstream credential for one logical request.

    ``mode`` is ``"managed"`` (a leased store credential — the normal
    managed path, released exactly once by scope cleanup), ``"env"``
    (the environment's own configured credential, explicitly bound —
    never another identity's key), or ``"passthrough"`` (the client's
    own credential is forwarded upstream; no lease exists). ``secret``
    is the value to send upstream; ``lease`` is None outside managed
    mode. ``credential_health_identity`` is the exact identity under
    which health pre-dispatch checks ran and provider-result updates
    must be recorded: the managed record's credential ID for managed
    mode, the selected environment-variable identity for env mode,
    and "" when no upstream identity exists (passthrough). It travels
    with the binding so the attempt loop never re-derives (or guesses)
    a different identity.
    """

    mode: str
    lease: "CredentialLease | None"
    secret: str
    credential_health_identity: str = ""


class ManagedCredentialUnavailable(Exception):
    """No managed credential for an environment that forbids passthrough.

    A managed-only environment must fail closed (never substitute another
    identity's key, never silently downgrade to client passthrough).
    """

    status = 500
    code = "credential_unavailable"

