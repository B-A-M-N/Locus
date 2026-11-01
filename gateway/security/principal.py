"""The authenticated client identity (`Principal`) and its attached metadata.

Why this module exists: before the security-principal split, admission,
fairness, quotas and audit logging each re-derived "who is calling" from
ad-hoc strings.  A `Principal` is the single immutable fact object for one
logical request: stable identity, credential, permissions, quotas and audit
counters.  It is frozen and hashable so it can be used as a dict key and so
its content cannot be mutated after admission.

`PrincipalQuota` and `PrincipalAudit` intentionally use `@dataclass(eq=False)`
so they retain the default `object.__hash__`; combined with the frozen
`Principal`, `hash(principal)` works.

NOTE: `gateway/config.py` validates operator-supplied quota names against
`QUOTA_KEYS` WITHOUT importing this module (config.py must stay free of any
gateway.security dependency), so the two lists must stay identical.  If you
change this list, change it there too.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Dict, Mapping, Tuple

if TYPE_CHECKING:  # pragma: no cover - import only needed for type checkers
    from gateway.security.authorization import PermissionSet

#: Canonical quota keys (see note above about gateway/config.py).
QUOTA_KEYS: Tuple[str, ...] = (
    "max_concurrent_requests",
    "max_requests_per_minute",
    "max_daily_spend_usd",
    "max_monthly_spend_usd",
    "max_input_tokens_per_day",
    "max_input_tokens_per_request",
)

#: Quota keys that must be whole numbers.
INTEGER_QUOTA_KEYS: Tuple[str, ...] = (
    "max_concurrent_requests",
    "max_requests_per_minute",
    "max_input_tokens_per_day",
    "max_input_tokens_per_request",
)


@dataclass(eq=False)
class PrincipalQuota:
    """Per-principal consumption limits. Zero/0.0 means unlimited."""

    max_concurrent_requests: int = 0
    max_requests_per_minute: int = 0
    max_daily_spend_usd: float = 0.0
    max_monthly_spend_usd: float = 0.0
    max_input_tokens_per_day: int = 0
    max_input_tokens_per_request: int = 0

    @classmethod
    def from_mapping(cls, raw: Mapping[str, Any]) -> "PrincipalQuota":
        """Build a quota from operator config, coercing and validating values.

        Unknown keys are ignored (forward compatibility); integer-typed keys
        are coerced to int, spend keys to float; negative values raise
        ValueError because a negative limit is a config bug, not "unlimited".
        """
        kwargs: Dict[str, Any] = {}
        for key in QUOTA_KEYS:
            if key not in raw:
                continue
            value = raw[key]
            if key in INTEGER_QUOTA_KEYS:
                value = int(value)
            else:
                value = float(value)
            if value < 0:
                raise ValueError(f"quota {key!r} must be non-negative, got {value}")
            kwargs[key] = value
        return cls(**kwargs)

    def as_dict(self) -> Dict[str, Any]:
        """Return the canonical quota keys with their values (for audit logs)."""
        return {
            "max_concurrent_requests": self.max_concurrent_requests,
            "max_requests_per_minute": self.max_requests_per_minute,
            "max_daily_spend_usd": self.max_daily_spend_usd,
            "max_monthly_spend_usd": self.max_monthly_spend_usd,
            "max_input_tokens_per_day": self.max_input_tokens_per_day,
            "max_input_tokens_per_request": self.max_input_tokens_per_request,
        }

    def unlimited(self) -> bool:
        """True when every limit is zero (no quota enforcement applies)."""
        return all(value == 0 for value in self.as_dict().values())


@dataclass(eq=False)
class PrincipalAudit:
    """Mutable audit metadata carried by a principal's registry entry."""

    credential_id: str = ""
    identity_mode: str = "cooperative"
    authenticated: bool = False
    first_seen: float = 0.0
    last_seen: float = 0.0
    request_count: int = 0
    source: str = ""


@dataclass(frozen=True)
class Principal:
    """The authenticated client identity for one logical request.

    Frozen and hashable: admission code may key maps by principal and must
    not be able to mutate an identity after a decision was made on it.
    """

    identity: str
    credential_id: str
    identity_mode: str
    authenticated: bool
    permissions: "PermissionSet"  # from gateway.security.authorization
    quotas: PrincipalQuota
    audit: PrincipalAudit

    @property
    def name(self) -> str:
        """Stable identity used for admission, fairness and logging."""
        return self.identity
