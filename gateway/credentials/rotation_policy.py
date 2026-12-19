"""Validated, immutable provider/account credential rotation policies."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping


@dataclass(frozen=True)
class RotationPolicy:
    max_age_seconds: int | None = None
    renew_before_expiry_seconds: int = 0
    validation_timeout_seconds: float = 10.0
    drain_timeout_seconds: float = 30.0
    require_validation: bool = False
    require_provider_revocation: bool = False
    retired_secret_retention_seconds: int = 0
    auto_create: bool = False

    @classmethod
    def from_mapping(cls, raw: Mapping[str, Any] | None) -> "RotationPolicy":
        values = dict(raw or {})
        allowed = {
            "max_age_seconds", "renew_before_expiry_seconds",
            "validation_timeout_seconds", "drain_timeout_seconds",
            "require_validation", "require_provider_revocation",
            "retired_secret_retention_seconds", "auto_create",
        }
        unknown = set(values) - allowed
        if unknown:
            raise ValueError("unknown rotation policy fields: " + ", ".join(sorted(unknown)))
        policy = cls(**values)
        policy.validate()
        return policy

    def validate(self) -> None:
        if self.max_age_seconds is not None and (
                isinstance(self.max_age_seconds, bool)
                or not isinstance(self.max_age_seconds, int)
                or self.max_age_seconds <= 0):
            raise ValueError("rotation max_age_seconds must be positive")
        if (isinstance(self.renew_before_expiry_seconds, bool)
                or not isinstance(self.renew_before_expiry_seconds, int)
                or self.renew_before_expiry_seconds < 0):
            raise ValueError("rotation renew_before_expiry_seconds must be non-negative")
        if (self.max_age_seconds is None and self.renew_before_expiry_seconds
                or self.max_age_seconds is not None
                and self.renew_before_expiry_seconds >= self.max_age_seconds):
            raise ValueError("rotation renew-before must be less than maximum age")
        for name, value, maximum in (
            ("validation_timeout_seconds", self.validation_timeout_seconds, 60.0),
            ("drain_timeout_seconds", self.drain_timeout_seconds, 300.0),
        ):
            if (isinstance(value, bool) or not isinstance(value, (int, float))
                    or value < 0 or value > maximum):
                raise ValueError(f"rotation {name} must be between 0 and {maximum}")
        if (isinstance(self.retired_secret_retention_seconds, bool)
                or not isinstance(self.retired_secret_retention_seconds, int)
                or self.retired_secret_retention_seconds < 0):
            raise ValueError("rotation retired secret retention must be non-negative")
        for name in ("require_validation", "require_provider_revocation", "auto_create"):
            if not isinstance(getattr(self, name), bool):
                raise ValueError(f"rotation {name} must be boolean")


def rotation_policy_for(config: Any, provider: str, account: str) -> RotationPolicy:
    """Resolve exact provider/account policy, then provider, then default."""
    policies = getattr(config, "credential_rotation_policies", {}) or {}
    raw = policies.get(f"{provider}/{account}")
    if raw is None:
        raw = policies.get(f"{provider}/*")
    if raw is None:
        raw = policies.get("default", {})
    return RotationPolicy.from_mapping(raw)
