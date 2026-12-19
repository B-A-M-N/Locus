"""Typed, content-free outcomes for required generation effects."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Optional


_VALID_STATUSES = frozenset({
    "pending", "applied", "failed", "not_required",
})


@dataclass(frozen=True)
class PublicationEffectResult:
    """One bounded effect outcome suitable for operator status projection."""

    effect: str
    status: str
    failure_code: Optional[str] = None

    def __post_init__(self) -> None:
        if not self.effect or len(self.effect) > 64 or not self.effect.isidentifier():
            raise ValueError("invalid publication effect identifier")
        if self.status not in _VALID_STATUSES:
            raise ValueError("invalid publication effect status")
        if self.status == "failed":
            if (not isinstance(self.failure_code, str)
                    or not self.failure_code.isidentifier()
                    or len(self.failure_code) > 64):
                raise ValueError("failed effects require a bounded failure code")
        elif self.failure_code is not None:
            raise ValueError("only failed effects may carry a failure code")

    def as_dict(self) -> dict[str, str | None]:
        return {
            "effect": self.effect,
            "status": self.status,
            "failure_code": self.failure_code,
        }


def publication_status_projection(
        generation: int, failures: tuple[str, ...],
        outcomes: tuple[PublicationEffectResult, ...]) -> dict:
    """Build the shared authenticated/readiness publication projection."""
    failed_effects = [
        value for value in failures
        if isinstance(value, str) and value.isidentifier() and len(value) <= 64
    ]
    effect_rows = [outcome.as_dict() for outcome in outcomes
                   if isinstance(outcome, PublicationEffectResult)]
    return {
        "generation": int(generation or 0),
        "ready": not bool(failed_effects),
        "failed_effects": failed_effects,
        "effects": effect_rows,
    }
