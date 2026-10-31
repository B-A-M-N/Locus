"""Typed router rejection details and reason codes."""

from __future__ import annotations

from dataclasses import dataclass


REJECT_PERMISSION = "permission"
REJECT_CAPABILITY = "capability"
REJECT_CONTEXT = "context_window"
REJECT_BUDGET = "budget"
REJECT_HEALTH = "health"


@dataclass(frozen=True)
class Rejection:
    """One rejected candidate and why."""

    model_id: str
    provider: str
    account: str
    reason: str
    detail: str

    def as_dict(self) -> dict:
        return {
            "model_id": self.model_id,
            "provider": self.provider,
            "account": self.account,
            "reason": self.reason,
            "detail": self.detail,
        }
