"""Typed admission tickets and reservation decisions."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Optional

@dataclass(frozen=True)
class AdmissionDecision:
    """Atomic outcome of one admission attempt.

    The decision and its reason are computed under the same lock that
    evaluates capacity, so a caller never reconstructs a
    request-specific reason by reading a shared last-error field that
    another thread may have overwritten. ``reservation`` is set on
    success; ``rejection_reason`` (and its ``rejection_scope``) on
    refusal.
    """

    reservation: Optional["SharedReservation"] = None
    rejection_scope: str = ""
    rejection_reason: str = ""


class SharedReservation:
    """One exactly-once hierarchical reservation ticket.

    Carries the bounded keys of every level it reserved. ``_released`` is the
    once-only guard read by :meth:`SharedAdmissionBudget.release`; it lives on
    the ticket so it is collected with it rather than accumulating in the
    budget.
    """

    __slots__ = ("client_key", "provider_key", "account_key", "model_key",
                 "credential_key", "_released", "is_background")

    def __init__(self, client_key: str, provider_key: str, model_key: str,
                 account_key: str = "", credential_key: str = "",
                 is_background: bool = False):
        self.client_key = client_key
        self.provider_key = provider_key
        self.account_key = account_key
        self.model_key = model_key
        self.credential_key = credential_key
        self.is_background = is_background
        self._released = False

    def __repr__(self) -> str:  # pragma: no cover - diagnostics only
        return (
            f"SharedReservation(client={self.client_key!r}, "
            f"provider={self.provider_key!r}, "
            f"account={self.account_key!r}, "
            f"model={self.model_key!r}, released={self._released})"
        )


class LogicalRequestTicket:
    """One logical client request, distinguishable from its physical attempts.

    ``attempts`` counts physical provider attempts recorded against this
    logical request via
    :meth:`SharedAdmissionBudget.record_physical_attempt`; the logical request
    itself is a single quota unit.
    """

    __slots__ = ("client_key", "provider_key", "model_key", "attempts", "closed")

    def __init__(self, client_key: str, provider_key: str, model_key: str):
        self.client_key = client_key
        self.provider_key = provider_key
        self.model_key = model_key
        self.attempts = 0
        self.closed = False

