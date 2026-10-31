"""Lifecycle state vocabulary and immutable transition records."""
from __future__ import annotations

import enum
from dataclasses import dataclass
from typing import Optional

from gateway.transport import OutcomeEvidence


class LifecycleError(Exception):
    """Base class for all request-lifecycle violations."""


class IllegalTransition(LifecycleError):
    """A state move that the legal-transition table forbids."""


class TerminalAlreadyRecorded(IllegalTransition):
    """The terminal outcome was already recorded exactly once; it stands."""


class SelectionPinned(LifecycleError):
    """Route/credential selection is pinned; the change was refused."""


class ReplayBlocked(LifecycleError):
    """A new physical attempt was refused because client-visible output was
    already committed (no automatic replay after committed output)."""


@enum.unique
class RequestState(enum.Enum):
    RECEIVED = "received"
    AUTHORIZED = "authorized"
    ROUTED = "routed"
    QUEUED = "queued"
    ADMITTED = "admitted"
    DISPATCHED = "dispatched"
    RESPONSE_STARTED = "response_started"
    COMPLETED = "completed"
    REJECTED = "rejected"
    CANCELLED = "cancelled"
    FAILED = "failed"
    UNCERTAIN = "uncertain"

    @property
    def is_terminal(self) -> bool:
        return self in _TERMINAL_STATES


_TERMINAL_STATES = frozenset(
    {
        RequestState.COMPLETED,
        RequestState.REJECTED,
        RequestState.CANCELLED,
        RequestState.FAILED,
        RequestState.UNCERTAIN,
    }
)

LEGAL_TRANSITIONS: dict[RequestState, frozenset[RequestState]] = {
    RequestState.RECEIVED: frozenset(
        {RequestState.AUTHORIZED, RequestState.REJECTED, RequestState.CANCELLED}
    ),
    RequestState.AUTHORIZED: frozenset(
        {RequestState.ROUTED, RequestState.REJECTED, RequestState.CANCELLED}
    ),
    RequestState.ROUTED: frozenset(
        {RequestState.QUEUED, RequestState.REJECTED, RequestState.CANCELLED}
    ),
    RequestState.QUEUED: frozenset(
        {RequestState.ADMITTED, RequestState.REJECTED, RequestState.CANCELLED}
    ),
    RequestState.ADMITTED: frozenset(
        {RequestState.DISPATCHED, RequestState.CANCELLED}
    ),
    RequestState.DISPATCHED: frozenset(
        {
            RequestState.RESPONSE_STARTED,
            RequestState.FAILED,
            RequestState.CANCELLED,
            RequestState.UNCERTAIN,
            # Direct re-admit parity: after a retryable failure the
            # coordinator releases the physical ticket and re-enters
            # admission before the next dispatch. QUEUED here is the
            # observable admission-wait event; abandonment leaves via
            # QUEUED -> REJECTED (already legal), or straight from
            # DISPATCHED when the retry budget is already exhausted
            # before any wait begins.
            RequestState.QUEUED,
            RequestState.REJECTED,
        }
    ),
    RequestState.RESPONSE_STARTED: frozenset(
        {
            RequestState.COMPLETED,
            RequestState.FAILED,
            RequestState.CANCELLED,
            RequestState.UNCERTAIN,
        }
    ),
    RequestState.COMPLETED: frozenset(),
    RequestState.REJECTED: frozenset(),
    RequestState.CANCELLED: frozenset(),
    RequestState.FAILED: frozenset(),
    RequestState.UNCERTAIN: frozenset(),
}


RequestState.legal_transitions = LEGAL_TRANSITIONS  # type: ignore[attr-defined]


ExecutionOutcome = OutcomeEvidence

@dataclass
class PhysicalAttempt:
    """Record of one physical try under a logical request."""

    number: int
    from_state: RequestState
    route: str
    credential_id: str
    credential_version: str
    started_at: float
    replay: bool = False
    ended_at: Optional[float] = None
    outcome_category: Optional[str] = None
    status: Optional[int] = None
    execution_outcome: ExecutionOutcome = ExecutionOutcome.NOT_SENT
    cancelled: bool = False

    @property
    def open(self) -> bool:
        return self.ended_at is None and not self.cancelled


@dataclass
class TransitionRecord:
    timestamp: float
    from_state: RequestState
    to_state: RequestState
    reason: str


@dataclass
class RetryDecision:
    """Outcome of the retry-safety policy. Never a bare bool."""

    RETRY_ALLOWED = "retry_allowed"
    RETRY_REFUSED = "retry_refused"
    UNCERTAIN_OUTCOME = "uncertain_outcome"

    action: str
    reason: str

    @property
    def allowed(self) -> bool:
        return self.action == RetryDecision.RETRY_ALLOWED

    def __bool__(self) -> bool:  # refuses to masquerade as a bare bool
        raise TypeError(
            "RetryDecision is not a bool; inspect .action and .reason"
        )

