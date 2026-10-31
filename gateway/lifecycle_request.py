"""Thread-safe owner of one logical request and its physical attempts."""
from __future__ import annotations

import itertools
import threading
import time
from typing import Iterator, Optional

from gateway.lifecycle_retry import retryable_failure
from gateway.lifecycle_types import (
    ExecutionOutcome, IllegalTransition, LEGAL_TRANSITIONS,
    PhysicalAttempt, ReplayBlocked, RequestState, RetryDecision,
    SelectionPinned, TerminalAlreadyRecorded, TransitionRecord,
)


class LogicalRequest:
    """The single owner of logical-request transitions.

    Invariants enforced here (thread-safe under ``self._lock``):

    - every state move goes through ``transition()`` and is checked against
      ``LEGAL_TRANSITIONS``;
    - the terminal outcome is recorded EXACTLY ONCE: once a terminal state is
      reached, any further transition (including a second terminal one) raises;
    - route/credential selection is PINNED from the ROUTED state onward and
      changes only through ``authorize_fallback()``;
    - once ``output_committed`` is True, ``begin_attempt()`` refuses a new
      physical attempt unless the caller passes ``replay_authorized=True``,
      in which case the attempt is flagged as a replay;
    - cancellation is idempotent-safe: after a terminal outcome is recorded,
      ``cancel()`` only sets ``cancellation_requested`` and never rewrites the
      recorded terminal outcome.
    """

    def __init__(
        self,
        request_id: Optional[str] = None,
        clock: "Optional[Iterator[float]]" = None,
    ) -> None:
        self.request_id = request_id or self._generate_id()
        self._lock = threading.RLock()
        self._clock = clock if clock is not None else time.time
        self._state = RequestState.RECEIVED
        self._attempts: list[PhysicalAttempt] = []
        self._output_committed = False
        self._execution_outcome = ExecutionOutcome.NOT_SENT
        self._terminal_state: Optional[RequestState] = None
        self._cancellation_requested = False
        self._route: Optional[str] = None
        self._credential_id: Optional[str] = None
        self._credential_version: Optional[str] = None
        self._history: list[TransitionRecord] = []

    # -- helpers ------------------------------------------------------------

    _id_counter = itertools.count(1)

    @classmethod
    def _generate_id(cls) -> str:
        return f"lreq-{next(cls._id_counter)}"

    def _now(self) -> float:
        clock = self._clock
        try:
            return float(clock())
        except TypeError:
            return float(clock)

    # -- observation ---------------------------------------------------------

    @property
    def state(self) -> RequestState:
        with self._lock:
            return self._state

    @property
    def attempts(self) -> "tuple[PhysicalAttempt, ...]":
        with self._lock:
            return tuple(self._attempts)

    @property
    def output_committed(self) -> bool:
        with self._lock:
            return self._output_committed

    @property
    def execution_outcome(self) -> ExecutionOutcome:
        with self._lock:
            return self._execution_outcome

    @property
    def terminal_state(self) -> Optional[RequestState]:
        with self._lock:
            return self._terminal_state

    @property
    def terminal_recorded(self) -> bool:
        with self._lock:
            return self._terminal_state is not None

    @property
    def cancellation_requested(self) -> bool:
        with self._lock:
            return self._cancellation_requested

    @property
    def route(self) -> Optional[str]:
        with self._lock:
            return self._route

    @property
    def credential_id(self) -> Optional[str]:
        with self._lock:
            return self._credential_id

    @property
    def credential_version(self) -> Optional[str]:
        with self._lock:
            return self._credential_version

    @property
    def history(self) -> "tuple[TransitionRecord, ...]":
        with self._lock:
            return tuple(self._history)

    # -- transitions ----------------------------------------------------------

    def transition(self, new_state: RequestState, reason: str = "") -> RequestState:
        with self._lock:
            if not isinstance(new_state, RequestState):
                raise IllegalTransition(f"not a RequestState: {new_state!r}")
            if self._terminal_state is not None:
                raise TerminalAlreadyRecorded(
                    f"terminal outcome {self._terminal_state.name} already recorded; "
                    f"refusing {self._state.name} -> {new_state.name}"
                )
            allowed = LEGAL_TRANSITIONS[self._state]
            if new_state not in allowed:
                raise IllegalTransition(
                    f"illegal transition {self._state.name} -> {new_state.name}"
                )
            record = TransitionRecord(self._now(), self._state, new_state, reason)
            self._history.append(record)
            self._state = new_state
            if new_state.is_terminal:
                # Exactly-once terminal recording happens under the same lock
                # hold as the state assignment, so concurrent terminalizers
                # cannot both win.
                self._terminal_state = new_state
            return new_state

    # -- pinned selection ------------------------------------------------------

    def pin_selection(
        self, route: str, credential_id: str, credential_version: str
    ) -> None:
        with self._lock:
            if self._route is not None:
                raise SelectionPinned(
                    f"selection already pinned to route={self._route!r} "
                    f"credential={self._credential_id!r}@{self._credential_version!r}"
                )
            self._route = route
            self._credential_id = credential_id
            self._credential_version = credential_version

    def authorize_fallback(
        self, route: str, credential_id: str, credential_version: str, reason: str
    ) -> None:
        """Explicitly authorized fallback: the ONLY way to change the pin."""
        if not reason:
            raise SelectionPinned("fallback requires an explicit reason")
        with self._lock:
            if self._terminal_state is not None:
                raise TerminalAlreadyRecorded(
                    f"terminal outcome {self._terminal_state.name} already recorded; "
                    "fallback refused"
                )
            old = (self._route, self._credential_id, self._credential_version)
            self._route = route
            self._credential_id = credential_id
            self._credential_version = credential_version
            self._history.append(
                TransitionRecord(
                    self._now(),
                    self._state,
                    self._state,
                    f"authorized-fallback {old!r} -> "
                    f"{(route, credential_id, credential_version)!r}: {reason}",
                )
            )

    # -- physical attempts ------------------------------------------------------

    def begin_attempt(
        self,
        replay: bool = False,
        replay_authorized: bool = False,
    ) -> PhysicalAttempt:
        with self._lock:
            if self._terminal_state is not None:
                raise TerminalAlreadyRecorded(
                    f"terminal outcome {self._terminal_state.name} already recorded; "
                    "no further attempts"
                )
            if self._output_committed:
                if not replay_authorized:
                    raise ReplayBlocked(
                        "client-visible output already committed; automatic replay refused"
                    )
                replay = True
            if self._route is None:
                raise SelectionPinned("route/credential selection is not pinned yet")
            if self._state is RequestState.ADMITTED:
                # The first (and only state-level) dispatch: physical retries
                # reuse the same DISPATCHED logical state.
                self.transition(RequestState.DISPATCHED, "begin attempt")
            elif self._state not in (
                RequestState.DISPATCHED, RequestState.RESPONSE_STARTED
            ) or (
                self._state is RequestState.RESPONSE_STARTED
                and not (self._output_committed and replay_authorized)
            ):
                raise IllegalTransition(
                    f"cannot begin an attempt from state {self._state.name}"
                )
            attempt = PhysicalAttempt(
                number=len(self._attempts) + 1,
                from_state=self._state,
                route=self._route,
                credential_id=self._credential_id or "",
                credential_version=self._credential_version or "",
                started_at=self._now(),
                replay=replay,
            )
            self._attempts.append(attempt)
            return attempt

    def complete_attempt(
        self,
        attempt: PhysicalAttempt,
        status: Optional[int] = None,
        outcome_category: Optional[str] = None,
        execution_outcome: ExecutionOutcome = ExecutionOutcome.EXECUTED,
    ) -> None:
        with self._lock:
            if attempt.cancelled:
                return
            attempt.ended_at = self._now()
            attempt.status = status
            attempt.outcome_category = outcome_category
            attempt.execution_outcome = execution_outcome
            if execution_outcome is not ExecutionOutcome.NOT_SENT:
                self._execution_outcome = execution_outcome

    def commit_output(self, reason: str = "") -> None:
        """Client-visible output has been sent to the wire; replay is now off."""
        with self._lock:
            if self._terminal_state is not None:
                raise TerminalAlreadyRecorded(
                    f"terminal outcome {self._terminal_state.name} already recorded"
                )
            self._output_committed = True
            self._history.append(
                TransitionRecord(self._now(), self._state, self._state,
                                 f"output-committed {reason}".strip())
            )

    # -- cancellation -----------------------------------------------------------

    def cancel(self, reason: str = "") -> bool:
        """Cancel this request and any in-flight attempt.

        Idempotent-safe rule: if a terminal outcome was ALREADY recorded, this
        only sets ``cancellation_requested`` (observable) and returns False --
        the recorded terminal outcome is never rewritten. Otherwise the request
        transitions to CANCELLED, in-flight attempts are marked cancelled, and
        True is returned.
        """
        with self._lock:
            self._cancellation_requested = True
            if self._terminal_state is not None:
                return False
            for attempt in self._attempts:
                if attempt.open:
                    attempt.cancelled = True
                    attempt.ended_at = self._now()
            if self._state is RequestState.CANCELLED:
                return False
            self.transition(RequestState.CANCELLED, reason or "cancelled")
            return True

    # -- uncertain-outcome path ---------------------------------------------------

    def mark_transport_unknown(self, attempt: PhysicalAttempt, reason: str = "") -> None:
        """The transport failed AFTER the request was sent but BEFORE the
        outcome was observed: the execution outcome is UNKNOWN and the logical
        request terminates UNCERTAIN rather than being replayed."""
        with self._lock:
            attempt.execution_outcome = ExecutionOutcome.UNKNOWN
            attempt.ended_at = attempt.ended_at if attempt.ended_at is not None else self._now()
            attempt.outcome_category = attempt.outcome_category or "transport"
            self._execution_outcome = ExecutionOutcome.UNKNOWN
            self.transition(
                RequestState.UNCERTAIN,
                reason or "transport failure after send; outcome unobserved",
            )

    # -- retry-safety policy --------------------------------------------------------

    def evaluate_retry(
        self,
        attempt: PhysicalAttempt,
        status: Optional[int] = None,
        category: Optional[str] = None,
        *,
        idempotent: bool = True,
        provider_supports_retry: bool = True,
        policy: str = "default",
        max_attempts: int = 3,
        retry_unknown: bool = False,
    ) -> RetryDecision:
        """Provider-aware retry-safety decision for one failed attempt.

        Considers, in order: what is KNOWN about the attempt (UNKNOWN outcome is
        never treated as definitely unexecuted), whether output was committed,
        request lifecycle state, operation semantics (idempotency + request
        policy), provider support, the attempt budget, and finally the existing
        transient-failure classification (``retryable_failure``).

        ``retry_unknown`` reproduces the pre-v2 gateway behavior for
        UNKNOWN outcomes (retry per the normal transient policy instead
        of terminating UNCERTAIN). It exists only for the legacy
        execution contract; new callers must leave it False so an
        unobserved dispatch is never replayed.
        """
        status = attempt.status if status is None else status
        category = attempt.outcome_category if category is None else category
        outcome = attempt.execution_outcome
        with self._lock:
            state = self._state
            committed = self._output_committed
            attempts_so_far = len(self._attempts)

        if outcome is ExecutionOutcome.UNKNOWN and (
                not retry_unknown or not idempotent):
            return RetryDecision(
                RetryDecision.UNCERTAIN_OUTCOME,
                "execution outcome unknown: must not be treated as unexecuted; "
                "the request must terminate UNCERTAIN rather than replay",
            )
        if committed:
            return RetryDecision(
                RetryDecision.RETRY_REFUSED,
                "client-visible output already committed; replay would "
                "duplicate a response the client has seen",
            )
        if state.is_terminal:
            return RetryDecision(
                RetryDecision.RETRY_REFUSED,
                f"logical request already terminal ({state.name})",
            )
        proven_not_executed = outcome in (
            ExecutionOutcome.NOT_SENT, ExecutionOutcome.NOT_EXECUTED)
        if not idempotent and not proven_not_executed:
            return RetryDecision(
                RetryDecision.RETRY_REFUSED,
                "operation semantics: non-idempotent operations may only "
                "retry when this attempt is proven not to have executed",
            )
        if policy == "never":
            return RetryDecision(
                RetryDecision.RETRY_REFUSED,
                "request policy forbids retries",
            )
        if policy == "idempotent-only" and not idempotent:
            return RetryDecision(
                RetryDecision.RETRY_REFUSED,
                "request policy allows retries only for idempotent operations",
            )
        if not provider_supports_retry:
            return RetryDecision(
                RetryDecision.RETRY_REFUSED,
                "provider/adapter does not declare retry support",
            )
        if attempts_so_far >= max_attempts:
            return RetryDecision(
                RetryDecision.RETRY_REFUSED,
                f"attempt budget exhausted ({attempts_so_far}/{max_attempts})",
            )
        if not retryable_failure(int(status or 0), category or ""):
            return RetryDecision(
                RetryDecision.RETRY_REFUSED,
                f"failure is not transient per existing policy "
                f"(status={status!r}, category={category!r})",
            )
        return RetryDecision(
            RetryDecision.RETRY_ALLOWED,
            f"transient failure (status={status!r}, category={category!r}) with "
            "idempotent semantics, provider retry support and remaining budget",
        )

