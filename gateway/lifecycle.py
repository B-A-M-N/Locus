"""Request-lifecycle policy for the gateway.

Extracted byte-exact from ``GatewayHandler`` (``fi_gateway.py``) as the FIRST
slice of the RequestLifecycle boundary. This module owns the *pure retry-policy
decisions* a logical request makes between physical attempts: whether a failed
attempt is worth repeating, and how long to back off before the next one.

Design note (per the decomposition goal): the lifecycle must be the SINGLE
authority over request/attempt transitions. These helpers are pure functions of
their inputs -- they hold no state and grant NO independent retry, cancellation,
or completion authority. ``GatewayHandler._proxy()`` remains the sole orchestrator
that calls them; this extraction only relocates the policy, not the control flow.

Phase 4a adds the explicit request state machine on top of those pure helpers:

- ``RequestState``: the lifecycle states, with an enforced legal-transition
  table and five terminal states.
- ``LogicalRequest``: the SINGLE owner of logical-request transitions. A retry
  is a new *physical attempt* (``PhysicalAttempt``) under the SAME logical
  request -- it is not a new logical lifecycle.
- ``ExecutionOutcome`` / ``evaluate_retry``: provider-aware retry-safety. An
  UNKNOWN execution outcome is never treated as definitely unexecuted, and a
  request whose outcome is unknown terminates UNCERTAIN instead of replaying.
- Cancellation propagates to the in-flight attempt and is idempotent-safe: a
  cancel arriving after a terminal outcome was recorded sets
  ``cancellation_requested`` and never rewrites the recorded outcome.
"""
from __future__ import annotations

import enum
import itertools
import json
import random
import threading
import time
from dataclasses import dataclass, field
from typing import Iterator, Optional

from gateway.config import GatewayConfig
from gateway.routing import retry_after_seconds
from gateway.transport import OutcomeEvidence, _iter_bytes


def retryable_failure(status: int, category: str) -> bool:
    """
    Whether a failed attempt is worth repeating.

    ``edge_rejection`` is deliberately excluded. A WAF/CDN refusal is
    deterministic for this client, so an immediate retry only repeats the
    same blocked request -- and would keep an upstream circuit open against
    a provider that is actually healthy. The caller should fix its client
    identity rather than hammer the edge.

    ``route_disabled`` is likewise excluded: an administrative refusal
    is deterministic for this deployment, so retrying only repeats the
    same denied dispatch. The operator must re-enable the route first.

    ``credential_unavailable`` is likewise excluded: the bound
    credential is known-bad until requalified, so an immediate retry
    would repeat the same refused dispatch.
    """
    if category in {"edge_rejection", "upstream_redirect_rejected",
                    "route_disabled", "credential_unavailable"}:
        return False
    return status == 429 or category in {
        "provider_route_exhausted", "upstream_5xx", "timeout", "tls",
        "connection", "transport",
    }


def retry_delay(config: GatewayConfig, attempt: int, retry_after: "str | None") -> float:
    advertised = retry_after_seconds(retry_after)
    base = (
        advertised
        if advertised is not None
        else config.retry_base_seconds * (2 ** max(0, attempt))
    )
    base = min(config.retry_max_seconds, max(0.0, base))
    jitter = base * config.retry_jitter * (2 * random.random() - 1)
    return min(config.retry_max_seconds, max(0.0, base + jitter))


# ---------------------------------------------------------------------------
# Explicit request state machine
# ---------------------------------------------------------------------------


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

#: The enforced transition table. FAILED is terminal for the *logical* request:
#: a retry before exhaustion is a new physical attempt taken while the logical
#: request still sits in DISPATCHED (see ``LogicalRequest.begin_attempt``); once
#: the logical request itself is FAILED, no further work is allowed.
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


# ``ExecutionOutcome`` is the transport's evidence vocabulary, re-exported
# here so the lifecycle -- its sole consumer -- speaks the same language.
# One enum, one source of truth: the layer that observes the dispatch
# boundary (``gateway.transport``) owns the proof standard.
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


class LifecycleCoordinator:
    """Drives the logical-request state machine for one request.

    Owner: ``gateway.lifecycle``. The ``LogicalRequest`` state machine
    already lives here; what was still in the HTTP layer is the part that
    binds it to a real request: opening the logical request and pinning its
    selection, recording the terminal outcome exactly once, mapping a
    transport failure to its lifecycle verdict, and finalizing the UNCERTAIN
    case with a 504.

    It is a MIXIN: the host supplies the response writer and the request
    context. Keeping the surface explicit means this module never depends
    on the HTTP handler.

    Behaviour is preserved byte-for-byte from the previous in-handler
    implementation; this is a move, not a rewrite.
    """

    def _lifecycle_begin_logical(self, request_id, route, principal,
                                 credential_record):
        """Open the LogicalRequest and pin this request's route/credential.

        One LogicalRequest per logical client request; begin_attempt() runs
        per physical attempt inside the retry loop. Failures here are fatal
        configuration bugs (a pinned route always exists once _select_route
        succeeded), so they surface instead of being swallowed.
        """
        logical = LogicalRequest(request_id=request_id)
        route_context = self.active_route or route
        credential_id = getattr(credential_record, "credential_id", "") or ""
        credential_version = str(
            getattr(credential_record, "version", "") or "")
        logical.transition(RequestState.AUTHORIZED, "principal authorized")
        logical.transition(RequestState.ROUTED, route_context.environment)
        logical.pin_selection(
            route_context.environment, credential_id, credential_version
        )
        logical.transition(RequestState.QUEUED, "admitted")
        logical.transition(RequestState.ADMITTED, "admission granted")
        return logical


    def _lifecycle_record_terminal(self, logical, log_entry,
                                   client_disconnected, started):
        """Record the logical request's terminal outcome exactly once.

        Every path (success, failure, disconnect, uncertain) lands here from
        the _proxy finally block. The lifecycle refuses a second terminal
        transition, so double-recording is impossible by construction.
        """
        try:
            if client_disconnected:
                logical.cancel("client disconnected")
            elif logical.terminal_recorded:
                return  # e.g. mark_transport_unknown already finalized
            elif log_entry.final_gateway_outcome == "success":
                logical.transition(RequestState.COMPLETED, "response completed")
            else:
                logical.transition(RequestState.FAILED,
                                   log_entry.final_gateway_outcome or "failed")
        except Exception:
            # Lifecycle bookkeeping must never break the response path.
            pass


    def _lifecycle_transport_outcome(self, logical, attempt_log):
        """Map a transport failure (resp_status == 0) to its lifecycle verdict.

        Returns (execution_outcome, uncertain) for THIS attempt:
        - NOT_SENT: the request never reached the upstream (connect/DNS) —
          a retry is safe and is decided by evaluate_retry as today;
        - UNKNOWN: the request was sent but the outcome was never observed —
          the logical request terminates UNCERTAIN and is NOT replayed.
        """
        phase = getattr(self, "_forward_outcome_phase", "")
        if phase == "not_sent":
            return ExecutionOutcome.NOT_SENT, False
        return ExecutionOutcome.UNKNOWN, True


    def _lifecycle_finalize_uncertain(self, logical, attempt, attempt_log,
                                      log_entry, route_model, error_detail):
        """Record UNCERTAIN exactly once and answer the client with 504.

        mark_transport_unknown() is the single transition to the terminal
        UNCERTAIN state; a second terminal transition would raise, so the
        exactly-once guarantee is lifecycle-owned, not log-owned.
        """
        logical.mark_transport_unknown(attempt, error_detail or "transport")
        attempt_log["retry_decision"] = "uncertain_outcome"
        attempt_log["gateway_error_code"] = "UPSTREAM_OUTCOME_UNCERTAIN"
        log_entry.retry_decision = "uncertain_outcome"
        log_entry.http_status = 504
        log_entry.downstream_status = 504
        log_entry.gateway_error_code = "UPSTREAM_OUTCOME_UNCERTAIN"
        log_entry.error = error_detail or "upstream outcome uncertain"
        log_entry.failure_category = "transport"
        log_entry.upstream_outcome = "unknown"
        log_entry.final_gateway_outcome = "uncertain_outcome"
        log_entry.upstream_status = 0
        gateway_body = json.dumps({
            "error": (
                "the upstream connection failed after the request was sent; "
                "whether the provider executed it is unknown, so the gateway "
                "will not replay it automatically"
            ),
            "error_code": "UPSTREAM_OUTCOME_UNCERTAIN",
            "model": route_model,
            "upstream_status": 0,
            "downstream_status": 504,
        }).encode("utf-8")
        self._send_stream_response(
            504,
            {"Content-Type": "application/json",
             **self._gateway_response_headers(route_model, attempt.number)},
            _iter_bytes(gateway_body),
        )
