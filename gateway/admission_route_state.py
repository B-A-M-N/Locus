"""Per-route breaker and bounded model/client identity state."""
from __future__ import annotations

import hashlib
import time
from collections import deque
from dataclasses import dataclass
from typing import Any, Optional

from gateway.config import GatewayConfig

#: Circuit retry signalling vocabulary. These are wire-visible strings; a
#: client reads them to tell a KNOWN recovery deadline from an UNKNOWN one.
CIRCUIT_RETRY_OPEN = "provider_circuit_open"
CIRCUIT_RETRY_PROBE_IN_FLIGHT = "provider_circuit_probe_in_flight"

#: The shortest interval the gateway will advertise while a recovery probe is
#: outstanding. One second is not a hint, it is a lie that callers obey in a
#: tight loop: the outstanding probe may run for minutes, and the caller
#: re-submitting every second turns one blocked route into a retry storm.
#: This is a FLOOR on how often a caller should ask, not a promise that the
#: route will admit anyone then.
CIRCUIT_PROBE_RECHECK_FLOOR_SECONDS = 5.0


@dataclass(frozen=True)
class CircuitRetrySignal:
    """What the gateway can honestly say about retrying a blocked route.

    ``not_before`` is the instant a caller should re-check. ``deadline_known``
    is False when that instant is a bounded recheck floor rather than a
    scheduled recovery deadline -- the two must never be conflated, because
    only the second one promises that admission will succeed then.

    The floor does NOT grow with how long the probe has been running. A
    growing floor would postpone the caller's re-check further every time it
    asks, which delays noticing that the probe actually succeeded: the
    recovery latency would then be bounded by the floor instead of by the
    provider. The floor is a rate limit on the caller, so it is a constant.
    """

    not_before: float
    deadline_known: bool
    state: str


@dataclass
class CircuitProbeClaim:
    """One request-owned claim on this circuit's half-open probe slot."""

    claimed: bool = False
    reason: str = ""
    route: Any = None
    is_probe: bool = False
    released: bool = False


def normalize_workload_class(
    request_kind: Optional[str] = None,
    stream_requested: bool = False,
    priority: int = 1,
) -> str:
    """Normalize internal request kinds into consistent scheduling classes:
    'interactive', 'standard', 'background', or 'batch_internal'.
    """
    kind = (request_kind or "").strip().lower()
    if kind in {"batch_internal", "batch_maintenance", "job_poll"}:
        return "batch_internal"
    if kind in {"batch", "offline", "background", "classifier", "indexing", "embedding"}:
        return "background"
    if priority >= 2:
        return "background"
    if stream_requested or priority == 0 or kind in {"interactive", "foreground", "chat", "streaming"}:
        return "interactive"
    if kind in {"standard", "default", "primary"}:
        return "standard"
    return "standard"


@dataclass(frozen=True)
class CapacityObservation:
    """Typed observation of a completed attempt for adaptive capacity control."""

    target_key: str
    workload_class: str
    outcome: str
    admission_concurrency: int = 1
    dispatch_concurrency: Optional[int] = None
    queue_wait_ms: Optional[float] = None
    first_semantic_ms: Optional[float] = None
    generation_ms: Optional[float] = None
    upstream_service_ms: Optional[float] = None
    output_tokens: Optional[int] = None
    usage_provenance: str = "none"
    observed_at: float = 0.0
    provider: str = ""
    account: str = ""
    model: str = ""
    environment: str = ""
    endpoint: str = ""
    concurrency_at_dispatch: Optional[int] = None
    dispatch_start_time: Optional[float] = None
    dispatch_end_time: Optional[float] = None
    interval_provenance: str = "none"
    concurrency_provenance: str = "none"

    def __post_init__(self):
        # Concurrency provenance: NEVER synthesize physical dispatch concurrency from admission grant!
        eff_conc = (
            self.concurrency_at_dispatch
            if self.concurrency_at_dispatch is not None
            else self.dispatch_concurrency
        )
        object.__setattr__(self, "concurrency_at_dispatch", eff_conc)
        c_prov = "measured" if eff_conc is not None else "none"
        object.__setattr__(self, "concurrency_provenance", c_prov)

        # Interval provenance: distinguish directly measured timestamps from reconstructed duration offsets
        if self.dispatch_start_time is not None and self.dispatch_end_time is not None:
            object.__setattr__(self, "interval_provenance", "measured")
            if (self.upstream_service_ms is None or self.upstream_service_ms <= 0) and self.dispatch_end_time > self.dispatch_start_time:
                object.__setattr__(self, "upstream_service_ms", (self.dispatch_end_time - self.dispatch_start_time) * 1000.0)
        elif self.observed_at > 0.0 and (self.upstream_service_ms or 0.0) > 0.0:
            dur_sec = float(self.upstream_service_ms) / 1000.0
            end = self.dispatch_end_time if self.dispatch_end_time is not None else self.observed_at
            start = self.dispatch_start_time if self.dispatch_start_time is not None else max(0.0, end - dur_sec)
            object.__setattr__(self, "dispatch_start_time", start)
            object.__setattr__(self, "dispatch_end_time", end)
            object.__setattr__(self, "interval_provenance", "reconstructed")
        else:
            object.__setattr__(self, "interval_provenance", "none")


#: Maximum length and retained prefix for model-state keys.
MAX_MODEL_KEY_LENGTH = 128
MODEL_KEY_PREFIX_LENGTH = 64
#: Cardinality bounds for controller-local model and client state.
MAX_TRACKED_MODELS = 512
MAX_TRACKED_CLIENTS = 1024


def _bounded_model_state_key(canonical_model: str) -> str:
    """Map a canonical model id to a LENGTH-BOUNDED admission state key.

    The cardinality bound (``MAX_TRACKED_MODELS``) bounds how many model keys
    exist, not how BIG each key is. The model id is client-supplied (it is the
    request body's ``"model"`` field), so an unbounded key lets one caller pin
    unbounded MEMORY in per-model dicts, the LRU index, and circuit ids.

    Invariant protected: every real model id is short, so a short canonical id
    is returned BYTE-IDENTICAL -- no existing key, status output, or test can
    change. A long id is mapped to a fixed-length key of
    ``MODEL_KEY_PREFIX_LENGTH`` chars + ``"#"`` + 32 hex sha256 chars of the
    FULL id. Plain truncation would let two different long ids share state
    (one client could poison another's circuit, pause, or limit); the hash
    makes collisions infeasible, and the ``#`` suffix guarantees a long id
    never collides with a legitimate short model name.
    """
    if len(canonical_model) <= MAX_MODEL_KEY_LENGTH:
        return canonical_model
    digest = hashlib.sha256(canonical_model.encode("utf-8")).hexdigest()[:32]
    return canonical_model[:MODEL_KEY_PREFIX_LENGTH] + "#" + digest


class RouteCircuit:
    """State for one model/provider/account/endpoint route.

    The admission controller owns the lock around this object. 429 and
    authentication failures are deliberately not passed here; they have
    separate suppression/error semantics.
    """

    def __init__(self, config: "GatewayConfig", circuit_id: str, model: str,
                 provider: str, endpoint: str, account: str = "", clock=None):
        self.config = config
        self.circuit_id = circuit_id
        self.model = model
        self.provider = provider
        self.endpoint = endpoint
        self.account = account
        self._clock = clock or time.monotonic
        self.state = "CLOSED"
        self.failures: deque = deque()
        self.long_failures: deque = deque()
        self.opened_at = 0.0
        self.next_probe_at = 0.0
        self.half_open_at = 0.0
        self.half_open_probes = 0
        self.open_count = 0
        self.last_failure_category = ""
        self.last_failure_status = 0
        self.last_failure_at = 0.0
        self.last_success_at = 0.0
        self.previous_state = ""
        self.last_transition_at = 0.0
        self.last_transition_reason = ""

    def _transition(self, state: str, now: float, reason: str):
        if self.state != state:
            self.previous_state = self.state
            self.state = state
            self.last_transition_at = now
            self.last_transition_reason = reason

    def _prune(self, now: float):
        cutoff = now - self.config.circuit_breaker_window_seconds
        while self.failures and self.failures[0] <= cutoff:
            self.failures.popleft()
        long_cutoff = now - self.config.long_failure_window_seconds
        while self.long_failures and self.long_failures[0] <= long_cutoff:
            self.long_failures.popleft()

    def can_attempt(self, now: float) -> bool:
        self._prune(now)
        if self.state == "OPEN":
            if now < self.next_probe_at:
                return False
            # Flapping guard. A breaker that has opened and re-opened this many
            # times with no success in between is not converging -- it is
            # oscillating, and each cycle keeps the route unavailable. Force it
            # closed and hand out one clean probe so a genuinely recovered
            # provider can serve traffic again. Real failures will re-open it
            # immediately, which is correct and self-limiting.
            if self.open_count >= self.config.circuit_breaker_max_open_cycles:
                self._transition(
                    "CLOSED", now,
                    f"force_closed_after_{self.open_count}_open_cycles",
                )
                self.half_open_probes = 0
                self.failures.clear()
                self.long_failures.clear()
                self.open_count = 0
                return True
            self._transition("HALF_OPEN", now, "cooldown_elapsed")
            self.half_open_at = now
            self.half_open_probes = 0
        if self.state == "HALF_OPEN":
            return self.half_open_probes < self.config.circuit_breaker_probe_max
        return True

    def begin_attempt(self, now: float):
        if self.state == "HALF_OPEN":
            self.half_open_probes += 1
            return True
        return False

    def claim_probe(self, now: float) -> CircuitProbeClaim:
        """Claim this circuit's available probe slot under the caller lock."""
        if not self.can_attempt(now):
            return CircuitProbeClaim(
                claimed=False, reason="provider_circuit_open", route=self)
        return CircuitProbeClaim(
            claimed=True, route=self,
            is_probe=bool(self.begin_attempt(now)))

    def owns_probe(self, claim: Any) -> bool:
        """Whether an unreleased claim consumed this circuit's probe slot."""
        try:
            return bool(
                claim is not None
                and not getattr(claim, "released", False)
                and getattr(claim, "is_probe", False)
                and getattr(claim, "route", None) is self)
        except Exception:
            return False

    def release_claim(self, claim: Any, now: float) -> bool:
        """Release this circuit's claim once; the controller supplies its lock."""
        if not self.owns_probe(claim):
            return False
        try:
            claim.released = True
        except Exception:
            return False
        self.release_probe(now)
        return True

    def release_probe(self, now: float):
        """Release a half-open slot when its owning request reaches any outcome."""
        if self.state == "HALF_OPEN" and self.half_open_probes > 0:
            self.half_open_probes -= 1
            self.last_transition_reason = "probe_released"
            self.last_transition_at = now

    def cancel_attempt(self, now: float):
        """Compatibility alias for releasing a cancelled half-open probe."""
        self.release_probe(now)

    def retry_signal(self, now: float) -> CircuitRetrySignal:
        """Describe what a blocked caller may be told about retrying this route.

        Two conditions share the ``provider_circuit_open`` rejection reason
        and must never be conflated:

        * OPEN with a scheduled recovery deadline. ``next_probe_at`` is a
          real instant at which this circuit will attempt a probe, so the
          deadline is KNOWN and the caller can be told exactly when to come
          back.
        * HALF_OPEN with every probe slot occupied. The outstanding probe's
          completion time is unknown -- it finishes on its own schedule, not
          ours, and it may succeed or fail. There is no deadline to publish,
          only a floor on how often the caller should ask, so the deadline is
          reported as UNKNOWN.
        """
        if (self.state == "HALF_OPEN"
                and self.half_open_probes
                >= self.config.circuit_breaker_probe_max):
            return CircuitRetrySignal(
                not_before=now + CIRCUIT_PROBE_RECHECK_FLOOR_SECONDS,
                deadline_known=False,
                state=CIRCUIT_RETRY_PROBE_IN_FLIGHT,
            )
        return CircuitRetrySignal(
            not_before=max(now, self.next_probe_at),
            deadline_known=True,
            state=CIRCUIT_RETRY_OPEN,
        )

    def record_success(self, now: float):
        self.last_success_at = now
        self.failures.clear()
        self.long_failures.clear()
        if self.state == "HALF_OPEN":
            self._transition("CLOSED", now, "probe_success")
            self.half_open_probes = 0
            self.open_count = 0

    def record_failure(self, category: str, status: int, now: float):
        if category not in {"upstream_5xx", "connection", "timeout", "tls", "transport"}:
            return
        self.last_failure_category = category
        self.last_failure_status = status
        self.last_failure_at = now
        # Requests admitted before the threshold can finish concurrently;
        # they must not reset the cooldown or amplify the reopen backoff.
        if self.state == "OPEN":
            return
        if self.state == "HALF_OPEN":
            self._open(now)
            return
        self._prune(now)
        self.failures.append(now)
        self.long_failures.append(now)
        if (
            len(self.failures) >= self.config.circuit_breaker_threshold
            or len(self.long_failures) >= self.config.long_failure_threshold
        ):
            self._open(now)

    def _open(self, now: float):
        self._transition("OPEN", now, "failure_threshold_or_probe_failure")
        self.opened_at = now
        self.open_count += 1
        base = self.config.circuit_breaker_recovery_seconds
        duration = min(
            self.config.circuit_breaker_max_recovery_seconds,
            base * (2 ** min(self.open_count - 1, 3)),
        )
        self.next_probe_at = now + max(0.0, duration)
        self.half_open_probes = 0

    def snapshot(self) -> Dict[str, Any]:
        now = self._clock()
        self._prune(now)
        return {
            "circuit_id": self.circuit_id,
            "model": self.model,
            "provider": self.provider,
            "endpoint_id": self.endpoint,
            "state": self.state,
            "previous_state": self.previous_state,
            "last_transition_at": self.last_transition_at,
            "last_transition_reason": self.last_transition_reason,
            "failure_count": len(self.failures),
            "last_failure_category": self.last_failure_category,
            "last_failure_status": self.last_failure_status,
            "last_failure_at": self.last_failure_at,
            "opened_at": self.opened_at,
            "half_open_at": self.half_open_at,
            "half_open_probes": self.half_open_probes,
            "next_probe_at": self.next_probe_at,
            "last_success_at": self.last_success_at,
            "open_count": self.open_count,
            "breaker_threshold": self.config.circuit_breaker_threshold,
            "recovery_seconds": self.config.circuit_breaker_recovery_seconds,
        }
class RateLimitState:
    """Bounded per-scope state for one account or model throttle."""
    failure_streak: int = 0
    last_failure_at: float = 0.0
    not_before: float = 0.0
    scope_source: str = "unknown"
    reason: str = ""
    provider: str = ""
    account: str = ""
    environment: str = ""
    model: str = ""
