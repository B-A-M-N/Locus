"""Disabled-by-default predictive cache preservation policy and pause tracker (LOC-R29-F).

Preservation operations are strictly background work:
- Disabled by default (``CachePreservationPolicy(enabled=False)``).
- Requires explicit client opt-in, verified provider support, foreground
  headroom, bounded request/token/cost budgets, and positive net economic value:
      ``P_return * C_avoided > C_refresh + C_capacity_opportunity``.
- Prefers provider-native cache TTL/refresh controls over synthetic requests.
- Never stores raw prompts centrally; cooperative clients supply context or
  opaque cache references when authorized.
"""
from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from enum import Enum
import threading
import time
from typing import Any, Callable

from gateway.providers.types import ProviderCacheCapabilities

# Empirical pause duration buckets (seconds): 0-30s, 30-120s, 2-5m, 5-10m, 10-15m, >15m
PAUSE_HISTOGRAM_BOUNDS_S: tuple[float, ...] = (30.0, 120.0, 300.0, 600.0, 900.0, float("inf"))


@dataclass(frozen=True)
class SessionActivityProfile:
    """Empirical pause-duration histogram and return probability for one session."""

    observed_turn_count: int
    last_completed_at: float
    pause_histogram: tuple[int, ...]
    estimated_return_probability: float


@dataclass(frozen=True)
class CachePreservationPolicy:
    """Conservative, disabled-by-default cache preservation bounds."""

    enabled: bool = False
    max_requests_per_session: int = 0
    max_daily_requests: int = 0
    max_daily_cost_usd: Decimal = Decimal("0")
    minimum_expected_reusable_tokens: int = 0
    minimum_residency_confidence: float = 0.0
    max_pause_preservation_seconds: float = 900.0
    require_client_opt_in: bool = True
    require_provider_support: bool = True
    reserve_foreground_headroom: bool = True


@dataclass(frozen=True)
class PreservationDecision:
    """Outcome of evaluating whether a background preservation probe is authorized."""

    eligible: bool
    mechanism: str  # "none" | "native_refresh" | "synthetic_refresh"
    expected_net_benefit_usd: Decimal
    reason: str


class SessionPauseTracker:
    """Learns bounded empirical pause distributions per protected session key."""

    def __init__(self, *, max_sessions: int = 2048, clock: Callable[[], float] = time.monotonic) -> None:
        self._max_sessions = max(16, int(max_sessions))
        self._clock = clock
        self._lock = threading.Lock()
        self._sessions: dict[str, list] = {}  # session_digest -> [turns, last_at, [counts]]

    @staticmethod
    def _bucket(pause_s: float) -> int:
        for i, b in enumerate(PAUSE_HISTOGRAM_BOUNDS_S):
            if pause_s <= b:
                return i
        return len(PAUSE_HISTOGRAM_BOUNDS_S) - 1

    def record_turn_completed(self, session_digest: str) -> SessionActivityProfile:
        now = self._clock()
        with self._lock:
            entry = self._sessions.get(session_digest)
            if entry is None:
                if len(self._sessions) >= self._max_sessions:
                    oldest = min(self._sessions, key=lambda k: self._sessions[k][1])
                    self._sessions.pop(oldest, None)
                entry = [1, now, [0] * len(PAUSE_HISTOGRAM_BOUNDS_S)]
                self._sessions[session_digest] = entry
            else:
                pause = max(0.0, now - entry[1])
                entry[0] += 1
                entry[1] = now
                entry[2][self._bucket(pause)] += 1
            return self._profile_locked(entry)

    def profile(self, session_digest: str, *, horizon_seconds: float = 900.0) -> SessionActivityProfile | None:
        with self._lock:
            entry = self._sessions.get(session_digest)
            if entry is None:
                return None
            return self._profile_locked(entry, horizon_seconds=horizon_seconds)

    def _profile_locked(self, entry: list, *, horizon_seconds: float = 900.0) -> SessionActivityProfile:
        turns, last_at, hist = entry[0], entry[1], tuple(entry[2])
        total_pauses = sum(hist)
        if total_pauses == 0:
            p_ret = 0.0
        else:
            within = sum(
                count for count, bound in zip(hist, PAUSE_HISTOGRAM_BOUNDS_S)
                if bound <= horizon_seconds
            )
            p_ret = within / float(total_pauses)
        return SessionActivityProfile(
            observed_turn_count=turns,
            last_completed_at=last_at,
            pause_histogram=hist,
            estimated_return_probability=round(p_ret, 4),
        )


def evaluate_preservation_eligibility(
    *,
    policy: CachePreservationPolicy,
    provider_caps: ProviderCacheCapabilities,
    client_opted_in: bool,
    pause_elapsed_seconds: float,
    session_profile: SessionActivityProfile | None,
    expected_reusable_tokens: int,
    residency_confidence: float,
    avoided_rebuild_cost_usd: Decimal,
    refresh_cost_usd: Decimal,
    capacity_opportunity_cost_usd: Decimal = Decimal("0"),
    session_requests_used: int = 0,
    daily_requests_used: int = 0,
    daily_cost_used_usd: Decimal = Decimal("0"),
    foreground_headroom_available: bool = True,
) -> PreservationDecision:
    """Evaluate all safety, budget, headroom, and economic gates for preservation."""
    zero = Decimal("0")
    if not policy.enabled:
        return PreservationDecision(False, "none", zero, "cache preservation is disabled by policy")
    if policy.require_client_opt_in and not client_opted_in:
        return PreservationDecision(False, "none", zero, "client has not opted into cache preservation")
    if pause_elapsed_seconds > policy.max_pause_preservation_seconds:
        return PreservationDecision(False, "none", zero, "pause exceeds max_pause_preservation_seconds")
    if policy.reserve_foreground_headroom and not foreground_headroom_available:
        return PreservationDecision(False, "none", zero, "foreground headroom unavailable; preservation suspended")

    # Budget gates
    if session_requests_used >= policy.max_requests_per_session:
        return PreservationDecision(False, "none", zero, "per-session preservation request budget exhausted")
    if daily_requests_used >= policy.max_daily_requests:
        return PreservationDecision(False, "none", zero, "daily preservation request budget exhausted")
    if daily_cost_used_usd + refresh_cost_usd > policy.max_daily_cost_usd:
        return PreservationDecision(False, "none", zero, "daily preservation cost budget exhausted")

    # Minimum evidence gates
    if expected_reusable_tokens < policy.minimum_expected_reusable_tokens:
        return PreservationDecision(False, "none", zero, "expected reusable tokens below preservation minimum")
    if residency_confidence < policy.minimum_residency_confidence:
        return PreservationDecision(False, "none", zero, "residency confidence below preservation minimum")

    # Provider mechanism gate: prefer native refresh; refuse unauthorized synthetic refresh.
    if provider_caps.native_cache_refresh is True:
        mechanism = "native_refresh"
    elif provider_caps.synthetic_refresh_permitted is True:
        mechanism = "synthetic_refresh"
    elif policy.require_provider_support:
        return PreservationDecision(
            False, "none", zero,
            "provider does not support native cache refresh and synthetic refresh is not permitted",
        )
    else:
        return PreservationDecision(False, "none", zero, "no supported preservation mechanism")

    p_return = Decimal(str(session_profile.estimated_return_probability if session_profile else 0.0))
    net_benefit = (p_return * avoided_rebuild_cost_usd) - refresh_cost_usd - capacity_opportunity_cost_usd
    if net_benefit <= zero:
        return PreservationDecision(
            False,
            "none",
            net_benefit.quantize(Decimal("0.000001")),
            f"expected net benefit (${net_benefit:.6f}) is not positive",
        )

    return PreservationDecision(
        True,
        mechanism,
        net_benefit.quantize(Decimal("0.000001")),
        f"economically justified via {mechanism} (net benefit=${net_benefit:.6f})",
    )


class PreservationIntentState(str, Enum):
    """Explicit intent lifecycle states (LOC-R32-007)."""

    PENDING = "pending"
    CLAIMED = "claimed"
    AUTHORIZED = "authorized"
    DISPATCHED = "dispatched"
    SETTLED = "settled"
    CANCELLED = "cancelled"
    UNCERTAIN = "uncertain"


@dataclass(frozen=True)
class PreservationExecutionOutcome:
    """Typed execution outcome returned by preservation refresh dispatchers (LOC-R32-007)."""

    outcome: str  # "settled" | "failed_not_sent" | "uncertain"
    actual_cost_usd: Decimal | None = None
    detail: str = ""


@dataclass(frozen=True)
class PreservationIntent:
    """Typed due-time preservation intent with cancellation epoch (LOC-R31-009/010, LOC-R32-007)."""

    session_digest: str
    mechanism: str
    scheduled_at_monotonic: float
    due_at_monotonic: float
    expires_at_monotonic: float
    refresh_cost_usd: Decimal = Decimal("0")
    auth_version: str = ""
    cancellation_epoch: int = 0
    state: PreservationIntentState = PreservationIntentState.PENDING


class CachePreservationController:
    """Bounded background lifecycle owner for opt-in cache preservation (LOC-R30-010, LOC-R32-006/007).

    Uses ONE bounded timer/supervision loop (never one thread per session).
    Enforces atomic PENDING -> CLAIMED -> AUTHORIZED -> DISPATCHED -> SETTLED/UNCERTAIN
    transitions with per-session cancellation epochs checked immediately before
    dispatch, atomic pre-dispatch budget reservation, daily rollover, and
    retained uncertain liability. Never retains raw conversations centrally.
    """

    def __init__(
        self,
        *,
        policy: CachePreservationPolicy,
        pause_tracker: SessionPauseTracker | None = None,
        dispatch_refresh: Callable[[str, str], Any] | None = None,
        auth_validator: Callable[[str, str], bool] | None = None,
        on_intent_claimed: Callable[[PreservationIntent], None] | None = None,
        max_pending_sessions: int = 256,
        clock: Callable[[], float] = time.monotonic,
        wall_clock: Callable[[], float] = time.time,
    ) -> None:
        self.policy = policy
        self.pause_tracker = pause_tracker or SessionPauseTracker(clock=clock)
        self._dispatch_refresh = dispatch_refresh
        self._auth_validator = auth_validator
        self._on_intent_claimed = on_intent_claimed
        self._max_pending = max(1, int(max_pending_sessions))
        self._max_session_history = max(64, self._max_pending * 4)
        self._clock = clock
        self._wall_clock = wall_clock
        self._lock = threading.Lock()
        self._pending: dict[str, PreservationIntent] = {}
        self._claimed: dict[str, PreservationIntent] = {}
        self._session_epoch: dict[str, int] = {}
        self._generation_epoch: int = 0
        self._foreground_busy = False
        self._session_dispatches: dict[str, int] = {}
        self._session_reserved: dict[str, int] = {}
        self._daily_window_day: int = int(self._wall_clock() // 86400)
        self._daily_dispatches = 0
        self._daily_reserved_requests = 0
        self._daily_cost_usd = Decimal("0")
        self._daily_reserved_cost_usd = Decimal("0")
        self._retained_uncertain_cost_usd = Decimal("0")
        self.dispatched_count = 0
        self.cancelled_count = 0
        self.expired_count = 0
        self.uncertain_count = 0

    def _roll_daily_window_locked(self) -> None:
        today = int(self._wall_clock() // 86400)
        if today != self._daily_window_day:
            self._daily_window_day = today
            self._daily_dispatches = 0
            self._daily_cost_usd = Decimal("0")
            self._retained_uncertain_cost_usd = Decimal("0")

    def _bump_session_epoch_locked(self, session_digest: str) -> int:
        nxt = self._session_epoch.get(session_digest, 0) + 1
        self._session_epoch[session_digest] = nxt
        if len(self._session_epoch) > self._max_session_history:
            oldest = next(iter(self._session_epoch))
            if oldest != session_digest:
                self._session_epoch.pop(oldest, None)
        return nxt

    def on_session_resumed(self, session_digest: str) -> bool:
        """Cancel any pending OR claimed preservation immediately when the session resumes."""
        with self._lock:
            self._bump_session_epoch_locked(session_digest)
            removed_pending = self._pending.pop(session_digest, None) is not None
            had_claimed = session_digest in self._claimed
            if removed_pending or had_claimed:
                self.cancelled_count += 1
            return removed_pending or had_claimed

    def on_auth_changed(self, session_digest: str) -> bool:
        """Cancel any pending or claimed preservation when session auth/credentials change."""
        return self.on_session_resumed(session_digest)

    def on_generation_retired(self) -> int:
        """Cancel all pending/claimed intents when a runtime generation retires (LOC-R32-006)."""
        with self._lock:
            self._generation_epoch += 1
            n = len(self._pending) + len(self._claimed)
            for sess in list(self._pending.keys()) + list(self._claimed.keys()):
                self._bump_session_epoch_locked(sess)
            self._pending.clear()
            self.cancelled_count += n
            return n

    def on_foreground_pressure(self, busy: bool) -> None:
        """Suspend preservation dispatch when foreground capacity is needed."""
        with self._lock:
            self._foreground_busy = bool(busy)

    def pending_count(self) -> int:
        with self._lock:
            return len(self._pending)

    @property
    def retained_uncertain_cost_usd(self) -> Decimal:
        with self._lock:
            return self._retained_uncertain_cost_usd

    def schedule_if_eligible(
        self,
        *,
        session_digest: str,
        provider_caps: ProviderCacheCapabilities,
        client_opted_in: bool,
        expected_reusable_tokens: int,
        residency_confidence: float,
        avoided_rebuild_cost_usd: Decimal,
        refresh_cost_usd: Decimal,
        session_requests_used: int | None = None,
        daily_requests_used: int | None = None,
        daily_cost_used_usd: Decimal | None = None,
        due_in_seconds: float | None = None,
        auth_version: str = "",
    ) -> PreservationDecision:
        prof = self.pause_tracker.record_turn_completed(session_digest)
        # LOC-R32-006: Derive predictive due time from provider TTL / residency when caller omits it.
        if due_in_seconds is None:
            ttl_s = getattr(provider_caps, "default_ttl_seconds", None)
            if ttl_s is not None and float(ttl_s) > 0:
                eff_due_in = max(5.0, min(float(ttl_s) * 0.75, float(self.policy.max_pause_preservation_seconds) * 0.5))
            else:
                eff_due_in = 0.0
        else:
            eff_due_in = max(0.0, float(due_in_seconds))

        with self._lock:
            self._roll_daily_window_locked()
            headroom_ok = not self._foreground_busy
            eff_sess_used = (
                self._session_dispatches.get(session_digest, 0) + self._session_reserved.get(session_digest, 0)
                if session_requests_used is None
                else int(session_requests_used)
            )
            eff_daily_used = (
                self._daily_dispatches + self._daily_reserved_requests
                if daily_requests_used is None
                else int(daily_requests_used)
            )
            eff_daily_cost = (
                self._daily_cost_usd + self._retained_uncertain_cost_usd + self._daily_reserved_cost_usd
                if daily_cost_used_usd is None
                else daily_cost_used_usd
            )
            epoch_snap = self._session_epoch.get(session_digest, 0)

        decision = evaluate_preservation_eligibility(
            policy=self.policy,
            provider_caps=provider_caps,
            client_opted_in=client_opted_in,
            pause_elapsed_seconds=eff_due_in,
            session_profile=prof,
            expected_reusable_tokens=expected_reusable_tokens,
            residency_confidence=residency_confidence,
            avoided_rebuild_cost_usd=avoided_rebuild_cost_usd,
            refresh_cost_usd=refresh_cost_usd,
            session_requests_used=eff_sess_used,
            daily_requests_used=eff_daily_used,
            daily_cost_used_usd=eff_daily_cost,
            foreground_headroom_available=headroom_ok,
        )
        if decision.eligible:
            now = self._clock()
            due_at = now + eff_due_in
            expires_at = now + max(1.0, float(self.policy.max_pause_preservation_seconds))
            intent = PreservationIntent(
                session_digest=session_digest,
                mechanism=decision.mechanism,
                scheduled_at_monotonic=now,
                due_at_monotonic=due_at,
                expires_at_monotonic=expires_at,
                refresh_cost_usd=refresh_cost_usd,
                auth_version=str(auth_version or ""),
                cancellation_epoch=epoch_snap,
                state=PreservationIntentState.PENDING,
            )
            with self._lock:
                # Only install if session did not resume while evaluating.
                if self._session_epoch.get(session_digest, 0) == epoch_snap:
                    if len(self._pending) >= self._max_pending and session_digest not in self._pending:
                        oldest = min(self._pending, key=lambda k: self._pending[k].scheduled_at_monotonic)
                        self._pending.pop(oldest, None)
                    self._pending[session_digest] = intent
        return decision

    def run_due_once(self) -> int:
        """Execute due intents with atomic reservation and pre-dispatch epoch revalidation (LOC-R32-007)."""
        now = self._clock()
        claimed: list[PreservationIntent] = []
        with self._lock:
            self._roll_daily_window_locked()
            if self._foreground_busy or not self.policy.enabled:
                return 0
            for sess, intent in list(self._pending.items()):
                if now >= intent.expires_at_monotonic:
                    self._pending.pop(sess, None)
                    self.expired_count += 1
                    continue
                if now >= intent.due_at_monotonic:
                    self._pending.pop(sess, None)
                    c_intent = PreservationIntent(
                        session_digest=intent.session_digest,
                        mechanism=intent.mechanism,
                        scheduled_at_monotonic=intent.scheduled_at_monotonic,
                        due_at_monotonic=intent.due_at_monotonic,
                        expires_at_monotonic=intent.expires_at_monotonic,
                        refresh_cost_usd=intent.refresh_cost_usd,
                        auth_version=intent.auth_version,
                        cancellation_epoch=intent.cancellation_epoch,
                        state=PreservationIntentState.CLAIMED,
                    )
                    self._claimed[sess] = c_intent
                    claimed.append(c_intent)

        executed = 0
        for intent in claimed:
            sess = intent.session_digest
            if self._on_intent_claimed is not None:
                try:
                    self._on_intent_claimed(intent)
                except Exception:
                    pass

            # Phase 1: Atomically check epoch, headroom, and RESERVE budget under lock.
            reserved = False
            with self._lock:
                self._roll_daily_window_locked()
                if (
                    self._foreground_busy
                    or not self.policy.enabled
                    or self._session_epoch.get(sess, 0) != intent.cancellation_epoch
                ):
                    self._claimed.pop(sess, None)
                    self.cancelled_count += 1
                    continue
                sess_total = self._session_dispatches.get(sess, 0) + self._session_reserved.get(sess, 0)
                daily_total = self._daily_dispatches + self._daily_reserved_requests
                daily_cost_total = (
                    self._daily_cost_usd + self._retained_uncertain_cost_usd + self._daily_reserved_cost_usd
                )
                if (
                    sess_total >= self.policy.max_requests_per_session
                    or daily_total >= self.policy.max_daily_requests
                    or daily_cost_total + intent.refresh_cost_usd > self.policy.max_daily_cost_usd
                ):
                    self._claimed.pop(sess, None)
                    self.cancelled_count += 1
                    continue
                # Atomic pre-dispatch reservation prevents budget races across threads.
                self._session_reserved[sess] = self._session_reserved.get(sess, 0) + 1
                self._daily_reserved_requests += 1
                self._daily_reserved_cost_usd += intent.refresh_cost_usd
                reserved = True

            # Phase 2: Auth revalidation outside lock (may be I/O).
            auth_ok = True
            if self._auth_validator is not None:
                try:
                    auth_ok = bool(self._auth_validator(sess, intent.auth_version))
                except Exception:
                    auth_ok = False
            if not auth_ok:
                with self._lock:
                    self._release_reservation_locked(sess, intent.refresh_cost_usd)
                    self._claimed.pop(sess, None)
                    self.cancelled_count += 1
                continue

            # Phase 3: Final epoch & headroom gate IMMEDIATELY before dispatch.
            with self._lock:
                if (
                    self._foreground_busy
                    or not self.policy.enabled
                    or self._session_epoch.get(sess, 0) != intent.cancellation_epoch
                ):
                    self._release_reservation_locked(sess, intent.refresh_cost_usd)
                    self._claimed.pop(sess, None)
                    self.cancelled_count += 1
                    continue

            # Phase 4: Dispatch & settle typed outcome (uncertain retains liability!).
            if self._dispatch_refresh is None:
                with self._lock:
                    self._release_reservation_locked(sess, intent.refresh_cost_usd)
                    self._claimed.pop(sess, None)
                continue

            raw_res: Any = None
            raised = False
            try:
                raw_res = self._dispatch_refresh(sess, intent.mechanism)
            except Exception:
                raised = True

            with self._lock:
                self._claimed.pop(sess, None)
                if reserved:
                    self._release_reservation_locked(sess, intent.refresh_cost_usd)
                if raised:
                    self.uncertain_count += 1
                    self._daily_dispatches += 1
                    self._session_dispatches[sess] = self._session_dispatches.get(sess, 0) + 1
                    self._retained_uncertain_cost_usd += intent.refresh_cost_usd
                elif isinstance(raw_res, PreservationExecutionOutcome):
                    if raw_res.outcome == "settled":
                        executed += 1
                        self.dispatched_count += 1
                        self._daily_dispatches += 1
                        self._session_dispatches[sess] = self._session_dispatches.get(sess, 0) + 1
                        cost = (
                            raw_res.actual_cost_usd
                            if raw_res.actual_cost_usd is not None
                            else intent.refresh_cost_usd
                        )
                        self._daily_cost_usd += cost
                    elif raw_res.outcome == "failed_not_sent":
                        pass
                    else:
                        self.uncertain_count += 1
                        self._daily_dispatches += 1
                        self._session_dispatches[sess] = self._session_dispatches.get(sess, 0) + 1
                        self._retained_uncertain_cost_usd += intent.refresh_cost_usd
                elif raw_res is True:
                    executed += 1
                    self.dispatched_count += 1
                    self._daily_dispatches += 1
                    self._session_dispatches[sess] = self._session_dispatches.get(sess, 0) + 1
                    self._daily_cost_usd += intent.refresh_cost_usd
                else:
                    # Legacy False from dispatcher after dispatch is treated conservatively.
                    self.uncertain_count += 1
                    self._daily_dispatches += 1
                    self._session_dispatches[sess] = self._session_dispatches.get(sess, 0) + 1
                    self._retained_uncertain_cost_usd += intent.refresh_cost_usd
                if len(self._session_dispatches) > self._max_session_history:
                    oldest_s = next(iter(self._session_dispatches))
                    if oldest_s != sess:
                        self._session_dispatches.pop(oldest_s, None)
        return executed

    def _release_reservation_locked(self, sess: str, cost: Decimal) -> None:
        cur = self._session_reserved.get(sess, 0)
        if cur <= 1:
            self._session_reserved.pop(sess, None)
        else:
            self._session_reserved[sess] = cur - 1
        self._daily_reserved_requests = max(0, self._daily_reserved_requests - 1)
        self._daily_reserved_cost_usd = max(Decimal("0"), self._daily_reserved_cost_usd - cost)


__all__ = [
    "CachePreservationController",
    "CachePreservationPolicy",
    "PAUSE_HISTOGRAM_BOUNDS_S",
    "PreservationDecision",
    "PreservationExecutionOutcome",
    "PreservationIntent",
    "PreservationIntentState",
    "SessionActivityProfile",
    "SessionPauseTracker",
    "evaluate_preservation_eligibility",
]
