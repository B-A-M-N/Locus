"""Admission control for Locus: concurrency, fairness, cooldowns,
circuit breakers, and adaptive capacity.

Extracted byte-exact from ``fi_gateway.py`` (``AdmissionController`` and its
private route/circuit state ``RouteCircuit`` / ``RateLimitState``). One
authoritative scheduling authority owns concurrency and capacity decisions;
this module does not duplicate that policy.
"""
from __future__ import annotations

import hashlib
import hmac
import json
import math
import os
import random
import threading
import time
import weakref
from collections import OrderedDict, defaultdict, deque
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Dict, List, Optional

from gateway.observability.logentry import RequestLogEntry
from gateway.config import (
    GatewayConfig,
    MAX_GATEWAY_QUEUE_WAIT_SECONDS,
    RouteContext,
)
from gateway.routing import (
    _safe_provider_identifier,
    build_circuit_id,
    canonical_model_id,
    classify_failure,
    retry_after_seconds,
)
from gateway.usage import estimate_serialized_input_tokens


#: Maximum number of distinct MODEL identities tracked per controller. Model
#: identities are client-supplied, so an unbounded map lets a caller grow the
#: gateway's memory without limit. Eviction is LRU and never removes a live
#: reservation, an active cooldown, or a circuit that is not CLOSED.
MAX_MODEL_KEY_LENGTH = 128
#: Length of the plaintext prefix kept in a bounded key for a long model id, so
#: an operator can still correlate the key with the id by eye.
MODEL_KEY_PREFIX_LENGTH = 64
MAX_TRACKED_MODELS = 512
#: Maximum number of distinct CLIENT identities tracked per controller. In
#: cooperative identity mode the client label is caller-supplied.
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
    """State for one model/provider/endpoint route.

    The admission controller owns the lock around this object. 429 and
    authentication failures are deliberately not passed here; they have
    separate suppression/error semantics.
    """

    def __init__(self, config: "GatewayConfig", circuit_id: str, model: str,
                 provider: str, endpoint: str, clock=None):
        self.config = config
        self.circuit_id = circuit_id
        self.model = model
        self.provider = provider
        self.endpoint = endpoint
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

    def release_probe(self, now: float):
        """Release a half-open slot when its owning request reaches any outcome."""
        if self.state == "HALF_OPEN" and self.half_open_probes > 0:
            self.half_open_probes -= 1
            self.last_transition_reason = "probe_released"
            self.last_transition_at = now

    def cancel_attempt(self, now: float):
        """Compatibility alias for releasing a cancelled half-open probe."""
        self.release_probe(now)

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


@dataclass
class RateLimitState:
    """Bounded per-scope state for one account or model throttle."""
    failure_streak: int = 0
    last_failure_at: float = 0.0
    not_before: float = 0.0
    scope_source: str = "unknown"
    reason: str = ""


class _SharedReservationDenied(Exception):
    """Raised when a shared-budget reservation loses a cross-controller race.

    ``_admission_failure_reason`` pre-checks the shared budget so ordinary
    rejections never reach ``_admit``, but two controllers hold separate locks:
    between controller A's pre-check and its ``_admit`` the last shared slot
    can be consumed by controller B. ``_admit`` then raises this so the caller
    can roll the local increments back and fall through to the queue path
    instead of over-admitting.
    """


#: Length bound for a SHARED-budget identity key (client or provider). Identities
#: are caller-supplied labels, so an unbounded key lets one caller pin unbounded
#: memory in the shared budget's per-client dicts. Same scheme as
#: ``_bounded_model_state_key``: short ids pass through byte-identical; long ids
#: map to a fixed-length prefix + "#" + 32 hex sha256 chars of the full id.
MAX_BUDGET_CLIENT_KEY_LENGTH = 128
BUDGET_CLIENT_KEY_PREFIX_LENGTH = 64
#: Cardinality bounds for the shared budget's per-identity state. Live
#: reservations are pinned and never evicted; idle identities are evicted LRU.
MAX_BUDGET_TRACKED_CLIENTS = 1024
MAX_BUDGET_TRACKED_PROVIDERS = 64
#: Cardinality bound for the shared budget's per-account state. Account
#: identities come from the router/model registry (``RouteTarget.account`` /
#: ``ModelSpec.account``) and are plumbed in by the caller; like every other
#: identity dimension they are caller-influenced strings and must not grow
#: memory without bound.
MAX_BUDGET_TRACKED_ACCOUNTS = 256
MAX_BUDGET_TRACKED_MODELS = 512
#: Maximum tokens/usage samples retained for spend/rpm accounting per client.
MAX_BUDGET_RPM_SAMPLES = 240
PRIORITY_AGING_SECONDS = 15.0
#: Typed governor latency series schema. Version 1 mixed raw service
#: seconds and seconds-per-output-token in one EWMA/median; version 2
#: keeps them in separate typed series. A stored version below this
#: resets that model's contraction series on first observation -- old
#: mixed-unit state is never carried into the new release.
LATENCY_SERIES_VERSION = 2
#: Minimum ACTUAL (provider-reported, never estimated) output tokens for
#: an observation to enter the throughput contraction series. Shorter
#: generations are dominated by fixed overhead, not decode throughput,
#: so their per-token rate must not trigger contraction. They still
#: record raw duration for observability.
MIN_TOKENS_FOR_THROUGHPUT_CONTRACTION = 32


def _bounded_budget_identity_key(identity: str) -> str:
    """Map a caller-supplied identity to a LENGTH-BOUNDED shared-budget key.

    Mirrors ``_bounded_model_state_key`` so a short identity keeps its exact
    string and a long one cannot inflate memory or collide with a short one.
    """
    if len(identity) <= MAX_BUDGET_CLIENT_KEY_LENGTH:
        return identity
    digest = hashlib.sha256(identity.encode("utf-8")).hexdigest()[:32]
    return identity[:BUDGET_CLIENT_KEY_PREFIX_LENGTH] + "#" + digest


def _shared_scalar(name: str):
    """Property backed by the shared counter cell (see ``with_policy``).

    Plain instance attributes rebind on ``+=``: a policy view created
    by copying ``__dict__`` would silently stop sharing every int/str
    counter the moment either side incremented one. Routing the scalar
    counters through one shared dict keeps every view on the same
    live numbers while each keeps its own config policy.
    """

    def _get(self):
        return self._shared_counters[name]

    def _set(self, value):
        self._shared_counters[name] = value

    return property(_get, _set)


class SharedAdmissionBudget:
    """Gateway-wide hierarchical capacity budget shared by every controller.

    One instance of this object is handed to every ``AdmissionController`` in
    the process. It owns the GATEWAY-WIDE concurrency slot (and the other
    shared dimensions), so two controllers each configured with
    ``max_concurrent_global = 8`` can no longer collectively admit more than
    eight upstream requests: they both reserve from the same counter here.

    Hierarchy levels implemented, and the reservation order (all-or-nothing
    under one lock; a failed level rolls back the levels already taken in
    reverse order):

    1. gateway-wide concurrency        (enforced: ``max_concurrent_global``)
    2. per-provider concurrency        (enforced when the provider has an
                                       entry in ``provider_limits``
                                       (``FI_GW_PROVIDER_LIMITS``);
                                       otherwise tracked only)
    3. per-client concurrency          (enforced: ``max_concurrent_per_client``,
                                       overridden by a client quota's
                                       ``max_concurrent_requests`` when set)
    4. per-model/route concurrency     (tracked; the enforced per-model ceiling
                                       remains each controller's own
                                       ``_model_limit`` adaptive logic)

    NOT represented: the per-ACCOUNT level. The current data model
    (``GatewayConfig`` / ``RouteContext``) carries an environment (provider)
    identity but no distinct upstream account identity, so a per-account
    dimension would have to invent one silently. It is reserved for the
    integration wave, which owns ``fi_gateway.py`` and the credential model.

    Thread safety: every reservation and release happens under one lock, so a
    reservation is atomic across the whole implemented hierarchy -- a request
    either reserves every applicable budget or none of them, and no
    per-client or per-model slot is left dangling when the gateway-wide slot
    is unavailable.

    Exactly-once release: a reservation ticket carries a ``_released`` flag
    (the same pattern ``AdmissionController.release`` uses on admission
    tickets). A second release of the same ticket is counted in
    :attr:`accounting_anomalies` and touches no capacity.

    Bounded state: per-client / per-provider / per-model dictionaries are
    bounded in BOTH cardinality (``MAX_BUDGET_TRACKED_*``) and key length
    (``_bounded_budget_identity_key`` / ``_bounded_model_state_key``).
    Eviction is LRU over idle identities and NEVER discards a live
    reservation.
    """

    # Scalar counters live in ONE shared cell so every with_policy view
    # observes the same live numbers (properties below; never rebind
    # the cell itself after sharing).
    _gateway_active = _shared_scalar("gateway_active")
    _logical_requests_total = _shared_scalar("logical_requests_total")
    _logical_active = _shared_scalar("logical_active")
    _physical_attempts_total = _shared_scalar("physical_attempts_total")
    _estimated_input_tokens_total = _shared_scalar(
        "estimated_input_tokens_total")
    _output_token_reservations_total = _shared_scalar(
        "output_token_reservations_total")
    _estimated_spend_usd_total = _shared_scalar("estimated_spend_usd_total")
    accounting_anomalies = _shared_scalar("accounting_anomalies")
    _last_rejection_reason = _shared_scalar("last_rejection_reason")

    #: Mapping attributes shared by reference across policy views.
    _SHARED_MAPPINGS = (
        "_active_by_provider",
        "_credential_lru",
        "_active_by_credential",
        "_account_lru",
        "_active_by_account",
        "_client_lru",
        "_active_by_client",
        "_client_rpm",
        "_client_spend_usd",
        "_model_lru",
        "_active_by_model",
    )

    def __init__(self, config: GatewayConfig, clock=None):
        self.config = config
        self._clock = clock or time.monotonic
        self._lock = threading.Lock()
        self._controllers = weakref.WeakSet()
        self._shared_counters = {
            "gateway_active": 0,
            "logical_requests_total": 0,
            "logical_active": 0,
            "physical_attempts_total": 0,
            "estimated_input_tokens_total": 0,
            "output_token_reservations_total": 0,
            "estimated_spend_usd_total": 0.0,
            "accounting_anomalies": 0,
            "last_rejection_reason": "",
            # A weak reference keeps rotating wake order consistent across
            # with_policy() views without retaining a controller after reload.
            "wake_cursor_ref": None,
        }
        # --- Gateway-wide concurrency -----------------------------------
        self._gateway_active = 0
        # --- Per-dimension tracked state (bounded, LRU-evicted) ---------
        self._active_by_provider: "OrderedDict[str, int]" = OrderedDict()
        self._credential_lru: "OrderedDict[str, None]" = OrderedDict()
        self._active_by_credential: Dict[str, int] = {}
        #: Per-account active reservations. Same LRU-over-idle discipline as
        #: the provider/model dicts; the account identity is supplied by the
        #: caller (integration wave) from the router/model registry.
        self._account_lru: "OrderedDict[str, None]" = OrderedDict()
        self._active_by_account: Dict[str, int] = {}
        self._client_lru: "OrderedDict[str, None]" = OrderedDict()
        self._active_by_client: Dict[str, int] = {}
        self._client_rpm: Dict[str, deque] = {}
        self._client_spend_usd: Dict[str, float] = {}
        self._model_lru: "OrderedDict[str, None]" = OrderedDict()
        self._active_by_model: Dict[str, int] = {}
        # --- Logical vs physical accounting ------------------------------
        #: Logical client requests admitted (counted ONCE per client request,
        #: never per physical retry attempt).
        self._logical_requests_total = 0
        self._logical_active = 0
        #: Physical provider attempts, including every retry attempt.
        self._physical_attempts_total = 0
        # --- Extended admission accounting -------------------------------
        self._estimated_input_tokens_total = 0
        self._output_token_reservations_total = 0
        self._estimated_spend_usd_total = 0.0
        #: Releases that matched no outstanding reservation, and double
        #: releases of an already-released ticket. Non-zero means a caller
        #: bug that must be visible rather than clamped away.
        self.accounting_anomalies = 0

    # ---- construction -------------------------------------------------

    @classmethod
    def from_config(cls, config: GatewayConfig, clock=None) -> "SharedAdmissionBudget":
        """Build the shared budget from a ``GatewayConfig``.

        The gateway-wide limit is ``config.max_concurrent_global``; the shared
        per-client limit is ``config.max_concurrent_per_client``. This is the
        single place the gateway-wide concurrency limit is enforced, so every
        controller wired to the returned instance shares one budget.
        """
        return cls(config, clock=clock)

    def with_policy(self, config: GatewayConfig) -> "SharedAdmissionBudget":
        """New budget view sharing live counters under a new policy.

        Preparation (candidate generation) must never mutate the active
        budget: ``shared_budget.config = candidate`` would retarget
        in-flight admissions at an unpublished policy, and a later
        validation failure could not roll that back. Instead the new
        generation gets its own object aliasing the same lock and every
        live counter, so capacity held by old-generation requests stays
        visible while each generation enforces its own limits. Discarding
        the candidate (failed validation) leaves the active budget --
        policy and counters -- completely untouched.
        """
        # Sharing is by live reference, not by copy: scalar counters go
        # through the shared cell (a copied ``__dict__`` would silently
        # diverge on the first ``+=``), mappings are aliased, and the
        # lock is common so check-and-reserve stays atomic across views.
        new = SharedAdmissionBudget(config, clock=self._clock)
        new._shared_counters = self._shared_counters
        new._lock = self._lock
        new._controllers = self._controllers
        for attr in self._SHARED_MAPPINGS:
            setattr(new, attr, getattr(self, attr))
        return new

    def register_controller(self, controller: "AdmissionController") -> None:
        """Register a weak waiter reference for prompt cross-environment wakeups."""
        with self._lock:
            self._controllers.add(controller)

    def wake_waiters(self, exclude=None) -> None:
        """Notify peer controllers after a shared reservation is released.

        The controller releasing a slot is woken separately, after peers have
        had their first chance to claim it. This prevents its own continuously
        populated queue from winning every shared-capacity release.
        """
        with self._lock:
            registered = tuple(self._controllers)
            cursor_ref = self._shared_counters.get("wake_cursor_ref")
            cursor = cursor_ref() if cursor_ref is not None else None
            if cursor in registered:
                cursor_index = registered.index(cursor)
                registered = (
                    registered[cursor_index + 1:]
                    + registered[:cursor_index + 1]
                )
            controllers = tuple(
                controller for controller in registered
                if controller is not exclude
            )
            if controllers:
                # Advance from the first peer considered, not the last peer
                # notified. All peers still receive a wake, but a continuously
                # eligible first peer cannot monopolize every release.
                self._shared_counters["wake_cursor_ref"] = weakref.ref(
                    controllers[0]
                )
        for controller in controllers:
            controller._wake_from_shared_release()

    # ---- key bounding -------------------------------------------------

    @staticmethod
    def _client_key(client: str) -> str:
        return _bounded_budget_identity_key(client or "__anonymous__")

    @staticmethod
    def _provider_key(provider: str) -> str:
        return _bounded_budget_identity_key(provider or "__unknown__")

    @staticmethod
    def _model_key(model: str) -> str:
        return _bounded_model_state_key(model or "__unknown__")

    @staticmethod
    def _account_key(account: str) -> str:
        return _bounded_budget_identity_key(account or "__no_account__")

    @classmethod
    def _credential_key(cls, provider: str, account: str,
                        credential: str) -> str:
        """Bounded credential scope; logical ID deliberately omits version."""
        return cls._SCOPE_SEP.join((
            cls._scoped_segment(cls._provider_key(provider)),
            cls._scoped_segment(cls._account_key(account)),
            cls._scoped_segment(_bounded_budget_identity_key(
                credential or "__unknown_credential__")),
        ))

    def _touch_credential(self, key: str) -> None:
        self._credential_lru.pop(key, None)
        self._credential_lru[key] = None
        while len(self._credential_lru) > MAX_BUDGET_TRACKED_CLIENTS:
            victim = next((k for k in self._credential_lru
                           if self._active_by_credential.get(k, 0) == 0), None)
            if victim is None:
                break
            self._credential_lru.pop(victim, None)
            self._active_by_credential.pop(victim, None)

    #: Separator for qualified capacity keys. Segments are stripped of
    #: the separator before joining, so qualification is injective:
    #: distinct scope tuples never share a counter.
    _SCOPE_SEP = "\x1f"

    @classmethod
    def _scoped_segment(cls, segment: str) -> str:
        return segment.replace(cls._SCOPE_SEP, "_")

    @classmethod
    def _scoped_model_key(cls, provider: str, account: str,
                           model: str) -> str:
        """Model capacity key qualified by (provider, account, model).

        Two providers serving the same model name must not share model
        capacity or governor feedback: the counter is per serving scope,
        not per bare model string.
        """
        return cls._SCOPE_SEP.join((
            cls._scoped_segment(cls._provider_key(provider)),
            cls._scoped_segment(cls._account_key(account)),
            cls._scoped_segment(cls._model_key(model)),
        ))

    @classmethod
    def _scoped_client_key(cls, provider: str, account: str,
                           client: str) -> str:
        """Compatibility alias; shared client allowances are gateway-wide."""
        del provider, account
        return cls._client_key(client)

    # ---- eviction (never discards a live reservation) ------------------

    def _rollback_counter(self, table: Dict[str, int], key: str) -> None:
        """Undo one increment of a level counter.

        Uses the same safe idiom as release(): a missing key is not an
        error, it simply means the level was never taken.
        """
        count = table.get(key, 0)
        if count > 1:
            table[key] = count - 1
        elif count == 1:
            table.pop(key, None)
    def _touch_client(self, key: str) -> None:
        self._client_lru.pop(key, None)
        self._client_lru[key] = None
        while len(self._client_lru) > MAX_BUDGET_TRACKED_CLIENTS:
            # Evict the least-recently-used IDLE client. A client with an
            # in-flight reservation is pinned: evicting it would drop a live
            # counter and leak the reservation permanently.
            victim = next(
                (
                    k for k in self._client_lru
                    if self._active_by_client.get(k, 0) == 0
                ),
                None,
            )
            if victim is None:
                break  # every tracked client is live; legitimate steady state
            self._client_lru.pop(victim, None)
            self._client_rpm.pop(victim, None)
            self._client_spend_usd.pop(victim, None)

    def _touch_model(self, key: str) -> None:
        self._model_lru.pop(key, None)
        self._model_lru[key] = None
        while len(self._model_lru) > MAX_BUDGET_TRACKED_MODELS:
            victim = next(
                (
                    k for k in self._model_lru
                    if self._active_by_model.get(k, 0) == 0
                ),
                None,
            )
            if victim is None:
                break
            self._model_lru.pop(victim, None)

    def _touch_provider(self, key: str) -> None:
        # Ordered dict used as LRU; idle providers evicted past the cap. The
        # VALUE is the live reservation count: touching must refresh the
        # recency WITHOUT resetting it (pop-then-insert would zero a live
        # counter and every later release would record a phantom anomaly).
        count = self._active_by_provider.get(key, 0)
        self._active_by_provider[key] = count
        self._active_by_provider.move_to_end(key)
        while len(self._active_by_provider) > MAX_BUDGET_TRACKED_PROVIDERS:
            victim = next(
                (
                    k for k, v in self._active_by_provider.items() if v == 0
                ),
                None,
            )
            if victim is None:
                break
            self._active_by_provider.pop(victim, None)

    def _touch_account(self, key: str) -> None:
        # Same discipline as _touch_client: LRU over IDLE accounts; a live
        # reservation pins its account exactly like a live client.
        self._account_lru.pop(key, None)
        self._account_lru[key] = None
        while len(self._account_lru) > MAX_BUDGET_TRACKED_ACCOUNTS:
            victim = next(
                (
                    k for k in self._account_lru
                    if self._active_by_account.get(k, 0) == 0
                ),
                None,
            )
            if victim is None:
                break
            self._account_lru.pop(victim, None)

    def probe(self, client: str, provider: str = "", model: str = "",
              account: str = "", credential: str = "") -> str:
        """Check whether a reservation would succeed.

        Returns "" when a reservation would succeed, otherwise the rejection
        reason ("gateway_capacity", "provider_capacity", "client_capacity",
        "client_rate_limit", "client_spend_limit" or "account_capacity").
        Side-effect-free with respect to CAPACITY -- it reserves nothing and
        changes no counter -- but a non-empty result is recorded in
        ``_last_rejection_reason`` so the budget's diagnostic does not claim
        no refusal happened when it just refused someone. A successful probe
        resets that field to "".
        """
        with self._lock:
            reason = self._probe_locked(client, provider, model, account,
                                       credential=credential)
            self._last_rejection_reason = reason
            return reason

    def _probe_locked(self, client: str, provider: str, model: str,
                      account: str = "",
                      skip_rpm_count: bool = False,
                      credential: str = "") -> str:
        if self._gateway_active >= self.config.max_concurrent_global:
            return "gateway_capacity"
        provider_key = self._provider_key(provider)
        provider_limit = self._provider_limit_locked(provider_key)
        if provider_limit > 0 and self._active_by_provider.get(
                provider_key, 0) >= provider_limit:
            return "provider_capacity"
        # Quota grants are configured under bare names and apply to every
        # scope that name appears in; occupancy counters are scope-qualified
        # so one identity cannot consume another scope's allowance.
        quota_key = self._client_key(client)
        client_limit = self._client_limit_locked(quota_key)
        if self._active_by_client.get(quota_key, 0) >= client_limit:
            return "client_capacity"
        rpm = self._client_rpm_limit_locked(quota_key)
        if rpm and not skip_rpm_count and self._client_rpm_count_locked(
                quota_key) >= rpm:
            return "client_rate_limit"
        # Spend is global per client identity: one wallet across routes.
        if self._client_over_spend_locked(quota_key):
            return "client_spend_limit"
        account_key = self._account_key(account)
        account_limit = self._account_limit_locked(account_key)
        if account_limit > 0 and self._active_by_account.get(
                account_key, 0) >= account_limit:
            return "account_capacity"
        if credential:
            credential_key = self._credential_key(
                provider, account, credential)
            credential_limit = max(1, int(getattr(
                self.config, "max_concurrent_per_credential",
                self.config.max_concurrent_per_client) or
                self.config.max_concurrent_per_client))
            if self._active_by_credential.get(credential_key, 0) >= credential_limit:
                return "credential_capacity"
        return ""

    def _provider_limit_locked(self, provider_key: str) -> int:
        """Per-provider concurrency cap, or 0 when TRACKED-only.

        Read from the explicit ``provider_limits`` map keyed by provider
        name (``FI_GW_PROVIDER_LIMITS``). No entry for the provider means
        the level is tracked but not independently limited, preserving
        the historical behavior for unconfigured upstreams.
        """
        for name, limit in (self.config.provider_limits or {}).items():
            if self._provider_key(name) == provider_key:
                return max(0, int(limit))
        return 0

    def _account_limit_locked(self, account_key: str) -> int:
        """Per-account concurrency limit, or 0 when TRACKED-only.

        Enforcement is discoverable from the EXISTING ``client_quotas`` map
        using the account name as the quota key (the same
        ``max_concurrent_requests`` key the per-client level reads). No
        configured quota for the account means the level is tracked but not
        independently limited.
        """
        for name, quotas in self.config.client_quotas.items():
            if self._account_key(name) == account_key:
                return max(0, int(quotas.get("max_concurrent_requests") or 0))
        return 0

    def _client_limit_locked(self, client_key: str) -> int:
        # Per-client quota override (configured spending/quota grants) wins
        # over the base per-client concurrency when it is tighter.
        limit = self.config.max_concurrent_per_client
        for name, quotas in self.config.client_quotas.items():
            if self._client_key(name) == client_key:
                override = int(quotas.get("max_concurrent_requests") or 0)
                if override > 0:
                    limit = min(limit, override) if limit > 0 else override
                break
        return max(1, limit)

    def _client_rpm_limit_locked(self, client_key: str) -> int:
        for name, quotas in self.config.client_quotas.items():
            if self._client_key(name) == client_key:
                return max(0, int(quotas.get("max_requests_per_minute") or 0))
        return 0

    def _client_spend_limit_locked(self, client_key: str) -> float:
        for name, quotas in self.config.client_quotas.items():
            if self._client_key(name) == client_key:
                daily = float(quotas.get("max_daily_spend_usd") or 0.0)
                monthly = float(quotas.get("max_monthly_spend_usd") or 0.0)
                return min(v for v in (daily, monthly) if v > 0) if (
                    daily > 0 or monthly > 0
                ) else 0.0
        return 0.0

    def _client_rpm_count_locked(self, client_key: str) -> int:
        window = self._client_rpm.get(client_key)
        if not window:
            return 0
        cutoff = self._clock() - 60.0
        while window and window[0] <= cutoff:
            window.popleft()
        return len(window)

    def _client_over_spend_locked(self, client_key: str) -> bool:
        limit = self._client_spend_limit_locked(client_key)
        if limit <= 0:
            return False
        return self._client_spend_usd.get(client_key, 0.0) >= limit

    # ---- atomic hierarchical reservation --------------------------------

    #: Rejection reason to the budget level that produced it. Used to
    #: fill :class:`AdmissionDecision` without re-deriving scope.
    _REJECTION_SCOPES = {
        "gateway_capacity": "gateway",
        "provider_capacity": "provider",
        "client_capacity": "client",
        "client_rate_limit": "client",
        "client_spend_limit": "client",
        "account_capacity": "account",
        "credential_capacity": "provider_credential",
    }

    def decide(self, client: str, provider: str = "", model: str = "",
               account: str = "",
               logical: Optional["LogicalRequestTicket"] = None,
               credential: str = ""
               ) -> "AdmissionDecision":
        """Atomically attempt every applicable budget level, or none.

        Reservation order: gateway-wide -> provider -> client -> account ->
        model (matching the audit's hierarchy). All levels are taken under
        one lock; if any level is unavailable, the levels already taken are
        released in reverse order, so a refused admission never leaves a
        dangling slot at any level.

        Returns an :class:`AdmissionDecision` carrying the
        :class:`SharedReservation` ticket on success (release it exactly
        once via :meth:`release`) or the denial reason and scope on
        refusal. The reason is computed under the same lock as the
        capacity check, so concurrent denials for different scopes always
        observe their own accurate reason.

        When ``logical`` (a ticket from :meth:`begin_logical_request`)
        is provided, the logical request already consumed its one RPM
        quota unit at begin time: this attempt records a physical
        observation against the ticket without consuming another RPM
        unit, so retries never amplify the rate quota. Without a ticket
        (legacy production path) each granted attempt still consumes one
        RPM unit; threading tickets through the coordinator retry path
        is the follow-on that retires that legacy behavior.
        """
        # Client fairness is gateway-wide: routing one client to several
        # environments must not multiply its shared concurrency allowance.
        client_key = self._client_key(client)
        provider_key = self._provider_key(provider)
        account_key = self._account_key(account)
        model_key = self._scoped_model_key(provider, account, model)
        credential_key = (self._credential_key(provider, account, credential)
                          if credential else "")
        with self._lock:
            reason = self._probe_locked(
                client, provider, model, account,
                skip_rpm_count=logical is not None,
                credential=credential)
            if reason:
                self._last_rejection_reason = reason
                return AdmissionDecision(
                    reservation=None,
                    rejection_scope=self._REJECTION_SCOPES.get(
                        reason, ""),
                    rejection_reason=reason,
                )
            # --- take, in hierarchy order, under one lock ---------------
            self._gateway_active += 1
            taken = set()
            taken.add("gateway")
            try:
                self._active_by_provider[provider_key] = (
                    self._active_by_provider.get(provider_key, 0) + 1
                )
                taken.add("provider")
                # The marker is recorded BEFORE the touch helper so
                # that a raising helper still unwinds the counter.
                self._touch_provider(provider_key)
                self._active_by_client[client_key] = (
                    self._active_by_client.get(client_key, 0) + 1
                )
                taken.add("client")
                # The marker is recorded BEFORE the touch helper so
                # that a raising helper still unwinds the counter.
                self._touch_client(client_key)
                self._active_by_account[account_key] = (
                    self._active_by_account.get(account_key, 0) + 1
                )
                taken.add("account")
                # The marker is recorded BEFORE the touch helper so
                # that a raising helper still unwinds the counter.
                self._touch_account(account_key)
                if credential_key:
                    self._active_by_credential[credential_key] = (
                        self._active_by_credential.get(credential_key, 0) + 1)
                    taken.add("credential")
                    self._touch_credential(credential_key)
                if logical is not None:
                    # The logical request consumed its one RPM unit at
                    # begin time; this physical attempt only observes.
                    logical.attempts += 1
                    taken.add("logical_attempt")
                else:
                    window = self._client_rpm.setdefault(
                        client_key, deque(maxlen=MAX_BUDGET_RPM_SAMPLES)
                    )
                    window.append(self._clock())
                    taken.add("rpm")
                self._active_by_model[model_key] = (
                    self._active_by_model.get(model_key, 0) + 1
                )
                taken.add("model")
                # The marker is recorded BEFORE the touch helper so
                # that a raising helper still unwinds the counter.
                self._touch_model(model_key)
                self._logical_requests_total += 1
                taken.add("logical_total")
                self._logical_active += 1
                taken.add("logical_active")
                # Every successful reserve is one physical execution
                # attempt at the real admission boundary. The ticketed
                # logical-request API (begin/record/complete) is still
                # test-only, so without this the production
                # physical_attempts_total stayed 0 while logical counts
                # grew -- a misleading dashboard. Retries re-enter via
                # reserve(), so each physical attempt stays visible
                # here; per-logical RPM quota split is follow-on work.
                self._physical_attempts_total += 1
                taken.add("physical_total")
            except Exception:
                # Roll back EXACTLY what was taken, in reverse order.
                #
                # Only a level that was actually incremented is
                # unwound.  Decrementing a counter that was never
                # incremented would raise KeyError and mask the
                # original error; leaving a taken counter in place
                # would leak a capacity slot for ever.  Each rollback
                # uses the same safe idiom as release().
                if "model" in taken:
                    self._rollback_counter(self._active_by_model, model_key)
                if "logical_attempt" in taken and logical is not None:
                    logical.attempts = max(0, logical.attempts - 1)
                if "rpm" in taken:
                    rpm_window = self._client_rpm.get(client_key)
                    if rpm_window:
                        try:
                            rpm_window.pop()
                        except IndexError:
                            pass
                        if not rpm_window:
                            self._client_rpm.pop(client_key, None)
                if "account" in taken:
                    self._rollback_counter(self._active_by_account, account_key)
                if "credential" in taken:
                    self._rollback_counter(self._active_by_credential,
                                           credential_key)
                if "client" in taken:
                    self._rollback_counter(self._active_by_client, client_key)
                if "provider" in taken:
                    self._rollback_counter(self._active_by_provider, provider_key)
                if "gateway" in taken:
                    self._gateway_active = max(0, self._gateway_active - 1)
                if "logical_active" in taken:
                    self._logical_active = max(0, self._logical_active - 1)
                if "logical_total" in taken:
                    self._logical_requests_total = max(
                        0, self._logical_requests_total - 1)
                if "physical_total" in taken:
                    self._physical_attempts_total = max(
                        0, self._physical_attempts_total - 1)
                raise
            reservation = SharedReservation(
                client_key=client_key,
                provider_key=provider_key,
                account_key=account_key,
                model_key=model_key,
                credential_key=credential_key,
            )
            self._last_rejection_reason = ""
            return AdmissionDecision(reservation=reservation)

    def reserve(self, client: str, provider: str = "", model: str = "",
                account: str = "",
                logical: Optional["LogicalRequestTicket"] = None,
                credential: str = ""
                ) -> Optional["SharedReservation"]:
        """Compatibility wrapper around :meth:`decide`.

        Returns the ticket on success or ``None`` on refusal. New code
        must use :meth:`decide` and read the denial reason from the
        returned decision instead of the shared
        :attr:`last_rejection_reason` diagnostic, which a concurrent
        thread may overwrite between the refusal and the read.
        """
        return self.decide(
            client, provider, model, account=account,
            logical=logical, credential=credential).reservation

    #: Last refusal reason observed by :meth:`decide` ("" after a success).
    #: Best-effort process-wide diagnostic only: concurrent denials for
    #: different scopes overwrite each other here. Never reconstruct a
    #: request-specific reason from this field; use the
    #: :class:`AdmissionDecision` returned to the denied caller.
    _last_rejection_reason = ""

    @property
    def last_rejection_reason(self) -> str:
        return self._last_rejection_reason

    # ---- exactly-once release ---------------------------------------------

    def release(self, reservation: "SharedReservation") -> None:
        """Release a reservation EXACTLY ONCE.

        A second release of the same ticket is counted in
        :attr:`accounting_anomalies` and touches no capacity, mirroring
        ``AdmissionController.release``'s ticket-once guard.
        """
        if reservation is None:
            with self._lock:
                self.accounting_anomalies += 1
            return
        with self._lock:
            if getattr(reservation, "_released", False):
                self.accounting_anomalies += 1
                return
            reservation._released = True
            self._gateway_active = max(0, self._gateway_active - 1)
            for index, key in enumerate((
                    reservation.model_key, reservation.client_key,
                    reservation.account_key, reservation.provider_key,
                    reservation.credential_key)):
                table = (self._active_by_model, self._active_by_client,
                         self._active_by_account,
                         self._active_by_provider,
                         self._active_by_credential)[index]
                if not key:
                    continue
                count = table.get(key, 0)
                if count > 1:
                    table[key] = count - 1
                elif count == 1:
                    table.pop(key, None)
                else:
                    # A release with no matching reservation is an
                    # accounting error; count it rather than clamping.
                    self.accounting_anomalies += 1
            self._logical_active = max(0, self._logical_active - 1)

    # ---- logical vs physical accounting ------------------------------------

    def begin_logical_request(self, client: str, provider: str = "",
                              model: str = "",
                              account: str = "") -> Optional["LogicalRequestTicket"]:
        """Open ONE logical client request for quota/spend accounting.

        A logical request is counted once no matter how many physical provider
        attempts (retries) it makes. Returns a ticket, or ``None`` when a
        configured per-client rate-limit or spend quota refuses it.

        Quota/limit lookups and the RPM sliding window use the bare client
        identity across routes, so one client cannot multiply its allowance
        by switching provider/account. Spend is global per client as well.
        """
        quota_key = self._client_key(client)
        window_key = quota_key
        with self._lock:
            rpm = self._client_rpm_limit_locked(quota_key)
            if rpm and self._client_rpm_count_locked(window_key) >= rpm:
                self._last_rejection_reason = "client_rate_limit"
                return None
            if self._client_over_spend_locked(quota_key):
                self._last_rejection_reason = "client_spend_limit"
                return None
            # The logical request itself is the rpm quota unit: record it in
            # the sliding window here. Physical attempts are recorded via
            # record_physical_attempt() and deliberately do NOT consume rpm
            # units -- retries must not evade or amplify the quota.
            window = self._client_rpm.setdefault(
                window_key, deque(maxlen=MAX_BUDGET_RPM_SAMPLES)
            )
            window.append(self._clock())
            return LogicalRequestTicket(
                client_key=quota_key,
                provider_key=self._provider_key(provider),
                model_key=self._model_key(model),
            )

    def record_physical_attempt(self, ticket: "LogicalRequestTicket") -> int:
        """Record one physical provider attempt for a logical request.

        Retries must not evade quotas or undercount costs: the logical request
        stays a single quota unit while each physical attempt is separately
        visible. Returns the attempt number (1-based).
        """
        if ticket is None:
            with self._lock:
                self.accounting_anomalies += 1
            return 0
        with self._lock:
            ticket.attempts += 1
            self._physical_attempts_total += 1
            return ticket.attempts

    def record_usage(self, ticket: "LogicalRequestTicket",
                     estimated_input_tokens: int = 0,
                     output_tokens: int = 0,
                     estimated_cost_usd: float = 0.0) -> None:
        """Accrue token/spend accounting against ONE logical request.

        Estimated input tokens and output-token reservations are counted once
        per logical request (not per attempt), and any estimated cost accrues
        toward the client's configured spending limit.
        """
        if ticket is None:
            with self._lock:
                self.accounting_anomalies += 1
            return
        with self._lock:
            self._estimated_input_tokens_total += max(0, int(estimated_input_tokens))
            self._output_token_reservations_total += max(0, int(output_tokens))
            spend = max(0.0, float(estimated_cost_usd))
            self._estimated_spend_usd_total += spend
            self._client_spend_usd[ticket.client_key] = (
                self._client_spend_usd.get(ticket.client_key, 0.0) + spend
            )

    def complete_logical_request(self, ticket: "LogicalRequestTicket") -> None:
        """Close a logical request once, when its final attempt settles."""
        if ticket is None:
            return
        with self._lock:
            ticket.closed = True

    # ---- status ------------------------------------------------------------

    def snapshot(self) -> Dict[str, Any]:
        """Diagnostic snapshot; the gateway-wide figure here is authoritative."""
        with self._lock:
            return {
                "gateway_wide": {
                    "active": self._gateway_active,
                    "limit": self.config.max_concurrent_global,
                },
                "active_by_provider": dict(self._active_by_provider),
                "active_by_client": dict(self._active_by_client),
                "active_by_account": dict(self._active_by_account),
                "active_by_model": dict(self._active_by_model),
                # Credential keys are intentionally not returned: even
                # stable IDs are identity data and must not leak in metrics.
                "active_credential_scopes": sum(
                    1 for count in self._active_by_credential.values()
                    if count
                ),
                "tracked_clients": len(self._client_lru),
                "tracked_accounts": len(self._account_lru),
                "tracked_models": len(self._model_lru),
                "accounting_anomalies": self.accounting_anomalies,
                "logical_requests_total": self._logical_requests_total,
                "logical_active": self._logical_active,
                "physical_attempts_total": self._physical_attempts_total,
                "estimated_input_tokens_total":
                    self._estimated_input_tokens_total,
                "output_token_reservations_total":
                    self._output_token_reservations_total,
                "estimated_spend_usd_total": round(
                    self._estimated_spend_usd_total, 6
                ),
                "last_rejection_reason": self._last_rejection_reason,
                "hierarchy_levels": {
                    "gateway_wide": "enforced",
                    "provider": "tracked",
                    "client": "enforced",
                    "account": (
                        "represented: enforced when a max_concurrent_requests "
                        "quota names the account in client_quotas; tracked "
                        "(atomically reserved/released, not independently "
                        "limited) otherwise. Account identity is plumbed in "
                        "by the caller from RouteTarget.account / "
                        "ModelSpec.account."
                    ),
                    "credential": "enforced per selected logical credential; "
                                  "rotated versions share one scope",
                    "model_route": "tracked; enforced per-model ceilings "
                                   "remain in AdmissionController",
                },
                "limits": {
                    "max_tracked_clients": MAX_BUDGET_TRACKED_CLIENTS,
                    "max_tracked_providers": MAX_BUDGET_TRACKED_PROVIDERS,
                    "max_tracked_accounts": MAX_BUDGET_TRACKED_ACCOUNTS,
                    "max_tracked_models": MAX_BUDGET_TRACKED_MODELS,
                    "max_client_key_length": MAX_BUDGET_CLIENT_KEY_LENGTH,
                },
            }

    # ---- test/observation helpers --------------------------------------------

    @property
    def gateway_active(self) -> int:
        """Current gateway-wide concurrent reservations (lock-protected read)."""
        with self._lock:
            return self._gateway_active

    @property
    def physical_attempts_total(self) -> int:
        with self._lock:
            return self._physical_attempts_total

    @property
    def logical_requests_total(self) -> int:
        with self._lock:
            return self._logical_requests_total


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
                 "credential_key", "_released")

    def __init__(self, client_key: str, provider_key: str, model_key: str,
                 account_key: str = "", credential_key: str = ""):
        self.client_key = client_key
        self.provider_key = provider_key
        self.account_key = account_key
        self.model_key = model_key
        self.credential_key = credential_key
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


#: Process-wide graceful-drain switch (operator control plane).
#: Set by the control interface; read by every AdmissionController
#: (including ones built later by a config-generation reload), so a
#: drain issued before a reload still denies new admissions after it.
#: Per-controller ``_draining`` remains for instance-scoped tests and
#: status; the effective gate is the OR of both.
_GATEWAY_DRAIN_LOCK = threading.Lock()
_GATEWAY_DRAIN_ACTIVE = False


def set_gateway_draining(draining: bool = True) -> bool:
    """Set the process-wide drain switch. Returns the previous value."""
    global _GATEWAY_DRAIN_ACTIVE
    with _GATEWAY_DRAIN_LOCK:
        previous = _GATEWAY_DRAIN_ACTIVE
        _GATEWAY_DRAIN_ACTIVE = bool(draining)
        return previous


def is_gateway_draining() -> bool:
    """Process-wide drain switch. Never raises."""
    try:
        with _GATEWAY_DRAIN_LOCK:
            return bool(_GATEWAY_DRAIN_ACTIVE)
    except Exception:
        return False


class AdmissionController:
    """
    Global admission controller shared across all clients.

    Thread-safe. All state protected by a single lock + condition variable.
    """

    def __init__(self, config: GatewayConfig, clock=None, route: Optional[RouteContext] = None,
                 shared_budget: Optional["SharedAdmissionBudget"] = None,
                 account: str = ""):
        self.config = config
        self._clock = clock or time.monotonic
        #: The environment this controller governs. A listener serving several
        #: environments builds one controller each, so a 429, a degraded 5xx
        #: streak, or an open circuit in one environment cannot throttle or
        #: open circuits against another.
        self.route = route or RouteContext(
            environment=config.provider_id,
            upstream_root=config.upstream,
            forwarded_path="/",
        )
        #: Optional GATEWAY-WIDE hierarchical budget shared by every
        #: controller in the process. When ``None`` (the default), this
        #: controller behaves exactly as before: its own ``_active_count``
        #: against its own ``max_concurrent_global``. When provided, every
        #: admission additionally reserves from the shared budget atomically,
        #: and every release releases it exactly once, in lockstep with the
        #: local accounting, so the two can never diverge.
        self.shared_budget = shared_budget
        #: Optional UPSTREAM ACCOUNT identity this controller serves (from
        #: the router/model registry, e.g. ``RouteTarget.account`` /
        #: ``ModelSpec.account``). Forwarded into every shared-budget
        #: probe/reserve so the per-account hierarchy level is reserved and
        #: released atomically with the rest. Empty means "no account known":
        #: the level reserves under the bounded ``__no_account__`` key and
        #: behaves exactly as before this parameter existed.
        self.account = account

        self._lock = threading.Lock()
        self._condition = threading.Condition(self._lock)
        self._shutdown = False
        # Graceful-drain flag (operator control plane): when set, new
        # admissions are rejected with ``gateway_draining`` while
        # in-flight requests run to completion. Unlike ``_shutdown``,
        # the queue is left intact and the flag is reversible via
        # ``set_draining(False)``. Inherits the process-wide switch
        # so controllers built by a later config generation start
        # drained when a drain is already in effect.
        self._draining = is_gateway_draining()
        if self.shared_budget is not None:
            self.shared_budget.register_controller(self)

        # Concurrency tracking
        self._active_count = 0
        self._active_by_client: Dict[str, int] = defaultdict(int)
        self._active_by_priority: Dict[int, int] = defaultdict(int)
        self._active_by_model: Dict[str, int] = defaultdict(int)
        #: LRU index of the model keys tracked in the per-model dicts above.
        #: Model identities are client-supplied, so every per-model structure
        #: must be bounded together through this one index: a read of an
        #: unknown model must not create state, and when the index exceeds
        #: MAX_TRACKED_MODELS the least-recently-used model is evicted across
        #: all of them at once (protected state pins it; see _evict_models).
        self._model_lru: "OrderedDict[str, None]" = OrderedDict()
        self._model_limits: Dict[str, int] = {}
        self._model_paused_until: Dict[str, float] = {}
        self._model_pause_reason: Dict[str, str] = {}
        self._model_successes: Dict[str, int] = defaultdict(int)
        self._model_ewma_latency: Dict[str, float] = {}
        self._model_latency_baseline: Dict[str, float] = {}
        #: Bounded rolling window of upstream service-time samples per model,
        #: used to derive the contraction baseline.
        self._model_latency_samples: Dict[str, deque] = {}
        #: Count of latency-triggered contractions, per model. Observable so a
        #: test (or an operator) can tell "the limit never moved" from "it moved
        #: and came back"; without it the contraction is invisible in telemetry.
        self._latency_contractions: Dict[str, int] = defaultdict(int)
        #: Last latency-triggered contraction time per model, for the hold-down.
        #: ``-inf`` means "never", so the first contraction is never blocked by
        #: the hold-down regardless of where the clock starts.
        self._model_last_contraction: Dict[str, float] = defaultdict(
            lambda: float("-inf")
        )
        #: Whether each model's latency sample is normalised to seconds per
        #: output token, so the exposed EWMA and baseline are interpretable.
        #: v2: the contraction series holds ONLY seconds-per-output-token
        #: from actual (provider-reported) usage; raw service seconds live
        #: in the separate service series below and never contract.
        self._model_latency_basis: Dict[str, str] = {}
        #: Typed-series schema version per model. Below
        #: LATENCY_SERIES_VERSION the v1 mixed-unit contraction state is
        #: discarded on first observation (never migrated).
        self._model_latency_version: Dict[str, int] = {}
        #: Raw service-duration series (observability only): every
        #: successful response records here, including missing/short
        #: usage. Never feeds contraction.
        self._model_service_samples: Dict[str, deque] = {}
        self._model_service_ewma: Dict[str, float] = {}
        #: First-semantic-event (TTFT) series, seconds (observability
        #: only). Populated when the caller reports it; never contracts.
        self._model_ttft_samples: Dict[str, deque] = {}
        #: Observation counts per model: {"normalized": n, "raw": n}.
        self._model_latency_observations: Dict[str, Dict[str, int]] = {}
        #: Basis + counts captured at the most recent latency-triggered
        #: contraction, so every adaptive limit change carries its metric
        #: basis. {"basis": str, "normalized_observations": int, "at": float}
        self._model_last_contraction_detail: Dict[str, Dict[str, Any]] = {}
        self._model_last_recovery: Dict[str, float] = defaultdict(float)

        # Health state is account/admission pressure. Per-route availability
        # lives in ``_circuits`` and deliberately does not conflate 429/auth
        # with infrastructure failure.
        self._health_state = "healthy"
        self._degraded_since = 0.0

        self._endpoint_id = self.route.endpoint
        self._provider_id = self.route.environment
        self._circuits: Dict[str, RouteCircuit] = {}
        self._last_rejection_reason = ""

        # 5xx circuit-breaking
        self._5xx_timestamps: List[float] = []
        #: 5xx timestamps split by model (and the unattributed remainder) so
        #: environment-wide degradation can require evidence of breadth rather
        #: than reacting to one model's streak.
        self._recent_5xx_by_model: Dict[str, List[float]] = defaultdict(list)
        self._recent_5xx_unattributed: List[float] = []
        #: Transport-error timestamps split by model, mirroring the 5xx split, so
        #: a transport outage across several distinct models degrades the whole
        #: environment on the same breadth evidence -- while one model's transport
        #: fault stays contained in its own circuit and does not remove capacity
        #: from healthy models (the previous code degraded on any single OPEN).
        self._recent_transport_error_by_model: Dict[str, List[float]] = defaultdict(list)

        # 429 cooldown is tracked independently by declared scope. Unknown
        # provider scope is enforced account-wide but stays labelled unknown.
        self._account_rate_limit = RateLimitState()
        self._model_rate_limits: OrderedDict[str, RateLimitState] = OrderedDict()
        self._max_model_rate_limit_states = 64
        self._last_attempt_diagnostics: Dict[str, Any] = {}
        self._token_calibration: Dict[str, Dict[str, float]] = {}
        self._request_fingerprint_key = os.urandom(32)
        self._recent_large_requests: OrderedDict[str, Dict[str, Any]] = OrderedDict()
        self._last_large_request_diagnostic: Dict[str, Any] = {}

        # Queue
        self._queue: deque = deque()  # (event, client, priority, model)

        # Stats
        self._total_requests = 0
        self._total_429s = 0
        self._total_5xxs = 0
        self._total_transport_errors = 0
        self._last_429_time = 0.0
        self._last_retry_after = ""

        # Sliding windows
        self._recent_5xx_window: List[float] = []
        self._recent_429_window: List[float] = []
        self._recent_transport_error_window: List[float] = []
        self._recent_request_times: List[float] = []

        # Per-client tracking
        self._client_inflight: Dict[str, int] = defaultdict(int)
        #: Queued tickets per client, maintained alongside ``_queue`` so the
        #: admission guard does not have to scan the deque on every request.
        self._client_queued: Dict[str, int] = defaultdict(int)
        #: Historical request totals per client. Statistics, not admission state,
        #: so they may be evicted once the dictionary reaches ``max_client_history``.
        self._client_total: Dict[str, int] = defaultdict(int)
        #: Releases that matched no outstanding admission. Non-zero means the
        #: release accounting has a caller bug, which must not be hidden by
        #: clamping a counter to zero.
        self._accounting_anomalies: int = 0

        # Adaptive recovery
        self._last_recovery_attempt = 0.0
        self._fair_cursor: Dict[int, str] = {}

    # ---- internal helpers ----

    def _is_in_cooldown(self) -> bool:
        return self._clock() < self._account_rate_limit.not_before

    def _cooldown_remaining(self) -> float:
        return max(0.0, self._account_rate_limit.not_before - self._clock())

    def _prune_windows(self):
        now = self._clock()
        cutoff = now - self.config.circuit_breaker_window_seconds
        self._recent_5xx_window = [t for t in self._recent_5xx_window if t > cutoff]
        self._recent_429_window = [t for t in self._recent_429_window if t > cutoff]
        self._recent_transport_error_window = [t for t in self._recent_transport_error_window if t > cutoff]
        self._recent_request_times = [t for t in self._recent_request_times if t > now - 60.0]
        for model_key, failures in list(self._recent_5xx_by_model.items()):
            pruned = [t for t in failures if t > cutoff]
            if pruned:
                self._recent_5xx_by_model[model_key] = pruned
            else:
                del self._recent_5xx_by_model[model_key]
        for model_key, failures in list(self._recent_transport_error_by_model.items()):
            pruned = [t for t in failures if t > cutoff]
            if pruned:
                self._recent_transport_error_by_model[model_key] = pruned
            else:
                del self._recent_transport_error_by_model[model_key]
        self._recent_5xx_unattributed = [
            t for t in self._recent_5xx_unattributed if t > cutoff
        ]

    def _route(self, model: str) -> RouteCircuit:
        canonical = canonical_model_id(model) or "__unknown__"
        # Use the BOUNDED key everywhere state is keyed by the model. The
        # circuit's .model attribute and its circuit id must hold this key too:
        # build_circuit_id embeds the model id inside the circuit id string, so
        # passing the raw canonical id there would retain the full long string
        # twice per circuit.
        canonical = _bounded_model_state_key(canonical)
        circuit_id = build_circuit_id(
            canonical, self._provider_id, self._endpoint_id
        )
        route = self._circuits.get(circuit_id)
        if route is None:
            route = RouteCircuit(
                self.config, circuit_id, canonical,
                self._provider_id, self._endpoint_id, clock=self._clock,
            )
            self._circuits[circuit_id] = route
            # A new circuit is per-model state the client chose; register it
            # in the LRU index so the same eviction pass that bounds the
            # per-model dicts also bounds the circuit table. OPEN/HALF_OPEN
            # circuits are pinned by _model_state_protected and never evicted.
            self._touch_model(canonical)
        return route

    def _model_key(self, model: str) -> str:
        # Consistency invariant: this key and the key used inside _route() for
        # the same model MUST be the same string, or the LRU index, per-model
        # dicts and the circuit table would disagree (and eviction would stop
        # matching circuits to models). Both go through canonical_model_id()
        # then _bounded_model_state_key().
        return _bounded_model_state_key(
            canonical_model_id(model) or "__unknown__"
        )

    #: Per-model dicts keyed by the same model key. Eviction must sweep all of
    #: them together so no orphaned state survives its identity.
    _MODEL_STATE_DICTS = (
        "_active_by_model", "_model_limits", "_model_paused_until",
        "_model_pause_reason", "_model_successes", "_model_ewma_latency",
        "_model_latency_baseline", "_model_latency_samples",
        "_latency_contractions", "_model_last_contraction",
        "_model_latency_basis", "_model_last_recovery", "_token_calibration",
        "_model_latency_version", "_model_service_samples",
        "_model_service_ewma", "_model_ttft_samples",
        "_model_latency_observations", "_model_last_contraction_detail",
    )

    def _touch_model(self, model_key: str) -> None:
        """Mark a model key recently used in the LRU index and evict if over cap.

        Called (under the condition lock) whenever a model's state is
        meaningfully created or updated. Live reservations, active cooldowns,
        active model throttles and non-CLOSED circuits are pinned: evicting
        them would drop an in-flight reservation's counter, forget a 429
        backoff, or discard recovery state mid-probe.
        """
        lru = self._model_lru
        lru.pop(model_key, None)
        lru[model_key] = None
        if len(lru) <= MAX_TRACKED_MODELS:
            return
        now = self._clock()
        for key in list(lru):
            if len(lru) <= MAX_TRACKED_MODELS:
                break
            if self._model_state_protected(key, now):
                continue
            self._evict_model_state(key)
        # Every tracked model may be pinned (e.g. one stalled in-flight
        # request per model). That is a legitimate steady state: stop without
        # raising rather than discarding protected state.

    def _model_state_protected(self, model_key: str, now: float) -> bool:
        """Whether evicting ``model_key`` would drop live or cooldown state."""
        if self._active_by_model.get(model_key, 0) > 0:
            return True
        if self._model_paused_until.get(model_key, 0.0) > now:
            return True
        state = self._model_rate_limits.get(model_key)
        if state is not None and (
            state.not_before > now
            or (state.failure_streak > 0 and state.not_before > 0)
        ):
            return True
        circuit = self._circuits.get(
            build_circuit_id(model_key, self._provider_id, self._endpoint_id)
        )
        if circuit is not None and circuit.state != "CLOSED":
            # An OPEN or HALF_OPEN circuit holds cooldown/recovery state that
            # must survive (test_edge_rejection / integration HALF_OPEN).
            return True
        return False

    def _evict_model_state(self, model_key: str) -> None:
        """Remove every trace of one model key. Lock must be held."""
        for attr in self._MODEL_STATE_DICTS:
            getattr(self, attr).pop(model_key, None)
        self._model_rate_limits.pop(model_key, None)
        self._model_lru.pop(model_key, None)
        # Circuits outlive model eviction only while they hold recovery
        # state; a CLOSED circuit carries nothing that a fresh one would not.
        for circuit_id in [
            cid for cid, route in self._circuits.items()
            if route.model == model_key and route.state == "CLOSED"
        ]:
            del self._circuits[circuit_id]

    def _model_limit(self, model: str) -> int:
        key = self._model_key(model)
        limit = self._model_limits.get(key)
        if limit is not None:
            return limit
        # Side-effect free for an untracked model: the computed default is
        # deterministic, so materialising an entry here would let a plain
        # admission check grow per-model state for a model never admitted.
        configured = self.config.max_concurrent_per_model
        return max(1, configured or self.config.max_concurrent_global)

    def _any_circuit(self, state: str) -> bool:
        return any(route.state == state for route in self._circuits.values())

    def _effective_max_concurrent(self) -> int:
        if self._is_in_cooldown():
            return self.config.cooldown_max_concurrent
        elif self._health_state == "degraded":
            return self.config.degraded_max_concurrent
        return self.config.max_concurrent_global

    def _is_recovery_probe(self, model: str) -> bool:
        """
        Whether this request may serve as the circuit's own recovery probe.

        A HALF_OPEN circuit exists precisely to let one request through so it can
        earn a success and close. If ordinary capacity and degraded-state rules
        also reject that request, the breaker becomes unable to recover: it can
        never observe the success required to close it. That is self-defeating,
        and it is how this gateway ended up permanently degraded against a
        provider that was answering in well under a second.

        Recognizes both an already-HALF_OPEN circuit and an OPEN one whose
        recovery window has elapsed. The second case is the common one: the
        window elapsing does not by itself flip the state, so the very first
        caller after it arrives would otherwise be judged as ordinary traffic
        and rejected for capacity -- exactly when recovery is possible.
        """
        if not model:
            return False
        route = self._route(model)
        if route.state == "HALF_OPEN":
            return True
        if route.state != "OPEN":
            return False
        # Probe-ready if the window has elapsed and a probe slot is free. Both
        # checks are side-effect free apart from can_attempt()'s transition,
        # which is idempotent for an already-transitioned circuit.
        now = self._clock()
        return route.next_probe_at <= now and route.half_open_probes < (
            self.config.circuit_breaker_probe_max
        )

    def _admission_failure_reason(self, client: str, priority: int, model: str = "") -> str:
        now = self._clock()
        route = self._route(model)
        if not route.can_attempt(now):
            return "provider_circuit_open"
        # A probing circuit is exempt from the generic capacity and degraded
        # rejections below, but NOT from correctness limits: an explicit model
        # pause or an account-level cooldown still applies to it.
        if self._is_recovery_probe(model):
            if self._model_paused_until.get(self._model_key(model), 0.0) > now:
                return "model_paused"
            if self._is_in_cooldown():
                return "rate_limit_backoff"
            return ""
        model_key = self._model_key(model)
        if self._model_paused_until.get(model_key, 0.0) > now:
            return "model_paused"
        if self._is_in_cooldown():
            return "rate_limit_backoff"
        if self._health_state == "rate_limited":
            return "rate_limit_backoff" if priority > 0 else "admission_capacity"
        if self._health_state == "degraded" and priority >= 2:
            return "admission_capacity"
        max_conc = self._effective_max_concurrent()
        if model and self._active_by_model.get(model_key, 0) >= min(
            max_conc, self._model_limit(model)
        ):
            return "model_capacity"
        if self._active_count >= max_conc or self._client_inflight.get(client, 0) >= self.config.max_concurrent_per_client:
            return "admission_capacity"
        return ""

    def _wall_time_for_deadline(self, deadline: float) -> str:
        if deadline <= 0:
            return ""
        remaining = max(0.0, deadline - self._clock())
        return datetime.fromtimestamp(time.time() + remaining).astimezone().isoformat()

    @staticmethod
    def _circuit_retry_not_before(route: RouteCircuit, now: float) -> float:
        """Return the earliest useful recheck time for a blocked circuit.

        OPEN circuits have a scheduled probe time. A HALF_OPEN circuit with
        all probe slots occupied has no scheduled next-probe time because its
        existing probe is still running; advertise a one-second recheck
        interval instead of the stale, already elapsed ``next_probe_at``.
        This is a retry hint, not a claim that the current probe will finish
        within one second.
        """
        if route.state == "HALF_OPEN" and (
            route.half_open_probes >= route.config.circuit_breaker_probe_max
        ):
            return now + 1.0
        return max(now, route.next_probe_at)

    def retry_readiness(self, client: str, priority: int, model: str = "",
                        retry_deadline: Optional[float] = None) -> Dict[str, Any]:
        """Return the earliest known retry time and the current admission cause."""
        with self._condition:
            self._prune_windows()
            self._update_health_state()
            now = self._clock()
            reason = self._admission_failure_reason(client, priority, model)
            route = self._route(model)
            model_key = self._model_key(model)
            model_pause_until = self._model_paused_until.get(model_key, 0.0)
            model_pause_reason = self._model_pause_reason.get(model_key, "")
            known_cooldown = False
            not_before = now
            cooldown_not_before = now
            circuit_not_before = now
            scope = ""
            scope_source = ""
            if self._account_rate_limit.not_before > now:
                cooldown_not_before = max(cooldown_not_before, self._account_rate_limit.not_before)
                not_before = max(not_before, self._account_rate_limit.not_before)
                scope = "unknown" if self._account_rate_limit.scope_source == "unknown" else "account"
                scope_source = self._account_rate_limit.scope_source
                known_cooldown = True
            if model_pause_until > now:
                if model_pause_reason == "429":
                    cooldown_not_before = max(cooldown_not_before, model_pause_until)
                not_before = max(not_before, model_pause_until)
                if model_pause_reason == "429":
                    state = self._model_rate_limits.get(model_key)
                    scope = "model"
                    scope_source = state.scope_source if state else "header"
                    known_cooldown = True
            if reason == "provider_circuit_open":
                circuit_not_before = max(
                    circuit_not_before,
                    self._circuit_retry_not_before(route, now),
                )
                not_before = max(not_before, route.next_probe_at)
                not_before = max(not_before, circuit_not_before)
            retry_after = max(0.0, not_before - now)
            return {
                "rejection_reason": reason,
                "retry_admission_reason": reason or "ready",
                "retry_after_seconds": retry_after if known_cooldown or reason == "provider_circuit_open" else 0.0,
                "retry_not_before_monotonic": not_before,
                "cooldown_not_before_monotonic": cooldown_not_before,
                "circuit_not_before_monotonic": circuit_not_before,
                "retry_not_before": self._wall_time_for_deadline(not_before) if not_before > now else "",
                "rate_limit_scope": scope,
                "rate_limit_scope_source": scope_source,
                "rate_limit_reason": (
                    model_pause_reason if model_pause_reason == "429"
                    else self._account_rate_limit.reason if known_cooldown else ""
                ),
                "known_cooldown": known_cooldown,
                "remaining_retry_budget_ms": (
                    max(0, int((retry_deadline - now) * 1000))
                    if retry_deadline is not None else None
                ),
                "cooldown_exceeds_retry_budget": bool(
                    retry_deadline is not None
                    and (
                        known_cooldown
                        and cooldown_not_before >= retry_deadline
                        or reason == "provider_circuit_open"
                        and circuit_not_before >= retry_deadline
                    )
                ),
                "model_pause_remaining_seconds": max(0.0, model_pause_until - now),
                "model_pause_reason": model_pause_reason,
            }

    def admission_diagnostic(self, client: str, priority: int, model: str = "") -> Dict[str, Any]:
        """Backward-compatible request-local admission diagnostic."""
        return self.retry_readiness(client, priority, model)

    def record_attempt_diagnostics(self, diagnostics: Dict[str, Any]):
        """Save allowlisted, payload-free last-upstream fields for /status."""
        allowed = {
            "last_upstream_status", "upstream_request_id", "rate_limit_scope",
            "rate_limit_scope_source", "retry_not_before", "retry_admission_reason",
            "physical_attempt_count", "estimated_tokens_basis", "provider_error_code",
            "provider_error_type", "retry_after_seconds", "remaining_retry_budget_ms",
            "upstream_failure_category", "gateway_error_code",
            "actual_token_estimate_basis", "actual_input_tokens", "actual_output_tokens",
            "cached_input_tokens", "raw_cached_input_tokens", "cache_ratio",
            "cache_usage_anomaly",
            "wire_payload_bytes",
        }
        with self._condition:
            self._last_attempt_diagnostics = {
                key: value for key, value in diagnostics.items() if key in allowed
            }

    def estimate_actual_tokens(self, model: str, body: bytes,
                               chars_per_token: float = 3.5) -> Dict[str, Any]:
        raw_estimate = estimate_serialized_input_tokens(body, chars_per_token)
        model_key = self._model_key(model)
        with self._condition:
            state = self._token_calibration.get(model_key, {})
            ratio = float(state.get("ratio", 1.0))
            samples = int(state.get("samples", 0))
            estimate = max(1, int(round(raw_estimate * ratio))) if raw_estimate else 0
            return {
                "raw_estimate": raw_estimate,
                "estimated_input_tokens": estimate,
                "calibration_ratio": ratio,
                "calibration_samples": samples,
                "basis": "provider_usage_calibrated" if samples else "serialized_bytes_fallback",
            }

    def record_token_usage(self, model: str, raw_estimate: int, actual_input_tokens: int):
        """Calibrate a model's byte estimate from successful provider usage."""
        if raw_estimate <= 0 or actual_input_tokens <= 0:
            return
        ratio = max(0.1, min(8.0, actual_input_tokens / raw_estimate))
        model_key = self._model_key(model)
        with self._condition:
            state = self._token_calibration.get(model_key)
            if state is None:
                state = {"ratio": ratio, "samples": 1, "last_actual_input_tokens": actual_input_tokens}
            else:
                state["ratio"] = 0.2 * ratio + 0.8 * float(state["ratio"])
                state["samples"] = int(state["samples"]) + 1
                state["last_actual_input_tokens"] = actual_input_tokens
            self._token_calibration[model_key] = state
            self._touch_model(model_key)

    def record_large_request(self, method: str, path: str, model: str, body: bytes,
                             estimated_tokens: int,
                             incoming_request_id: str = "",
                             client: str = "") -> Dict[str, Any]:
        """Correlate repeated large submissions with a process-keyed fingerprint."""
        if estimated_tokens < self.config.small_threshold:
            return {}
        material = b"\0".join((method.encode(), path.encode(), model.encode(), body))
        fingerprint = hmac.new(
            self._request_fingerprint_key, material, hashlib.sha256
        ).hexdigest()[:20]
        now = self._clock()
        state_key = self._large_request_state_key(client, fingerprint)
        with self._condition:
            stale = [
                key for key, entry in self._recent_large_requests.items()
                if now - entry["last_seen"] > 900.0
            ]
            for key in stale:
                self._recent_large_requests.pop(key, None)
            prior = self._recent_large_requests.pop(state_key, None)
            if prior is None:
                count = 1
                previous_seconds = -1.0
                first_seen = now
            else:
                count = int(prior["count"]) + 1
                previous_seconds = max(0.0, now - float(prior["last_seen"]))
                first_seen = float(prior["first_seen"])
            state = dict(prior or {})
            state.update({
                "count": count,
                "first_seen": first_seen,
                "last_seen": now,
            })
            self._recent_large_requests[state_key] = state
            while len(self._recent_large_requests) > 512:
                self._recent_large_requests.popitem(last=False)
            self._last_large_request_diagnostic = {
                "fingerprint": fingerprint,
                "model": self._model_key(model),
                "request_path": path[:128],
                "estimated_tokens": estimated_tokens,
                "repeat_count": count,
                "repeated": count > 1,
                "previous_request_seconds_ago": previous_seconds,
                "incoming_request_id": _safe_provider_identifier(incoming_request_id, 160),
            }
            return {
                "fingerprint": fingerprint,
                "repeat_count": count,
                "repeated": count > 1,
                "previous_request_seconds_ago": previous_seconds,
            }

    @staticmethod
    def _large_request_state_key(client: str, fingerprint: str) -> str:
        """Share failed-request cooldown across clients to prevent fan-out.

        The fingerprint is an HMAC of method, route, model, and exact body,
        keyed by a random process secret. A different caller label must not
        bypass suppression for the same repeatedly failing large request.
        """
        del client  # Identity is deliberately not a bypass for duplicate work.
        return str(fingerprint)

    def large_request_retry_after(self, client: str, fingerprint: str) -> int:
        """Return remaining duplicate-failure cooldown, or zero when clear."""
        if not fingerprint:
            return 0
        now = self._clock()
        key = self._large_request_state_key(client, fingerprint)
        with self._condition:
            state = self._recent_large_requests.get(key)
            if state is None:
                return 0
            retry_at = float(state.get("retry_not_before", 0.0) or 0.0)
            return max(0, int(math.ceil(retry_at - now)))

    def record_large_request_failure(self, client: str, fingerprint: str) -> None:
        """Back off repeated large requests after an upstream 5xx/timeout.

        The cooldown is shared across clients for the process-keyed request
        fingerprint. Exponential growth is bounded at five minutes, so a
        client retry storm stops consuming upstream capacity while a later
        deliberate retry remains possible.
        """
        if not fingerprint:
            return
        key = self._large_request_state_key(client, fingerprint)
        now = self._clock()
        with self._condition:
            state = self._recent_large_requests.get(key)
            if state is None:
                return
            failures = int(state.get("consecutive_failures", 0)) + 1
            delay = min(300, 60 * (2 ** min(failures - 1, 3)))
            state["consecutive_failures"] = failures
            state["last_failure_at"] = now
            state["retry_not_before"] = now + delay

    def clear_large_request_failure(self, client: str, fingerprint: str) -> None:
        """Clear the failure backoff after a successful large request."""
        if not fingerprint:
            return
        key = self._large_request_state_key(client, fingerprint)
        with self._condition:
            state = self._recent_large_requests.get(key)
            if state is not None:
                state.pop("consecutive_failures", None)
                state.pop("last_failure_at", None)
                state.pop("retry_not_before", None)

    def _can_admit(self, client: str, priority: int, model: str = "",
                   entry: Any = None) -> bool:
        reason = self._admission_failure_reason(client, priority, model)
        if reason:
            self._last_rejection_reason = reason
            return False
        if self.shared_budget is not None:
            provider = getattr(
                entry, "_budget_provider",
                getattr(self, "shared_provider_id", self._provider_id),
            ) if entry is not None else getattr(
                self, "shared_provider_id", self._provider_id)
            account = getattr(
                entry, "_budget_account", self.account
            ) if entry is not None else self.account
            budget_model = getattr(
                entry, "_budget_model", model
            ) if entry is not None else model
            shared_reason = self.shared_budget.probe(
                client, provider, budget_model, account=account,
                credential=getattr(entry, "_budget_credential", "")
                if entry is not None else "",
            )
            if shared_reason:
                self._last_rejection_reason = shared_reason
                return False
        return True

    def _environment_degraded(self) -> bool:
        """Whether current failure evidence justifies degrading the whole
        environment, as opposed to containing one model's circuit.

        This is the single environment-degradation eligibility decision;
        ``report_5xx``, ``report_transport_error`` and cooldown recovery all
        consult it so the three cannot drift again. Degrade only on breadth:
        failures spanning at least ``environment_degradation_min_models``
        distinct attributed models (5xx or transport), or an unattributed
        failure streak reaching ``circuit_breaker_threshold``. A single model's
        failures -- even when they open that model's own circuit -- are contained
        by the model's own limit and circuit and never contract healthy models.
        """
        # Union of distinct failing model identities: a 5xx on model A
        # plus a transport failure on model B is TWO affected models,
        # not max(1, 1) == 1. Using the greater of the two counts
        # undercounts breadth and delays legitimate degradation --
        # or, with a threshold of 1, it is equivalent; the union is
        # correct in both cases.
        distinct_models = len({
            model
            for model, failures in self._recent_5xx_by_model.items()
            if failures
        } | {
            model
            for model, failures
            in self._recent_transport_error_by_model.items()
            if failures
        })
        return (
            distinct_models >= max(1, self.config.environment_degradation_min_models)
            or len(self._recent_5xx_unattributed) >= self.config.circuit_breaker_threshold
        )

    def _update_health_state(self):
        """Auto-transition health state based on conditions."""
        now = self._clock()
        for route in self._circuits.values():
            route.can_attempt(now)  # also performs OPEN -> HALF_OPEN transition
        if self._health_state == "rate_limited" and not self._is_in_cooldown():
            # Same model-aware breadth decision as the report_* paths: only
            # escalate to degraded when failures are broad enough to justify an
            # environment-wide cap, otherwise the rate-limit was narrow and the
            # environment returns to healthy.
            if self._environment_degraded():
                self._health_state = "degraded"
                self._degraded_since = self._clock()
            else:
                self._health_state = "healthy"
        elif self._health_state == "degraded":
            elapsed = self._clock() - self._degraded_since
            if elapsed > self.config.circuit_breaker_recovery_seconds:
                if len(self._recent_5xx_window) == 0 and not self._any_circuit("OPEN"):
                    self._health_state = "healthy"

    # ---- public API ----

    def request_admission(self, client: str, priority: int = 1,
                          timeout: float = 120.0, model: str = "",
                          wait_for_cooldown: bool = False,
                          result_diagnostic: Optional[Dict[str, Any]] = None,
                          logical: Any = None,
                          provider: Optional[str] = None,
                          account: Optional[str] = None,
                          credential: Optional[str] = None,
                          ) -> Optional[threading.Event]:
        """Reserve a slot or enqueue a cancellable admission ticket.

        Unlike :meth:`acquire`, this returns immediately after queue insertion
        so the HTTP handler can log that transition before waiting.

        ``logical`` is the request-owned logical-request ticket. It is
        attached to the entry BEFORE any admission is attempted (the
        fast path admits synchronously inside this call), so the
        shared ``decide`` observes it on the initial attempt and on
        every queued drain alike.
        """
        deadline = self._clock() + max(0.0, timeout)
        entry = threading.Event()
        entry._admission_deadline = deadline
        entry._admission_state = "requesting"
        entry._rejection_reason = ""
        entry._was_queued = False
        entry._queued_monotonic = 0.0
        entry._queued_timestamp = 0.0
        entry._queue_entry = None
        entry._client = client
        entry._priority = priority
        entry._model = model
        # The validated executable target can differ from the inbound route
        # controller. Carry its identities on the ticket so immediate probes,
        # queued wakeups, and the final atomic reservation all use one scope.
        entry._budget_provider = (
            provider if provider else
            getattr(self, "shared_provider_id", self._provider_id))
        entry._budget_account = account if account else self.account
        entry._budget_credential = credential or ""
        entry._budget_model = model
        entry._recovery_probe = False
        entry._admission_timeout = max(0.0, timeout)
        entry._cancel_check = None
        entry._cancelled = False
        entry._logical_ticket = logical

        with self._condition:
            self._last_rejection_reason = ""
            if result_diagnostic is not None:
                result_diagnostic.clear()

            def reject(reason: str, diagnostic: Optional[Dict[str, Any]] = None):
                self._last_rejection_reason = reason
                entry._admission_state = "rejected"
                entry._rejection_reason = reason
                if result_diagnostic is not None:
                    if diagnostic:
                        result_diagnostic.update(diagnostic)
                    result_diagnostic["rejection_reason"] = reason
                return None

            self._prune_windows()
            self._update_health_state()

            # Terminal-state guard: a closed controller must not accept new work.
            # Without this, a request arriving between close() and the listener
            # stopping would be admitted or enqueued into a controller whose
            # queue is never drained again.
            if self._shutdown:
                return reject("controller_shutdown")
            if self._draining or is_gateway_draining():
                return reject("gateway_draining")

            self._discard_inactive_queued()

            initial_reason = self._admission_failure_reason(client, priority, model)
            if self.shared_budget is not None:
                shared_reason = self.shared_budget.probe(
                    client,
                    entry._budget_provider,
                    entry._budget_model,
                    account=entry._budget_account,
                    credential=entry._budget_credential,
                )
                if shared_reason in {"client_rate_limit", "client_spend_limit"}:
                    return reject(shared_reason, {
                        "retry_admission_reason": shared_reason,
                        "retry_after_seconds": self._capacity_retry_after_seconds(),
                    })
                if shared_reason:
                    initial_reason = initial_reason or "admission_capacity"
                    # Shared concurrency is transient. Allow it to use the
                    # same bounded local queue as model/provider capacity;
                    # reserve() rechecks atomically before admission.
            if initial_reason in {"rate_limit_backoff", "model_paused"} and not wait_for_cooldown:
                # New client submissions fail fast during known throttles.
                # Only the gateway-owned retry path opts into waiting, and it
                # supplies that logical request's bounded retry deadline.
                return reject(initial_reason)

            # Fast path: admit immediately when no already-eligible waiter has
            # precedence. A waiter blocked on model A must not stall healthy
            # model B, but equal-priority eligible work still gets the queue's
            # fair turn.
            eligible_queued = [
                item for item in self._queue
                if self._can_admit(item[1], item[2], item[3], item[0])
            ]
            can_admit_now = self._can_admit(client, priority, model, entry)
            queued_priority = min((item[2] for item in eligible_queued), default=None)
            if (
                can_admit_now
                and (queued_priority is None or priority < queued_priority)
            ):
                try:
                    self._admit(client, priority, model, entry)
                except _SharedReservationDenied:
                    # Cross-controller race: another controller consumed the
                    # last shared slot between the probe and the admit. Fall
                    # through to the queue path instead of over-admitting.
                    can_admit_now = False
                else:
                    entry._admission_state = "admitted"
                    entry.set()
                    if result_diagnostic is not None:
                        result_diagnostic["admitted"] = True
                    return entry

            # An OPEN circuit whose recovery window cannot elapse within this
            # ticket's admission budget must fail immediately. Otherwise a
            # known-unusable route sits in the queue for the full budget (often
            # 25 seconds) and only then returns a 503. Equality is also
            # impossible: the request would time out at the instant the probe
            # became eligible, leaving no budget to execute it.
            route = self._route(model)
            now = self._clock()
            if initial_reason == "provider_circuit_open":
                retry_not_before = self._circuit_retry_not_before(route, now)
                retry_after = max(0.0, retry_not_before - now)
                # A live HALF_OPEN probe has no known completion time. Fail
                # fast rather than queue behind an uncertain operation and
                # return a zero-second retry hint based on the stale OPEN
                # deadline. For an OPEN circuit, only queue when its scheduled
                # probe can start strictly inside this request's budget.
                if (
                    route.state == "HALF_OPEN"
                    or retry_after >= max(0.0, deadline - now)
                ):
                    circuit_diagnostic = {
                        "retry_admission_reason": "provider_circuit_open",
                        "retry_after_seconds": retry_after,
                        "retry_not_before_monotonic": retry_not_before,
                        "retry_not_before": self._wall_time_for_deadline(
                            retry_not_before
                        ) if retry_after > 0 else "",
                        "remaining_retry_budget_ms": max(
                            0, int((deadline - now) * 1000)
                        ),
                        "cooldown_exceeds_retry_budget": True,
                    }
                    return reject("provider_circuit_open", circuit_diagnostic)

            # During rate_limited/degraded, P2 is rejected immediately.
            if priority >= 2 and self._health_state in ("rate_limited", "degraded"):
                return reject(
                    "rate_limit_backoff" if self._health_state == "rate_limited"
                    else "admission_capacity",
                    {"retry_admission_reason": "degraded_capacity",
                     "retry_after_seconds": self._capacity_retry_after_seconds()},
                )

            if len(self._queue) >= self.config.max_queue_size:
                return reject("admission_capacity", {
                    "retry_admission_reason": "gateway_queue_full",
                    "retry_after_seconds": self._capacity_retry_after_seconds(),
                })
            if self._client_queued.get(client, 0) >= self.config.max_queued_per_client:
                return reject("admission_capacity", {
                    "retry_admission_reason": "client_queue_full",
                    "retry_after_seconds": self._capacity_retry_after_seconds(),
                })

            queue_entry = (entry, client, priority, model)
            entry._admission_state = "queued"
            entry._was_queued = True
            entry._queued_monotonic = self._clock()
            entry._queued_timestamp = time.time()
            entry._queue_entry = queue_entry
            self._queue.append(queue_entry)
            self._client_queued[client] += 1
            return entry

    def _release_queued_slot(self, client: str) -> None:
        """Return one per-client queue slot, clamped so a double-release cannot go negative.

        The entry is dropped once it reaches zero: without that, the dictionary
        keeps one key per client identifier ever seen, so a long-running process
        accumulates identity state without bound.
        """
        if self._client_queued.get(client, 0) > 0:
            self._client_queued[client] -= 1
        if self._client_queued.get(client, 0) == 0:
            self._client_queued.pop(client, None)

    def _capacity_retry_after_seconds(self) -> int:
        """Suggest a bounded retry delay after queue capacity is exhausted."""
        configured = max(1.0, float(self.config.max_queue_wait_seconds or 0.0))
        return max(1, min(60, int(math.ceil(configured))))

    def _dequeue(self, entry: threading.Event) -> bool:
        """Remove a queued entry and release its per-client slot exactly once.

        Must be called with ``self._condition`` held. Centralising removal here
        is what keeps the per-client queued counter from leaking: every path
        that takes a ticket out of the queue -- admission, timeout,
        cancellation, disconnect, shutdown -- goes through this one function, so
        no exit path can forget to release.
        """
        queue_entry = getattr(entry, "_queue_entry", None)
        if queue_entry is None:
            return False
        client = queue_entry[1]
        try:
            self._queue.remove(queue_entry)
        except ValueError:
            return False
        entry._queue_entry = None
        self._release_queued_slot(client)
        return True

    def wait_for_admission(self, entry: threading.Event,
                           timeout: Optional[float] = None,
                           cancel_check=None,
                           result_diagnostic: Optional[Dict[str, Any]] = None) -> bool:
        """Wait for a ticket, removing it if cancelled or timed out."""
        if entry is None:
            return False
        deadline = getattr(entry, "_admission_deadline", self._clock())
        if timeout is not None:
            deadline = min(deadline, self._clock() + max(0.0, timeout))
        diagnostic = result_diagnostic

        def set_rejection(reason: str):
            # Shutdown gets its own state rather than the generic "rejected":
            # a set Event means admitted, and a shutdown rejection must be
            # distinguishable from an ordinary capacity rejection by anything
            # reading the ticket afterwards.
            if reason == "client_disconnected":
                entry._admission_state = "client_disconnected"
            elif reason == "controller_shutdown":
                entry._admission_state = "controller_shutdown"
            elif reason == "admission_timeout":
                entry._admission_state = "timed_out"
            else:
                entry._admission_state = "rejected"
            entry._rejection_reason = reason
            if diagnostic is not None:
                diagnostic["rejection_reason"] = reason
                if reason == "provider_circuit_open":
                    route = self._route(getattr(entry, "_model", ""))
                    now = self._clock()
                    retry_not_before = self._circuit_retry_not_before(route, now)
                    retry_after = max(0.0, retry_not_before - now)
                    diagnostic.update({
                        "retry_admission_reason": reason,
                        "retry_after_seconds": retry_after,
                        "retry_not_before_monotonic": retry_not_before,
                        "retry_not_before": self._wall_time_for_deadline(
                            retry_not_before
                        ) if retry_after > 0 else "",
                        "remaining_retry_budget_ms": max(
                            0, int((deadline - now) * 1000)
                        ),
                        "cooldown_exceeds_retry_budget": (
                            route.next_probe_at >= deadline
                        ),
                    })

        with self._condition:
            while True:
                if cancel_check is not None:
                    # Publish the cancellation predicate while holding the
                    # same condition lock used by release callbacks. A release
                    # racing this waiter can then discard the ticket instead
                    # of reserving capacity for work whose client disconnected.
                    entry._cancel_check = cancel_check
                    try:
                        cancelled = bool(cancel_check())
                    except Exception:
                        cancelled = False
                    if cancelled:
                        entry._cancelled = True
                        if entry.is_set():
                            return True
                        self._dequeue(entry)
                        set_rejection("client_disconnected")
                        self._try_admit_next()
                        self._condition.notify_all()
                        return False

                if entry.is_set():
                    entry._admission_state = "admitted"
                    if diagnostic is not None:
                        diagnostic["admitted"] = True
                    return True
                if getattr(entry, "_admission_state", "") in {
                    "timed_out", "client_disconnected",
                }:
                    if diagnostic is not None:
                        diagnostic["rejection_reason"] = getattr(
                            entry, "_rejection_reason", "admission_timeout"
                        )
                        if entry._admission_state == "timed_out":
                            diagnostic.update({
                                "retry_admission_reason": "admission_capacity",
                                "retry_after_seconds": self._capacity_retry_after_seconds(),
                            })
                    return False
                if self._shutdown:
                    self._dequeue(entry)
                    set_rejection("controller_shutdown")
                    self._try_admit_next()
                    return False

                remaining = deadline - self._clock()
                if remaining <= 0:
                    self._dequeue(entry)
                    capacity_reason = self._admission_failure_reason(
                        getattr(entry, "_client", ""),
                        getattr(entry, "_priority", 1),
                        getattr(entry, "_model", ""),
                    )
                    if self.shared_budget is not None:
                        shared_reason = self.shared_budget.probe(
                            getattr(entry, "_client", ""),
                            getattr(entry, "_budget_provider", self._provider_id),
                            getattr(entry, "_budget_model",
                                    getattr(entry, "_model", "")),
                            account=getattr(entry, "_budget_account", self.account),
                            credential=getattr(entry, "_budget_credential", ""),
                        )
                        if shared_reason == "credential_capacity":
                            capacity_reason = shared_reason
                            if diagnostic is not None:
                                diagnostic["retry_capacity_scope"] = (
                                    "provider_credential")
                    if capacity_reason in {
                        "admission_capacity", "model_capacity",
                        "credential_capacity",
                    }:
                        if diagnostic is not None:
                            diagnostic.update({
                                "retry_admission_reason": capacity_reason,
                                "retry_after_seconds": max(
                                    1, int(math.ceil(float(getattr(
                                        entry, "_admission_timeout", 0.0
                                    ) or 0.0)))),
                            })
                        set_rejection("admission_timeout")
                    else:
                        set_rejection(capacity_reason or "admission_timeout")
                    self._try_admit_next()
                    self._condition.notify_all()
                    return False

                wake_for = min(remaining, 0.1 if cancel_check is not None else 1.0)
                client = getattr(entry, "_client", "")
                priority = getattr(entry, "_priority", 1)
                model = getattr(entry, "_model", "")
                route = self._route(model)
                now = self._clock()
                if route.state == "OPEN" and route.next_probe_at > now:
                    wake_for = min(wake_for, route.next_probe_at - now)
                model_key = self._model_key(model)
                paused_until = self._model_paused_until.get(model_key, 0.0)
                if paused_until > now:
                    wake_for = min(wake_for, paused_until - now)
                account_not_before = self._account_rate_limit.not_before
                if account_not_before > now:
                    wake_for = min(wake_for, account_not_before - now)
                self._condition.wait(timeout=max(0.001, wake_for))
                self._update_health_state()
                self._try_admit_next()

    def acquire(self, client: str, priority: int = 1, timeout: float = 120.0,
                model: str = "", wait_for_cooldown: bool = False,
                result_diagnostic: Optional[Dict[str, Any]] = None,
                provider: Optional[str] = None,
                account: Optional[str] = None) -> Optional[threading.Event]:
        """Request admission and wait, preserving the original blocking API."""
        entry = self.request_admission(
            client=client, priority=priority, timeout=timeout, model=model,
            wait_for_cooldown=wait_for_cooldown,
            result_diagnostic=result_diagnostic,
            provider=provider, account=account,
        )
        if entry is None:
            return None
        if self.wait_for_admission(
                entry, timeout=timeout, result_diagnostic=result_diagnostic):
            return entry
        return None

    def _admit(self, client: str, priority: int, model: str = "", entry=None):
        # Reserve from the shared gateway-wide budget FIRST, before any local
        # increment, so a shared refusal leaves no local state to roll back.
        # With a shared budget this is the atomic all-or-nothing hierarchy
        # reservation: either every level is taken here or none is, and a
        # per-client/per-model slot is never left dangling by a refused
        # gateway-wide slot. Raises _SharedReservationDenied when the shared
        # budget refused (cross-controller race the pre-check cannot see);
        # callers fall back to the queue path instead of over-admitting.
        shared_reservation = None
        if self.shared_budget is not None:
            provider = getattr(
                entry, "_budget_provider",
                getattr(self, "shared_provider_id", self._provider_id),
            ) if entry is not None else getattr(
                self, "shared_provider_id", self._provider_id)
            account = getattr(
                entry, "_budget_account", self.account
            ) if entry is not None else self.account
            budget_model = getattr(
                entry, "_budget_model", model
            ) if entry is not None else model
            decision = self.shared_budget.decide(
                client, provider, budget_model, account=account,
                logical=getattr(entry, "_logical_ticket", None),
                credential=getattr(entry, "_budget_credential", ""),
            )
            shared_reservation = decision.reservation
            if shared_reservation is None:
                raise _SharedReservationDenied(
                    decision.rejection_reason or "gateway_capacity"
                )
        self._active_count += 1
        self._active_by_priority[priority] += 1
        self._client_inflight[client] += 1
        self._record_client_total(client)
        canonical = self._model_key(model)
        self._active_by_model[canonical] += 1
        # A live reservation materialises the model's limit entry: the
        # read-only _model_limit() default must not grow state for models
        # never admitted, but an admitted model must appear in
        # get_status()["model_capacity"] and must be pinned against eviction.
        self._model_limits.setdefault(
            canonical,
            max(
                1,
                self.config.max_concurrent_per_model
                or self.config.max_concurrent_global,
            ),
        )
        self._touch_model(canonical)
        # The shared reservation is now committed: bind it to the ticket so
        # release() frees it exactly once, in the same place the controller
        # frees its own capacity (an exception path that releases the
        # controller's slot also releases the shared slot; they cannot
        # diverge because the ticket is the single release authority).
        if shared_reservation is not None and entry is not None:
            entry._shared_reservation = shared_reservation
        elif shared_reservation is not None:
            # No ticket to carry it (should not happen); release immediately
            # so the shared slot never leaks.
            self.shared_budget.release(shared_reservation)
        recovery_probe = self._route(model).begin_attempt(self._clock())
        if entry is not None:
            entry._recovery_probe = recovery_probe
        self._total_requests += 1
        self._recent_request_times.append(self._clock())
        if entry is not None:
            entry._admission_state = "admitted"
            entry._admitted_monotonic = self._clock()
            entry._client = client
            entry._priority = priority
            entry._model = model

    def _wake_from_shared_release(self) -> None:
        """Reconsider this controller's bounded queue after shared capacity frees."""
        with self._condition:
            if self._queue and not self._shutdown:
                self._try_admit_next()
            self._condition.notify_all()

    def release(self, client: str, priority: int = 1, model: str = "",
                cancelled: bool = False, ticket=None):
        """Release request capacity and its owned half-open probe slot.

        A ticket grants once-only release ownership. Releasing the same ticket
        twice would otherwise decrement shared counters that were only ever
        incremented once, so the second call is counted as an accounting error
        and returns without touching capacity. The flag lives on the ticket
        itself, so it is collected with it rather than accumulating here.
        """
        released_shared_budget = None
        with self._condition:
            if ticket is not None:
                if getattr(ticket, "_released", False):
                    self._accounting_anomalies += 1
                    return
                ticket._released = True
                if getattr(ticket, "_recovery_probe", False):
                    self._route(model).release_probe(self._clock())
                    ticket._recovery_probe = False
                # Release the shared gateway-wide reservation exactly once,
                # in lockstep with the local accounting: this is the single
                # place the controller's slot is freed, so the shared slot
                # cannot outlive or outpace it.
                shared_reservation = getattr(ticket, "_shared_reservation", None)
                if shared_reservation is not None and self.shared_budget is not None:
                    self.shared_budget.release(shared_reservation)
                    ticket._shared_reservation = None
                    released_shared_budget = self.shared_budget
            self._active_count = max(0, self._active_count - 1)
            self._active_by_priority[priority] = max(0, self._active_by_priority[priority] - 1)
            # Prune the identity when its last admitted request completes, so the
            # dictionary cannot grow one entry per client ever seen. Reading a
            # defaultdict key inserts it, so the lookup above must stay .get().
            current_inflight = self._client_inflight.get(client, 0)
            if current_inflight > 1:
                self._client_inflight[client] = current_inflight - 1
            elif current_inflight == 1:
                self._client_inflight.pop(client, None)
            else:
                # A release with no matching admission is an accounting error.
                # Count it rather than silently creating a zero-valued key.
                self._accounting_anomalies += 1
            canonical = self._model_key(model)
            # Compute from .get(): reading a defaultdict key would insert a
            # zero entry, and a model with no live reservations must not keep
            # state at all -- drop the key at zero.
            active = self._active_by_model.get(canonical, 0)
            if active > 1:
                self._active_by_model[canonical] = active - 1
            elif active == 1:
                self._active_by_model.pop(canonical, None)
            else:
                self._accounting_anomalies += 1
            if released_shared_budget is None:
                self._try_admit_next()
        if released_shared_budget is not None:
            # Let other environments compete for the newly freed shared slot
            # before this controller's own queue is reconsidered.
            released_shared_budget.wake_waiters(exclude=self)
            self._wake_from_shared_release()

    #: Aggregate bucket for client identities evicted from ``_client_total``.
    OTHER_CLIENT = "__other__"

    def _record_client_total(self, client: str) -> None:
        """Record one historical request for a client, keeping the dict bounded.

        Historical totals are statistics rather than admission state, so they may
        be evicted once the dictionary reaches ``max_client_history``; evicted
        identities are folded into an aggregate bucket so the recorded totals
        still reconcile. Global request totals (``_total_requests``) stay exact.
        """
        history = self._client_total
        if client not in history and len(history) >= self.config.max_client_history:
            victim = next((key for key in history if key != self.OTHER_CLIENT), None)
            if victim is not None:
                history[self.OTHER_CLIENT] = (
                    history.get(self.OTHER_CLIENT, 0) + history.pop(victim)
                )
        history[client] = history.get(client, 0) + 1

    def _try_admit_next(self):
        """Try to admit the next queued request."""
        if not self._queue:
            return

        # A capacity release can race the thread waiting on a ticket. Expired
        # and already-cancelled entries must be withdrawn here as well as in
        # wait_for_admission(), so a callback can never reserve for a dead
        # request merely because its waiter has not reacquired this lock yet.
        self._discard_inactive_queued()

        # Find the highest-priority eligible class, then rotate clients within
        # that class so one busy terminal cannot monopolize the model queue.
        eligible = [
            (i, item) for i, item in enumerate(self._queue)
            if self._can_admit(item[1], item[2], item[3], item[0])
        ]
        if not eligible:
            return
        now = self._clock()
        effective_priority = lambda item: max(
            0,
            int(item[2]) - int(max(
                0.0, now - float(getattr(item[0], "_queued_monotonic", now))
            ) / PRIORITY_AGING_SECONDS),
        )
        best_priority = min(effective_priority(item[1]) for item in eligible)
        candidates = [
            (i, item) for i, item in eligible
            if effective_priority(item) == best_priority
        ]
        clients = []
        for _, item in candidates:
            if item[1] not in clients:
                clients.append(item[1])
        cursor = self._fair_cursor.get(best_priority, "")
        if cursor in clients:
            start = (clients.index(cursor) + 1) % len(clients)
            clients = clients[start:] + clients[:start]
        selected_client = clients[0]
        best_idx, _ = next((i, item) for i, item in candidates
                           if item[1] == selected_client)
        self._fair_cursor[best_priority] = selected_client

        if best_idx < 0:
            return

        entry, client, priority, model = self._queue[best_idx]
        # Route through _dequeue() so admission shares one removal authority with
        # timeout/cancellation/shutdown; _dequeue() releases the per-client slot.
        self._dequeue(entry)
        try:
            self._admit(client, priority, model, entry)
        except _SharedReservationDenied:
            # Another controller consumed the last shared slot between this
            # waiter's eligibility check and its admission. Requeue at the
            # front so it is retried when the next release frees a slot.
            queue_entry = (entry, client, priority, model)
            self._queue.appendleft(queue_entry)
            entry._queue_entry = queue_entry
            self._client_queued[client] += 1
            return
        entry.set()

    def _discard_inactive_queued(self) -> None:
        """Withdraw expired/cancelled tickets while the condition is held."""
        now = self._clock()
        for entry, client, _, _ in tuple(self._queue):
            if float(getattr(entry, "_admission_deadline", float("inf"))) <= now:
                self._dequeue(entry)
                entry._admission_state = "timed_out"
                entry._rejection_reason = "admission_timeout"
                continue
            if getattr(entry, "_cancelled", False):
                self._dequeue(entry)
                entry._admission_state = "client_disconnected"
                entry._rejection_reason = "client_disconnected"
                continue
            cancel_check = getattr(entry, "_cancel_check", None)
            if cancel_check is not None:
                try:
                    cancelled = bool(cancel_check())
                except Exception:
                    cancelled = False
                if cancelled:
                    entry._cancelled = True
                    self._dequeue(entry)
                    entry._admission_state = "client_disconnected"
                    entry._rejection_reason = "client_disconnected"


    def _bounded_model_rate_state(self, model_key: str) -> RateLimitState:
        state = self._model_rate_limits.pop(model_key, None)
        if state is None:
            state = RateLimitState()
        self._model_rate_limits[model_key] = state
        while len(self._model_rate_limits) > self._max_model_rate_limit_states:
            self._model_rate_limits.popitem(last=False)
        return state

    def _rate_limit_duration(self, state: RateLimitState, now: float,
                             retry_after: Optional[str]) -> float:
        reset_after = max(0.0, self.config.rate_limit_streak_reset_seconds)
        if state.last_failure_at and now - state.last_failure_at >= reset_after:
            state.failure_streak = 0
        state.failure_streak += 1
        state.last_failure_at = now
        parsed_retry_after = retry_after_seconds(retry_after)
        if parsed_retry_after is not None:
            # Retry-After is provider evidence. Do not apply negative jitter
            # that could send another request before the provider permits it.
            return min(self.config.cooldown_max_seconds, parsed_retry_after)
        base = self.config.cooldown_base_seconds * (
            self.config.cooldown_multiplier ** (state.failure_streak - 1)
        )
        jitter = base * self.config.cooldown_jitter * (2 * random.random() - 1)
        return min(self.config.cooldown_max_seconds, max(0.0, base + jitter))

    def report_429(self, retry_after: Optional[str] = None, model: str = "",
                   scope: str = "unknown", scope_source: str = "unknown"):
        """Record a scoped 429; unknown scope is conservatively account-wide."""
        with self._condition:
            now = self._clock()
            effective_scope = scope if scope in {"account", "model"} else "unknown"
            if effective_scope == "model" and not model:
                # The provider declared model scope, but this request has no
                # model key. Enforce conservatively without claiming an
                # account-wide provider limit.
                effective_scope = "unknown"
                scope_source = "unknown"
            if effective_scope == "model" and model:
                model_key = self._model_key(model)
                state = self._bounded_model_rate_state(model_key)
                duration = self._rate_limit_duration(state, now, retry_after)
                state.not_before = max(state.not_before, now + duration)
                state.scope_source = scope_source if scope_source in {"header", "body"} else "unknown"
                state.reason = "upstream_429"
                self._model_paused_until[model_key] = max(
                    self._model_paused_until.get(model_key, 0.0), state.not_before
                )
                self._model_pause_reason[model_key] = "429"
                # A paused route returns through one controlled probe, even
                # if it had previously grown beyond one concurrent request.
                self._model_limits[model_key] = 1
                # Model-scoped throttle state was just created/updated: keep
                # it pinned in the LRU index as recently used.
                self._touch_model(model_key)
            else:
                state = self._account_rate_limit
                duration = self._rate_limit_duration(state, now, retry_after)
                state.not_before = max(state.not_before, now + duration)
                state.scope_source = scope_source if scope_source in {"header", "body"} else "unknown"
                state.reason = "upstream_429"
                self._health_state = "rate_limited"
            self._last_429_time = now
            self._last_retry_after = retry_after or ""
            self._total_429s += 1
            self._recent_429_window.append(now)
            self._condition.notify_all()

    def report_5xx(self, status: int = 503, model: str = ""):
        """Report a 5xx error. May trigger degraded state."""
        with self._condition:
            now = self._clock()
            self._5xx_timestamps.append(now)
            self._recent_5xx_window.append(now)
            self._total_5xxs += 1
            self._prune_windows()
            self._route(model).record_failure(
                "upstream_5xx", status, now
            )
            if model:
                model_key = self._model_key(model)
                self._model_limits[model_key] = 1
                self._model_successes[model_key] = 0
                self._recent_5xx_by_model[model_key].append(now)
                self._touch_model(model_key)
            else:
                self._recent_5xx_unattributed.append(now)

            # Degrade the whole environment only on evidence that the failure is
            # broader than one model. A single model's streak is already
            # contained by that model's own limit and its own circuit; degrading
            # every other model to ``degraded_max_concurrent`` because one route
            # is unhealthy removes capacity that was never in question. The
            # bounded environment-wide cap still applies once breadth is
            # established, so a genuinely upstream-wide outage is still bounded.
            # ``_environment_degraded`` is the single eligibility decision shared
            # with report_transport_error and cooldown recovery.
            if (self._health_state == "healthy"
                    and self._environment_degraded()):
                self._health_state = "degraded"
                self._degraded_since = self._clock()

            self._condition.notify_all()

    def report_transport_error(self, error_type: str = "unknown", model: str = ""):
        """Report a transport/TLS error."""
        with self._condition:
            lowered = (error_type or "").lower()
            if model and (
                "keypoolexhausted" in lowered
                or "allcircuitsopen" in lowered
                or "all provider circuits" in lowered
            ):
                model_key = self._model_key(model)
                duration = self.config.circuit_breaker_recovery_seconds
                self._model_paused_until[model_key] = max(
                    self._model_paused_until.get(model_key, 0.0),
                    self._clock() + duration,
                )
                self._model_pause_reason[model_key] = "provider_route_exhausted"
                self._model_limits[model_key] = 1
                self._touch_model(model_key)
            self._total_transport_errors += 1
            self._recent_transport_error_window.append(self._clock())
            if model:
                self._recent_transport_error_by_model[self._model_key(model)].append(
                    self._clock()
                )
            self._prune_windows()
            category = classify_failure(0, error_type)
            self._route(model).record_failure(category, 0, self._clock())
            if model:
                model_key = self._model_key(model)
                self._model_limits[model_key] = (
                    1 if category == "provider_route_exhausted"
                    else max(1, self._model_limit(model) // 2)
                )
                self._model_successes[model_key] = 0
                self._touch_model(model_key)
            # A single model's transport fault opens only that model's circuit and
            # collapses its own limit; it must not degrade the whole environment.
            # Environment-wide degradation uses the same breadth decision as
            # report_5xx, so one model failing transport cannot contract healthy
            # models. Only a second distinct model (or an unattributed streak)
            # degrades.
            if self._health_state == "healthy" and self._environment_degraded():
                self._health_state = "degraded"
                self._degraded_since = self._degraded_since or self._clock()
            self._condition.notify_all()

    def _migrate_latency_series(self, model_key: str) -> None:
        """Drop v1 mixed-unit contraction state (never migrate it)."""
        if self._model_latency_version.get(model_key) == LATENCY_SERIES_VERSION:
            return
        self._model_ewma_latency.pop(model_key, None)
        self._model_latency_baseline.pop(model_key, None)
        samples = self._model_latency_samples.get(model_key)
        if samples is not None:
            try:
                samples.clear()
            except Exception:
                pass
        self._model_latency_basis.pop(model_key, None)
        self._model_latency_version[model_key] = LATENCY_SERIES_VERSION

    def _record_service_observation(self, model_key: str, seconds: float) -> None:
        """Record raw service seconds (observability only, never contracts)."""
        samples = self._model_service_samples.setdefault(
            model_key,
            deque(maxlen=max(1, self.config.latency_baseline_window)),
        )
        samples.append(max(0.0, seconds))
        previous = self._model_service_ewma.get(model_key)
        alpha = 0.2
        current = samples[-1]
        self._model_service_ewma[model_key] = (
            current if previous is None else alpha * current + (1 - alpha) * previous
        )
        self._bump_latency_observations(model_key, "raw")
        self._touch_model(model_key)

    def _record_ttft_observation(self, model_key: str, seconds: float) -> None:
        """Record first-semantic-event seconds (observability only)."""
        samples = self._model_ttft_samples.setdefault(
            model_key,
            deque(maxlen=max(1, self.config.latency_baseline_window)),
        )
        samples.append(max(0.0, seconds))

    def _bump_latency_observations(self, model_key: str, kind: str) -> None:
        counts = self._model_latency_observations.setdefault(
            model_key, {"normalized": 0, "raw": 0})
        try:
            counts[kind] = int(counts.get(kind, 0) or 0) + 1
        except Exception:
            pass

    def _latency_observation_count(self, model_key: str, kind: str) -> int:
        try:
            return int(
                self._model_latency_observations.get(model_key, {}).get(kind, 0)
                or 0)
        except (TypeError, ValueError):
            return 0

    def report_success(self, model: str = "", latency_seconds: Optional[float] = None,
                       output_tokens: Optional[int] = None,
                       time_to_first_token_seconds: Optional[float] = None):
        """Report a successful response.

        ``latency_seconds`` is upstream service time, with the gateway queue wait
        excluded. ``output_tokens`` must be the ACTUAL provider-reported
        count (the call site passes only reported usage; estimates never
        reach here). Two typed series are maintained per model and never
        mixed: raw service seconds (observability only, always recorded)
        and seconds per output token (the ONLY series that may contract
        the limit, and only for generations at or above
        MIN_TOKENS_FOR_THROUGHPUT_CONTRACTION actual tokens). Missing or
        short usage records raw duration and is excluded from
        token-normalized contraction decisions.
        """
        with self._condition:
            now = self._clock()
            reset_after = max(0.0, self.config.rate_limit_streak_reset_seconds)
            account_state = self._account_rate_limit
            if account_state.last_failure_at and now >= account_state.not_before:
                if now - account_state.last_failure_at >= reset_after:
                    account_state.failure_streak = 0
                else:
                    account_state.failure_streak = max(0, account_state.failure_streak - 1)
            model_key = self._model_key(model)
            model_state = self._model_rate_limits.get(model_key)
            if model_state and model_state.last_failure_at and now >= model_state.not_before:
                if now - model_state.last_failure_at >= reset_after:
                    model_state.failure_streak = 0
                else:
                    model_state.failure_streak = max(0, model_state.failure_streak - 1)
            self._route(model).record_success(now)
            if model:
                contract = False
                if latency_seconds is not None and latency_seconds >= 0:
                    raw_latency = float(latency_seconds)
                    self._migrate_latency_series(model_key)
                    self._record_service_observation(model_key, raw_latency)
                    if (time_to_first_token_seconds is not None
                            and time_to_first_token_seconds >= 0):
                        self._record_ttft_observation(
                            model_key, float(time_to_first_token_seconds))
                    actual_tokens = 0
                    try:
                        actual_tokens = int(output_tokens or 0)
                    except (TypeError, ValueError):
                        actual_tokens = 0
                    if (actual_tokens
                            >= MIN_TOKENS_FOR_THROUGHPUT_CONTRACTION
                            and raw_latency > 0):
                        latency = raw_latency / float(actual_tokens)
                        self._model_latency_basis[model_key] = (
                            "seconds_per_output_token"
                        )
                    else:
                        # Missing or short usage: raw duration is already
                        # recorded above for observability. It must never
                        # enter the token-normalized contraction series.
                        self._model_latency_basis.setdefault(
                            model_key, "service_seconds_observed_only")
                        latency = -1.0
                    if latency < 0:
                        # Raw-only observation (missing or short usage):
                        # observability recorded above; nothing enters
                        # the contraction series and no contraction is
                        # evaluated.
                        contract = False
                    else:
                        previous = self._model_ewma_latency.get(model_key)
                        alpha = 0.2
                        self._model_ewma_latency[model_key] = (
                            latency if previous is None else alpha * latency + (1 - alpha) * previous
                        )
                        # Baseline = rolling median of recent normalized
                        # samples (seconds per output token from ACTUAL
                        # usage), not the first sample ever observed.
                        # Raw service seconds live in the separate
                        # service series and never reach this median.
                        # (Queue wait is excluded upstream of here: if it
                        # leaked in, congestion would inflate the EWMA,
                        # contract the limit, deepen the queue, and
                        # never recover.)
                        samples = self._model_latency_samples.setdefault(
                            model_key,
                            deque(maxlen=max(1, self.config.latency_baseline_window)),
                        )
                        samples.append(latency)
                        self._bump_latency_observations(model_key, "normalized")
                        ordered = sorted(samples)
                        baseline = ordered[len(ordered) // 2]
                        self._model_latency_baseline[model_key] = baseline
                        self._touch_model(model_key)
                        contract = (
                            len(samples) >= max(1, self.config.latency_baseline_min_samples)
                            and baseline > 0
                            and self._model_ewma_latency.get(model_key, float("inf"))
                            > baseline * self.config.latency_contraction_ratio
                            and now - self._model_last_contraction.get(
                                model_key, float("-inf")
                            )
                            >= self.config.latency_contraction_hold_seconds
                        )
                    if contract:
                        # Halve the limit, but do NOT zero the success counter.
                        # Zeroing made the growth gate (>=3 successes)
                        # unreachable while the EWMA stayed above 2x baseline,
                        # so a heavy-tailed latency distribution pinned the
                        # limit at 1 against a ceiling of 8 and never recovered.
                        # Thresholds unchanged: only the signal was fixed
                        # (token-normalized congestion, never raw seconds).
                        self._model_limits[model_key] = max(1, self._model_limit(model) // 2)
                        self._model_last_contraction[model_key] = now
                        self._latency_contractions[model_key] = (
                            self._latency_contractions.get(model_key, 0) + 1
                        )
                        self._model_last_contraction_detail[model_key] = {
                            "basis": "seconds_per_output_token",
                            "normalized_observations": self._latency_observation_count(
                                model_key, "normalized"),
                            "at": now,
                        }
                self._model_successes[model_key] = (
                    self._model_successes.get(model_key, 0) + 1
                )
                self._touch_model(model_key)
                if (
                    # One capacity transition per observation: a request that
                    # just contracted must not also grow the limit.
                    not contract
                    and self._model_successes[model_key] >= 3
                    and now - self._model_last_recovery.get(
                        model_key, 0.0
                    )
                    >= self.config.adaptive_recovery_interval_seconds
                ):
                    ceiling = self.config.model_max_concurrent or self.config.max_concurrent_global
                    self._model_limits[model_key] = min(
                        ceiling,
                        self._model_limit(model) + max(1, self.config.adaptive_recovery_step),
                    )
                    self._model_successes[model_key] = 0
                    self._model_last_recovery[model_key] = now
            if not self._any_circuit("OPEN") and not self._any_circuit("HALF_OPEN") and not self._is_in_cooldown():
                self._health_state = "healthy"
                self._recent_5xx_window.clear()
            self._update_health_state()
            self._condition.notify_all()

    def set_draining(self, draining: bool = True) -> bool:
        """Set the graceful-drain flag (operator control plane).

        While draining, new admissions are rejected with
        ``gateway_draining``; in-flight requests run to completion
        and the flag reverses with ``set_draining(False)``. Returns
        the previous value.
        """
        with self._condition:
            previous = self._draining
            self._draining = bool(draining)
            self._condition.notify_all()
            return previous

    def is_draining(self) -> bool:
        """Effective graceful-drain state (instance OR process-wide).
        Never raises."""
        try:
            with self._condition:
                instance = bool(self._draining)
        except Exception:
            instance = False
        return bool(instance or is_gateway_draining())

    def close(self):
        """Shut down the admission controller and release every queued ticket."""
        with self._condition:
            self._shutdown = True
            # Drain the queue so tickets with no active waiter do not keep their
            # per-client slot allocated, and so a waiter that wakes observes a
            # shutdown rejection rather than a stale admission. Entries are not
            # set(): a set event means "admitted", and a shutdown rejection must
            # never be misread as success. The waiter sees _shutdown and returns
            # False; its _dequeue() then finds _queue_entry already cleared, so
            # no slot is released twice.
            while self._queue:
                entry = self._queue[0][0]
                self._dequeue(entry)
                entry._admission_state = "controller_shutdown"
            self._condition.notify_all()

    def get_status(self) -> Dict[str, Any]:
        """Diagnostic snapshot."""
        with self._condition:
            self._prune_windows()
            self._update_health_state()
            now = self._clock()
            account_state = self._account_rate_limit
            last_attempt = dict(self._last_attempt_diagnostics)
            last_large_request = dict(self._last_large_request_diagnostic)
            large_state = self._recent_large_requests.get(
                last_large_request.get("fingerprint", "")
            )
            if large_state:
                last_large_request["last_seen_age_seconds"] = max(
                    0.0, now - float(large_state["last_seen"])
                )
            account_scope = (
                "unknown" if account_state.scope_source == "unknown" else "account"
            )
            return {
                "health_state": self._health_state,
                "draining": bool(
                    self._draining or is_gateway_draining()),
                "active_upstream": self._active_count,
                "max_concurrent_global": self.config.max_concurrent_global,
                # When a shared gateway-wide budget is wired in, the honest
                # gateway-wide figure is the SHARED budget's, not this
                # controller's own counter or per-environment config value.
                "shared_budget": (
                    self.shared_budget.snapshot()
                    if self.shared_budget is not None else None
                ),
                "gateway_wide_active": (
                    self.shared_budget.gateway_active
                    if self.shared_budget is not None else self._active_count
                ),
                "max_queue_wait_seconds": self.config.max_queue_wait_seconds,
                "effective_queue_wait_seconds": min(
                    max(0.0, self.config.max_queue_wait_seconds),
                    MAX_GATEWAY_QUEUE_WAIT_SECONDS,
                ),
                "effective_max_concurrent": self._effective_max_concurrent(),
                "active_by_priority": dict(self._active_by_priority),
                "active_by_client": dict(self._client_inflight),
                "accounting_anomalies": self._accounting_anomalies,
                "active_by_model": dict(self._active_by_model),
                "queued": len(self._queue),
                "queued_by_client": {
                    client: count for client, count in self._client_queued.items() if count
                },
                "queued_by_model": {
                    self._model_key(item[3]): sum(
                        1 for queued in self._queue
                        if self._model_key(queued[3]) == self._model_key(item[3])
                    )
                    for item in self._queue
                },
                "cooldown": "yes" if self._is_in_cooldown() else "no",
                "cooldown_remaining_seconds": round(self._cooldown_remaining(), 1),
                "consecutive_429s": account_state.failure_streak,
                "account_rate_limit": {
                    "active": account_state.not_before > now,
                    "scope": account_scope,
                    "scope_source": account_state.scope_source,
                    "failure_streak": account_state.failure_streak,
                    "last_failure_age_seconds": (
                        max(0.0, now - account_state.last_failure_at)
                        if account_state.last_failure_at else None
                    ),
                    "not_before": self._wall_time_for_deadline(account_state.not_before),
                    "remaining_seconds": max(0.0, account_state.not_before - now),
                    "reason": account_state.reason,
                },
                "model_rate_limits": {
                    model: {
                        "active": state.not_before > now,
                        "scope": "model",
                        "scope_source": state.scope_source,
                        "failure_streak": state.failure_streak,
                        "last_failure_age_seconds": max(0.0, now - state.last_failure_at),
                        "not_before": self._wall_time_for_deadline(state.not_before),
                        "remaining_seconds": max(0.0, state.not_before - now),
                        "reason": state.reason,
                    }
                    for model, state in self._model_rate_limits.items()
                },
                "last_upstream_status": last_attempt.get("last_upstream_status", 0),
                "upstream_failure_category": last_attempt.get("upstream_failure_category", ""),
                "upstream_request_id": last_attempt.get("upstream_request_id", ""),
                "rate_limit_scope_source": last_attempt.get("rate_limit_scope_source", ""),
                "retry_not_before": last_attempt.get("retry_not_before", ""),
                "retry_admission_reason": last_attempt.get("retry_admission_reason", ""),
                "remaining_retry_budget_ms": last_attempt.get("remaining_retry_budget_ms"),
                "physical_attempt_count": last_attempt.get("physical_attempt_count", 0),
                "estimated_tokens_basis": last_attempt.get("estimated_tokens_basis", ""),
                "actual_token_estimate_basis": last_attempt.get("actual_token_estimate_basis", ""),
                "actual_input_tokens": last_attempt.get("actual_input_tokens", -1),
                "actual_output_tokens": last_attempt.get("actual_output_tokens", -1),
                "cached_input_tokens": last_attempt.get("cached_input_tokens", -1),
                "raw_cached_input_tokens": last_attempt.get(
                    "raw_cached_input_tokens", -1
                ),
                "cache_ratio": last_attempt.get("cache_ratio", -1.0),
                "cache_usage_anomaly": last_attempt.get("cache_usage_anomaly", ""),
                "wire_payload_bytes": last_attempt.get("wire_payload_bytes", 0),
                "gateway_error_code": last_attempt.get("gateway_error_code", ""),
                "last_attempt": last_attempt,
                "last_large_request": last_large_request,
                "token_estimator_calibration": {
                    model: {
                        "ratio": round(float(state["ratio"]), 4),
                        "samples": int(state["samples"]),
                        "basis": "provider_usage",
                    }
                    for model, state in self._token_calibration.items()
                },
                "total_requests": self._total_requests,
                "total_429s": self._total_429s,
                "total_5xxs": self._total_5xxs,
                "total_transport_errors": self._total_transport_errors,
                "recent_5xx_count": len(self._recent_5xx_window),
                "recent_429_count": len(self._recent_429_window),
                "recent_transport_error_count": len(self._recent_transport_error_window),
                "recent_5xx_models": sorted(
                    model for model, failures in self._recent_5xx_by_model.items() if failures
                ),
                "recent_5xx_unattributed_count": len(self._recent_5xx_unattributed),
                "requests_last_60s": len(self._recent_request_times),
                "circuit_breaker_threshold": self.config.circuit_breaker_threshold,
                "last_429_time": self._last_429_time,
                "last_retry_after": self._last_retry_after,
                "client_totals": dict(self._client_total),
                "provider_id": self._provider_id,
                "endpoint_id": self._endpoint_id,
                "environment": self.route.environment,
                "availability_state": (
                    "OPEN" if self._any_circuit("OPEN") else
                    "HALF_OPEN" if self._any_circuit("HALF_OPEN") else "CLOSED"
                ),
                "last_rejection_reason": self._last_rejection_reason,
                "model_capacity": {
                    model: {
                        "active": self._active_by_model.get(model, 0),
                        "concurrency_limit": limit,
                        "ceiling": self.config.model_max_concurrent or self.config.max_concurrent_global,
                        "paused": self._model_paused_until.get(model, 0.0) > self._clock(),
                        "paused_remaining_seconds": max(
                            0.0, self._model_paused_until.get(model, 0.0) - self._clock()
                        ),
                        "pause_reason": self._model_pause_reason.get(model, ""),
                        # Contraction series: seconds per OUTPUT TOKEN from
                        # actual usage only (v2 typed series). Raw service
                        # seconds never enter these fields.
                        "latency_ewma_seconds": self._model_ewma_latency.get(model),
                        "latency_baseline_seconds": self._model_latency_baseline.get(model),
                        "latency_basis": self._model_latency_basis.get(
                            model, "unobserved"
                        ),
                        "latency_baseline_basis": "rolling_median",
                        "latency_samples": len(self._model_latency_samples.get(model, ())),
                        "latency_normalized_observations": self._latency_observation_count(
                            model, "normalized"),
                        "latency_raw_observations": self._latency_observation_count(
                            model, "raw"),
                        "latency_contractions": self._latency_contractions.get(model, 0),
                        "last_contraction_detail": dict(
                            self._model_last_contraction_detail.get(model, {})),
                        # Observability-only raw service series (never a
                        # contraction input).
                        "service_ewma_seconds": self._model_service_ewma.get(model),
                        "service_samples": len(self._model_service_samples.get(model, ())),
                        "decode_tokens_per_second": (
                            1.0 / self._model_ewma_latency[model]
                            if model in self._model_ewma_latency
                            and self._model_ewma_latency[model] > 0
                            else None
                        ),
                    }
                    for model, limit in self._model_limits.items()
                },
                "circuits": [route.snapshot() for route in self._circuits.values()],
            }


class AdmissionCoordinator:
    """Queues, logs and withdraws one request's admission.

    Owner: ``gateway.admission``. The ``AdmissionController`` already owns
    the admission MECHANICS (reserve, wait, release, cooldowns, capacity).
    What was still in the HTTP layer is the part that binds those mechanics
    to a logical request: the effective queue budget, the payload-free queue
    record, and the withdraw-on-disconnect race.

    It is a MIXIN: the host supplies ``_ctl()`` (the controller), the log
    sink, and ``_client_is_disconnected()``. Keeping the surface explicit
    means this module never depends on the HTTP handler.

    Behaviour is preserved byte-for-byte from the previous in-handler
    implementation; this is a move, not a rewrite.
    """

    def _effective_queue_wait_seconds(self, requested: Optional[float] = None) -> float:
        """Keep queue admission inside ActiveTab's client-side deadline."""
        configured = max(0.0, float(self._ctl().config.max_queue_wait_seconds))
        budget = min(configured, MAX_GATEWAY_QUEUE_WAIT_SECONDS)
        if requested is not None:
            budget = min(budget, max(0.0, float(requested)))
        return budget


    def _log_admission_event(self, entry: RequestLogEntry,
                             ticket: threading.Event, attempt: int,
                             timeout: float):
        """Persist a payload-free queue-entry record before the wait begins."""
        if not getattr(ticket, "_was_queued", False):
            return
        status = self._ctl().get_status()
        queued_at = float(getattr(ticket, "_queued_timestamp", time.time()))
        record = {
            "event_type": "admission_queued" if attempt <= 1 else "retry_admission_queued",
            "request_id": entry.request_id,
            "logical_request_id": entry.logical_request_id,
            "incoming_request_id": entry.incoming_request_id,
            "attempt": attempt,
            "timestamp": datetime.fromtimestamp(queued_at).astimezone().isoformat(),
            "client": entry.client,
            "endpoint": entry.endpoint,
            "model": entry.resolved_model,
            "provider_id": entry.provider_id,
            "endpoint_id": entry.endpoint_id,
            "request_kind": entry.request_kind,
            "request_priority": entry.request_priority,
            "request_size_bucket": entry.request_size_bucket,
            "stream_requested": entry.stream_requested,
            "queue_depth": status.get("queued", 0),
            "active_upstream_count": status.get("active_upstream", 0),
            "queue_wait_budget_seconds": round(max(0.0, timeout), 3),
        }
        if not self.log_file_handle or not self.config.log_enabled:
            return
        try:
            with self.log_lock:
                self.log_file_handle.write(json.dumps(record) + "\n")
            self.log_degraded = False
        except Exception as exc:
            self._report_log_failure(exc)


    def _admit_request(self, entry: RequestLogEntry, client: str,
                       priority: int, model: str, timeout: float,
                       attempt: int = 1, wait_for_cooldown: bool = False,
                       result_diagnostic: Optional[Dict[str, Any]] = None,
                       logical: Any = None,
                       provider: Optional[str] = None,
                       account: Optional[str] = None,
                       credential: Optional[str] = None,
                       ) -> Optional[threading.Event]:
        """Queue, log, wait, and withdraw admission if the caller disconnects.

        ``logical`` is the request-owned logical-request ticket (from
        :meth:`SharedAdmissionBudget.begin_logical_request`): it rides
        on the admission entry into the shared ``decide`` so every
        physical attempt of one logical request consumes exactly one
        RPM unit. ``None`` keeps the legacy per-attempt counting.
        """
        controller = self._ctl()
        budget = self._effective_queue_wait_seconds(timeout)
        wait_started = time.monotonic()
        ticket = controller.request_admission(
            client=client,
            priority=priority,
            timeout=budget,
            model=model,
            wait_for_cooldown=wait_for_cooldown,
            result_diagnostic=result_diagnostic,
            logical=logical,
            provider=provider,
            account=account,
            credential=credential,
        )
        if ticket is None:
            return None
        if getattr(ticket, "_was_queued", False):
            if attempt <= 1:
                entry.admission_state = "queued"
            entry.queue_depth = controller.get_status().get("queued", 0)
            self._log_admission_event(entry, ticket, attempt, budget)

        admitted = controller.wait_for_admission(
            ticket,
            timeout=budget,
            cancel_check=self._client_is_disconnected,
            result_diagnostic=result_diagnostic,
        )
        entry.admission_wait_ms += max(0.0, time.monotonic() - wait_started) * 1000
        if not admitted:
            if attempt <= 1:
                entry.admission_state = ticket._admission_state
            if result_diagnostic is not None:
                entry.retry_admission_reason = result_diagnostic.get(
                    "retry_admission_reason",
                    result_diagnostic.get("rejection_reason", ""))
            return None

        # The ticket can win the release/disconnect race. Account for the
        # admission and release it before any upstream bytes are sent.
        if self._client_is_disconnected():
            controller.release(
                client, priority, model, cancelled=True, ticket=ticket
            )
            ticket._admission_state = "client_disconnected"
            ticket._rejection_reason = "client_disconnected"
            if result_diagnostic is not None:
                result_diagnostic["rejection_reason"] = "client_disconnected"
            if attempt <= 1:
                entry.admission_state = "client_disconnected"
            return None

        if attempt <= 1:
            entry.admission_state = "admitted"
        return ticket
