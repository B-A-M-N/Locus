"""Gateway-wide hierarchical admission reservations and accounting."""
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
from gateway.admission_route_state import (
    MAX_MODEL_KEY_LENGTH, MODEL_KEY_PREFIX_LENGTH, MAX_TRACKED_MODELS,
    MAX_TRACKED_CLIENTS, _bounded_model_state_key, RouteCircuit, RateLimitState,
)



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


