"""Gateway-wide hierarchical admission reservations and accounting."""
from __future__ import annotations

import math
import threading
import time
import weakref
from collections import OrderedDict, defaultdict, deque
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
from gateway.admission_shared_policy import SharedAdmissionPolicyMixin
from gateway.admission_shared_lifecycle import SharedAdmissionLifecycleMixin
from gateway.admission_shared_types import (
    AdmissionDecision, LogicalRequestTicket, SharedReservation,
)
from gateway.admission_shared_index import (
    BUDGET_CLIENT_KEY_PREFIX_LENGTH,
    LATENCY_SERIES_VERSION,
    MAX_BUDGET_CLIENT_KEY_LENGTH,
    MAX_BUDGET_RPM_SAMPLES,
    MAX_BUDGET_TRACKED_ACCOUNTS,
    MAX_BUDGET_TRACKED_CLIENTS,
    MAX_BUDGET_TRACKED_MODELS,
    MAX_BUDGET_TRACKED_PROVIDERS,
    MIN_TOKENS_FOR_THROUGHPUT_CONTRACTION,
    PRIORITY_AGING_SECONDS,
    SharedAdmissionIndexMixin,
    _bounded_budget_identity_key,
)
from gateway.admission_route_state import (
    MAX_MODEL_KEY_LENGTH, MODEL_KEY_PREFIX_LENGTH, MAX_TRACKED_MODELS,
    MAX_TRACKED_CLIENTS, _bounded_model_state_key, RouteCircuit, RateLimitState,
)



#: Envoy-parity retry-budget defaults (see ``SharedAdmissionBudget``
#: retry-budget section): concurrent retries are capped at this
#: percentage of active requests per scope, never below the minimum
#: concurrency floor. Documented contract, independently implemented;
#: no Envoy code is vendored here.
RETRY_BUDGET_PERCENT_DEFAULT = 20.0
RETRY_BUDGET_MIN_CONCURRENCY_DEFAULT = 3

#: Rejection reason recorded when the retry budget refuses a retry.
#: Distinct from capacity reasons so operators can tell "no room for
#: another retry" apart from "no room for another request".
RETRY_BUDGET_REJECTION_REASON = "retry_budget_exhausted"


class _SharedReservationDenied(Exception):
    """Raised when a shared-budget reservation loses a cross-controller race.

    ``_admission_failure_reason`` pre-checks the shared budget so ordinary
    rejections never reach ``_admit``, but two controllers hold separate locks:
    between controller A's pre-check and its ``_admit`` the last shared slot
    can be consumed by controller B. ``_admit`` then raises this so the caller
    can roll the local increments back and fall through to the queue path
    instead of over-admitting.
    """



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


class SharedAdmissionBudget(
        SharedAdmissionLifecycleMixin, SharedAdmissionIndexMixin,
        SharedAdmissionPolicyMixin):
    """Gateway-wide hierarchical capacity budget shared by every controller.

    One instance of this object is handed to every ``AdmissionController`` in
    the process. It owns the GATEWAY-WIDE concurrency slot (and the other
    shared dimensions), so two controllers each configured with
    ``max_concurrent_global = 8`` can no longer collectively admit more than
    eight upstream requests: they both reserve from the same counter here.

    Reservation order (all-or-nothing under one lock; a failed level rolls
    back levels already taken in reverse order): gateway-wide, provider,
    client, account, selected credential, and model/route. Gateway and client
    limits are enforced. Provider limits are enforced when configured in
    ``provider_limits`` and otherwise tracked. Account limits are enforced
    when a ``max_concurrent_requests`` quota is keyed by the account identity
    and otherwise tracked. The selected credential has an enforced limit;
    rotated versions share its scope. Model/route activity is tracked here,
    while the per-model ceiling is enforced by the owning
    ``AdmissionController``.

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
    _active_retries = _shared_scalar("active_retries")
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
        "_active_retries_by_provider",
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
            "active_retries": 0,
            "estimated_input_tokens_total": 0,
            "output_token_reservations_total": 0,
            "estimated_spend_usd_total": 0.0,
            "accounting_anomalies": 0,
            "wake_failures": 0,
            "last_rejection_reason": "",
            # A weak reference keeps rotating wake order consistent across
            # with_policy() views without retaining a controller after reload.
            "wake_cursor_ref": None,
        }
        # --- Gateway-wide concurrency -----------------------------------
        self._gateway_active = 0
        # --- Per-dimension tracked state (bounded, LRU-evicted) ---------
        self._active_by_provider: "OrderedDict[str, int]" = OrderedDict()
        #: Live retry-budget slots per provider scope. A retry attempt
        #: holds one slot from re-admission until its ticket settles;
        #: original (first) attempts never hold one. Bounded like the
        #: sibling per-provider maps: zero counts are popped on
        #: release, so only live retries occupy entries.
        self._active_retries_by_provider: "OrderedDict[str, int]" = OrderedDict()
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

    def _record_wakeup_failure(self) -> None:
        """Count a failed queue notification without changing reservations."""
        with self._lock:
            self._shared_counters["wake_failures"] = (
                int(self._shared_counters.get("wake_failures", 0)) + 1
            )

    def wake_waiters(self, exclude=None) -> None:
        """Notify peer controllers after a shared reservation is released.

        The controller releasing a slot is woken separately, after peers have
        had their first chance to claim it. This prevents its own continuously
        populated queue from winning every shared-capacity release.
        """
        with self._lock:
            # WeakSet iteration order is NOT stable between calls: it can
            # silently reorder after gc touches its internals, which lets
            # the wake cursor re-pin one peer and let that peer win every
            # race for a freed shared slot. Sort by identity so the order
            # is deterministic for a given registry membership and the
            # cursor genuinely rotates.
            registered = tuple(sorted(
                self._controllers, key=lambda controller: id(controller)))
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
            try:
                controller._wake_from_shared_release()
            except Exception:
                # A committed release must remain a committed release even if
                # one waiter notification fails. Continue waking peers; their
                # timed condition waits remain the recovery backstop.
                self._record_wakeup_failure()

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


    # ---- logical vs physical accounting ------------------------------------





    # ---- retry budget (bounded concurrent retries) -------------------------

    def retry_budget_limits(self) -> "tuple[float, int]":
        """Configured retry-budget bounds as ``(percent, min_concurrency)``.

        Reads optional ``retry_budget_percent`` /
        ``retry_budget_min_concurrency`` config attributes so a future
        ``LOCUS_*`` knob is honoured without a code change; falls back
        to the Envoy-parity defaults otherwise. Never raises.
        """
        try:
            percent = float(getattr(
                self.config, "retry_budget_percent",
                RETRY_BUDGET_PERCENT_DEFAULT))
        except (TypeError, ValueError):
            percent = float(RETRY_BUDGET_PERCENT_DEFAULT)
        try:
            minimum = int(getattr(
                self.config, "retry_budget_min_concurrency",
                RETRY_BUDGET_MIN_CONCURRENCY_DEFAULT))
        except (TypeError, ValueError):
            minimum = RETRY_BUDGET_MIN_CONCURRENCY_DEFAULT
        if percent < 0.0:
            percent = 0.0
        if minimum < 0:
            minimum = 0
        return (percent, minimum)

    @staticmethod
    def _retry_allowance(active: int, percent: float,
                         minimum: int) -> int:
        """Max concurrent retries for ``active`` live requests.

        Envoy-parity truncation: the scaled budget drops fractions
        (``int()``), never rounds them up. This matches the Go
        authority's formula exactly (GO-DISC-01): one retry-capacity
        formula on both sides of the shadow boundary.
        """
        if active < 0:
            active = 0
        scaled = int(active * percent / 100.0) if percent > 0 else 0
        return scaled if scaled >= minimum else minimum

    def _retry_scope_allowance_locked(self, active: int,
                                      retries: int) -> "tuple[bool, int]":
        """Whether one more retry fits beside ``active`` live requests."""
        percent, minimum = self.retry_budget_limits()
        allowance = self._retry_allowance(active, percent, minimum)
        return (retries < allowance, allowance)

    def acquire_retry_slot(self, provider: str = "") -> bool:
        """Take one concurrent-retry slot for ``provider`` when the budget allows.

        Envoy retry-budget pattern (documented contract, independently
        implemented): a scope admits concurrent retries up to
        ``max(min_concurrency, percent of active requests)``. The
        scope is the provider -- the same granularity as Envoy's
        per-cluster budget -- so one target's retry storm can neither
        consume that provider's execution share nor starve unrelated
        providers, each of which keeps its own independent allowance.
        Aggregate execution capacity stays owned by the physical
        admission hierarchy (gateway-wide concurrency, queueing, and
        cooldowns); this budget only bounds the retry fraction within
        each provider scope. Original (first) attempts never call
        this; only retries hold slots. Atomic check-and-increment
        under the budget lock. Fail-closed: an internal error denies
        rather than over-admits.
        """
        try:
            provider_key = self._provider_key(provider or "")
            with self._lock:
                provider_ok, _ = self._retry_scope_allowance_locked(
                    int(self._active_by_provider.get(provider_key, 0)),
                    int(self._active_retries_by_provider.get(
                        provider_key, 0)))
                if not provider_ok:
                    self._last_rejection_reason = (
                        RETRY_BUDGET_REJECTION_REASON)
                    return False
                self._active_retries = int(self._active_retries) + 1
                self._active_retries_by_provider[provider_key] = (
                    int(self._active_retries_by_provider.get(
                        provider_key, 0)) + 1)
                self._touch_retries_by_provider_locked(provider_key)
                self._last_rejection_reason = ""
                return True
        except Exception:
            return False

    def release_retry_slot(self, provider: str = "") -> None:
        """Return one concurrent-retry slot. Never raises.

        Exactly-once accounting is owned by the caller (one slot per
        retry attempt, released when its ticket settles); a release
        with no matching slot is counted in
        :attr:`accounting_anomalies` rather than clamped away.
        """
        try:
            provider_key = self._provider_key(provider or "")
        except Exception:
            return
        try:
            with self._lock:
                count = int(self._active_retries_by_provider.get(
                    provider_key, 0))
                if count > 1:
                    self._active_retries_by_provider[provider_key] = count - 1
                elif count == 1:
                    self._active_retries_by_provider.pop(provider_key, None)
                else:
                    self.accounting_anomalies += 1
                    return
                self._active_retries = max(
                    0, int(self._active_retries) - 1)
        except Exception:
            pass

    def retry_budget_status(self, provider: str = "") -> Dict[str, Any]:
        """Retry-budget snapshot for one scope. Never raises."""
        try:
            provider_key = self._provider_key(provider or "")
            percent, minimum = self.retry_budget_limits()
            with self._lock:
                gateway_active = int(self._gateway_active)
                gateway_retries = int(self._active_retries)
                provider_active = int(self._active_by_provider.get(
                    provider_key, 0))
                provider_retries = int(
                    self._active_retries_by_provider.get(provider_key, 0))
            gateway_ok = gateway_retries < self._retry_allowance(
                gateway_active, percent, minimum)
            gateway_allowance = self._retry_allowance(
                gateway_active, percent, minimum)
            provider_ok = provider_retries < self._retry_allowance(
                provider_active, percent, minimum)
            provider_allowance = self._retry_allowance(
                provider_active, percent, minimum)
            return {
                "percent": percent,
                "min_concurrency": minimum,
                "gateway_active": gateway_active,
                "gateway_retries": gateway_retries,
                "gateway_allowance": gateway_allowance,
                "gateway_ok": gateway_ok,
                "provider_active": provider_active,
                "provider_retries": provider_retries,
                "provider_allowance": provider_allowance,
                "provider_ok": provider_ok,
            }
        except Exception:
            return {}

    def _touch_retries_by_provider_locked(self, key: str) -> None:
        """Bound the retry-scope map over idle identities. Lock held."""
        count = int(self._active_retries_by_provider.pop(key, 0))
        self._active_retries_by_provider[key] = count
        # The refreshed entry holds a live slot (count >= 1 on the
        # acquire path), so evicting only idle scopes never drops it.
        while len(self._active_retries_by_provider) > MAX_BUDGET_TRACKED_PROVIDERS:
            victim = next(
                (k for k, v in self._active_retries_by_provider.items()
                 if not v),
                None,
            )
            if victim is None:
                break
            self._active_retries_by_provider.pop(victim, None)

    # ---- status ------------------------------------------------------------


    # ---- test/observation helpers --------------------------------------------






#: Process-wide graceful-drain switch (operator control plane).
#: Set by the control interface; read by every AdmissionController
#: (including ones built later by a config-generation reload), so a
#: drain issued before a reload still denies new admissions after it.
#: Per-controller ``_draining`` remains for instance-scoped tests and
#: status; the effective gate is the OR of both.
_GATEWAY_DRAIN_LOCK = threading.Lock()
_GATEWAY_DRAIN_ACTIVE = False

#: Canonical drain origins and reason codes. The switch remains the ONE
#: pause authority; these describe WHY it is set so a paused deployment can
#: be attributed later (startup protected start, operator action, deployment
#: recovery rollback protection, or a control/authority failure).
DRAIN_ORIGIN_STARTUP = "startup"
DRAIN_ORIGIN_OPERATOR = "operator"
DRAIN_ORIGIN_ROLLBACK_PROTECTION = "rollback_protection"
DRAIN_ORIGIN_AUTHORITY_FAILURE = "authority_failure"
DRAIN_REASON_START_PAUSED = "start_paused"
DRAIN_REASON_OPERATOR_PAUSE = "operator_pause"
DRAIN_REASON_ROLLBACK_PROTECTION = "rollback_protection"
DRAIN_REASON_AUTHORITY_FAILURE = "authority_failure"

#: Provenance field bounds: content-free metadata only, never request or
#: credential content.
_MAX_DRAIN_FIELD_CHARS = 128
_GATEWAY_DRAIN_META: Optional[Dict[str, Any]] = None


def _bounded_drain_field(value: Any) -> str:
    text = str(value or "")
    if len(text) > _MAX_DRAIN_FIELD_CHARS:
        text = text[:_MAX_DRAIN_FIELD_CHARS]
    return "".join(ch if ord(ch) >= 32 else "" for ch in text)


def set_gateway_draining(
        draining: bool = True, *, origin: str = "", reason_code: str = "",
        operator_action_id: str = "",
        deployment_release_id: str = "") -> bool:
    """Set the process-wide drain switch. Returns the previous value.

    While draining, the bounded, content-free provenance record is kept so
    authenticated status can attribute a pause later: ``origin`` (startup,
    operator, rollback_protection, authority_failure), ``reason_code``,
    ``since`` (when the current uninterrupted pause began),
    ``operator_action_id``, and ``deployment_release_id``. Explicitly
    provided fields update the record; omitted fields preserve what an
    earlier pause recorded. Clearing the switch clears the provenance.
    """
    global _GATEWAY_DRAIN_ACTIVE, _GATEWAY_DRAIN_META
    with _GATEWAY_DRAIN_LOCK:
        previous = _GATEWAY_DRAIN_ACTIVE
        _GATEWAY_DRAIN_ACTIVE = bool(draining)
        if _GATEWAY_DRAIN_ACTIVE:
            meta = dict(_GATEWAY_DRAIN_META or {})
            # ``since`` anchors the current uninterrupted pause: a metadata
            # refresh never resets it while the switch stays set.
            meta.setdefault("since", time.time())
            for key, value in (
                    ("origin", origin),
                    ("reason_code", reason_code),
                    ("operator_action_id", operator_action_id),
                    ("deployment_release_id", deployment_release_id)):
                bounded = _bounded_drain_field(value)
                if bounded:
                    meta[key] = bounded
            _GATEWAY_DRAIN_META = meta
        else:
            _GATEWAY_DRAIN_META = None
        return previous


def annotate_gateway_drain(
        *, origin: str = "", reason_code: str = "",
        operator_action_id: str = "",
        deployment_release_id: str = "") -> bool:
    """Attach provenance to an ACTIVE process-wide drain.

    Never sets the switch: annotation without an active drain is a no-op.
    Never raises; a metadata failure must not touch admission protection.
    Returns True when a live drain record was updated.
    """
    global _GATEWAY_DRAIN_META
    try:
        with _GATEWAY_DRAIN_LOCK:
            if not _GATEWAY_DRAIN_ACTIVE:
                return False
            meta = dict(_GATEWAY_DRAIN_META or {})
            meta.setdefault("since", time.time())
            for key, value in (
                    ("origin", origin),
                    ("reason_code", reason_code),
                    ("operator_action_id", operator_action_id),
                    ("deployment_release_id", deployment_release_id)):
                bounded = _bounded_drain_field(value)
                if bounded:
                    meta[key] = bounded
            _GATEWAY_DRAIN_META = meta
            return True
    except Exception:
        return False


def gateway_drain_provenance() -> Optional[Dict[str, Any]]:
    """Bounded, content-free provenance for the active drain, or None.

    Missing fields are reported as unknown rather than invented. Never
    raises; a projection failure must not disable admission protection.
    """
    try:
        with _GATEWAY_DRAIN_LOCK:
            if not _GATEWAY_DRAIN_ACTIVE:
                return None
            meta = dict(_GATEWAY_DRAIN_META or {})
    except Exception:
        return {"origin": "unknown", "reason_code": "unknown",
                "since": None, "operator_action_id": "",
                "deployment_release_id": ""}
    return {
        "origin": meta.get("origin") or "unknown",
        "reason_code": meta.get("reason_code") or "unknown",
        "since": meta.get("since"),
        "operator_action_id": str(meta.get("operator_action_id") or ""),
        "deployment_release_id": str(meta.get("deployment_release_id") or ""),
    }


def is_gateway_draining() -> bool:
    """Process-wide drain switch. Never raises."""
    try:
        with _GATEWAY_DRAIN_LOCK:
            return bool(_GATEWAY_DRAIN_ACTIVE)
    except Exception:
        return False
