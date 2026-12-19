"""Per-route admission controller construction and orchestration."""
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
from typing import Any, Dict, List, Mapping, Optional, Set, Tuple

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
from gateway.admission_target_failure_ledger import (
    AdmissionTargetFailureLedger,
)
from gateway.admission_target_scopes import AdmissionTargetScopes
from gateway.admission_target_pauses import AdmissionTargetPauses
from gateway.admission_client_totals import AdmissionClientTotals


#: Maximum number of distinct MODEL identities tracked per controller. Model
#: identities are client-supplied, so an unbounded map lets a caller grow the
#: gateway's memory without limit. Eviction is LRU and never removes a live
#: reservation, an active cooldown, or a circuit that is not CLOSED.
MAX_MODEL_KEY_LENGTH = 128

from gateway.admission_shared import (
    _SharedReservationDenied, SharedAdmissionBudget, AdmissionDecision,
    SharedReservation, LogicalRequestTicket, is_gateway_draining,
)
from gateway.admission_route_state import (
    MAX_MODEL_KEY_LENGTH, MAX_TRACKED_MODELS, MAX_TRACKED_CLIENTS,
    _bounded_model_state_key, RouteCircuit, RateLimitState,
    CapacityObservation,
)

from gateway.admission_model_state import ModelAdmissionState
from gateway.admission_state import AdmissionStateMixin
from gateway.admission_queue import AdmissionQueueMixin
from gateway.admission_outcomes import AdmissionOutcomesMixin
from gateway.admission_lifecycle import AdmissionLifecycleMixin

class AdmissionController(AdmissionStateMixin, AdmissionQueueMixin, AdmissionOutcomesMixin, AdmissionLifecycleMixin):
    #: Aggregate bucket for evicted client-history totals.  When
    #: ``_client_total`` reaches ``max_client_history``, the oldest
    #: non-aggregate client's count is folded into this key so totals
    #: reconcile rather than being silently dropped.
    OTHER_CLIENT = "__other__"

    MAX_TARGETS_PER_SCOPE = 32

    #: Per-model state maps delegated to the ONE owner (ModelAdmissionState).
    _MODEL_STATE_DELEGATED = frozenset(ModelAdmissionState.OWNED_MAPS)

    def __getattr__(self, name: str):
        # Fires only for attributes NOT found normally: the per-model maps
        # live on self._model_state. The whitelist keeps unrelated missing
        # attributes raising AttributeError exactly as before.
        if name in type(self)._MODEL_STATE_DELEGATED:
            state = self.__dict__.get("_model_state")
            if state is None:
                raise AttributeError(name)
            return getattr(state, name)
        if name == "_client_total":
            totals = self.__dict__.get("_client_totals")
            if totals is not None:
                return totals.snapshot()
        raise AttributeError(name)

    def __init__(self, config: GatewayConfig, clock=None, route: Optional[RouteContext] = None,
                 shared_budget: Optional["SharedAdmissionBudget"] = None,
                 account: str = "", model_registry: Optional[Any] = None):
        self.config = config
        # Runtime generation is stamped by the publication owner. Requests
        # carry their pinned generation through the admission boundary so a
        # stale post-reload attempt cannot be admitted by Python while Go
        # correctly fences it.
        self._runtime_generation = 0
        self._runtime_generation_published = False
        self._capacity_policy_mutator = None
        self._capacity_authority_mode = ""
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

        self._lock = threading.RLock()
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
        # F08: the per-model state maps live on ONE owner,
        # ModelAdmissionState (gateway.admission_model_state); the
        # controller resolves them through the whitelisted facade
        # delegation in __getattr__, so every access site is unchanged.
        self._model_state = ModelAdmissionState()
        self._adaptive_frozen = False
        self._adaptive_freeze_reason = ""
        self._target_capacity_overrides = OrderedDict()
        self._capacity_operator_audit = deque(maxlen=128)
        self._target_scopes = AdmissionTargetScopes(self._lock)
        self._scope_failure_ledger = AdmissionTargetFailureLedger(self._lock)
        self._target_pauses = AdmissionTargetPauses(self._lock)
        self._last_capacity_adjustment: Dict[str, Dict[str, Any]] = {}
        self.reconcile_scope_targets(model_registry)
        from gateway.admission_capacity_planner import CapacityPlanner
        self._capacity_planner = CapacityPlanner(config, clock=self._clock)

        # Health state is account/admission pressure. Per-route availability
        # lives in ``_circuits`` and deliberately does not conflate 429/auth
        # with infrastructure failure.
        self._health_state = "healthy"
        self._degraded_since = 0.0

        self._endpoint_id = self.route.endpoint
        try:
            from gateway.config_routes import provider_for_environment
            self._provider_id = provider_for_environment(
                config, self.route.environment)
        except (KeyError, ValueError):
            # Invalid provider mappings are rejected during config validation;
            # retain a bounded route label for directly constructed test and
            # compatibility controllers that bypass that composition step.
            self._provider_id = self.route.environment
        self._account_id = self.account or self.route.environment
        self._circuits: Dict[str, RouteCircuit] = {}
        self._last_rejection_reason = ""

        # 5xx circuit-breaking
        self._5xx_timestamps: List[float] = []
        self._recent_5xx_unattributed: List[float] = []

        # 429 cooldown fallback when scope or executable identity is unknown.
        # It is conservative controller-wide state and is never cleared by an
        # unrelated late success.
        self._account_rate_limit = RateLimitState()
        # Provider/account-validated 429 state is isolated by upstream owner,
        # including an unknown declared scope when the pinned target proves
        # the provider/account pair. Bounded overflow falls back above.
        self._scoped_account_rate_limits: OrderedDict[str, RateLimitState] = OrderedDict()
        self._max_scoped_account_rate_states = 64
        self._max_model_rate_limit_states = 64
        self._last_attempt_diagnostics: Dict[str, Any] = {}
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
        self._client_totals = AdmissionClientTotals(
            self._lock, config.max_client_history, self.OTHER_CLIENT
        )
        #: Releases that matched no outstanding admission. Non-zero means the
        #: release accounting has a caller bug, which must not be hidden by
        #: clamping a counter to zero.
        self._accounting_anomalies: int = 0
        self._wakeup_failures: int = 0

        # Adaptive recovery
        self._last_recovery_attempt = 0.0
        self._fair_cursor: Dict[int, str] = {}

    def publish_runtime_generation(self, generation: int) -> None:
        """Fence admission to a generation through the controller owner."""
        try:
            value = int(generation)
        except (TypeError, ValueError) as exc:
            raise ValueError("runtime generation must be an integer") from exc
        if value < 0:
            raise ValueError("runtime generation must be non-negative")
        with self._condition:
            if (self._runtime_generation_published
                    and value < self._runtime_generation):
                raise ValueError("runtime generation cannot move backwards")
            self._runtime_generation = value
            self._runtime_generation_published = True

    def install_capacity_policy_mutator(self, mutator: Any) -> None:
        """Install the adaptive capacity authority selected at publication."""
        with self._condition:
            self._capacity_policy_mutator = mutator

    def install_capacity_authority(self, mutator: Any, mode: str) -> None:
        """Atomically bind the active capacity mode and its mutation port."""
        if mode not in {"python", "shadow", "go"}:
            raise ValueError(
                "capacity authority mode must be python, shadow, or go")
        with self._condition:
            self._capacity_authority_mode = mode
            self._capacity_policy_mutator = mutator

    def get_capacity_policy_mutator(self) -> Any:
        """Read the adaptive capacity authority under its shared lock."""
        with self._condition:
            return self._capacity_policy_mutator

    def get_capacity_authority_mode(self) -> str:
        """Return the generation-published physical capacity authority."""
        with self._condition:
            return self._capacity_authority_mode

    def _resolve_admission_scope(self, target_key: str, model: str = "") -> str:
        """Resolve the effective concurrency-limit scope key for admission control."""
        if model:
            return self._model_key(model)
        if target_key:
            try:
                from gateway.router.target_identity import parse_target_identity
                identity = parse_target_identity(target_key)
            except ValueError:
                identity = None
            if identity is not None and identity.model:
                return self._model_key(identity.model)
            return self._model_key(target_key)
        return self._model_key("__unknown__")

    @staticmethod
    def _target_key_from_item(item: Any, default_endpoint: str = "/v1/chat/completions") -> Tuple[str, Set[str]]:
        """Extract (target_key, candidate_model_identifiers) from a registry item."""
        from gateway.runtime.coordinator_attempt_execution import make_target_dispatch_key
        if isinstance(item, str):
            s = item.strip()
            try:
                from gateway.router.target_identity import parse_target_identity
                mod = parse_target_identity(s).model
            except ValueError:
                mod = s
            return s, {mod} if mod else set()

        if isinstance(item, Mapping):
            prov = str(item.get("provider", "") or "").strip()
            acc = str(item.get("account", "") or "").strip()
            env = str(item.get("environment", "") or "").strip()
            mod = str(item.get("upstream_model_id") or item.get("model_id") or item.get("id") or "").strip()
            ep = str(item.get("endpoint") or item.get("forwarded_path") or default_endpoint).strip()
            t_key = make_target_dispatch_key(prov, acc, env, mod, ep)
            names: Set[str] = set()
            for k in ("id", "model_id", "upstream_model_id"):
                v = item.get(k)
                if v and isinstance(v, str):
                    names.add(v.strip())
            aliases = item.get("aliases", ())
            if isinstance(aliases, str):
                names.add(aliases.strip())
            elif isinstance(aliases, (list, tuple, set)):
                for a in aliases:
                    if a and isinstance(a, str):
                        names.add(a.strip())
            return t_key, names

        prov = str(getattr(item, "provider", "") or "").strip()
        acc = str(getattr(item, "account", "") or "").strip()
        env = str(getattr(item, "environment", "") or "").strip()
        mod = str(getattr(item, "upstream_model_id", "") or getattr(item, "model_id", "") or "").strip()
        ep = str(getattr(item, "forwarded_path", "") or getattr(item, "endpoint", "") or default_endpoint).strip()
        t_key = make_target_dispatch_key(prov, acc, env, mod, ep)
        names = set()
        for attr in ("model_id", "upstream_model_id"):
            v = getattr(item, attr, None)
            if v and isinstance(v, str):
                names.add(v.strip())
        for a in getattr(item, "aliases", ()):
            if a and isinstance(a, str):
                names.add(a.strip())
        return t_key, names

    def reconcile_scope_targets(self, registry_or_specs: Optional[Any] = None) -> None:
        """Derive, bound, and reconcile shared-cap membership from the generation-pinned route/target registry.

        Prunes obsolete targets from past configurations/generations and enforces
        bounded storage (MAX_TRACKED_SCOPES, MAX_TARGETS_PER_SCOPE).
        """
        source = registry_or_specs
        if source is None:
            source = getattr(self.config, "declared_models", None)

        new_scope_targets: Dict[str, Set[str]] = defaultdict(set)
        ineligible_scopes: Set[str] = set()

        if source is not None:
            if hasattr(source, "_registry"):
                source = source._registry
            if hasattr(source, "all_ids") and hasattr(source, "get"):
                items = [source.get(mid) for mid in source.all_ids()]
            elif isinstance(source, Mapping):
                items = []
                for k, v in source.items():
                    if isinstance(v, (list, tuple, set)):
                        canonical_scope = self._resolve_admission_scope("", k)
                        for t in v:
                            if len(new_scope_targets[canonical_scope]) < self.MAX_TARGETS_PER_SCOPE:
                                t_str = str(t).strip()
                                if t_str:
                                    new_scope_targets[canonical_scope].add(t_str)
                    else:
                        items.append(v)
            elif isinstance(source, (list, tuple, set)):
                items = list(source)
            else:
                items = ()

            default_ep = getattr(self.route, "endpoint", "/v1/chat/completions")
            for item in items:
                t_key, names = self._target_key_from_item(item, default_endpoint=default_ep)
                if not t_key:
                    continue
                scopes = set()
                for name in names:
                    if name:
                        scopes.add(self._resolve_admission_scope(t_key, name))
                if not scopes:
                    scopes.add(self._resolve_admission_scope(t_key, ""))
                for sc in scopes:
                    if len(new_scope_targets[sc]) < self.MAX_TARGETS_PER_SCOPE:
                        new_scope_targets[sc].add(t_key)

        if len(new_scope_targets) > MAX_TRACKED_MODELS:
            all_scopes = list(new_scope_targets.keys())
            bounded_targets: Dict[str, Set[str]] = defaultdict(set)
            for k in all_scopes[:MAX_TRACKED_MODELS]:
                bounded_targets[k] = new_scope_targets[k]
            for k in all_scopes[MAX_TRACKED_MODELS:]:
                ineligible_scopes.add(k)
            new_scope_targets = bounded_targets

        with self._lock:
            self._target_scopes.replace(new_scope_targets, ineligible_scopes)
            scope_snapshot = self._target_scopes.snapshot()
            all_valid_targets = self._target_scopes.valid_targets()
            for target_key in tuple(self._target_capacity_overrides):
                if target_key not in all_valid_targets:
                    removed = self._target_capacity_overrides.pop(target_key)
                    self._capacity_audit(
                        "capacity_override_cleared", target_key=target_key,
                        model_key=removed.get("model_key", ""),
                        reason="target_removed", existed=True,
                    )
            self._scope_failure_ledger.retain_registered_targets(
                scope_snapshot)
            self._target_pauses.retain(all_valid_targets)

    def _registered_scope_targets(self, scope: str) -> frozenset[str]:
        """Return immutable configured membership for one capacity scope."""
        return self._target_scopes.targets_for(scope)

    def _registered_scope_snapshot(self) -> Mapping[str, frozenset[str]]:
        """Return a detached, immutable-membership view of configured scopes."""
        return self._target_scopes.snapshot()

    def _scope_is_ineligible(self, scope: str) -> bool:
        """Whether the bounded registry could not retain authoritative membership."""
        return self._target_scopes.ineligible(scope)

    def _pause_target(self, target_key: str, not_before: float, reason: str) -> float:
        return self._target_pauses.pause(target_key, not_before, reason)

    def _clear_target_pause(self, target_key: str) -> None:
        self._target_pauses.clear(target_key)

    def _target_pause_until(self, target_key: str) -> float:
        return self._target_pauses.until(target_key)

    def _target_pause_reason_for(self, target_key: str, default: str = "") -> str:
        return self._target_pauses.reason(target_key, default)

    def _all_targets_paused(self, targets: Any, now: float) -> bool:
        return self._target_pauses.all_paused(targets, now)

    def _target_pause_snapshot(self) -> Mapping[str, float]:
        return self._target_pauses.snapshot()

    def _target_pause_reason_snapshot(self) -> Mapping[str, str]:
        return self._target_pauses.reason_snapshot()

    def _has_unique_scope_ownership(self, scope: str, target_key: str) -> bool:
        """Verify whether target_key has established unique ownership of scope.

        Unique ownership requires that the scope is affirmatively configured with
        exactly one eligible executable target in the authoritative route/target
        registry and target_key matches it exactly.
        When unique ownership cannot be established (missing membership, ambiguous
        multi-target scope, overflowed/ineligible scope, or target mismatch), returns False.
        """
        return self._target_scopes.has_unique_owner(scope, target_key)

    def _is_shared_capacity_scope(self, scope: str) -> bool:
        """Return True if scope is configured with multiple targets or is ineligible/overflowed."""
        return self._target_scopes.is_shared(scope)

    def _can_contract_shared_scope(
        self, scope: str, target_key: Optional[str] = None
    ) -> bool:
        """Determine whether capacity limit for scope may be contracted on availability failure.

        If scope is a shared capacity scope (multiple configured targets or overflowed/ineligible),
        a failure on an individual target must NOT silently contract the shared limit unless there is
        affirmative evidence that the shared scope itself must be reduced (i.e. all configured targets
        have recorded failures within the active failure window).
        """
        now = self._clock()
        with self._lock:
            if self._target_scopes.ineligible(scope):
                return False
            targets = self._target_scopes.targets_for(scope)
            if not targets or len(targets) <= 1:
                return True

            window = getattr(self.config, "cooldown_max_seconds", 60.0) or 60.0
            return self._scope_failure_ledger.record_and_check(
                scope, target_key, targets, now, window)
