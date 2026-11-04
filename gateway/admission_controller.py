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

from gateway.admission_shared import (
    _SharedReservationDenied, SharedAdmissionBudget, AdmissionDecision,
    SharedReservation, LogicalRequestTicket, is_gateway_draining,
)
from gateway.admission_route_state import (
    MAX_MODEL_KEY_LENGTH, MAX_TRACKED_MODELS, MAX_TRACKED_CLIENTS,
    _bounded_model_state_key, RouteCircuit, RateLimitState,
)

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
        #: Only counts when the limit actually decreased; a degraded signal
        #: evaluated at the floor of 1 is a no-op (see _latency_contraction_noops).
        self._latency_contractions: Dict[str, int] = defaultdict(int)
        #: Degraded-signal evaluations that could not reduce the limit (already
        #: at 1). Tracked separately so _latency_contractions never reports a
        #: no-op as a capacity reduction.
        self._latency_contraction_noops: Dict[str, int] = defaultdict(int)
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
        #: Only real capacity reductions write here; floor no-ops write the
        #: separate _model_last_contraction_noop_detail so a later recovery
        #: plus real contraction is not masked by overwritten metadata.
        self._model_last_contraction_detail: Dict[str, Dict[str, Any]] = {}
        #: Last floor no-op evaluation metadata (separate from the last real
        #: contraction above; a no-op never overwrites the real contraction).
        self._model_last_contraction_noop_detail: Dict[str, Dict[str, Any]] = {}
        self._model_last_recovery: Dict[str, float] = defaultdict(float)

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
        self._wakeup_failures: int = 0

        # Adaptive recovery
        self._last_recovery_attempt = 0.0
        self._fair_cursor: Dict[int, str] = {}

