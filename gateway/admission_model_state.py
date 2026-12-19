"""F08: the ONE owner of the controller's per-model state maps.

``AdmissionController`` used to hold ~39 parallel per-model dicts
directly: limits, pauses, latency samples and EWMA series, contraction
counters and hold-downs, recovery metadata, decode/generation/TTFT
series, 5xx/transport-error splits, rate limits and token calibration.
Every mixin reached into ``self._model_*`` individually, and adding a
per-model field meant finding every map again.

The maps now live here, VERBATIM (same names, same initial values, same
bounded structures), on ``ModelAdmissionState``. The controller resolves
them through a whitelisted ``__getattr__`` facade, so all existing
access sites -- including ``_evict_model_state``'s
``getattr(self, attr).pop(...)`` sweep over ``_MODEL_STATE_DICTS`` --
behave identically. The LRU index (``_model_lru``) moved with the maps:
it is the bounded index over exactly this state.

Bounded-state rules preserved unchanged: model identities are
client-supplied, so every structure here is bounded through the one LRU
index and ``MAX_TRACKED_MODELS`` eviction; a read of an unknown model
must not create state unless that map's original constructor did
(defaultdict semantics are the maps', not added here).
"""
from __future__ import annotations

from collections import OrderedDict, defaultdict, deque
from typing import Any, Deque, Dict, List

#: The per-model map names owned here. Mirrors (and is mirrored by) the
#: controller's ``_MODEL_STATE_DICTS`` eviction sweep.
OWNED_MAPS = (
    "_model_lru",
    "_model_limits",
    "_model_paused_until",
    "_model_pause_reason",
    "_model_successes",
    "_model_ewma_latency",
    "_model_latency_baseline",
    "_model_latency_samples",
    "_latency_contractions",
    "_latency_contraction_noops",
    "_model_last_contraction",
    "_model_latency_basis",
    "_model_latency_version",
    "_model_service_samples",
    "_model_service_ewma",
    "_model_ttft_samples",
    "_model_latency_observations",
    "_model_last_contraction_detail",
    "_model_last_contraction_noop_detail",
    "_model_last_recovery",
    "_model_last_recovery_detail",
    "_model_normalized_successes",
    "_model_capacity_reduction_reason",
    "_model_limit_at_floor_since",
    "_model_success_token_observations",
    "_model_completed_success_timestamps",
    "_model_admission_outcomes",
    "_model_queue_timeout_causes",
    "_model_decode_ewma",
    "_model_decode_baseline",
    "_model_decode_samples",
    "_model_generation_ewma",
    "_model_generation_samples",
    "_model_ttft_ewma",
    "_model_observations",
    "_recent_5xx_by_model",
    "_recent_transport_error_by_model",
    "_model_rate_limits",
    "_token_calibration",
)


class ModelAdmissionState:
    """One owner of every per-model admission state map."""

    OWNED_MAPS = OWNED_MAPS

    def __init__(self) -> None:
        #: LRU index of the model keys tracked in the per-model dicts.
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
        self._model_last_recovery_detail: Dict[str, Dict[str, Any]] = {}
        self._model_normalized_successes: Dict[str, int] = defaultdict(int)
        self._model_capacity_reduction_reason: Dict[str, str] = {}
        self._model_limit_at_floor_since: Dict[str, float] = {}
        self._model_success_token_observations: Dict[str, deque] = {}
        self._model_completed_success_timestamps: Dict[str, deque] = {}
        self._model_admission_outcomes: Dict[str, deque] = {}
        self._model_queue_timeout_causes: Dict[str, deque] = {}
        self._model_decode_ewma: Dict[str, float] = {}
        self._model_decode_baseline: Dict[str, float] = {}
        self._model_decode_samples: Dict[str, deque] = {}
        self._model_generation_ewma: Dict[str, float] = {}
        self._model_generation_samples: Dict[str, deque] = {}
        self._model_ttft_ewma: Dict[str, float] = {}
        self._model_observations: Dict[str, deque] = {}
        #: 5xx timestamps split by model (and the unattributed remainder) so
        #: environment-wide degradation can require evidence of breadth rather
        #: than reacting to one model's streak.
        self._recent_5xx_by_model: Dict[str, List[float]] = defaultdict(list)
        #: Transport-error timestamps split by model, mirroring the 5xx split, so
        #: a transport outage across several distinct models degrades the whole
        #: environment on the same breadth evidence -- while one model's transport
        #: fault stays contained in its own circuit and does not remove capacity
        #: from healthy models (the previous code degraded on any single OPEN).
        self._recent_transport_error_by_model: Dict[str, List[float]] = defaultdict(list)
        #: Provider/account-validated per-model 429 state; bounded overflow
        #: falls back above (the bound constant stays on the controller).
        self._model_rate_limits: OrderedDict[str, Any] = OrderedDict()
        self._token_calibration: Dict[str, Dict[str, float]] = {}

    def pop_model(self, model_key: str) -> None:
        """Remove every trace of one model key across ALL owned maps."""
        for attr in self.OWNED_MAPS:
            getattr(self, attr).pop(model_key, None)
