"""Throughput-guided adaptive capacity controller and planning policy.

Evaluates observed inference completions across workload classes (interactive,
standard, background, batch_internal) to detect throughput saturation,
interactive SLA inflation, and capacity gradients.

Modes:
- "shadow": Computes explainable CapacityDecision recommendations and exposes
  them in diagnostics and telemetry, but NEVER alters active limits.
- "enforce": Applies bounded capacity recommendations to active model limits
  subject to confidence thresholds, hysteresis, and operator ceilings.
- "disabled": Inactive.
"""

from __future__ import annotations

import collections
from dataclasses import dataclass, field
import threading
import time
from typing import Any, Deque, Dict, List, Optional, Sequence, Tuple

from gateway.admission_adaptive_profiles import (
    AdaptiveTargetProfile,
    WorkloadPressure,
    evaluate_profile_transition,
    reconcile_account_allocations,
)
from gateway.admission_route_state import CapacityObservation, MAX_TRACKED_MODELS


@dataclass(frozen=True)
class CapacityDecision:
    """Explainable capacity adaptation recommendation for a model target."""

    target_key: str
    current_limit: int
    recommended_limit: int
    action: str  # "hold", "explore_up", "contract", "recover"
    mode: str    # "shadow", "enforce", "disabled"
    confidence: float  # 0.0 to 1.0
    expected_benefit: str
    reason: str
    metrics: Dict[str, Any] = field(default_factory=dict)
    evaluated_at: float = 0.0
    admission_scope: str = ""
    applied: bool = False

    def as_dict(self) -> Dict[str, Any]:
        return {
            "target_key": self.target_key,
            "admission_scope": self.admission_scope,
            "applied": self.applied,
            "current_limit": self.current_limit,
            "recommended_limit": self.recommended_limit,
            "action": self.action,
            "mode": self.mode,
            "confidence": round(float(self.confidence), 3),
            "expected_benefit": self.expected_benefit,
            "reason": self.reason,
            "metrics": dict(self.metrics),
            "evaluated_at": self.evaluated_at,
        }


def _compute_wall_clock_and_throughput(
    samples: Sequence[CapacityObservation],
) -> Tuple[Optional[float], Optional[float], float, int]:
    """Compute (aggregate_tps, avg_per_request_tps, active_wall_clock_sec, total_tokens)
    over merged physical dispatch intervals.
    """
    valid = [
        s for s in samples
        if s.outcome == "success"
        and s.output_tokens is not None
        and s.output_tokens > 0
        and (
            (s.dispatch_start_time is not None and s.dispatch_end_time is not None and s.dispatch_end_time > s.dispatch_start_time)
            or (s.upstream_service_ms is not None and s.upstream_service_ms > 0)
        )
    ]
    if not valid:
        return None, None, 0.0, 0

    total_tokens = sum(int(s.output_tokens) for s in valid)
    intervals: List[List[float]] = []
    per_req_tps_list: List[float] = []

    for s in valid:
        end = float(s.dispatch_end_time if s.dispatch_end_time is not None else s.observed_at)
        start = float(
            s.dispatch_start_time
            if s.dispatch_start_time is not None
            else max(0.0, end - (float(s.upstream_service_ms or 0.0) / 1000.0))
        )
        if end > start:
            intervals.append([start, end])

        dur = (
            float(s.generation_ms / 1000.0)
            if s.generation_ms is not None and s.generation_ms > 0
            else (
                float(s.dispatch_end_time - s.dispatch_start_time)
                if (s.dispatch_start_time is not None and s.dispatch_end_time is not None and s.dispatch_end_time > s.dispatch_start_time)
                else (float(s.upstream_service_ms or 0.0) / 1000.0)
            )
        )
        if dur > 0:
            per_req_tps_list.append(float(s.output_tokens) / dur)

    if not intervals:
        return None, None, 0.0, total_tokens

    intervals.sort(key=lambda iv: iv[0])
    merged: List[List[float]] = []
    for iv in intervals:
        if not merged:
            merged.append([iv[0], iv[1]])
        else:
            last = merged[-1]
            if iv[0] <= last[1]:
                last[1] = max(last[1], iv[1])
            else:
                merged.append([iv[0], iv[1]])

    active_sec = sum(iv[1] - iv[0] for iv in merged)
    agg_tps = (total_tokens / active_sec) if active_sec > 0 else None
    avg_req_tps = (sum(per_req_tps_list) / len(per_req_tps_list)) if per_req_tps_list else None

    return agg_tps, avg_req_tps, active_sec, total_tokens


class CapacityPlanner:
    """Throughput-guided capacity controller for admission limits.

    Analyzes rolling windows of CapacityObservation records to measure:
    - Token throughput (completed output tokens / elapsed execution time)
    - Interactive SLA (time to first token on streaming / P0/P1 requests)
    - Queue exposure (queue wait duration)
    - Error rates (429 rate limits and 5xx errors)
    """

    MIN_SAMPLES_FOR_EVALUATION = 6
    HIGH_CONFIDENCE_SAMPLES = 12
    MIN_SAMPLES_PER_CONCURRENCY = 3
    # Require a wider post-change safety sample before allowing a candidate
    # to be promoted. Three clean early completions must not hide later errors.
    MIN_EXPERIMENT_ATTEMPTS = 8
    DEFAULT_HOLD_DOWN_SECONDS = 10.0
    MIN_EXPLORE_CONFIDENCE = 0.70
    MAX_OBSERVATION_AGE_SECONDS = 300.0
    MAX_DECISION_AGE_SECONDS = 30.0
    MAX_EXPERIMENT_SECONDS = 120.0

    def __init__(self, config: Any, clock=None) -> None:
        self.config = config
        self._clock = clock or time.monotonic
        self.mode = str(
            getattr(config, "adaptive_capacity_mode", "shadow") or "shadow"
        ).strip().lower()
        if self.mode not in {"shadow", "enforce", "disabled"}:
            self.mode = "shadow"

        self._lock = threading.Lock()
        self._observations: Dict[str, Deque[CapacityObservation]] = {}
        self._observation_seq: Dict[str, int] = collections.defaultdict(int)
        # LOC-R27 / LOC-R29-G / LOC-R31-018: register any configured model-specific
        # operating envelopes directly on planner initialization.
        self._target_profiles: Dict[str, Any] = {}
        self._workload_pressure: Dict[str, Any] = {}
        raw_profiles = getattr(config, "adaptive_target_profiles", None)
        if isinstance(raw_profiles, dict):
            for prof_key, prof_val in raw_profiles.items():
                if isinstance(prof_val, AdaptiveTargetProfile):
                    self._target_profiles[str(prof_key)] = prof_val
                elif isinstance(prof_val, dict):
                    try:
                        self._target_profiles[str(prof_key)] = AdaptiveTargetProfile(**prof_val)
                    except (TypeError, ValueError):
                        pass
        self._last_evaluated_seq: Dict[str, int] = {}
        self._lru: collections.OrderedDict[str, None] = collections.OrderedDict()
        self._last_decisions: Dict[str, CapacityDecision] = {}
        self._last_adjustment_time: Dict[str, float] = {}
        self._consecutive_positive_gradients: Dict[str, int] = collections.defaultdict(int)
        self._last_gradient_seq: Dict[str, int] = {}
        self._experiments: collections.OrderedDict[str, Dict[str, Any]] = collections.OrderedDict()

    def _go_authority_is_serving(self, controller: Any = None) -> bool:
        """Whether the serving capacity authority is the Go sidecar.

        The adaptive planner mutates PYTHON controller limits. When the
        Go authority enforces the physical ceiling, a Python-only
        mutation is not authoritative -- it is a split brain. The mode
        is read through the existing pinned-mode resolver so the planner
        and the coordinator agree about the serving authority; a
        misconfigured mode is NOT read as "python" (that would silently
        downgrade the check).
        """
        try:
            from gateway.runtime.capacity_authority import (
                MODE_GO,
                configured_default_mode,
            )
            mode_reader = getattr(
                controller, "get_capacity_authority_mode", None)
            pinned_mode = mode_reader() if callable(mode_reader) else ""
            if pinned_mode:
                return str(pinned_mode) == MODE_GO
            return str(configured_default_mode(
                getattr(controller, "config", None))) == MODE_GO
        except Exception:
            # An unresolvable mode is not permission to mutate Python's
            # learning state while a Go authority may be serving.
            return True

    def record_observation(self, obs: CapacityObservation) -> None:
        """Ingest a capacity observation under bounded memory."""
        if self.mode == "disabled":
            return
        with self._lock:
            key = obs.target_key
            self._lru.pop(key, None)
            self._lru[key] = None
            if len(self._lru) > MAX_TRACKED_MODELS:
                oldest, _ = self._lru.popitem(last=False)
                self._observations.pop(oldest, None)
                self._observation_seq.pop(oldest, None)
                self._last_evaluated_seq.pop(oldest, None)
                self._last_decisions.pop(oldest, None)
                self._last_adjustment_time.pop(oldest, None)
                self._consecutive_positive_gradients.pop(oldest, None)
                self._last_gradient_seq.pop(oldest, None)
                self._experiments.pop(oldest, None)

            window = self._observations.setdefault(
                key, collections.deque(maxlen=64)
            )
            window.append(obs)
            self._observation_seq[key] += 1
            # LOC-R32-013: Automatically derive bounded WorkloadPressure from
            # validated inference observations so adaptive profiles consume real telemetry.
            try:
                recent = list(window)[-12:]
                active_est = max(
                    1,
                    int(round(sum(
                        max(1, int(getattr(o, "dispatch_concurrency", None) or getattr(o, "admission_concurrency", 1) or 1))
                        for o in recent
                    ) / len(recent))),
                )
                queued_est = sum(1 for o in recent if float(getattr(o, "queue_wait_ms", 0.0) or 0.0) > 10.0)
                cold_toks = sum(
                    max(0, int(getattr(o, "input_tokens", 0) or 0) - int(getattr(o, "cached_tokens", 0) or 0))
                    for o in recent
                )
                decode_rates = []
                for o in recent:
                    ot = int(getattr(o, "output_tokens", 0) or 0)
                    ms = float(getattr(o, "generation_ms", None) or getattr(o, "upstream_service_ms", 0.0) or 0.0)
                    if ot > 0 and ms > 0:
                        decode_rates.append(float(ot) / max(0.01, ms / 1000.0))
                avg_decode = (sum(decode_rates) / len(decode_rates)) if decode_rates else None
                self._workload_pressure[key] = WorkloadPressure(
                    active_requests=active_est,
                    queued_requests=queued_est,
                    estimated_pending_cold_tokens=cold_toks,
                    observed_decode_tokens_per_second=avg_decode,
                    prediction_confidence=min(1.0, len(recent) / 12.0),
                )
            except Exception:
                pass

    def get_last_decision(self, target_key: str) -> Optional[CapacityDecision]:
        with self._lock:
            return self._last_decisions.get(target_key)

    def get_experiment_state(self, target_key: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            experiment = self._experiments.get(target_key)
            return dict(experiment) if experiment is not None else None

    def expire_due_experiments(self, controller: Any, *, lock_held: bool = False) -> int:
        """Rollback unqualified candidates when normal admission work resumes."""
        now = self._clock()
        with self._lock:
            due = [
                (key, dict(value)) for key, value in self._experiments.items()
                if now - value.get("started_at", now) >= self.MAX_EXPERIMENT_SECONDS
            ]
        applied = 0
        for target_key, experiment in due:
            scope = experiment.get("admission_scope") or target_key
            current = controller._model_limit(scope)
            if current != experiment.get("candidate_limit"):
                continue
            decision = CapacityDecision(
                target_key=target_key, admission_scope=scope,
                current_limit=current,
                recommended_limit=experiment["previous_limit"],
                action="rollback", mode=self.mode, confidence=1.0,
                expected_benefit="restore the previous approved limit after an unqualified experiment",
                reason="capacity_experiment_timed_out_without_evidence",
                metrics={"experiment": {
                    "lifecycle": "INCONCLUSIVE",
                    "previous_limit": experiment["previous_limit"],
                    "candidate_limit": current,
                    "age_seconds": round(now - experiment.get("started_at", now), 3),
                }},
                evaluated_at=now,
            )
            with self._lock:
                pending = self._experiments.get(target_key)
                if pending is not None:
                    pending["state"] = "ROLLBACK_PENDING"
                    pending["terminal_state"] = "INCONCLUSIVE"
            if self.apply_decision(decision, controller, lock_held=lock_held):
                with self._lock:
                    self._last_decisions[target_key] = decision
                applied += 1
        return applied

    def evaluate(
        self,
        target_key: str,
        current_limit: int,
        model_ceiling: int,
        admission_scope: str = "",
        is_ambiguous: bool = False,
        probe_block_reason: str = "",
        queue_depth: int = 0,
        queue_timeout_rate: float = 0.0,
        queue_timeout_count: int = 0,
        accepted_demand_per_second: float = 0.0,
        completed_per_second: float = 0.0,
        output_tokens_per_second: float = 0.0,
        floor_residency_seconds: Optional[float] = None,
    ) -> CapacityDecision:
        """Compute an explainable capacity decision based on observed throughput."""
        now = self._clock()
        effective_scope = admission_scope or target_key
        if self.mode == "disabled":
            return CapacityDecision(
                target_key=target_key,
                admission_scope=effective_scope,
                applied=False,
                current_limit=current_limit,
                recommended_limit=current_limit,
                action="hold",
                mode="disabled",
                confidence=0.0,
                expected_benefit="adaptation disabled",
                reason="mode_disabled",
                evaluated_at=now,
            )

        if is_ambiguous:
            dec = CapacityDecision(
                target_key=target_key,
                admission_scope=effective_scope,
                applied=False,
                current_limit=current_limit,
                recommended_limit=current_limit,
                action="hold",
                mode=self.mode,
                confidence=0.0,
                expected_benefit="hold capacity limit due to ambiguous shared capacity scope across distinct targets",
                reason="ambiguous_shared_capacity_scope",
                metrics={"admission_scope": effective_scope, "target_key": target_key},
                evaluated_at=now,
            )
            with self._lock:
                current_seq = self._observation_seq.get(target_key, 0)
                self._last_evaluated_seq[target_key] = current_seq
                self._last_decisions[target_key] = dec
            return dec

        with self._lock:
            registered_profile = self._target_profiles.get(target_key)
            registered_pressure = self._workload_pressure.get(target_key)
            if registered_profile is not None:
                model_ceiling = min(
                    int(model_ceiling),
                    int(registered_profile.maximum_concurrency),
                )
            current_seq = self._observation_seq.get(target_key, 0)
            last_seq = self._last_evaluated_seq.get(target_key, -1)
            is_new_evidence = (current_seq > last_seq)
            cached_dec = self._last_decisions.get(target_key)
            samples_in_cache = self._observations.get(target_key, ())
            latest_observed_at = 0.0
            if samples_in_cache:
                latest_observed_at = max(
                    (s.observed_at for s in samples_in_cache if s.observed_at > 0),
                    default=0.0,
                )

            if (
                not is_new_evidence
                and cached_dec is not None
                and cached_dec.current_limit == current_limit
                and cached_dec.metrics.get("model_ceiling") == model_ceiling
                and (now - cached_dec.evaluated_at) <= self.MAX_DECISION_AGE_SECONDS
                and (
                    latest_observed_at == 0.0
                    or (now - latest_observed_at) <= self.MAX_OBSERVATION_AGE_SECONDS
                )
            ):
                return cached_dec
            samples = list(samples_in_cache)

        # Do not let one fresh observation keep older operating regimes in
        # the comparison window. Every cohort member must independently be
        # fresh enough to describe the current provider conditions.
        samples = [
            sample for sample in samples
            if sample.observed_at <= 0.0
            or now - sample.observed_at <= self.MAX_OBSERVATION_AGE_SECONDS
        ]

        total_samples = len(samples)
        if total_samples < self.MIN_SAMPLES_FOR_EVALUATION:
            with self._lock:
                experiment = self._experiments.get(target_key)
            if (experiment and current_limit == experiment.get("candidate_limit")
                    and now - experiment["started_at"] >= self.MAX_EXPERIMENT_SECONDS):
                dec = CapacityDecision(
                    target_key=target_key, admission_scope=effective_scope,
                    current_limit=current_limit,
                    recommended_limit=experiment["previous_limit"],
                    action="rollback", mode=self.mode, confidence=1.0,
                    expected_benefit="restore the previous approved limit because the candidate was not qualified",
                    reason="capacity_experiment_timed_out_without_evidence",
                    metrics={"experiment": {
                        "lifecycle": "INCONCLUSIVE",
                        "previous_limit": experiment["previous_limit"],
                        "candidate_limit": current_limit,
                        "fresh_sample_count": total_samples,
                        "fresh_success_with_tokens": 0,
                        "age_seconds": round(now - experiment["started_at"], 3),
                    }},
                    evaluated_at=now,
                )
                with self._lock:
                    pending = self._experiments.get(target_key)
                    if pending is not None:
                        pending["state"] = "ROLLBACK_PENDING"
                        pending["terminal_state"] = "INCONCLUSIVE"
                    self._last_evaluated_seq[target_key] = current_seq
                    self._last_decisions[target_key] = dec
                return dec
            conf = round(total_samples / float(self.MIN_SAMPLES_FOR_EVALUATION) * 0.4, 3)
            floor_pressure = current_limit == 1 and (
                queue_depth > 0 or queue_timeout_count > 0 or queue_timeout_rate > 0
            )
            dec = CapacityDecision(
                target_key=target_key,
                admission_scope=effective_scope,
                applied=False,
                current_limit=current_limit,
                recommended_limit=current_limit,
                action="hold",
                mode=self.mode,
                confidence=conf,
                expected_benefit=(
                    "collect fresh measured output before a bounded floor probe; queue pressure is recorded"
                    if floor_pressure else "collect baseline observations before adapting"
                ),
                reason=(
                    "floor_recovery_waiting_for_fresh_evidence"
                    if floor_pressure else "insufficient_observations"
                ),
                metrics={"sample_count": total_samples, "min_required": self.MIN_SAMPLES_FOR_EVALUATION,
                         "queue_depth": max(0, int(queue_depth)),
                         "queue_timeout_count": max(0, int(queue_timeout_count)),
                         "queue_timeout_rate": round(max(0.0, min(1.0, float(queue_timeout_rate))), 4)},
                evaluated_at=now,
            )
            with self._lock:
                self._last_evaluated_seq[target_key] = current_seq
                self._last_decisions[target_key] = dec
            return dec

        # Stale observations check
        latest_observed_at = max((s.observed_at for s in samples if s.observed_at > 0), default=0.0)
        if latest_observed_at > 0 and (now - latest_observed_at > self.MAX_OBSERVATION_AGE_SECONDS):
            dec = CapacityDecision(
                target_key=target_key,
                admission_scope=effective_scope,
                applied=False,
                current_limit=current_limit,
                recommended_limit=current_limit,
                action="hold",
                mode=self.mode,
                confidence=0.0,
                expected_benefit="await fresh observations before adapting capacity",
                reason="stale_observations",
                metrics={"latest_observed_at": latest_observed_at, "now": now},
                evaluated_at=now,
            )
            with self._lock:
                self._last_evaluated_seq[target_key] = current_seq
                self._last_decisions[target_key] = dec
            return dec

        # Target identity isolation: prevent cross-provider/account/model contamination
        first_prov = samples[0].provider
        first_acc = samples[0].account
        first_mod = samples[0].model
        target_samples = [
            s for s in samples
            if (not s.provider or not first_prov or s.provider == first_prov)
            and (not s.account or not first_acc or s.account == first_acc)
            and (not s.model or not first_mod or s.model == first_mod)
        ]
        if len(target_samples) < total_samples:
            samples = target_samples
            total_samples = len(samples)
            if total_samples < self.MIN_SAMPLES_FOR_EVALUATION:
                dec = CapacityDecision(
                    target_key=target_key,
                    admission_scope=effective_scope,
                    applied=False,
                    current_limit=current_limit,
                    recommended_limit=current_limit,
                    action="hold",
                    mode=self.mode,
                    confidence=0.0,
                    expected_benefit="collect baseline observations under isolated target identity",
                    reason="insufficient_observations",
                    metrics={"sample_count": total_samples, "min_required": self.MIN_SAMPLES_FOR_EVALUATION},
                    evaluated_at=now,
                )
                with self._lock:
                    self._last_evaluated_seq[target_key] = current_seq
                    self._last_decisions[target_key] = dec
                return dec

        # A capacity adjustment is a bounded experiment. Evaluate it only
        # against fresh work dispatched after the mutation; pooled historical
        # cohorts cannot promote or reverse the candidate on their own.
        experiment = None
        with self._lock:
            experiment = self._experiments.get(target_key)
        if experiment and current_limit == experiment.get("candidate_limit"):
            post_attempts = [
                sample for sample in samples
                if sample.interval_provenance == "measured"
                and sample.dispatch_start_time is not None
                and sample.dispatch_start_time >= experiment["started_at"]
                and sample.observed_at >= experiment["started_at"]
            ]
            post_change = [
                sample for sample in samples
                # A completion after the policy change is not necessarily
                # evidence about that policy: the request may have been
                # dispatched before the new limit took effect. Require the
                # actual measured dispatch start to be in this experiment's
                # monotonic clock window. Exclude missing/reconstructed
                # provenance and requests that straddled the transition.
                if sample.interval_provenance == "measured"
                and sample.dispatch_start_time is not None
                and sample.dispatch_start_time >= experiment["started_at"]
                and sample.observed_at >= experiment["started_at"]
                and sample.concurrency_provenance == "measured"
                and sample.concurrency_at_dispatch == current_limit
            ]
            post_success = [
                sample for sample in post_change
                if sample.outcome == "success"
                and sample.output_tokens is not None
                and sample.output_tokens > 0
            ]
            age = max(0.0, now - experiment["started_at"])
            status = "EVALUATING"
            reason = "capacity_experiment_collecting_fresh_evidence"
            action = "hold"
            recommended = current_limit
            expected = "collect comparable post-change evidence before promotion or rollback"
            exp_metrics = {
                "lifecycle": status,
                "previous_limit": experiment["previous_limit"],
                "candidate_limit": current_limit,
                "decision_reason": experiment["decision_reason"],
                "fresh_sample_count": len(post_attempts),
                "fresh_throughput_sample_count": len(post_change),
                "fresh_success_with_tokens": len(post_success),
                "minimum_fresh_attempts": self.MIN_EXPERIMENT_ATTEMPTS,
                "age_seconds": round(age, 3),
                "rollback_conditions": ["throughput_regression_over_10_percent", "provider_error_rate_at_least_10_percent"],
            }
            if (len(post_attempts) >= self.MIN_EXPERIMENT_ATTEMPTS
                    and len(post_success) >= self.MIN_SAMPLES_PER_CONCURRENCY):
                baseline_tps = experiment.get("baseline_tokens_per_second")
                baseline_classes = experiment.get("baseline_workload_classes", {})
                candidate_classes: Dict[str, int] = collections.Counter(
                    sample.workload_class for sample in post_success
                )
                candidate_tps = _compute_wall_clock_and_throughput(post_success)[0]
                candidate_errors = sum(
                    sample.outcome in {"429", "5xx", "transport_error"}
                    for sample in post_attempts
                ) / float(max(1, len(post_attempts)))
                baseline_total = max(1, sum(baseline_classes.values()))
                candidate_total = max(1, sum(candidate_classes.values()))
                workload_names = set(baseline_classes) | set(candidate_classes)
                mix_distance = max((
                    abs(baseline_classes.get(name, 0) / baseline_total
                        - candidate_classes.get(name, 0) / candidate_total)
                    for name in workload_names
                ), default=1.0)
                baseline_median_size = experiment.get("baseline_median_output_tokens")
                candidate_sizes = sorted(int(sample.output_tokens) for sample in post_success
                                         if sample.output_tokens is not None and sample.output_tokens > 0)
                candidate_median_size = candidate_sizes[len(candidate_sizes) // 2] if candidate_sizes else None
                size_distance = (
                    abs(candidate_median_size - baseline_median_size)
                    / float(max(1, baseline_median_size))
                    if baseline_median_size is not None and candidate_median_size is not None
                    else 1.0
                )
                composition_distance = max(mix_distance, size_distance)
                comparable = bool(
                    baseline_tps is not None and baseline_classes
                    and composition_distance <= 0.10
                    and candidate_tps is not None
                )
                exp_metrics.update({
                    "baseline_tokens_per_second": baseline_tps,
                    "candidate_tokens_per_second": candidate_tps,
                    "candidate_error_rate": round(candidate_errors, 4),
                    "workload_comparable": comparable,
                    "workload_composition_distance": round(composition_distance, 4),
                    "baseline_median_output_tokens": baseline_median_size,
                    "candidate_median_output_tokens": candidate_median_size,
                })
                if comparable and (
                    candidate_tps < baseline_tps * 0.90 or candidate_errors >= 0.10
                ):
                    status = "ROLLED_BACK"
                    action = "rollback"
                    recommended = experiment["previous_limit"]
                    reason = "capacity_experiment_regression"
                    expected = "restore the previous approved capacity after measured regression"
                elif comparable and candidate_tps >= baseline_tps * 0.95 and candidate_errors < 0.10:
                    status = "PROMOTED"
                    reason = "capacity_experiment_improved_or_noninferior"
                    expected = "retain the candidate after fresh comparable evidence"
                elif not comparable:
                    status = "INCONCLUSIVE"
                    action = "rollback"
                    recommended = experiment["previous_limit"]
                    reason = "capacity_experiment_incomparable_workload"
                    expected = "restore the previous approved limit because the candidate was not qualified"
                else:
                    if age >= self.MAX_EXPERIMENT_SECONDS:
                        status = "INCONCLUSIVE"
                        action = "rollback"
                        recommended = experiment["previous_limit"]
                        reason = "capacity_experiment_uncertain_at_deadline"
                        expected = "restore the previous approved limit after an inconclusive experiment"
                    else:
                        reason = "capacity_experiment_within_uncertainty_band"
            elif age >= self.MAX_EXPERIMENT_SECONDS:
                status = "INCONCLUSIVE"
                action = "rollback"
                recommended = experiment["previous_limit"]
                reason = "capacity_experiment_timed_out_without_evidence"
                expected = "restore the previous approved limit because the candidate was not qualified"
            exp_metrics["lifecycle"] = status
            dec = CapacityDecision(
                target_key=target_key, admission_scope=effective_scope,
                applied=False, current_limit=current_limit,
                recommended_limit=recommended, action=action, mode=self.mode,
                confidence=min(1.0, len(post_success) / float(self.MIN_SAMPLES_PER_CONCURRENCY)),
                expected_benefit=expected, reason=reason, metrics={"experiment": exp_metrics},
                evaluated_at=now,
            )
            if status == "PROMOTED":
                with self._lock:
                    self._experiments.pop(target_key, None)
            elif action == "rollback":
                with self._lock:
                    pending = self._experiments.get(target_key)
                    if pending is not None:
                        pending["state"] = "ROLLBACK_PENDING"
                        pending["terminal_state"] = status
            with self._lock:
                self._last_evaluated_seq[target_key] = current_seq
                self._last_decisions[target_key] = dec
            return dec

        # Group and compute metrics
        successful = [s for s in samples if s.outcome == "success"]
        errors = [s for s in samples if s.outcome in {"429", "5xx", "transport_error"}]
        error_rate = len(errors) / float(total_samples) if total_samples > 0 else 0.0

        reported_token_samples = [
            s for s in successful
            if s.output_tokens is not None and s.output_tokens > 0
        ]
        has_concurrency = any(
            (
                s.concurrency_provenance == "measured"
                and s.concurrency_at_dispatch is not None
                and s.concurrency_at_dispatch > 0
            )
            for s in successful
        )
        if not reported_token_samples or not has_concurrency:
            floor_pressure = current_limit == 1 and (
                queue_depth > 0 or queue_timeout_count > 0 or queue_timeout_rate > 0
            )
            floor_reason = (
                f"floor_recovery_blocked_{probe_block_reason}"
                if floor_pressure and probe_block_reason else
                "floor_recovery_waiting_for_fresh_evidence"
                if floor_pressure else "missing_measurements"
            )
            dec = CapacityDecision(
                target_key=target_key,
                current_limit=current_limit,
                recommended_limit=current_limit,
                action="hold",
                mode=self.mode,
                confidence=0.0,
                expected_benefit=(
                    "hold at the floor and collect measured token output before probing"
                    if floor_pressure else "hold until token and concurrency evidence is available"
                ),
                reason=floor_reason,
                metrics={
                    "sample_count": total_samples,
                    "reported_tokens_count": len(reported_token_samples),
                    "has_concurrency": has_concurrency,
                    "successful_count": len(successful),
                    "error_count": len(errors),
                    "error_rate": round(error_rate, 3),
                    "model_ceiling": model_ceiling,
                    "queue_depth": max(0, int(queue_depth)),
                    "queue_timeout_count": max(0, int(queue_timeout_count)),
                    "queue_timeout_rate": round(max(0.0, min(1.0, float(queue_timeout_rate))), 4),
                    "accepted_demand_per_second": round(max(0.0, float(accepted_demand_per_second)), 4),
                    "completed_per_second": round(max(0.0, float(completed_per_second)), 4),
                    "output_tokens_per_second": round(max(0.0, float(output_tokens_per_second)), 3),
                    "probe_block_reason": probe_block_reason if floor_pressure else "",
                },
                evaluated_at=now,
            )
            with self._lock:
                self._last_evaluated_seq[target_key] = current_seq
                self._last_decisions[target_key] = dec
            return dec

        provenance_quality = (
            len(reported_token_samples) / float(len(successful))
            if successful else 0.0
        )

        interactive_samples = [s for s in samples if s.workload_class == "interactive"]
        background_samples = [
            s for s in samples
            if s.workload_class in {"background", "batch_internal"}
        ]

        # Interactive TTFT metrics
        interactive_ttfts = [
            s.first_semantic_ms for s in interactive_samples
            if s.first_semantic_ms is not None and s.first_semantic_ms > 0
        ]
        avg_interactive_ttft_ms = (
            sum(interactive_ttfts) / float(len(interactive_ttfts))
            if interactive_ttfts else None
        )

        # Queue wait metrics
        queue_waits = [
            s.queue_wait_ms for s in samples
            if s.queue_wait_ms is not None and s.queue_wait_ms >= 0
        ]
        avg_queue_wait_ms = (
            sum(queue_waits) / float(len(queue_waits))
            if queue_waits else None
        )

        # Aggregate and diagnostic throughput computation
        agg_tps, avg_req_tps, active_sec, total_tokens = _compute_wall_clock_and_throughput(
            reported_token_samples
        )

        # Group by concurrency level (strictly measured physical dispatch concurrency only)
        by_concurrency: Dict[int, List[CapacityObservation]] = collections.defaultdict(list)
        all_by_concurrency: Dict[int, List[CapacityObservation]] = collections.defaultdict(list)
        for sample in samples:
            if (
                sample.concurrency_provenance == "measured"
                and sample.concurrency_at_dispatch is not None
                and sample.concurrency_at_dispatch > 0
            ):
                all_by_concurrency[sample.concurrency_at_dispatch].append(sample)
        for s in reported_token_samples:
            if (
                s.concurrency_provenance == "measured"
                and s.concurrency_at_dispatch is not None
                and s.concurrency_at_dispatch > 0
            ):
                by_concurrency[s.concurrency_at_dispatch].append(s)

        # Interval provenance ratio: proportion of samples with directly measured execution intervals
        measured_intervals = [
            s for s in reported_token_samples
            if getattr(s, "interval_provenance", "") == "measured"
        ]
        interval_provenance_ratio = (
            len(measured_intervals) / float(len(reported_token_samples))
            if reported_token_samples else 0.0
        )

        # Calculate confidence
        vol_score = min(1.0, total_samples / float(self.HIGH_CONFIDENCE_SAMPLES))
        conf = round(0.5 * vol_score + 0.5 * provenance_quality, 3)
        # Reconstructed intervals cannot qualify for high-confidence exploration
        if interval_provenance_ratio < 0.5:
            conf = min(conf, 0.65)

        metrics = {
            "sample_count": total_samples,
            "successful_count": len(successful),
            "error_rate": round(error_rate, 3),
            "provenance_quality": round(provenance_quality, 3),
            "interval_provenance_ratio": round(interval_provenance_ratio, 3),
            "concurrency_provenance": "measured" if has_concurrency else "none",
            "model_ceiling": model_ceiling,
            "interactive_samples": len(interactive_samples),
            "background_samples": len(background_samples),
            "avg_interactive_ttft_ms": round(avg_interactive_ttft_ms, 1) if avg_interactive_ttft_ms else None,
            "interactive_sla_exceeded": bool(
                avg_interactive_ttft_ms is not None and avg_interactive_ttft_ms > 2000.0
            ),
            "avg_queue_wait_ms": round(avg_queue_wait_ms, 1) if avg_queue_wait_ms else None,
            "aggregate_tokens_per_sec": round(agg_tps, 2) if agg_tps is not None else None,
            "avg_per_request_tps": round(avg_req_tps, 2) if avg_req_tps is not None else None,
            "tokens_per_sec": round(agg_tps, 2) if agg_tps is not None else None,
            "active_wall_clock_seconds": round(active_sec, 3),
            "total_output_tokens": total_tokens,
            "observed_concurrencies": sorted(by_concurrency.keys()),
            "queue_depth": max(0, int(queue_depth)),
            "queue_timeout_count": max(0, int(queue_timeout_count)),
            "queue_timeout_rate": round(max(0.0, min(1.0, float(queue_timeout_rate))), 4),
            "accepted_demand_per_second": round(max(0.0, float(accepted_demand_per_second)), 4),
            "completed_per_second": round(max(0.0, float(completed_per_second)), 4),
            "output_tokens_per_second": round(max(0.0, float(output_tokens_per_second)), 3),
            "floor_residency_seconds": (
                round(max(0.0, float(floor_residency_seconds)), 3)
                if floor_residency_seconds is not None else None
            ),
            "floor_residency_alarm": bool(
                current_limit == 1 and floor_residency_seconds is not None
                and floor_residency_seconds >= 300.0
            ),
        }

        action = "hold"
        reason = "capacity_stable"
        recommended_limit = current_limit
        expected_benefit = "maintain stable throughput at current concurrency"

        # Safety signals are diagnostic here. Circuits, retry deadlines and
        # shared budgets own dispatch protection; these signals alone do not
        # establish that changing the learned concurrency target improves
        # completed throughput.
        floor_pressure = (
            current_limit == 1
            and (queue_depth > 0 or queue_timeout_rate > 0.0 or queue_timeout_count > 0)
        )
        floor_alarm = bool(current_limit == 1 and floor_residency_seconds is not None
                           and floor_residency_seconds >= 300.0)
        floor_started_at = (
            now - max(0.0, float(floor_residency_seconds))
            if floor_residency_seconds is not None else float("-inf")
        )
        floor_samples = [
            sample for sample in by_concurrency.get(1, ())
            if sample.observed_at <= 0.0 or sample.observed_at >= floor_started_at
        ]
        if floor_pressure:
            if probe_block_reason:
                action = "hold"
                reason = f"recovery_probe_blocked_{probe_block_reason}"
                expected_benefit = "preserve the floor while an existing safety gate is active"
            elif error_rate >= 0.10:
                action = "hold"
                reason = "floor_recovery_blocked_provider_errors"
                expected_benefit = "preserve the target until provider error pressure clears"
            elif len(floor_samples) >= self.MIN_SAMPLES_PER_CONCURRENCY:
                action = "explore_up"
                reason = "queue_collapse_re_evaluation"
                recommended_limit = min(model_ceiling, current_limit + 1)
                expected_benefit = "run a bounded floor escape probe while preserving provider safety gates"
            else:
                action = "hold"
                reason = (
                    "floor_residency_alarm_waiting_for_fresh_evidence"
                    if floor_alarm else "floor_recovery_waiting_for_fresh_evidence"
                )
                expected_benefit = "collect measured successful output at the floor before probing"

        # 1. Error rate is a diagnostic/safety signal, never a target mutation.
        elif error_rate >= 0.10:
            action = "hold"
            reason = "error_rate_requires_safety_gate"
            expected_benefit = "preserve learned target; circuit and retry policy handle provider failures"

        # 3. Throughput plateau / gradient comparison
        elif len(by_concurrency) >= 2:
            sorted_concs = sorted(by_concurrency.keys())
            low_c, high_c = sorted_concs[0], sorted_concs[-1]
            low_samples = by_concurrency[low_c]
            high_samples = by_concurrency[high_c]

            if (
                len(low_samples) < self.MIN_SAMPLES_PER_CONCURRENCY
                or len(high_samples) < self.MIN_SAMPLES_PER_CONCURRENCY
            ):
                action = "hold"
                reason = "insufficient_concurrency_evidence"
                metrics["plateau_comparison"] = {
                    "low_concurrency": low_c,
                    "low_samples": len(low_samples),
                    "high_concurrency": high_c,
                    "high_samples": len(high_samples),
                    "min_required": self.MIN_SAMPLES_PER_CONCURRENCY,
                }
            else:
                low_classes = {s.workload_class for s in low_samples}
                high_classes = {s.workload_class for s in high_samples}
                low_mix = collections.Counter(s.workload_class for s in low_samples)
                high_mix = collections.Counter(s.workload_class for s in high_samples)
                low_n = max(1, len(low_samples))
                high_n = max(1, len(high_samples))
                mix_distance = max((
                    abs(low_mix.get(name, 0) / low_n - high_mix.get(name, 0) / high_n)
                    for name in low_classes | high_classes
                ), default=0.0)
                low_sizes = sorted(int(s.output_tokens) for s in low_samples
                                   if s.output_tokens is not None and s.output_tokens > 0)
                high_sizes = sorted(int(s.output_tokens) for s in high_samples
                                    if s.output_tokens is not None and s.output_tokens > 0)
                low_median_size = low_sizes[len(low_sizes) // 2] if low_sizes else None
                high_median_size = high_sizes[len(high_sizes) // 2] if high_sizes else None
                size_distance = (
                    abs(low_median_size - high_median_size)
                    / float(max(1, low_median_size))
                    if low_median_size is not None and high_median_size is not None
                    else 1.0
                )
                composition_distance = max(mix_distance, size_distance)
                if composition_distance > 0.10:
                    low_tps, low_req_tps, _low_sec, _low_tok = _compute_wall_clock_and_throughput(low_samples)
                    high_tps, high_req_tps, _high_sec, _high_tok = _compute_wall_clock_and_throughput(high_samples)
                    action = "hold"
                    reason = "workload_composition_incomparable"
                    metrics["plateau_comparison"] = {
                        "low_classes": sorted(low_classes),
                        "high_classes": sorted(high_classes),
                        "workload_composition_distance": round(composition_distance, 4),
                        "low_median_output_tokens": low_median_size,
                        "high_median_output_tokens": high_median_size,
                        "low_aggregate_tps": round(low_tps, 2) if low_tps is not None else None,
                        "low_per_request_tps": round(low_req_tps, 2) if low_req_tps is not None else None,
                        "high_aggregate_tps": round(high_tps, 2) if high_tps is not None else None,
                        "high_per_request_tps": round(high_req_tps, 2) if high_req_tps is not None else None,
                        "comparison_use": "diagnostic_only",
                    }
                else:
                    low_tps, low_req_tps, low_sec, low_tok = _compute_wall_clock_and_throughput(low_samples)
                    high_tps, high_req_tps, high_sec, high_tok = _compute_wall_clock_and_throughput(high_samples)

                    metrics["plateau_comparison"] = {
                        "low_concurrency": low_c,
                        "low_aggregate_tps": round(low_tps, 2) if low_tps is not None else None,
                        "low_per_request_tps": round(low_req_tps, 2) if low_req_tps is not None else None,
                        "high_concurrency": high_c,
                        "high_aggregate_tps": round(high_tps, 2) if high_tps is not None else None,
                        "high_per_request_tps": round(high_req_tps, 2) if high_req_tps is not None else None,
                    }

                    def _comparison_metrics(concurrency: int) -> dict[str, Any]:
                        level_samples = all_by_concurrency.get(concurrency, [])
                        level_errors = [s for s in level_samples if s.outcome in {"429", "5xx", "transport_error"}]
                        waits = [s.queue_wait_ms for s in level_samples
                                 if s.queue_wait_ms is not None and s.queue_wait_ms >= 0]
                        ttfts = [s.first_semantic_ms for s in level_samples
                                 if s.workload_class == "interactive"
                                 and s.first_semantic_ms is not None and s.first_semantic_ms > 0]
                        return {
                            "observations": len(level_samples),
                            "error_rate": round(len(level_errors) / len(level_samples), 4)
                                if level_samples else None,
                            "avg_queue_wait_ms": round(sum(waits) / len(waits), 2)
                                if waits else None,
                            "avg_interactive_ttft_ms": round(sum(ttfts) / len(ttfts), 2)
                                if ttfts else None,
                        }

                    low_comparison = _comparison_metrics(low_c)
                    high_comparison = _comparison_metrics(high_c)
                    metrics["plateau_comparison"].update({
                        "low_observed_service": low_comparison,
                        "high_observed_service": high_comparison,
                    })

                    if low_tps is not None and high_tps is not None:
                        low_wait = low_comparison["avg_queue_wait_ms"]
                        high_wait = high_comparison["avg_queue_wait_ms"]
                        low_ttft = low_comparison["avg_interactive_ttft_ms"]
                        high_ttft = high_comparison["avg_interactive_ttft_ms"]
                        lower_cap_latency_benefit = (
                            (low_wait is not None and high_wait is not None
                             and low_wait < high_wait * 0.95)
                            or (low_ttft is not None and high_ttft is not None
                                and low_ttft < high_ttft * 0.95)
                        )
                        lower_cap_throughput_noninferior = low_tps >= high_tps * 0.95
                        higher_cap_throughput_regression = low_tps > high_tps * 1.05
                        if (
                            high_c > low_c and current_limit > 1
                            and (higher_cap_throughput_regression
                                 or (lower_cap_throughput_noninferior and lower_cap_latency_benefit))
                        ):
                            # Reduce only when the lower-cap cohort produces
                            # materially more tokens, or preserves throughput
                            # while measurably improving queue/interactive latency.
                            action = "contract"
                            reason = "throughput_plateau_detected"
                            recommended_limit = max(1, current_limit - 1)
                            expected_benefit = "roll back one step after comparable throughput or latency evidence"
                            with self._lock:
                                self._consecutive_positive_gradients[target_key] = 0
                                self._last_gradient_seq[target_key] = current_seq
                        elif high_tps > low_tps * 1.10 and error_rate == 0.0 and current_limit < model_ceiling:
                            with self._lock:
                                last_grad_seq = self._last_gradient_seq.get(target_key, -1)
                                if current_seq > last_grad_seq:
                                    self._consecutive_positive_gradients[target_key] += 1
                                    self._last_gradient_seq[target_key] = current_seq
                                streak = self._consecutive_positive_gradients[target_key]
                            if streak >= 2 and conf >= self.MIN_EXPLORE_CONFIDENCE:
                                action = "explore_up"
                                reason = "throughput_gradient_positive"
                                recommended_limit = min(model_ceiling, current_limit + 1)
                                expected_benefit = "increase concurrency to capture available provider capacity"
                            else:
                                action = "hold"
                                reason = "awaiting_exploration_hysteresis"
                                expected_benefit = f"observe consistent positive gradient ({streak}/2)"
                        else:
                            action = "hold"
                            reason = "capacity_stable"
                            recommended_limit = current_limit
                    else:
                        action = "hold"
                        reason = "missing_measurements"
                        recommended_limit = current_limit

        elif error_rate == 0.0 and provenance_quality >= 0.7 and current_limit < model_ceiling:
            # Steady baseline eligible for cautious exploratory probe
                with self._lock:
                    last_grad_seq = self._last_gradient_seq.get(target_key, -1)
                    if current_seq > last_grad_seq:
                        self._consecutive_positive_gradients[target_key] += 1
                        self._last_gradient_seq[target_key] = current_seq
                    streak = self._consecutive_positive_gradients[target_key]
                if streak >= 3 and conf >= self.MIN_EXPLORE_CONFIDENCE:
                    action = "explore_up"
                    reason = "exploratory_probe"
                    recommended_limit = min(model_ceiling, current_limit + 1)
                    expected_benefit = "cautiously probe higher concurrency under clean baseline"
                else:
                    action = "hold"
                    reason = "capacity_stable"
                    recommended_limit = current_limit
        else:
            action = "hold"
            reason = "capacity_stable"
            recommended_limit = current_limit

        if action == "explore_up" and probe_block_reason:
            with self._lock:
                self._consecutive_positive_gradients[target_key] = 0
                self._last_gradient_seq[target_key] = current_seq
            action = "hold"
            reason = f"recovery_probe_blocked_{probe_block_reason}"
            recommended_limit = current_limit
            expected_benefit = "wait until provider safety gates permit a bounded recovery probe"
            metrics["probe_block_reason"] = probe_block_reason

        dec = CapacityDecision(
            target_key=target_key,
            admission_scope=effective_scope,
            applied=False,
            current_limit=current_limit,
            recommended_limit=recommended_limit,
            action=action,
            mode=self.mode,
            confidence=conf,
            expected_benefit=expected_benefit,
            reason=reason,
            metrics=metrics,
            evaluated_at=now,
        )
        with self._lock:
            self._last_evaluated_seq[target_key] = current_seq
            self._last_decisions[target_key] = dec
        return dec

    def apply_decision(self, decision: CapacityDecision, controller: Any, lock_held: bool = False) -> bool:
        """Apply decision to controller in enforce mode. In shadow mode, this is a strict no-op."""
        if self.mode != "enforce":
            # Shadow mode guarantee: never alter active limits
            return False

        go_authority = self._go_authority_is_serving(controller)
        mutator_reader = getattr(
            controller, "get_capacity_policy_mutator", None)
        mutator = (mutator_reader() if callable(mutator_reader) else
                   getattr(controller, "_capacity_policy_mutator", None))
        if go_authority and not callable(
                getattr(mutator, "apply_target_limit", None)):
            # A Go-authoritative deployment never falls back to a local-only
            # model mutation. The injected adapter must publish and verify
            # the matching physical target cap first.
            return False

        if getattr(controller, "_adaptive_frozen", False):
            return False
        if (hasattr(controller, "has_active_target_capacity_override")
                and controller.has_active_target_capacity_override(decision.target_key)):
            return False

        if decision.recommended_limit == decision.current_limit:
            return False

        if decision.confidence < self.MIN_EXPLORE_CONFIDENCE and decision.action == "explore_up":
            return False

        now = self._clock()

        # Decision freshness check: reject decisions evaluated too long ago
        if (now - decision.evaluated_at) > self.MAX_DECISION_AGE_SECONDS:
            return False

        scope = getattr(decision, "admission_scope", "") or decision.target_key

        # Active-limit drift check: target active limit must match the limit decision was evaluated against
        active_limit = None
        if hasattr(controller, "_model_limit"):
            active_limit = controller._model_limit(scope)
        elif hasattr(controller, "_model_limits"):
            active_limit = controller._model_limits.get(scope)

        if active_limit is not None and active_limit != decision.current_limit:
            return False

        # Scope ownership check: revalidate unique ownership at the mutation boundary
        # so configuration changes or newly discovered targets cannot invalidate an older decision.
        if hasattr(controller, "_has_unique_scope_ownership"):
            if not controller._has_unique_scope_ownership(scope, decision.target_key):
                return False
        elif hasattr(controller, "_scope_targets"):
            targets = controller._scope_targets.get(scope)
            if not targets or len(targets) != 1 or decision.target_key not in targets:
                return False

        hold_seconds = float(
            getattr(self.config, "latency_contraction_hold_seconds", self.DEFAULT_HOLD_DOWN_SECONDS)
        )
        with self._lock:
            last_adj = max(
                self._last_adjustment_time.get(scope, 0.0),
                self._last_adjustment_time.get(decision.target_key, 0.0),
            )
            if now - last_adj < hold_seconds:
                return False

        previous_limit = active_limit if active_limit is not None else decision.current_limit

        baseline_samples = [
            sample for sample in self._observations.get(decision.target_key, ())
            if sample.observed_at >= now - self.MAX_OBSERVATION_AGE_SECONDS
            and sample.outcome == "success"
            and sample.output_tokens is not None and sample.output_tokens > 0
            and sample.concurrency_provenance == "measured"
            and sample.concurrency_at_dispatch == previous_limit
        ]
        baseline_tps = _compute_wall_clock_and_throughput(baseline_samples)[0]
        baseline_classes = dict(collections.Counter(
            sample.workload_class for sample in baseline_samples
        ))
        baseline_sizes = sorted(
            int(sample.output_tokens) for sample in baseline_samples
            if sample.output_tokens is not None and sample.output_tokens > 0
        )
        baseline_median_size = (
            baseline_sizes[len(baseline_sizes) // 2] if baseline_sizes else None
        )

        if go_authority:
            try:
                published = mutator.apply_target_limit(
                    controller, decision.target_key,
                    decision.recommended_limit)
            except Exception:
                published = False
            if not published:
                return False

        def _mutate():
            if hasattr(controller, "_set_model_limit"):
                controller._set_model_limit(scope, decision.recommended_limit)
            elif hasattr(controller, "_model_limits"):
                controller._model_limits[scope] = decision.recommended_limit
            if hasattr(controller, "_touch_model"):
                controller._touch_model(scope)
            if decision.action == "contract":
                if hasattr(controller, "_latency_contractions"):
                    controller._latency_contractions[scope] = (
                        controller._latency_contractions.get(scope, 0) + 1
                    )
                if hasattr(controller, "_model_capacity_reduction_reason"):
                    controller._model_capacity_reduction_reason[scope] = decision.reason
                if hasattr(controller, "_model_last_contraction"):
                    controller._model_last_contraction[scope] = now
            elif decision.action == "explore_up":
                if hasattr(controller, "_model_last_recovery"):
                    controller._model_last_recovery[scope] = now

            if hasattr(controller, "_last_capacity_adjustment"):
                controller._last_capacity_adjustment[scope] = {
                    "scope": scope,
                    "target_key": decision.target_key,
                    "previous_limit": previous_limit,
                    "new_limit": decision.recommended_limit,
                    "applied": True,
                    "reason": decision.reason,
                    "adjusted_at": now,
                }

        if lock_held:
            _mutate()
        else:
            with getattr(controller, "_condition", threading.Lock()):
                _mutate()

        with self._lock:
            self._last_adjustment_time[scope] = now
            self._last_adjustment_time[decision.target_key] = now

        object.__setattr__(decision, "applied", True)
        decision.metrics.update({
            "applied_scope": scope,
            "previous_limit": previous_limit,
            "new_limit": decision.recommended_limit,
            "applied": True,
        })
        with self._lock:
            if decision.action == "rollback":
                self._experiments.pop(decision.target_key, None)
            elif decision.action in {"contract", "explore_up"}:
                self._experiments[decision.target_key] = {
                    "state": "PROBING",
                    "target_key": decision.target_key,
                    "admission_scope": scope,
                    "previous_limit": previous_limit,
                    "candidate_limit": decision.recommended_limit,
                    "started_at": now,
                    "decision_reason": decision.reason,
                    "baseline_tokens_per_second": baseline_tps,
                    "baseline_workload_classes": baseline_classes,
                    "baseline_median_output_tokens": baseline_median_size,
                    "rollback_conditions": (
                        "throughput_regression_over_10_percent",
                        "provider_error_rate_at_least_10_percent",
                    ),
                }
                self._experiments.move_to_end(decision.target_key)
                while len(self._experiments) > MAX_TRACKED_MODELS:
                    self._experiments.popitem(last=False)
        return True

    # -- LOC-R27 / LOC-R29-G: model-specific operating envelopes & prefill pressure --

    def register_target_profile(self, target_key: str, profile: Any) -> None:
        """Bind an operator-approved AdaptiveTargetProfile to a target key."""
        with self._lock:
            self._target_profiles[str(target_key)] = profile

    def record_workload_pressure(self, target_key: str, pressure: Any) -> None:
        """Record latest cache-aware WorkloadPressure for a target key."""
        with self._lock:
            self._workload_pressure[str(target_key)] = pressure

    def get_workload_pressure(self, target_key: str) -> Any:
        with self._lock:
            return self._workload_pressure.get(str(target_key))

    def evaluate_profiled_target(
        self,
        target_key: str,
        signals: Any,
        *,
        current_limit: int,
        operator_override_cap: Optional[int] = None,
    ) -> Any:
        """Evaluate one target using its registered AdaptiveTargetProfile."""
        with self._lock:
            profile = self._target_profiles.get(str(target_key))
            last_change = self._last_adjustment_time.get(str(target_key), 0.0)
        if profile is None:
            return None
        elapsed = max(0.0, float(self._clock()) - float(last_change)) if last_change > 0 else float(profile.recovery_cooldown_seconds)
        return evaluate_profile_transition(
            profile,
            signals,
            current_limit=current_limit,
            seconds_since_last_change=elapsed,
            operator_override_cap=operator_override_cap,
        )

    def reconcile_account_caps(
        self,
        proposed_by_target: Dict[str, int],
        *,
        account_cap: int,
    ) -> Dict[str, int]:
        """Reconcile per-target proposals against the account-wide physical cap."""
        with self._lock:
            mins = {
                k: int(getattr(self._target_profiles.get(k), "minimum_concurrency", 1) or 1)
                for k in proposed_by_target
            }
        return reconcile_account_allocations(
            proposed_by_target,
            account_cap=account_cap,
            minimum_by_target=mins,
        )
