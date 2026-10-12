#!/usr/bin/env python3
"""Local admission control for shared FreeInference traffic.

The governor deliberately owns admission, not HTTP retries.  Callers submit
one physical attempt, receive a request id when capacity is available, and
report the result when that attempt finishes.  Logical request ids are used
only to enforce a retry budget across attempts; the governor never launches a
retry by itself.

The implementation is intentionally dependency-free so it can be used by the
gateway and by small local clients.  Capacity is shared globally, while an
explicit model gets its own queue state, adaptive concurrency limit, and
half-open recovery probe.
"""

from __future__ import annotations

import json
import random
import threading
import time
import uuid
from collections import defaultdict, deque
from dataclasses import dataclass, field
from email.utils import parsedate_to_datetime
from typing import Any, Deque, Dict, List, Optional


@dataclass
class GovernorConfig:
    """Admission, recovery, and retry-budget settings."""

    max_concurrent: int = 8
    max_concurrent_per_client: int = 0
    max_concurrent_per_model: int = 1
    model_initial_concurrency: int = 1
    model_max_concurrency: int = 0
    model_min_concurrency: int = 1
    model_max_concurrency: int = 0

    token_bucket_capacity: int = 100_000
    token_bucket_refill_rate: float = 50_000.0
    max_queue_size: int = 64
    max_queue_wait_seconds: float = 120.0

    cooldown_base_seconds: float = 5.0
    cooldown_max_seconds: float = 120.0
    cooldown_multiplier: float = 2.0
    cooldown_jitter: float = 0.1
    cooldown_max_concurrent: int = 1

    circuit_breaker_threshold: int = 3
    circuit_breaker_window_seconds: float = 10.0
    circuit_breaker_recovery_seconds: float = 30.0
    circuit_breaker_max_recovery_seconds: float = 300.0
    circuit_breaker_probe_max: int = 1
    degraded_max_concurrent: int = 2

    adaptive_recovery_step: int = 1
    adaptive_recovery_interval_seconds: float = 5.0
    stable_successes_for_increase: int = 3
    latency_ewma_alpha: float = 0.2
    pressure_latency_ratio: float = 2.0

    chars_per_token: float = 3.5
    small_threshold: int = 16_000
    medium_threshold: int = 64_000
    large_threshold: int = 128_000
    max_retries_small: int = 4
    max_retries_medium: int = 3
    max_retries_large: int = 2
    max_retries_very_large: int = 1


def _parse_retry_after(value: Any, now: Optional[float] = None) -> Optional[float]:
    if value is None or value == "":
        return None
    try:
        return max(0.0, float(value))
    except (TypeError, ValueError):
        pass
    try:
        parsed = parsedate_to_datetime(str(value))
        if parsed.tzinfo is None:
            parsed = parsed.astimezone()
        wall_now = time.time() if now is None else now
        return max(0.0, parsed.timestamp() - wall_now)
    except (TypeError, ValueError, OverflowError):
        return None


def estimate_tokens(body: bytes, chars_per_token: float = 3.5) -> int:
    """Estimate input tokens from common chat/message JSON shapes."""
    if chars_per_token <= 0:
        chars_per_token = 3.5
    try:
        request = json.loads(body)
    except (TypeError, json.JSONDecodeError, UnicodeDecodeError):
        return max(1, int(len(body) / chars_per_token))

    if not isinstance(request, dict):
        return max(1, int(len(body) / chars_per_token))

    total_chars = 0

    def collect(value: Any) -> None:
        nonlocal total_chars
        if isinstance(value, str):
            total_chars += len(value)
        elif isinstance(value, list):
            for item in value:
                collect(item)
        elif isinstance(value, dict):
            # Count textual content but avoid counting model names and schema
            # metadata as if they were user input.
            for key in ("text", "content", "input", "value"):
                if key in value:
                    collect(value[key])

    collect(request.get("system", ""))
    collect(request.get("messages", []))
    if not total_chars:
        total_chars = len(body)
    return max(1, int((total_chars + len(body) * 0.05) / chars_per_token))


def classify_request_size(estimated_tokens: int, config: GovernorConfig) -> str:
    if estimated_tokens < config.small_threshold:
        return "small"
    if estimated_tokens < config.medium_threshold:
        return "medium"
    if estimated_tokens < config.large_threshold:
        return "large"
    return "very-large"


def max_retries_for_size(size_bucket: str, config: GovernorConfig) -> int:
    return {
        "small": config.max_retries_small,
        "medium": config.max_retries_medium,
        "large": config.max_retries_large,
        "very-large": config.max_retries_very_large,
    }.get(size_bucket, config.max_retries_medium)


def classify_request_kind(body: bytes) -> str:
    """Classify foreground and background work without requiring a model list."""
    try:
        request = json.loads(body)
    except (TypeError, json.JSONDecodeError, UnicodeDecodeError):
        return "unknown"
    if not isinstance(request, dict):
        return "unknown"
    model = str(request.get("model", "")).lower()
    if any(name in model for name in ("classifier", "qwen", "embed", "rerank")):
        return "background/classifier"
    if model:
        return "foreground"
    return "unknown"


def kind_to_priority(kind: str) -> int:
    """Lower values have higher admission priority."""
    normalized = (kind or "").lower()
    if normalized in {"foreground", "primary", "interactive", "user"}:
        return 0
    if normalized in {"background", "classifier", "background/classifier", "speculative"}:
        return 2
    return 1


@dataclass
class RequestLogEntry:
    """Small structured record useful to callers that persist request events."""

    request_id: str = ""
    logical_request_id: str = ""
    model: str = ""
    client: str = ""
    session_id: str = ""
    priority: int = 1
    estimated_tokens: int = 0
    attempt: int = 1
    admitted_at: float = 0.0
    completed_at: float = 0.0
    latency_seconds: float = 0.0
    status: int = 0
    error: str = ""


@dataclass
class _LogicalRequest:
    logical_request_id: str
    size_bucket: str
    attempt_count: int = 0
    first_seen: float = field(default_factory=time.monotonic)
    last_seen: float = 0.0


@dataclass
class _ModelState:
    model: str
    limit: int
    maximum: int
    minimum: int
    active: int = 0
    state: str = "HEALTHY"
    cooldown_until: float = 0.0
    next_probe_at: float = 0.0
    half_open_probes: int = 0
    failures: Deque[float] = field(default_factory=deque)
    successes_since_pressure: int = 0
    ewma_latency_seconds: Optional[float] = None
    baseline_latency_seconds: Optional[float] = None
    last_success_at: float = 0.0
    last_recovery_at: float = 0.0
    last_failure_at: float = 0.0
    last_failure: str = ""
    open_count: int = 0

    def prune(self, now: float, window: float) -> None:
        cutoff = now - window
        while self.failures and self.failures[0] <= cutoff:
            self.failures.popleft()

    def can_attempt(self, now: float, config: GovernorConfig) -> bool:
        self.prune(now, config.circuit_breaker_window_seconds)
        if self.state == "PAUSED":
            if now < self.cooldown_until:
                return False
            self.state = "HALF_OPEN"
            self.next_probe_at = now
            self.half_open_probes = 0
        if self.state == "OPEN":
            if now < self.next_probe_at:
                return False
            self.state = "HALF_OPEN"
            self.half_open_probes = 0
        if self.state == "HALF_OPEN":
            return self.half_open_probes < max(1, config.circuit_breaker_probe_max)
        return self.active < self.limit

    def begin(self) -> None:
        self.active += 1
        if self.state == "HALF_OPEN":
            self.half_open_probes += 1

    def open(self, now: float, config: GovernorConfig, reason: str) -> None:
        self.state = "OPEN"
        self.last_failure = reason
        self.last_failure_at = now
        self.open_count += 1
        base = max(0.0, config.circuit_breaker_recovery_seconds)
        delay = min(
            config.circuit_breaker_max_recovery_seconds,
            base * (2 ** min(self.open_count - 1, 3)),
        )
        self.next_probe_at = now + delay
        self.half_open_probes = 0
        self.limit = max(self.minimum, self.limit // 2)


@dataclass
class _Lease:
    request_id: str
    logical_request_id: str
    estimated_tokens: int
    priority: int
    client: str
    session_id: str
    model: str
    admitted_at: float


@dataclass
class _Waiter:
    sequence: int
    logical_request_id: str
    estimated_tokens: int
    priority: int
    client: str
    session_id: str
    model: str
    size_bucket: str


class ModelCapacityController:
    """Observable per-model adaptive capacity state.

    ``Governor`` owns locking and queue admission; this class is intentionally
    a state container with deterministic transitions so it is also useful to
    inspect in tests or a status endpoint.
    """

    def __init__(self, model: str, config: GovernorConfig):
        maximum = config.model_max_concurrency or config.max_concurrent
        initial = config.model_initial_concurrency or config.max_concurrent_per_model or maximum
        initial = min(initial, maximum)
        self.state = _ModelState(
            model=model,
            limit=max(config.model_min_concurrency, initial),
            maximum=max(config.model_min_concurrency, maximum),
            minimum=max(1, config.model_min_concurrency),
        )
        self.config = config

    def snapshot(self, now: Optional[float] = None) -> Dict[str, Any]:
        now = time.monotonic() if now is None else now
        self.state.prune(now, self.config.circuit_breaker_window_seconds)
        return {
            "model": self.state.model,
            "state": self.state.state,
            "active": self.state.active,
            "concurrency_limit": self.state.limit,
            "maximum_concurrency": self.state.maximum,
            "queue_paused_until": max(0.0, self.state.cooldown_until - now),
            "next_probe_in_seconds": max(0.0, self.state.next_probe_at - now),
            "failure_count": len(self.state.failures),
            "last_failure": self.state.last_failure,
            "ewma_latency_seconds": self.state.ewma_latency_seconds,
            "baseline_latency_seconds": self.state.baseline_latency_seconds,
            "open_count": self.state.open_count,
        }


class Governor:
    """Thread-safe fair admission controller.

    Admission is global, but explicit model names get isolated model state.
    Queued work remains local until capacity is released; ``report_*`` methods
    only update control state and never create another request.
    """

    def __init__(self, config: Optional[GovernorConfig] = None):
        self.config = config or GovernorConfig()
        self._lock = threading.RLock()
        self._condition = threading.Condition(self._lock)
        self._closed = False

        self._active: Dict[str, _Lease] = {}
        self._queue: List[_Waiter] = []
        self._sequence = 0
        self._fair_cursor: Dict[int, str] = {}
        self._models: Dict[str, ModelCapacityController] = {}

        self._active_by_priority = defaultdict(int)
        self._active_by_client = defaultdict(int)
        self._active_by_model = defaultdict(int)
        self._client_total = defaultdict(int)
        self._logical: Dict[str, _LogicalRequest] = {}

        self._health_state = "healthy"
        self._global_cooldown_until = 0.0
        self._consecutive_429s = 0
        self._degraded_since = 0.0
        self._recent_5xx: Deque[float] = deque()
        self._recent_429: Deque[float] = deque()
        self._recent_requests: Deque[float] = deque()
        self._last_rejection_reason = ""
        self._last_retry_after = ""
        self._total_requests = 0
        self._total_429s = 0
        self._total_5xxs = 0
        self._total_successes = 0
        self._total_transport_errors = 0

    # ---- state helpers -------------------------------------------------

    def _now(self) -> float:
        return time.monotonic()

    def _prune(self, now: float) -> None:
        cutoff = now - self.config.circuit_breaker_window_seconds
        while self._recent_5xx and self._recent_5xx[0] <= cutoff:
            self._recent_5xx.popleft()
        while self._recent_429 and self._recent_429[0] <= cutoff:
            self._recent_429.popleft()
        while self._recent_requests and self._recent_requests[0] <= now - 60.0:
            self._recent_requests.popleft()
        for controller in self._models.values():
            controller.state.prune(now, self.config.circuit_breaker_window_seconds)

    def _refresh_health(self, now: Optional[float] = None) -> None:
        now = self._now() if now is None else now
        self._prune(now)
        if self._health_state == "cooldown" and now >= self._global_cooldown_until:
            if len(self._recent_5xx) >= self.config.circuit_breaker_threshold:
                self._health_state = "degraded"
                self._degraded_since = now
            else:
                self._health_state = "healthy"
        elif self._health_state == "degraded":
            if not self._recent_5xx and now - self._degraded_since >= self.config.circuit_breaker_recovery_seconds:
                self._health_state = "healthy"

    def _model(self, model: str) -> Optional[ModelCapacityController]:
        model = (model or "").strip()
        if not model:
            return None
        controller = self._models.get(model)
        if controller is None:
            controller = ModelCapacityController(model, self.config)
            self._models[model] = controller
        return controller

    def _effective_max(self) -> int:
        if self._health_state == "cooldown":
            return max(1, self.config.cooldown_max_concurrent)
        if self._health_state == "degraded":
            return max(1, self.config.degraded_max_concurrent)
        return max(1, self.config.max_concurrent)

    def _logical_budget_available(self, logical_id: str, size_bucket: str) -> bool:
        record = self._logical.get(logical_id)
        if record is None:
            return True
        max_attempts = 1 + max_retries_for_size(size_bucket, self.config)
        return record.attempt_count < max_attempts

    def _capacity_available(self, waiter: _Waiter, now: float) -> bool:
        self._refresh_health(now)
        if self._closed:
            self._last_rejection_reason = "shutdown"
            return False
        if self._health_state == "cooldown" and waiter.priority > 0:
            self._last_rejection_reason = "cooldown"
            return False
        if self._health_state == "degraded" and waiter.priority >= 2:
            self._last_rejection_reason = "degraded_background"
            return False
        if self._active_count() >= self._effective_max():
            self._last_rejection_reason = "concurrency"
            return False
        if self.config.max_concurrent_per_client > 0 and self._active_by_client[waiter.client] >= self.config.max_concurrent_per_client:
            self._last_rejection_reason = "client_concurrency"
            return False

        controller = self._model(waiter.model)
        if controller is not None:
            if not controller.state.can_attempt(now, self.config):
                self._last_rejection_reason = "model_paused"
                return False
            if controller.state.active >= controller.state.limit:
                self._last_rejection_reason = "model_concurrency"
                return False
        return True

    def _active_count(self) -> int:
        return len(self._active)

    def _admit(self, waiter: _Waiter, now: float) -> str:
        request_id = uuid.uuid4().hex
        record = self._logical.get(waiter.logical_request_id)
        if record is None:
            record = _LogicalRequest(waiter.logical_request_id, waiter.size_bucket)
            self._logical[waiter.logical_request_id] = record
        record.attempt_count += 1
        record.last_seen = now

        lease = _Lease(
            request_id=request_id,
            logical_request_id=waiter.logical_request_id,
            estimated_tokens=waiter.estimated_tokens,
            priority=waiter.priority,
            client=waiter.client,
            session_id=waiter.session_id,
            model=waiter.model,
            admitted_at=now,
        )
        self._active[request_id] = lease
        self._active_by_priority[waiter.priority] += 1
        self._active_by_client[waiter.client] += 1
        self._active_by_model[waiter.model or "__global__"] += 1
        controller = self._model(waiter.model)
        if controller is not None:
            controller.state.begin()
        self._client_total[waiter.client] += 1
        self._total_requests += 1
        self._recent_requests.append(now)
        return request_id

    def _pick_waiter(self, now: float) -> Optional[_Waiter]:
        eligible = [w for w in self._queue if self._capacity_available(w, now)]
        if not eligible:
            return None
        highest = min(w.priority for w in eligible)
        candidates = [w for w in eligible if w.priority == highest]
        clients = []
        for waiter in candidates:
            key = waiter.session_id or waiter.client or "unknown"
            if key not in clients:
                clients.append(key)
        cursor = self._fair_cursor.get(highest, "")
        if cursor in clients:
            start = (clients.index(cursor) + 1) % len(clients)
            clients = clients[start:] + clients[:start]
        selected_key = clients[0]
        selected = next(w for w in candidates if (w.session_id or w.client or "unknown") == selected_key)
        self._fair_cursor[highest] = selected_key
        return selected

    def _drain_queue(self, now: Optional[float] = None) -> None:
        now = self._now() if now is None else now
        while self._queue:
            waiter = self._pick_waiter(now)
            if waiter is None:
                return
            self._queue.remove(waiter)
            request_id = self._admit(waiter, now)
            # Store the id on the waiter dynamically only while the waiter is
            # being observed by its caller; the condition predicate reads it.
            waiter.request_id = request_id  # type: ignore[attr-defined]
            self._condition.notify_all()

    # ---- public admission API -----------------------------------------

    def acquire(
        self,
        estimated_tokens: int = 1,
        priority: int = 1,
        timeout: Optional[float] = None,
        logical_request_id: Optional[str] = None,
        client: str = "unknown",
        session_id: str = "",
        model: str = "",
    ) -> Optional[str]:
        """Wait for admission and return a physical attempt id."""
        estimated_tokens = max(1, int(estimated_tokens or 1))
        priority = max(0, int(priority))
        client = client or "unknown"
        logical_id = logical_request_id or uuid.uuid4().hex
        size_bucket = classify_request_size(estimated_tokens, self.config)
        waiter = _Waiter(
            sequence=0,
            logical_request_id=logical_id,
            estimated_tokens=estimated_tokens,
            priority=priority,
            client=client,
            session_id=session_id,
            model=(model or "").strip(),
            size_bucket=size_bucket,
        )
        timeout = self.config.max_queue_wait_seconds if timeout is None else max(0.0, timeout)
        deadline = self._now() + timeout

        with self._condition:
            self._last_rejection_reason = ""
            self._refresh_health()
            if not self._logical_budget_available(logical_id, size_bucket):
                self._last_rejection_reason = "retry_budget_exhausted"
                return None
            if self._capacity_available(waiter, self._now()) and not self._queue:
                return self._admit(waiter, self._now())
            if self._closed:
                return None
            if self._health_state == "cooldown" and priority > 0:
                self._last_rejection_reason = "cooldown"
                return None
            if self._health_state == "degraded" and priority >= 2:
                self._last_rejection_reason = "degraded_background"
                return None
            if self._queue and len(self._queue) >= max(0, self.config.max_queue_size):
                self._last_rejection_reason = "queue_full"
                return None
            if not self._queue and self.config.max_queue_size <= 0:
                self._last_rejection_reason = "queue_full"
                return None

            self._sequence += 1
            waiter.sequence = self._sequence
            self._queue.append(waiter)
            while True:
                now = self._now()
                self._drain_queue(now)
                request_id = getattr(waiter, "request_id", None)
                if request_id:
                    return request_id
                remaining = deadline - now
                if remaining <= 0 or self._closed:
                    if waiter in self._queue:
                        self._queue.remove(waiter)
                    self._last_rejection_reason = "queue_timeout" if not self._closed else "shutdown"
                    return None
                wake_for = remaining
                if self._global_cooldown_until > now:
                    wake_for = min(wake_for, self._global_cooldown_until - now)
                self._condition.wait(timeout=min(wake_for, 0.5))

    def release(
        self,
        request_id: Optional[str],
        estimated_tokens: int = 0,
        priority: Optional[int] = None,
        model: Optional[str] = None,
    ) -> bool:
        """Release an admitted physical attempt and wake queued work."""
        with self._condition:
            lease = self._active.pop(request_id, None) if request_id else None
            if lease is None:
                return False
            self._active_by_priority[lease.priority] = max(0, self._active_by_priority[lease.priority] - 1)
            self._active_by_client[lease.client] = max(0, self._active_by_client[lease.client] - 1)
            key = lease.model or "__global__"
            self._active_by_model[key] = max(0, self._active_by_model[key] - 1)
            controller = self._model(lease.model)
            if controller is not None:
                controller.state.active = max(0, controller.state.active - 1)
            self._drain_queue()
            self._condition.notify_all()
            return True

    # ---- result feedback ----------------------------------------------

    def report_429(self, retry_after: Optional[str] = None, model: str = "") -> None:
        with self._condition:
            now = self._now()
            self._total_429s += 1
            self._recent_429.append(now)
            self._consecutive_429s += 1
            parsed = _parse_retry_after(retry_after)
            if parsed is None:
                parsed = self.config.cooldown_base_seconds * self.config.cooldown_multiplier ** max(0, self._consecutive_429s - 1)
            jitter = parsed * self.config.cooldown_jitter * (2.0 * random.random() - 1.0)
            duration = min(self.config.cooldown_max_seconds, max(0.0, parsed + jitter))
            self._last_retry_after = "" if retry_after is None else str(retry_after)
            if model:
                controller = self._model(model)
                assert controller is not None
                controller.state.cooldown_until = max(controller.state.cooldown_until, now + duration)
                controller.state.state = "PAUSED"
                controller.state.last_failure = "429"
                controller.state.last_failure_at = now
                controller.state.limit = controller.state.minimum
            else:
                self._global_cooldown_until = max(self._global_cooldown_until, now + duration)
                self._health_state = "cooldown"
            self._condition.notify_all()

    def report_5xx(self, status: int = 503, model: str = "") -> None:
        with self._condition:
            now = self._now()
            self._total_5xxs += 1
            self._recent_5xx.append(now)
            self._prune(now)
            if model:
                controller = self._model(model)
                assert controller is not None
                controller.state.failures.append(now)
                controller.state.limit = max(controller.state.minimum, controller.state.limit // 2)
                controller.state.last_failure = str(status)
                controller.state.last_failure_at = now
                if len(controller.state.failures) >= self.config.circuit_breaker_threshold:
                    controller.state.open(now, self.config, str(status))
            if len(self._recent_5xx) >= self.config.circuit_breaker_threshold:
                if self._health_state != "degraded":
                    self._degraded_since = now
                self._health_state = "degraded"
            self._condition.notify_all()

    def report_transport_error(self, detail: str = "transport", model: str = "") -> None:
        with self._condition:
            self._total_transport_errors += 1
            lower = (detail or "").lower()
            if "keypoolexhausted" in lower or "allcircuitsopen" in lower:
                self._pause_model(model, detail or "provider route exhausted")
            else:
                self.report_5xx(status=0, model=model)

    def report_provider_pause(self, model: str, reason: str, cooldown_seconds: Optional[float] = None) -> None:
        with self._condition:
            self._pause_model(model, reason, cooldown_seconds)
            self._condition.notify_all()

    def _pause_model(self, model: str, reason: str, cooldown_seconds: Optional[float] = None) -> None:
        controller = self._model(model)
        if controller is None:
            return
        now = self._now()
        duration = self.config.circuit_breaker_recovery_seconds if cooldown_seconds is None else max(0.0, cooldown_seconds)
        controller.state.state = "PAUSED"
        controller.state.cooldown_until = max(controller.state.cooldown_until, now + duration)
        controller.state.last_failure = reason
        controller.state.last_failure_at = now
        controller.state.limit = controller.state.minimum

    def report_success(self, model: str = "", latency_seconds: Optional[float] = None) -> None:
        with self._condition:
            now = self._now()
            self._total_successes += 1
            self._consecutive_429s = max(0, self._consecutive_429s - 1)
            if model:
                controller = self._model(model)
                assert controller is not None
                state = controller.state
                if latency_seconds is not None and latency_seconds >= 0:
                    latency = float(latency_seconds)
                    alpha = min(1.0, max(0.0, self.config.latency_ewma_alpha))
                    state.ewma_latency_seconds = latency if state.ewma_latency_seconds is None else alpha * latency + (1 - alpha) * state.ewma_latency_seconds
                    if state.baseline_latency_seconds is None:
                        state.baseline_latency_seconds = latency
                    if (
                        state.baseline_latency_seconds
                        and state.ewma_latency_seconds
                        > state.baseline_latency_seconds * self.config.pressure_latency_ratio
                    ):
                        state.limit = max(state.minimum, state.limit // 2)
                        state.successes_since_pressure = 0
                state.last_success_at = now
                if state.state in {"HALF_OPEN", "OPEN", "PAUSED"} and now >= state.cooldown_until:
                    state.state = "HEALTHY"
                    state.open_count = 0
                    state.failures.clear()
                    state.half_open_probes = 0
                state.successes_since_pressure += 1
                stable = max(1, self.config.stable_successes_for_increase)
                if (
                    state.successes_since_pressure >= stable
                    and now - state.last_recovery_at
                    >= self.config.adaptive_recovery_interval_seconds
                ):
                    state.limit = min(state.maximum, state.limit + max(1, self.config.adaptive_recovery_step))
                    state.successes_since_pressure = 0
                    state.last_recovery_at = now
            self._refresh_health(now)
            if not self._recent_5xx and self._health_state == "degraded":
                self._health_state = "healthy"
            self._condition.notify_all()

    # ---- observability -----------------------------------------------

    def get_logical_requests(self) -> List[Dict[str, Any]]:
        with self._condition:
            return [
                {
                    "logical_request_id": record.logical_request_id,
                    "attempt_count": record.attempt_count,
                    "size_bucket": record.size_bucket,
                    "first_seen": record.first_seen,
                    "last_seen": record.last_seen,
                }
                for record in self._logical.values()
            ]

    def get_status(self) -> Dict[str, Any]:
        with self._condition:
            now = self._now()
            self._refresh_health(now)
            cooldown_remaining = max(0.0, self._global_cooldown_until - now)
            return {
                "health_state": self._health_state,
                "active_upstream": len(self._active),
                "effective_max_concurrent": self._effective_max(),
                "max_concurrent": self.config.max_concurrent,
                "active_by_priority": dict(self._active_by_priority),
                "active_by_client": dict(self._active_by_client),
                "active_by_model": dict(self._active_by_model),
                "queued": len(self._queue),
                "queued_by_model": dict(self._queued_by_model()),
                "cooldown": "yes" if cooldown_remaining > 0 else "no",
                "cooldown_remaining_seconds": round(cooldown_remaining, 3),
                "consecutive_429s": self._consecutive_429s,
                "total_requests": self._total_requests,
                "total_429s": self._total_429s,
                "total_5xxs": self._total_5xxs,
                "total_successes": self._total_successes,
                "total_transport_errors": self._total_transport_errors,
                "recent_5xx_count": len(self._recent_5xx),
                "recent_429_count": len(self._recent_429),
                "requests_last_60s": len(self._recent_requests),
                "client_totals": dict(self._client_total),
                "last_retry_after": self._last_retry_after,
                "last_rejection_reason": self._last_rejection_reason,
                "models": [controller.snapshot(now) for controller in self._models.values()],
            }

    def _queued_by_model(self) -> Dict[str, int]:
        counts = defaultdict(int)
        for waiter in self._queue:
            counts[waiter.model or "__global__"] += 1
        return counts

    def close(self) -> None:
        with self._condition:
            self._closed = True
            self._condition.notify_all()


__all__ = [
    "Governor",
    "GovernorConfig",
    "ModelCapacityController",
    "RequestLogEntry",
    "classify_request_kind",
    "classify_request_size",
    "estimate_tokens",
    "kind_to_priority",
    "max_retries_for_size",
]
