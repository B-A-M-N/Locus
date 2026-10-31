"""Admission controller implementation support."""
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
    PRIORITY_AGING_SECONDS,
    MAX_MODEL_KEY_LENGTH, MAX_TRACKED_MODELS, MAX_TRACKED_CLIENTS,
    _bounded_model_state_key, _SharedReservationDenied,
    SharedAdmissionBudget, AdmissionDecision, SharedReservation,
    LogicalRequestTicket, is_gateway_draining,
)

class AdmissionQueueMixin:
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

