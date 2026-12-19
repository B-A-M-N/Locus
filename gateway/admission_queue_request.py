"""Admission ticket creation, eligibility, and queue bookkeeping."""
from __future__ import annotations

import math
import threading
import time
from typing import Any, Dict, Optional

from gateway.admission_shared import (
    _SharedReservationDenied, is_gateway_draining,
)


class AdmissionQueueRequestMixin:
    def _decision_capacity_snapshot(self) -> Dict[str, int]:
        """Capture local capacity evidence while the decision lock is held."""
        values = {
            "active_upstream": getattr(self, "_active_count", 0),
            "queued": len(getattr(self, "_queue", ())),
            "max_concurrent_global": getattr(
                getattr(self, "config", None), "max_concurrent_global", 0),
            "effective_max_concurrent": self._effective_max_concurrent(),
        }
        shared = getattr(self, "shared_budget", None)
        if shared is not None:
            values["gateway_wide_active"] = shared.gateway_active
        else:
            values["gateway_wide_active"] = values["active_upstream"]
        return {key: int(value) for key, value in values.items()
                if isinstance(value, (bool, int, float))}

    def _can_admit(self, client: str, priority: int, model: str = "",
                   entry: Any = None, provider: Optional[str] = None,
                   account: Optional[str] = None,
                   target_key: Optional[str] = None,
                   endpoint: Optional[str] = None) -> bool:
        reason = self._admission_failure_reason(
            client, priority, model, entry=entry,
            provider=provider or getattr(entry, "_budget_provider", None),
            account=account or getattr(entry, "_budget_account", None),
            endpoint=endpoint or getattr(entry, "_budget_endpoint", None),
            target_key=target_key or getattr(entry, "_budget_target_key", None),
        )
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
                skip_rpm_count=bool(getattr(
                    entry, "_logical_ticket", None)) if entry is not None
                else False,
                is_background=(priority >= 2),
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
                          target_key: Optional[str] = None,
                          endpoint: Optional[str] = None,
                          runtime_generation: Optional[int] = None,
                          capture_decision_snapshot: bool = False,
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
        prov_from_target = ""
        acc_from_target = ""
        ep_from_target = ""
        if target_key:
            try:
                from gateway.router.target_identity import parse_target_identity
                pinned = parse_target_identity(target_key)
                prov_from_target = pinned.provider
                acc_from_target = pinned.account
                ep_from_target = pinned.endpoint
            except ValueError:
                pass
        entry._budget_provider = (
            provider if provider else
            (prov_from_target or getattr(self, "shared_provider_id", self._provider_id)))
        entry._budget_account = account if account else (acc_from_target or self.account)
        entry._budget_credential = credential or ""
        entry._budget_model = model
        entry._budget_target_key = target_key
        entry._budget_endpoint = endpoint or ep_from_target or ""
        entry._recovery_probe = False
        entry._admission_timeout = max(0.0, timeout)
        entry._cancel_check = None
        entry._cancelled = False
        entry._logical_ticket = logical
        entry._capture_decision_snapshot = bool(capture_decision_snapshot)

        with self._condition:
            self._last_rejection_reason = ""
            if result_diagnostic is not None:
                result_diagnostic.clear()

            def reject(reason: str, diagnostic: Optional[Dict[str, Any]] = None):
                self._last_rejection_reason = reason
                entry._admission_state = "rejected"
                entry._rejection_reason = reason
                if entry._capture_decision_snapshot:
                    snapshot = self._decision_capacity_snapshot()
                    entry._decision_capacity_snapshot = snapshot
                    if result_diagnostic is not None:
                        result_diagnostic["decision_capacity_snapshot"] = snapshot
                if result_diagnostic is not None:
                    if diagnostic:
                        result_diagnostic.update(diagnostic)
                    result_diagnostic["rejection_reason"] = reason
                    retry_reason = result_diagnostic.get(
                        "retry_admission_reason", "")
                    if retry_reason in ("", "ready"):
                        result_diagnostic["retry_admission_reason"] = reason
                return None

            try:
                expected_generation = int(
                    getattr(self, "_runtime_generation", 0) or 0)
                stamped_generation = (
                    expected_generation if runtime_generation is None
                    else int(runtime_generation or 0))
            except (TypeError, ValueError):
                return reject("invalid_runtime_generation")
            if (not getattr(self, "_runtime_generation_published", False)
                    and expected_generation == 0 and stamped_generation > 0):
                # Compatibility controllers constructed outside the runtime
                # publication path bind to the first request's pinned plan.
                # Serving controllers are stamped before publication and
                # never take this bootstrap path.
                self._runtime_generation = stamped_generation
                expected_generation = stamped_generation
            if stamped_generation != expected_generation:
                return reject("stale_runtime_generation")

            if target_key:
                try:
                    from gateway.router.target_identity import validate_pinned_target
                    validate_pinned_target(
                        target_key, provider=provider or "", account=account or "",
                        model=model or "", endpoint=endpoint or "")
                except (TypeError, ValueError):
                    return reject("target_identity_mismatch")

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

            planner = getattr(self, "_capacity_planner", None)
            if planner is not None:
                # Reconcile expired probes before both fast-path and queued
                # admission. This keeps a stale candidate cap from limiting
                # the next request when traffic has been serialized and no
                # queue-release callback occurred after the deadline.
                planner.expire_due_experiments(self, lock_held=True)

            self._discard_inactive_queued()

            initial_reason = self._admission_failure_reason(client, priority, model, entry=entry)
            if self.shared_budget is not None:
                shared_reason = self.shared_budget.probe(
                    client,
                    entry._budget_provider,
                    entry._budget_model,
                    account=entry._budget_account,
                    credential=entry._budget_credential,
                    skip_rpm_count=logical is not None,
                    is_background=(priority >= 2),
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
            queued_priority = None
            for queued_entry, queued_client, queued_class, queued_model in self._queue:
                if (self._can_admit(
                        queued_client, queued_class, queued_model, queued_entry)
                        and (queued_priority is None
                             or queued_class < queued_priority)):
                    queued_priority = queued_class
            can_admit_now = self._can_admit(
                client, priority, model, entry,
                provider=provider, account=account,
                target_key=target_key, endpoint=endpoint,
            )
            if (
                can_admit_now
                and (queued_priority is None or priority < queued_priority)
            ):
                if entry._capture_decision_snapshot:
                    # Record the capacity state the verdict evaluated. The
                    # admitted request has not yet consumed its reservation.
                    entry._decision_capacity_snapshot = (
                        self._decision_capacity_snapshot())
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
            target_k = getattr(entry, "_budget_target_key", None) or target_key
            target_ep = getattr(entry, "_budget_endpoint", None) or endpoint
            route = self._route(
                model,
                target_key=target_k,
                endpoint=target_ep,
                provider=getattr(entry, "_budget_provider", None) or provider,
                account=getattr(entry, "_budget_account", None) or account,
            )
            now = self._clock()
            if initial_reason == "provider_circuit_open":
                signal = self._circuit_retry_signal(route, now)
                retry_not_before = signal.not_before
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
                        # Honest only when the gateway can prove it. A KNOWN
                        # circuit deadline beyond this request's budget is
                        # provable. An outstanding recovery probe has no
                        # known completion time, so the claim is unknown and
                        # must not be asserted: a caller that reads it as
                        # "the cooldown outlives my budget" stops trying,
                        # while the route may actually recover first.
                        "cooldown_exceeds_retry_budget": (
                            signal.deadline_known
                            and retry_not_before >= deadline
                        ),
                        # An occupied probe slot has no completion deadline.
                        # The caller is told a bounded recheck floor, not a
                        # schedule it can trust to be admitted on.
                        "circuit_retry_state": signal.state,
                        "circuit_retry_deadline_known": signal.deadline_known,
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
            if entry._capture_decision_snapshot:
                # The decision was to queue because capacity was unavailable
                # in the state before this ticket entered the queue.
                snapshot = self._decision_capacity_snapshot()
                entry._decision_capacity_snapshot = snapshot
                if result_diagnostic is not None:
                    result_diagnostic["decision_capacity_snapshot"] = snapshot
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

