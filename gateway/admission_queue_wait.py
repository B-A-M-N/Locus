"""Admission queue facade combining ticket, reservation, and wait policy."""
from __future__ import annotations

import math
import threading
import time
from typing import Any, Dict, Optional

from gateway.admission_shared import is_gateway_draining
from gateway.admission_queue_request import AdmissionQueueRequestMixin
from gateway.admission_reservation import AdmissionReservationMixin


class AdmissionQueueWaitMixin(
    AdmissionQueueRequestMixin, AdmissionReservationMixin,
):
    """Create bounded tickets and wait for cancellable admission."""

    def reject_queued(self, entry: threading.Event, reason: str) -> bool:
        """Withdraw a queued ticket without creating an admission reservation.

        Used when an outer bounded resource owner cannot retain a handler for
        the queue wait. The controller remains the sole owner of its queue
        entry and client queue counters.
        """
        if entry is None:
            return False
        with self._condition:
            if entry.is_set() or not self._dequeue(entry):
                return False
            entry._admission_state = "rejected"
            entry._rejection_reason = str(reason or "admission_rejected")[:96]
            self._try_admit_next()
            self._condition.notify_all()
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

        def record_queue_timeout():
            if getattr(entry, "_queue_timeout_recorded", False):
                return
            self._record_queue_outcome(
                getattr(entry, "_model", ""), "queue_timeout", entry)
            entry._queue_timeout_recorded = True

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
            if reason == "admission_timeout":
                record_queue_timeout()
            if diagnostic is not None:
                diagnostic["rejection_reason"] = reason
                retry_reason = diagnostic.get("retry_admission_reason", "")
                if retry_reason in ("", "ready"):
                    diagnostic["retry_admission_reason"] = reason
                if reason == "provider_circuit_open":
                    target_k = getattr(entry, "_budget_target_key", None)
                    target_ep = getattr(entry, "_budget_endpoint", None)
                    route = self._route(
                        getattr(entry, "_model", ""),
                        target_key=target_k,
                        endpoint=target_ep,
                        provider=getattr(entry, "_budget_provider", None),
                        account=getattr(entry, "_budget_account", None),
                    )
                    now = self._clock()
                    signal = self._circuit_retry_signal(route, now)
                    retry_not_before = signal.not_before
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
                            signal.deadline_known
                            and retry_not_before >= deadline
                        ),
                        # A KNOWN circuit deadline is a schedule the gateway
                        # keeps. An occupied probe slot has no completion
                        # deadline, so only a bounded recheck floor is
                        # reported.
                        "circuit_retry_state": signal.state,
                        "circuit_retry_deadline_known": signal.deadline_known,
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
                if self._draining or is_gateway_draining():
                    self._dequeue(entry)
                    set_rejection("gateway_draining")
                    self._try_admit_next()
                    self._condition.notify_all()
                    return False
                if getattr(entry, "_admission_state", "") in {
                    "timed_out", "client_disconnected",
                }:
                    if entry._admission_state == "timed_out":
                        record_queue_timeout()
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
                        entry=entry,
                    )
                    if self.shared_budget is not None:
                        shared_reason = self.shared_budget.probe(
                            getattr(entry, "_client", ""),
                            getattr(entry, "_budget_provider", self._provider_id),
                            getattr(entry, "_budget_model",
                                    getattr(entry, "_model", "")),
                            account=getattr(entry, "_budget_account", self.account),
                            credential=getattr(entry, "_budget_credential", ""),
                            skip_rpm_count=bool(getattr(
                                entry, "_logical_ticket", None)),
                            is_background=(getattr(entry, "_priority", 1) >= 2),
                        )
                        if shared_reason in {
                            "gateway_capacity", "provider_capacity",
                            "client_capacity", "account_capacity",
                            "credential_capacity", "background_capacity",
                        }:
                            capacity_reason = shared_reason
                            if (diagnostic is not None
                                    and shared_reason == "credential_capacity"):
                                diagnostic["retry_capacity_scope"] = (
                                    "provider_credential")
                    if capacity_reason in {
                        "admission_capacity", "model_capacity",
                        "credential_capacity", "provider_capacity",
                        "account_capacity", "gateway_capacity",
                        "client_capacity",
                    }:
                        entry._queue_timeout_cause = capacity_reason
                        if diagnostic is not None:
                            diagnostic.update({
                                "retry_admission_reason": (
                                    "admission_capacity"
                                    if capacity_reason in {
                                        "provider_capacity",
                                        "account_capacity",
                                        "gateway_capacity",
                                    }
                                    else capacity_reason
                                ),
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
                target_k = getattr(entry, "_budget_target_key", None)
                target_ep = getattr(entry, "_budget_endpoint", None)
                route = self._route(
                    model,
                    target_key=target_k,
                    endpoint=target_ep,
                    provider=getattr(entry, "_budget_provider", None),
                    account=getattr(entry, "_budget_account", None),
                )
                now = self._clock()
                if route.state == "OPEN" and route.next_probe_at > now:
                    wake_for = min(wake_for, route.next_probe_at - now)
                model_key = self._model_key(model)
                paused_until = self._model_paused_until.get(model_key, 0.0)
                if paused_until > now:
                    wake_for = min(wake_for, paused_until - now)
                if target_k:
                    t_paused = self._target_pause_until(target_k)
                    if t_paused > now:
                        wake_for = min(wake_for, t_paused - now)
                account_not_before = self._account_rate_limit.not_before
                scoped_account = self._active_scoped_account_rate_state(
                    target_k,
                    provider=getattr(entry, "_budget_provider", None),
                    account=getattr(entry, "_budget_account", None),
                    now=now,
                )
                if scoped_account is not None:
                    account_not_before = max(
                        account_not_before, scoped_account.not_before
                    )
                if account_not_before > now:
                    wake_for = min(wake_for, account_not_before - now)
                self._condition.wait(timeout=max(0.001, wake_for))
                self._update_health_state()
                self._try_admit_next()

    def acquire(self, client: str, priority: int = 1, timeout: float = 120.0,
                model: str = "", wait_for_cooldown: bool = False,
                result_diagnostic: Optional[Dict[str, Any]] = None,
                provider: Optional[str] = None,
                account: Optional[str] = None,
                target_key: Optional[str] = None,
                endpoint: Optional[str] = None) -> Optional[threading.Event]:
        """Request admission and wait, preserving the original blocking API."""
        entry = self.request_admission(
            client=client, priority=priority, timeout=timeout, model=model,
            wait_for_cooldown=wait_for_cooldown,
            result_diagnostic=result_diagnostic,
            provider=provider, account=account,
            target_key=target_key,
            endpoint=endpoint,
        )
        if entry is None:
            return None
        if self.wait_for_admission(
                entry, timeout=timeout, result_diagnostic=result_diagnostic):
            return entry
        return None

    def _wake_from_shared_release(self) -> None:
        """Reconsider this controller's bounded queue after shared capacity frees."""
        with self._condition:
            if self._queue and not self._shutdown:
                self._try_admit_next()
            self._condition.notify_all()
