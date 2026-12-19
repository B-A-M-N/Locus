"""HTTP-independent logical request admission coordination."""
from __future__ import annotations

import json
import threading
import time
from datetime import datetime
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any, Callable, Dict, Mapping, Optional

from gateway.config import MAX_GATEWAY_QUEUE_WAIT_SECONDS
from gateway.observability.logentry import RequestLogEntry
from gateway.admission_controller import AdmissionController


@dataclass(frozen=True)
class AdmissionDecisionReceipt:
    """The controller's atomic initial verdict and decision-time evidence.

    The capacity snapshot is captured inside the controller's decision lock;
    observers run after that lock is released and before queue waiting begins.
    """

    verdict: str
    reason: str
    queued: bool
    queue_entered_at_monotonic: Optional[float]
    effective_deadline_monotonic_s: float
    runtime_generation: int
    capacity_snapshot: Mapping[str, Any]

class AdmissionCoordinator:
    """Queues, logs and withdraws one request's admission.

    Owner: ``gateway.admission``. The ``AdmissionController`` already owns
    the admission MECHANICS (reserve, wait, release, cooldowns, capacity).
    What was still in the HTTP layer is the part that binds those mechanics
    to a logical request: the effective queue budget, the payload-free queue
    record, and the withdraw-on-disconnect race.

    It is a MIXIN: the host supplies ``_ctl()`` (the controller), the log
    sink, and ``_client_is_disconnected()``. Keeping the surface explicit
    means this module never depends on the HTTP handler.

    Behaviour is preserved byte-for-byte from the previous in-handler
    implementation; this is a move, not a rewrite.
    """

    def _effective_queue_wait_seconds(self, requested: Optional[float] = None,
                                      *, controller: Any = None) -> float:
        """Keep queue admission inside ActiveTab's client-side deadline."""
        controller = controller if controller is not None else self._ctl()
        configured = max(0.0, float(controller.config.max_queue_wait_seconds))
        budget = min(configured, MAX_GATEWAY_QUEUE_WAIT_SECONDS)
        if requested is not None:
            budget = min(budget, max(0.0, float(requested)))
        return budget


    def _log_admission_event(self, entry: RequestLogEntry,
                             ticket: threading.Event, attempt: int,
                             timeout: float, *, controller: Any = None):
        """Persist a payload-free queue-entry record before the wait begins."""
        if not getattr(ticket, "_was_queued", False):
            return
        controller = controller if controller is not None else self._ctl()
        status = controller.get_status()
        queued_at = float(getattr(ticket, "_queued_timestamp", time.time()))
        record = {
            "event_type": "admission_queued" if attempt <= 1 else "retry_admission_queued",
            "request_id": entry.request_id,
            "logical_request_id": entry.logical_request_id,
            "incoming_request_id": entry.incoming_request_id,
            "attempt": attempt,
            "timestamp": datetime.fromtimestamp(queued_at).astimezone().isoformat(),
            "client": entry.client,
            "endpoint": entry.endpoint,
            "model": entry.resolved_model,
            "provider_id": entry.provider_id,
            "endpoint_id": entry.endpoint_id,
            "request_kind": entry.request_kind,
            "request_priority": entry.request_priority,
            "request_size_bucket": entry.request_size_bucket,
            "stream_requested": entry.stream_requested,
            "queue_depth": status.get("queued", 0),
            "active_upstream_count": status.get("active_upstream", 0),
            "queue_wait_budget_seconds": round(max(0.0, timeout), 3),
        }
        if not self.log_file_handle or not self.config.log_enabled:
            return
        try:
            with self.log_lock:
                self.log_file_handle.write(json.dumps(record) + "\n")
            self.log_degraded = False
        except Exception as exc:
            self._report_log_failure(exc)


    def _admit_request(self, entry: RequestLogEntry, client: str,
                       priority: int, model: str, timeout: float,
                       attempt: int = 1, wait_for_cooldown: bool = False,
                       result_diagnostic: Optional[Dict[str, Any]] = None,
                       logical: Any = None,
                       provider: Optional[str] = None,
                       account: Optional[str] = None,
                       credential: Optional[str] = None,
                       target_key: Optional[str] = None,
                       endpoint: Optional[str] = None,
                       runtime_generation: Optional[int] = None,
                       controller: Any = None,
                       decision_observer: Optional[
                           Callable[[AdmissionDecisionReceipt], None]
                       ] = None,
                       ) -> Optional[threading.Event]:
        """Queue, log, wait, and withdraw admission if the caller disconnects.

        ``logical`` is the request-owned logical-request ticket (from
        :meth:`SharedAdmissionBudget.begin_logical_request`): it rides
        on the admission entry into the shared ``decide`` so every
        physical attempt of one logical request consumes exactly one
        RPM unit. ``None`` keeps the legacy per-attempt counting.
        """
        if decision_observer is not None and result_diagnostic is None:
            # Rejections have no ticket to carry their atomic snapshot, so
            # keep a private receipt channel even for callers that do not
            # request the ordinary mutable diagnostics object.
            result_diagnostic = {}
        controller = controller if controller is not None else self._ctl()
        budget = self._effective_queue_wait_seconds(
            timeout, controller=controller)
        # The admission wait and the queue wait it contains must be
        # measured in ONE clock domain, or they are not comparable and the
        # queue wait can exceed the admission wait that contains it.
        #
        # The controller records the queue-entry instant with its OWN
        # clock (`ticket._queued_monotonic`), and that clock is
        # injectable so admission deadlines, cooldowns and queue timing
        # are deterministic under test. A queue wait measured against
        # `time.monotonic()` while the queue-entry instant came from the
        # controller clock compares two unrelated epochs: an injected
        # clock that advances 3 s of simulated queue time reports a
        # 3000 ms queue wait against a ~100 ms admission wait, an
        # impossible ordering. So BOTH figures are taken from the
        # controller's clock.
        #
        # In production the controller's clock IS `time.monotonic`
        # (the default in `AdmissionController.__init__`), so the
        # observable values are unchanged there; this only makes the
        # measurement well-defined under an injected clock.
        clock = getattr(controller, "_clock", time.monotonic)
        wait_started = clock()
        # This absolute deadline covers the entire admission-and-execution
        # handoff, including queue residence. The controller uses its own
        # clock for deterministic queue accounting; the server hook receives
        # the equivalent deadline in time.monotonic()'s clock domain.
        execution_deadline_s = time.monotonic() + budget
        ticket = controller.request_admission(
            client=client,
            priority=priority,
            timeout=budget,
            model=model,
            wait_for_cooldown=wait_for_cooldown,
            result_diagnostic=result_diagnostic,
            logical=logical,
            provider=provider,
            account=account,
            credential=credential,
            target_key=target_key,
            endpoint=endpoint,
            runtime_generation=(
                getattr(entry, "runtime_generation", 0)
                if runtime_generation is None else runtime_generation),
            capture_decision_snapshot=decision_observer is not None,
        )
        if decision_observer is not None:
            try:
                # The controller captures this while its decision lock is
                # held. Reading status here would race with a promotion,
                # release, or a second request and misattribute occupancy to
                # the earlier verdict.
                snapshot = (getattr(ticket, "_decision_capacity_snapshot", None)
                            if ticket is not None else None)
                if not isinstance(snapshot, dict):
                    snapshot = (result_diagnostic or {}).get(
                        "decision_capacity_snapshot")
                if not isinstance(snapshot, dict):
                    # Compatibility for direct fixtures/controllers that do
                    # not implement decision snapshot capture.
                    status = controller.get_status()
                    snapshot = {
                        key: status[key]
                        for key in ("active_upstream", "queued",
                                    "max_concurrent_global",
                                    "effective_max_concurrent",
                                    "gateway_wide_active")
                        if isinstance(status.get(key), (bool, int, float))
                    }
                capacity_snapshot = MappingProxyType(dict(snapshot))
            except Exception:
                capacity_snapshot = MappingProxyType({})
            queued_at = (getattr(ticket, "_queued_monotonic", None)
                         if ticket is not None else None)
            queued_initially = bool(
                ticket is not None and getattr(ticket, "_was_queued", False))
            reason = str((result_diagnostic or {}).get(
                "rejection_reason", getattr(ticket, "_rejection_reason", "")
                if ticket is not None else "admission_rejected") or "")[:96]
            receipt = AdmissionDecisionReceipt(
                verdict=("rejected" if ticket is None else
                         "queued" if queued_initially else "admitted"),
                reason=reason,
                queued=queued_initially,
                queue_entered_at_monotonic=(
                    float(queued_at) if queued_at is not None else None),
                effective_deadline_monotonic_s=execution_deadline_s,
                runtime_generation=int(
                    getattr(ticket, "_runtime_generation", 0) or
                    (runtime_generation or getattr(
                        entry, "runtime_generation", 0)) or 0),
                capacity_snapshot=capacity_snapshot,
            )
            try:
                # request_admission has returned, so its synchronization lock
                # is no longer held. The observer may perform bounded IPC.
                decision_observer(receipt)
            except Exception:
                # Diagnostic observers cannot change admission behavior.
                pass
        if ticket is None:
            if attempt <= 1:
                reason = (result_diagnostic or {}).get("rejection_reason", "")
                entry.entered_queue = False
                entry.queue_wait_ms = 0.0
                entry.admission_denied = reason != "client_disconnected"
                entry.queue_rejection_reason = str(reason or "admission_rejected")[:96]
            return None
        queued = bool(getattr(ticket, "_was_queued", False))
        if attempt <= 1 or queued:
            entry.entered_queue = bool(getattr(entry, "entered_queue", False)) or queued
        if attempt <= 1:
            if not queued:
                entry.queue_wait_ms = 0.0
            entry.admission_denied = False
        wait_hook_started = False
        try:
            if getattr(ticket, "_was_queued", False):
                if attempt <= 1:
                    entry.admission_state = "queued"
                entry.queue_depth = controller.get_status().get("queued", 0)
                self._log_admission_event(
                    entry, ticket, attempt, budget, controller=controller)

                # A queued request parks on its AdmissionController rather than
                # occupying one of the bounded HTTP ingress slots. This leaves
                # request parsing available for another provider while the
                # current provider is at capacity. The server still bounds the
                # number of accepted handler threads independently.
                wait_hook = getattr(self, "_on_admission_wait", None)
                if callable(wait_hook):
                    wait_hook_started = True
                    if not wait_hook(controller=controller, ticket=ticket):
                        rejected = controller.reject_queued(
                            ticket, "handler_capacity")
                        if rejected:
                            if result_diagnostic is not None:
                                result_diagnostic.update({
                                    "rejection_reason": "handler_capacity",
                                    "retry_admission_reason": "admission_capacity",
                                    "retry_after_seconds": 1,
                                })
                            entry.admission_wait_ms += max(
                                0.0, clock() - wait_started) * 1000
                            queued_at = float(getattr(
                                ticket, "_queued_monotonic", wait_started))
                            entry.queue_wait_ms += max(
                                0.0, clock() - queued_at) * 1000
                            if attempt <= 1:
                                entry.admission_state = "rejected"
                                entry.admission_denied = True
                                entry.queue_rejection_reason = "handler_capacity"
                            return None
                        # The admission controller may have granted the ticket
                        # between the first is_set check and queue withdrawal.
                        # In that case it no longer needs a parked-handler permit.
                        wait_hook(controller=controller, ticket=ticket)

            admitted = controller.wait_for_admission(
                ticket,
                timeout=budget,
                cancel_check=self._client_is_disconnected,
                result_diagnostic=result_diagnostic,
            )
        except BaseException:
            # The outer permit hook is part of the admission handoff. If it
            # fails, withdraw the queued ticket before letting the exception
            # escape. A concurrent grant owns a real reservation, so settle
            # that ticket through AdmissionController's exactly-once release.
            if not ticket.is_set():
                controller.reject_queued(ticket, "handler_capacity")
            if ticket.is_set() and not getattr(ticket, "_released", False):
                controller.release(
                    getattr(ticket, "_client", client),
                    getattr(ticket, "_priority", priority),
                    getattr(ticket, "_model", model),
                    ticket=ticket,
                )
            raise
        finally:
            wait_done = getattr(self, "_on_admission_wait_finished", None)
            if wait_hook_started and callable(wait_done):
                wait_done()
        # Queue exposure is a SUBSET of admission acquisition (queueing
        # only starts after the request does), so the queue wait can only
        # be <= the admission wait that contains it if the two are
        # measured against ORDERED instants in the SAME clock domain.
        # Sample the queue clock BEFORE the admission clock: sampling them
        # the other way round let a scheduling gap between the two reads
        # inflate queue_wait_ms past the admission wait it is contained in.
        if queued:
            queued_at = float(getattr(ticket, "_queued_monotonic", wait_started))
            queue_now = clock()
            queue_wait_ms = max(0.0, queue_now - queued_at) * 1000
            entry.queue_wait_ms = (float(entry.queue_wait_ms or 0.0)
                                   + queue_wait_ms)
        # Both ends of the admission interval come from the SAME clock the
        # queue-entry instant was recorded with, so the queue wait is
        # genuinely a subset of the admission wait.
        entry.admission_wait_ms += max(0.0, clock() - wait_started) * 1000
        if not admitted:
            reason = (result_diagnostic or {}).get(
                "rejection_reason", getattr(ticket, "_rejection_reason", ""))
            if attempt <= 1:
                entry.admission_state = ticket._admission_state
                entry.admission_denied = reason != "client_disconnected"
                entry.queue_rejection_reason = str(reason or "admission_rejected")[:96]
            if result_diagnostic is not None:
                entry.retry_admission_reason = result_diagnostic.get(
                    "retry_admission_reason",
                    result_diagnostic.get("rejection_reason", ""))
            return None

        # The ticket can win the release/disconnect race. Account for the
        # admission and release it before any upstream bytes are sent.
        if self._client_is_disconnected():
            controller.release(
                client, priority, model, cancelled=True, ticket=ticket
            )
            ticket._admission_state = "client_disconnected"
            ticket._rejection_reason = "client_disconnected"
            if result_diagnostic is not None:
                result_diagnostic["rejection_reason"] = "client_disconnected"
            if attempt <= 1:
                entry.admission_state = "client_disconnected"
            return None

        if attempt <= 1:
            entry.admission_state = "admitted"
        try:
            model_key = controller._model_key(model) if hasattr(controller, "_model_key") else model
            adm_conc = int(getattr(controller, "_active_by_model", {}).get(model_key, 0) or 0)
            entry.active_upstream_count = adm_conc
            entry.admission_concurrency = adm_conc
        except Exception:
            pass

        # Transition from the ingress pool to the execution pool.
        # The server wraps the handler class with _on_admission_granted;
        # when admission succeeds, the thread acquires an execution
        # slot so an admission WAIT on one provider does not consume
        # a scarce execution worker needed by an eligible request on
        # another provider.  If the execution pool is exhausted (server
        # shutting down, deadline passed, or client disconnected), release
        # the admission reservation and reject.
        grant_hook = getattr(self, "_on_admission_granted", None)
        if callable(grant_hook):
            try:
                probe = getattr(self, "_client_is_disconnected", None)
                grant_hook(cancel_check=probe, deadline_s=execution_deadline_s)
            except Exception as exc:
                reason = str(getattr(exc, "reason", "execution_capacity"))
                if reason not in {
                    "client_disconnected", "execution_deadline_exceeded",
                    "server_shutting_down",
                }:
                    reason = "execution_capacity"
                controller.release(
                    client, priority, model,
                    cancelled=(reason == "client_disconnected"), ticket=ticket)
                if result_diagnostic is not None:
                    result_diagnostic["rejection_reason"] = reason
                if attempt <= 1:
                    entry.admission_state = reason
                return None

        return ticket

