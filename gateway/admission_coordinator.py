"""HTTP-independent logical request admission coordination."""
from __future__ import annotations

import json
import threading
import time
from datetime import datetime
from typing import Any, Dict, Optional

from gateway.config import MAX_GATEWAY_QUEUE_WAIT_SECONDS
from gateway.observability.logentry import RequestLogEntry
from gateway.admission_controller import AdmissionController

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

    def _effective_queue_wait_seconds(self, requested: Optional[float] = None) -> float:
        """Keep queue admission inside ActiveTab's client-side deadline."""
        configured = max(0.0, float(self._ctl().config.max_queue_wait_seconds))
        budget = min(configured, MAX_GATEWAY_QUEUE_WAIT_SECONDS)
        if requested is not None:
            budget = min(budget, max(0.0, float(requested)))
        return budget


    def _log_admission_event(self, entry: RequestLogEntry,
                             ticket: threading.Event, attempt: int,
                             timeout: float):
        """Persist a payload-free queue-entry record before the wait begins."""
        if not getattr(ticket, "_was_queued", False):
            return
        status = self._ctl().get_status()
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
                       ) -> Optional[threading.Event]:
        """Queue, log, wait, and withdraw admission if the caller disconnects.

        ``logical`` is the request-owned logical-request ticket (from
        :meth:`SharedAdmissionBudget.begin_logical_request`): it rides
        on the admission entry into the shared ``decide`` so every
        physical attempt of one logical request consumes exactly one
        RPM unit. ``None`` keeps the legacy per-attempt counting.
        """
        controller = self._ctl()
        budget = self._effective_queue_wait_seconds(timeout)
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
        )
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
        if getattr(ticket, "_was_queued", False):
            if attempt <= 1:
                entry.admission_state = "queued"
            entry.queue_depth = controller.get_status().get("queued", 0)
            self._log_admission_event(entry, ticket, attempt, budget)

        admitted = controller.wait_for_admission(
            ticket,
            timeout=budget,
            cancel_check=self._client_is_disconnected,
            result_diagnostic=result_diagnostic,
        )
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

        # Transition from the ingress pool to the execution pool.
        # The server wraps the handler class with _on_admission_granted;
        # when admission succeeds, the thread acquires an execution
        # slot so an admission WAIT on one provider does not consume
        # a scarce execution worker needed by an eligible request on
        # another provider.  If the execution pool is exhausted (server
        # shutting down), release the admission and reject.
        grant_hook = getattr(self, "_on_admission_granted", None)
        if callable(grant_hook):
            try:
                grant_hook()
            except Exception:
                controller.release(
                    client, priority, model, ticket=ticket)
                if result_diagnostic is not None:
                    result_diagnostic["rejection_reason"] = (
                        "execution_capacity")
                if attempt <= 1:
                    entry.admission_state = "rejected"
                return None

        return ticket

