"""Admission release and fair queue draining."""
from __future__ import annotations

from gateway.admission_shared import (
    PRIORITY_AGING_SECONDS, _SharedReservationDenied,
    is_gateway_draining,
)


class AdmissionQueueReleaseMixin:
    """Release reservations and select the next eligible fair waiter."""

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
                client = client or getattr(ticket, "_client", "")
                model = model or getattr(ticket, "_model", "")
                if hasattr(ticket, "_priority"):
                    priority = getattr(ticket, "_priority")
            recovery_probe_route = None
            recovery_probe_before = None
            recovery_probe_reason_before = ""
            recovery_probe_transition_before = 0.0
            if ticket is not None:
                if getattr(ticket, "_released", False):
                    self._accounting_anomalies += 1
                    return
                if getattr(ticket, "_recovery_probe", False):
                    target_k = getattr(ticket, "_budget_target_key", None)
                    target_ep = getattr(ticket, "_budget_endpoint", None)
                    target_prov = getattr(ticket, "_budget_provider", None)
                    target_acc = getattr(ticket, "_budget_account", None)
                    recovery_probe_route = self._route(
                        model,
                        target_key=target_k,
                        endpoint=target_ep,
                        provider=target_prov,
                        account=target_acc,
                    )
                    recovery_probe_before = (
                        recovery_probe_route.half_open_probes)
                    recovery_probe_reason_before = (
                        recovery_probe_route.last_transition_reason)
                    recovery_probe_transition_before = (
                        recovery_probe_route.last_transition_at)
                    recovery_probe_route.release_probe(self._clock())
                    ticket._recovery_probe = False
            canonical = self._model_key(model)
            local_tables = (
                (self._active_by_priority, priority),
                (self._client_inflight, client),
                (self._active_by_model, canonical),
            )
            local_before = [
                (table, key, key in table, table.get(key))
                for table, key in local_tables
            ]
            active_count_before = self._active_count
            anomalies_before = self._accounting_anomalies

            def rollback_local_release() -> None:
                self._active_count = active_count_before
                self._accounting_anomalies = anomalies_before
                if recovery_probe_route is not None:
                    recovery_probe_route.half_open_probes = (
                        recovery_probe_before)
                    recovery_probe_route.last_transition_reason = (
                        recovery_probe_reason_before)
                    recovery_probe_route.last_transition_at = (
                        recovery_probe_transition_before)
                    ticket._recovery_probe = True
                for table, key, existed, value in local_before:
                    if existed:
                        table[key] = value
                    else:
                        table.pop(key, None)

            try:
                self._active_count = max(0, self._active_count - 1)
                self._active_by_priority[priority] = max(
                    0, self._active_by_priority.get(priority, 0) - 1)
                # Prune the identity when its last admitted request completes.
                # Use .get(): defaultdict reads must not create zero entries.
                current_inflight = self._client_inflight.get(client, 0)
                if current_inflight > 1:
                    self._client_inflight[client] = current_inflight - 1
                elif current_inflight == 1:
                    self._client_inflight.pop(client, None)
                else:
                    self._accounting_anomalies += 1
                # A model with no live reservations must not retain a zero key.
                active = self._active_by_model.get(canonical, 0)
                if active > 1:
                    self._active_by_model[canonical] = active - 1
                elif active == 1:
                    self._active_by_model.pop(canonical, None)
                else:
                    self._accounting_anomalies += 1
            except Exception:
                rollback_local_release()
                raise

            # The local mutation is now ready to commit. Release shared
            # capacity while still holding this controller lock, so no local
            # request can observe half a release. On a pre-commit exception,
            # restore local state and keep the shared ticket retryable.
            shared_reservation = (getattr(ticket, "_shared_reservation", None)
                                  if ticket is not None else None)
            if shared_reservation is not None and self.shared_budget is not None:
                try:
                    self.shared_budget.release(shared_reservation)
                except Exception:
                    # A delegated wrapper may raise after the shared budget
                    # committed. Its marker is set only after the budget's
                    # own counter transaction completes, so only pre-commit
                    # failures roll the local counters back.
                    if not getattr(shared_reservation, "_released", False):
                        rollback_local_release()
                        raise
                ticket._shared_reservation = None
                released_shared_budget = self.shared_budget

            if ticket is not None:
                # Publish ownership only after both counter layers commit.
                ticket._released = True
            if released_shared_budget is None:
                try:
                    self._try_admit_next()
                except Exception:
                    # Capacity is already released. Do not report a failed
                    # release after committing ownership; timed waiters can
                    # retry eligibility, and the notification fault is visible.
                    self._wakeup_failures += 1
                    self._condition.notify_all()
        if released_shared_budget is not None:
            # Let other environments compete for the newly freed shared slot
            # before this controller's own queue is reconsidered.
            try:
                released_shared_budget.wake_waiters(exclude=self)
            except Exception:
                # Handle failures in the notification dispatcher itself (as
                # opposed to one peer callback, which it isolates internally).
                released_shared_budget._record_wakeup_failure()
            try:
                self._wake_from_shared_release()
            except Exception:
                # This reservation is committed. The timed condition wait is
                # the recovery path if immediate queue selection fails.
                released_shared_budget._record_wakeup_failure()

    def _record_client_total(self, client: str) -> None:
        """Compatibility callback for the bounded historical-totals owner."""
        self._client_totals.record(client)

    def _try_admit_next(self):
        """Try to admit the next queued request."""
        # A drain closes admission for queued as well as newly arriving work.
        # The waiters wake on set_draining() and return a typed refusal; a
        # concurrent capacity release must not win the race and reserve a
        # slot for a request that has not reached the provider yet.
        if self._shutdown or self._draining or is_gateway_draining():
            return
        planner = getattr(self, "_capacity_planner", None)
        if planner is not None:
            # Existing queued demand is a natural bounded reconciliation point:
            # an expired, unqualified experiment must not leave this queue
            # stranded at its candidate limit. The planner remains the sole
            # learned-target mutation owner.
            planner.expire_due_experiments(self, lock_held=True)
        if not self._queue:
            return

        # A capacity release can race the thread waiting on a ticket. Expired
        # and already-cancelled entries must be withdrawn here as well as in
        # wait_for_admission(), so a callback can never reserve for a dead
        # request merely because its waiter has not reacquired this lock yet.
        self._discard_inactive_queued()

        # Find the highest-priority eligible class, then rotate clients within
        # that class so one busy terminal cannot monopolize the model queue.
        now = self._clock()
        best_priority = None
        clients = []
        client_positions = {}
        first_index_by_client = {}
        for index, item in enumerate(self._queue):
            entry, client, priority, model = item
            if not self._can_admit(client, priority, model, entry):
                continue
            effective = max(
                0,
                int(priority) - int(max(
                    0.0, now - float(getattr(
                        entry, "_queued_monotonic", now
                    ))
                ) / PRIORITY_AGING_SECONDS),
            )
            if best_priority is None or effective < best_priority:
                best_priority = effective
                clients.clear()
                client_positions.clear()
                first_index_by_client.clear()
            if (effective == best_priority
                    and client not in client_positions):
                client_positions[client] = len(clients)
                clients.append(client)
                first_index_by_client[client] = index
        if best_priority is None:
            return
        cursor = self._fair_cursor.get(best_priority, "")
        start = ((client_positions[cursor] + 1) % len(clients)
                 if cursor in client_positions else 0)
        selected_client = clients[start]
        best_idx = first_index_by_client[selected_client]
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
