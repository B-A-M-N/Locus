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
            recovery_probe_route = None
            recovery_probe_before = None
            recovery_probe_reason_before = ""
            recovery_probe_transition_before = 0.0
            if ticket is not None:
                if getattr(ticket, "_released", False):
                    self._accounting_anomalies += 1
                    return
                if getattr(ticket, "_recovery_probe", False):
                    recovery_probe_route = self._route(model)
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
        # A drain closes admission for queued as well as newly arriving work.
        # The waiters wake on set_draining() and return a typed refusal; a
        # concurrent capacity release must not win the race and reserve a
        # slot for a request that has not reached the provider yet.
        if self._shutdown or self._draining or is_gateway_draining():
            return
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
