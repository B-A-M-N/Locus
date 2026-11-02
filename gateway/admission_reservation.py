"""Atomic local and gateway-wide admission slot reservation."""
from __future__ import annotations

from gateway.admission_shared import _SharedReservationDenied


class AdmissionReservationMixin:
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
        # Snapshot pre-call local state BEFORE mutating: if the bookkeeping
        # below fails, admission must unwind to exactly this state. A shared
        # slot committed above has no ticket owner yet, so only this handler
        # can return it; restoring snapshots (rather than decrementing)
        # guarantees a level never touched by this call is never touched
        # back, and a level touched once is restored once.
        active_count_before = self._active_count
        priority_existed = priority in self._active_by_priority
        priority_before = self._active_by_priority.get(priority)
        client_existed = client in self._client_inflight
        client_before = self._client_inflight.get(client)
        canonical = self._model_key(model)
        model_existed = canonical in self._active_by_model
        model_before = self._active_by_model.get(canonical)
        limits_existed = canonical in self._model_limits
        limits_before = self._model_limits.get(canonical)
        model_lru_before = list(self._model_lru)
        client_total_before = dict(self._client_total)
        try:
            self._active_count += 1
            self._active_by_priority[priority] += 1
            self._client_inflight[client] += 1
            self._record_client_total(client)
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
        except Exception:
            # The shared slot is committed but bound to no ticket, and the
            # local counters are partially applied: neither layer has a
            # release owner. Restore the snapshots, return the shared slot
            # through its own release path exactly once, and let the fault
            # propagate. The ticket never owned the reservation (binding is
            # below), so no release can later double-free it.
            self._active_count = active_count_before
            if priority_existed:
                self._active_by_priority[priority] = priority_before
            else:
                self._active_by_priority.pop(priority, None)
            if client_existed:
                self._client_inflight[client] = client_before
            else:
                self._client_inflight.pop(client, None)
            if model_existed:
                self._active_by_model[canonical] = model_before
            else:
                self._active_by_model.pop(canonical, None)
            if limits_existed:
                self._model_limits[canonical] = limits_before
            else:
                self._model_limits.pop(canonical, None)
            self._model_lru.clear()
            for key in model_lru_before:
                self._model_lru[key] = None
            self._client_total.clear()
            self._client_total.update(client_total_before)
            if shared_reservation is not None:
                if (
                    entry is not None
                    and getattr(entry, "_shared_reservation", None)
                    is shared_reservation
                ):
                    entry._shared_reservation = None
                self.shared_budget.release(shared_reservation)
            raise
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

