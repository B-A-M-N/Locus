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

