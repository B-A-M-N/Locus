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
            # Bind the reservation to its ticket BEFORE any local bookkeeping,
            # so every failure path below can release it exactly once. This is
            # the same single release authority release() uses; binding first
            # means a mid-admission exception can never strand the slot.
            if entry is not None:
                entry._shared_reservation = shared_reservation

        # ----- Transaction boundary -----
        # The shared reservation is now committed. Everything below can raise
        # (local counter bookkeeping, LRU/circuit maintenance, route probe
        # acquisition, ticket finalisation). Snapshot the local state so a
        # failure rolls it all back AND releases the shared slot: an admission
        # that fails must hold NEITHER a shared reservation NOR a local slot,
        # and must leave no partially-applied counter behind.
        canonical = self._model_key(model)
        active_count_before = self._active_count
        prio_before = self._active_by_priority.get(priority)
        inflight_before = self._client_inflight.get(client)
        # Snapshot the WHOLE _client_total dict: _record_client_total() evicts
        # an LRU victim (folding it into the OTHER_CLIENT aggregate) once the
        # dict reaches max_client_history, so restoring only the admitted
        # client's keys would permanently lose the evicted victim's total.
        # Restore snapshots wholesale, never decrement: a level this call did
        # not touch must never be touched back.
        client_total_before = dict(self._client_total)
        active_model_before = self._active_by_model.get(canonical)
        model_limit_before = self._model_limits.get(canonical)
        circuits_before = dict(self._circuits)
        lru_before = list(self._model_lru)
        total_requests_before = self._total_requests
        recent_len_before = len(self._recent_request_times)

        route = None
        probes_before = None

        def _rollback_local_state() -> None:
            self._active_count = active_count_before
            if prio_before is None:
                self._active_by_priority.pop(priority, None)
            else:
                self._active_by_priority[priority] = prio_before
            if inflight_before is None:
                self._client_inflight.pop(client, None)
            else:
                self._client_inflight[client] = inflight_before
            # Wholesale restore (clear+update preserves the defaultdict
            # identity): _record_client_total() may have evicted an LRU
            # victim and folded it into the OTHER_CLIENT aggregate, which a
            # two-key restore would permanently lose.
            self._client_total.clear()
            self._client_total.update(client_total_before)
            if active_model_before is None:
                self._active_by_model.pop(canonical, None)
            else:
                self._active_by_model[canonical] = active_model_before
            if model_limit_before is None:
                self._model_limits.pop(canonical, None)
            else:
                self._model_limits[canonical] = model_limit_before
            # Restore the circuit table and LRU index to their pre-admit
            # shape in case route acquisition or _touch_model created/evicted
            # model state for an admission that never completes.
            self._circuits.clear()
            self._circuits.update(circuits_before)
            self._model_lru.clear()
            for key in lru_before:
                self._model_lru[key] = None
            self._total_requests = total_requests_before
            del self._recent_request_times[recent_len_before:]
            if route is not None and probes_before is not None:
                route.half_open_probes = probes_before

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
            if shared_reservation is not None and entry is None:
                # No ticket to carry it (should not happen); release immediately
                # so the shared slot never leaks.
                self.shared_budget.release(shared_reservation)
            route = self._route(model)
            probes_before = getattr(route, "half_open_probes", None)
            recovery_probe = route.begin_attempt(self._clock())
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
        except Exception as admit_exc:
            # An admission that fails must hold neither the shared reservation
            # nor a local slot. Roll the local counters/state back and release
            # the committed shared reservation exactly once.
            # NOTE: model-state eviction needs no restore: _touch_model ->
            # _evict_model_state only evicts a model that passes
            # _model_state_protected (no live reservation, no active
            # cooldown, no model throttle, no non-CLOSED circuit), so there
            # is no cooldown or recovery state to forget.
            _rollback_local_state()
            if (
                shared_reservation is not None
                and not getattr(shared_reservation, "_released", False)
            ):
                try:
                    self.shared_budget.release(shared_reservation)
                except Exception as release_exc:
                    # Mirror release()'s semantics: the budget sets _released
                    # only after its own counter transaction commits, so a
                    # pre-commit failure is retryable -- keep the ticket's
                    # handle and surface the fault (chained to the admission
                    # fault) instead of swallowing it and stranding the slot.
                    if not getattr(shared_reservation, "_released", False):
                        raise release_exc from admit_exc
                    # Committed despite the wrapper fault: fall through to
                    # clear the handle below, then report the admission fault.
            if (
                shared_reservation is not None
                and getattr(shared_reservation, "_released", False)
                and entry is not None
                and getattr(entry, "_shared_reservation", None)
                is shared_reservation
            ):
                entry._shared_reservation = None
            raise
