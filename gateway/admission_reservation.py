"""Atomic local and gateway-wide admission slot reservation.

When the ``_admit`` rollback's shared-budget release faults BEFORE the
budget commits (``reservation._released`` still False), the slot stays
charged and the ticket handle lives only on the admission ``entry`` --
which becomes unreachable once ``_admit`` raises. This module therefore
keeps such orphans on the controller itself (a reachable owner that
holds NO capacity accounting of its own) so they can be re-released
through the shared budget's own release path: opportunistically at the
start of the next ``_admit``, or explicitly via
``reconcile_shared_reservations``. The budget remains the single owner
of the gateway-wide counters and its ``_released`` exactly-once guard
still holds.
"""
from __future__ import annotations

import threading

from gateway.admission_shared import _SharedReservationDenied


# Guards lazy creation of each controller's stranded-reservation stash.
# (The stash's own lock is never held across a budget call; the budget
# lock ordering is unchanged.)
_STRANDED_STASH_LOCK = threading.Lock()


class AdmissionReservationMixin:
    def _stranded_shared_state(self):
        """Return this controller's (stash list, lock), creating them once.

        The stash holds shared reservations whose rollback release
        faulted pre-commit: still charged on the budget, handle otherwise
        unreachable. It is a reachable owner of the TICKETS only --
        never of capacity accounting, which stays with the budget.
        """
        stash = self.__dict__.get("_stranded_shared_reservations")
        if stash is None:
            with _STRANDED_STASH_LOCK:
                stash = self.__dict__.get("_stranded_shared_reservations")
                if stash is None:
                    stash = []
                    self.__dict__["_stranded_shared_reservations"] = stash
                    self.__dict__["_stranded_shared_lock"] = threading.Lock()
        return stash, self.__dict__["_stranded_shared_lock"]

    @property
    def stranded_shared_reservations(self) -> int:
        """Count of charged-but-unreleased shared reservations with a
        reachable owner (operator-visible; content-free)."""
        stash, lock = self._stranded_shared_state()
        with lock:
            return len(stash)

    def _stash_stranded_shared(self, reservation) -> None:
        """Keep a pre-commit-faulted reservation reachable for reclaim."""
        if reservation is None:
            return
        if getattr(reservation, "_released", False):
            return
        stash, lock = self._stranded_shared_state()
        with lock:
            if not any(tracked is reservation for tracked in stash):
                stash.append(reservation)

    def _drain_stranded_shared(self):
        """Re-release stashed reservations via the budget's own release.

        Returns ``(reclaimed, still_pending)``. A reservation the budget
        reports ``_released`` (committed despite a wrapper fault) is
        dropped WITHOUT another release call, so the exactly-once guard
        holds and no anomaly is recorded. Failures stay stashed (still
        reachable, still observable via
        ``stranded_shared_reservations``); the original admission fault
        already surfaced to its caller, so this best-effort drain never
        raises.
        """
        stash, lock = self._stranded_shared_state()
        with lock:
            pending = list(stash)
            del stash[:]
        if self.shared_budget is None:
            with lock:
                stash.extend(pending)
            return 0, len(pending)
        reclaimed = 0
        still_pending = []
        for reservation in pending:
            if getattr(reservation, "_released", False):
                # Committed despite the wrapper fault: already reclaimed.
                reclaimed += 1
                continue
            try:
                self.shared_budget.release(reservation)
            except Exception:
                if getattr(reservation, "_released", False):
                    # Post-commit wrapper fault: the budget committed the
                    # release exactly once; dropping is correct.
                    reclaimed += 1
                else:
                    still_pending.append(reservation)
            else:
                reclaimed += 1
        if still_pending:
            with lock:
                for reservation in still_pending:
                    if not any(tracked is reservation for tracked in stash):
                        stash.append(reservation)
        return reclaimed, len(still_pending)

    def reconcile_shared_reservations(self):
        """Explicitly reclaim stranded shared slots through the budget.

        Returns ``{"reclaimed": n, "remaining": m}``. Never raises:
        unreclaimable reservations stay stashed (reachable) and counted
        in ``remaining`` / ``stranded_shared_reservations``.
        """
        reclaimed, remaining = self._drain_stranded_shared()
        return {"reclaimed": reclaimed, "remaining": remaining}

    def _admit(self, client: str, priority: int, model: str = "", entry=None):
        # Reclaim any previously stranded shared slot BEFORE reserving:
        # a faulted rollback's orphan is retried through the budget's
        # own release path here (best-effort; failures stay stashed and
        # observable), so freed capacity is visible to this admission.
        # No-op when nothing is stranded.
        if self.shared_budget is not None:
            self._drain_stranded_shared()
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
                is_background=(priority >= 2),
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
        # Checkpoint the statistics owner as a whole: recording may evict an
        # LRU victim and fold it into OTHER_CLIENT, so a key-local rollback
        # would permanently lose the evicted total.
        client_total_before = self._client_totals.checkpoint()
        active_model_before = self._active_by_model.get(canonical)
        model_limit_before = self._model_limits.get(canonical)
        model_floor_since_before = self._model_limit_at_floor_since.get(canonical)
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
            self._client_totals.restore(client_total_before)
            if active_model_before is None:
                self._active_by_model.pop(canonical, None)
            else:
                self._active_by_model[canonical] = active_model_before
            if model_limit_before is None:
                self._model_limits.pop(canonical, None)
            else:
                self._model_limits[canonical] = model_limit_before
            if model_floor_since_before is None:
                self._model_limit_at_floor_since.pop(canonical, None)
            else:
                self._model_limit_at_floor_since[canonical] = model_floor_since_before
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
            target_k = getattr(entry, "_budget_target_key", None) if entry is not None else None
            target_ep = getattr(entry, "_budget_endpoint", None) if entry is not None else None
            target_prov = getattr(entry, "_budget_provider", None) if entry is not None else None
            target_acc = getattr(entry, "_budget_account", None) if entry is not None else None
            route = self._route(
                model,
                target_key=target_k,
                endpoint=target_ep,
                provider=target_prov,
                account=target_acc,
            )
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
                        # The slot is still charged, but the ticket handle
                        # lives only on `entry`, which becomes unreachable
                        # once this raises. Stash it on the controller so it
                        # stays reachable and reclaimable through the
                        # budget's own release path (next _admit drain or
                        # reconcile_shared_reservations) -- no second state
                        # owner, no parallel accounting.
                        self._stash_stranded_shared(shared_reservation)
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
        self._record_queue_outcome(model, "admitted", entry)
