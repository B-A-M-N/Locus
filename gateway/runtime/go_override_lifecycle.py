"""The ONE transactional owner of Go target-override publication.

This module exists because the override transaction used to live as
closures inside ``start_operator_control``: the set path, the clear
path, the TTL sweeper, the timers, the durable persistence and the
rollback all captured the same mutable handler/runtime state, so no
part of the transaction could be tested -- or reasoned about -- in
isolation, and the transaction's stages were only implicit in the
order of closure statements.

The lifecycle owns the transaction EXPLICITLY. Every override
mutation passes through states:

  PREPARED            intent validated; the previous committed value
                      (Python entry AND durable record) is retained and
                      remains authoritative until COMMITTED
  PUBLISHING          the sidecar operation has been issued
  COMMITTED           the sidecar's new policy revision is verified;
                      the new override is authoritative everywhere
  ABORTED             definitive rejection before commit; the previous
                      committed value is restored
  RECONCILE_REQUIRED  the commit outcome is AMBIGUOUS (an uncertain
                      transport failure after the operation was
                      issued): the intent stays durable and the
                      pending transaction is reported, because an
                      uncertain sidecar response is NOT proof that
                      publication failed -- a CAS operation may have
                      committed before its acknowledgment was lost

Ownership boundaries, unchanged from the pre-extraction contract:

- the RUNTIME owns the in-memory override record
  (``runtime._go_target_overrides``); this module is its only writer
  for operator transactions, under the caller's publication lock;
- ``gateway.runtime.capacity_overrides`` owns the durable record file;
- the admission controller owns the Python override entries, including
  their snapshot/restore (the F02 rollback primitives);
- the Go sidecar is the physical authority; the Python controller is
  validation and projection only.
"""
from __future__ import annotations

import threading
import time
from typing import Any, Callable, Dict

from gateway.control.server import ControlError
from gateway.runtime.capacity_authority import (
    CapacityAuthorityError, UncertainCapacityAuthorityError,
)
from gateway.runtime.capacity_overrides import (
    load_operator_overrides,
    operator_override_store_configured,
    persist_operator_overrides,
)
from gateway.runtime.composition import publish_go_policy_for_generation
from gateway.runtime.operator_control import (
    _authority_client,
    _canonical_target_id,
    _operator_authority_client,
    _spawn_daemon_timer,
)

__all__ = ["GoOverrideLifecycle", "PREPARED", "PUBLISHING", "COMMITTED",
           "ABORTED", "RECONCILE_REQUIRED"]

#: Transaction states.
PREPARED = "prepared"
PUBLISHING = "publishing"
COMMITTED = "committed"
ABORTED = "aborted"
RECONCILE_REQUIRED = "reconcile_required"

_TERMINAL = (COMMITTED, ABORTED)


class GoOverrideLifecycle:
    """One owner for set/clear/expire/reconcile of Go target overrides."""

    def __init__(self, handler: Any, *, check_generation: Callable,
                 target_controller: Callable, durable_audit: Callable,
                 active_generation: Callable,
                 publication_lock: threading.RLock, runtime: Any = None):
        self._handler = handler
        # The operator server injects its serving runtime. Direct fixtures
        # without that composition boundary retain handler fallback.
        self._runtime = runtime
        self._check_generation = check_generation
        self._target_controller = target_controller
        self._durable_audit = durable_audit
        self._active_generation = active_generation
        self._lock = publication_lock
        self._timers: Dict[str, Any] = {}
        self._transactions: Dict[str, dict] = {}

    # -- record access (the runtime owns the dict; only this writes) ------

    def record(self) -> dict:
        """The runtime's operator override record, creating it if absent."""
        runtime = self._runtime or getattr(self._handler, "runtime", None)
        record = getattr(runtime, "_go_target_overrides", None)
        if not isinstance(record, dict):
            record = {}
            if runtime is None:
                return record
            try:
                runtime._go_target_overrides = record
            except Exception:
                pass
        return record

    def snapshot(self) -> dict:
        """A read-only view: the committed record plus pending transactions."""
        with self._lock:
            return {
                "overrides": {k: dict(v) if isinstance(v, dict) else v
                              for k, v in self.record().items()},
                "pending": {k: dict(v) for k, v in self._transactions.items()
                            if v.get("state") not in _TERMINAL},
            }

    # -- timers -------------------------------------------------------------

    def cancel_timer(self, target_id: str) -> None:
        timer = self._timers.pop(str(target_id), None)
        if timer is not None:
            try:
                timer.cancel()
            except Exception:
                pass

    def _schedule_expiry_locked(self, target_id: str, delay: float) -> None:
        self.cancel_timer(target_id)
        self._timers[str(target_id)] = _spawn_daemon_timer(
            delay, self.expire, (str(target_id),))

    # -- transactions ---------------------------------------------------------

    def _go_required(self) -> bool:
        from gateway.runtime.capacity_authority import go_mode_required
        return go_mode_required()

    def _publish_locked(self, merged: dict):
        """Publish a merged override record to the sidecar.

        Callers hold the publication lock. Publish-then-commit: the
        runtime record and receipt update only after the sidecar
        CAS-activates the new policy revision.

        The override INTENT is persisted before publication, so a
        restart can reconcile the recorded intent with the caps the
        sidecar enforces. A CONFIGURED store makes a failed persistence
        fail closed; an UNCONFIGURED store means the override stays
        process-local and the receipt says so.

        Failure handling is the transaction contract:

        - a DEFINITIVE sidecar rejection (CapacityAuthorityError)
          restores the durable record that was on disk BEFORE the
          transaction, and names a failed restore in the error (a
          failed rollback must not pass silently);
        - an UNCERTAIN outcome (any other failure after the operation
          was issued) must NOT be rolled back: the sidecar may have
          committed before its acknowledgment was lost. The durable
          intent is left in place and the transaction is marked
          RECONCILE_REQUIRED for the install-time reconciliation.
        """
        runtime = self._runtime or getattr(self._handler, "runtime", None)
        generation_obj = getattr(runtime, "generation", None)
        if generation_obj is None:
            raise ControlError("unavailable", "runtime generation is unavailable")
        store_configured = False
        previous_persisted: dict = {}
        durable_intent = False
        try:
            store_configured = bool(operator_override_store_configured())
        except Exception:
            store_configured = False
        if store_configured:
            # The record on disk BEFORE this transaction: the state a
            # definitive failure must restore, for the sidecar may have
            # already rejected the merged intent we are about to write.
            previous_persisted = dict(load_operator_overrides())
            if not persist_operator_overrides(merged):
                raise ControlError(
                    "override_not_durable",
                    "the operator override intent could not be persisted; "
                    "the capacity override was not applied")
            durable_intent = True
        try:
            publication_kwargs = {
                "target_overrides": merged,
                "client": _authority_client(self._handler, runtime=runtime),
                "operator_client": _operator_authority_client(
                    self._handler, runtime=runtime),
            }
            adaptive_caps = getattr(runtime, "_go_adaptive_target_caps", {})
            if adaptive_caps:
                publication_kwargs["adaptive_target_caps"] = adaptive_caps
            receipt = publish_go_policy_for_generation(
                generation_obj.config, generation_obj.generation,
                **publication_kwargs)
        except UncertainCapacityAuthorityError as exc:
            # UNCERTAIN, not failed: the operation may have committed.
            # Rollback here would destroy an override the sidecar may be
            # enforcing. Keep the durable intent; report the ambiguity.
            raise ControlError(
                "override_reconcile_required",
                "the sidecar publication outcome is uncertain (%s); the "
                "override intent remains persisted and must be reconciled "
                "before it is reported as applied or rejected" % exc) from exc
        except CapacityAuthorityError as exc:
            error = ControlError(exc.code, str(exc))
            if store_configured:
                # Restore the durable record: the persisted intent named
                # a cap the sidecar did NOT apply, and a restart would
                # otherwise republish the rejected intent. The restored
                # record is the one that was in force before this
                # transaction. If even the restore fails, say so: a
                # failed rollback must not pass silently.
                if not persist_operator_overrides(previous_persisted):
                    error = ControlError(
                        exc.code,
                        "%s (the previous durable override record could "
                        "not be restored; reconcile before restart)" % str(exc))
            raise error from exc
        record = self.record()
        record.clear()
        record.update(merged)
        if runtime is not None:
            try:
                runtime._go_policy_receipt = receipt
            except Exception:
                pass
        # The receipt names whether the override intent is DURABLE.
        # A process-local override is applied and enforced, but a
        # restart will drop it: the operator must see that.
        try:
            receipt["override_intent_durable"] = bool(durable_intent)
        except Exception:
            pass
        return receipt

    def _mark(self, txn_key: str, state: str, **detail) -> None:
        entry = self._transactions.setdefault(str(txn_key), {})
        entry.update({"state": state, "updated_at": time.time()})
        entry.update(detail)

    def _forget(self, txn_key: str) -> None:
        self._transactions.pop(str(txn_key), None)

    # -- set ------------------------------------------------------------------

    def set_override(self, target_key: str, model: str, limit: int,
                     ttl_seconds: float, reason: str,
                     expected_generation) -> dict:
        with self._lock:
            generation = self._check_generation(expected_generation)
            controller = self._target_controller(target_key)
            intent_detail = {
                "operation": "set_override", "generation": generation,
                "limit": int(limit), "ttl_seconds": float(ttl_seconds),
                "reason": str(reason or "")[:256],
            }
            if not self._durable_audit(
                    "capacity_override", target_key, intent_detail,
                    phase="intent"):
                raise ControlError(
                    "audit_unavailable",
                    "durable intent was not recorded; capacity state was not changed")
            # PREPARED: snapshot what this set may REPLACE, BEFORE the
            # set. The rollback of a failed publication must reinstate
            # the previous committed value, not clear the target.
            previous_python = None
            try:
                previous_python = (
                    controller.target_capacity_override_snapshot(target_key))
            except Exception:
                previous_python = None
            self._mark(target_key, PREPARED, operation="set_override",
                       generation=generation,
                       replaces=previous_python is not None)
            try:
                result = controller.set_target_capacity_override(
                    target_key, model, limit, ttl_seconds, reason)
            except ValueError as exc:
                self._mark(target_key, ABORTED, reason="validation")
                self._durable_audit(
                    "capacity_override", target_key,
                    {**intent_detail, "outcomes": {"target": "rejected"}},
                    phase="outcome")
                raise ControlError("bad_request", str(exc)) from exc
            go_policy = None
            if self._go_required():
                # Python validation first (registration, unique scope
                # ownership, ceiling, TTL shape, reason); the sidecar
                # then enforces the same physical limit. A sidecar
                # failure rolls the Python entry back: never
                # half-applied, never enforced-but-invisible.
                try:
                    target_id = _canonical_target_id(target_key)
                except ValueError as exc:
                    controller.clear_target_capacity_override(
                        target_key, "go override key rejected")
                    self._mark(target_key, ABORTED, reason="bad_key")
                    self._durable_audit(
                        "capacity_override", target_key,
                        {**intent_detail,
                         "outcomes": {"target": "rejected",
                                      "go_target": "bad_key"}},
                        phase="outcome")
                    raise ControlError("bad_request", str(exc)) from exc
                try:
                    issued_at = time.time()
                except Exception as exc:
                    controller.clear_target_capacity_override(
                        target_key, "go override clock unavailable")
                    self._mark(target_key, ABORTED, reason="clock")
                    raise ControlError(
                        "unavailable",
                        "operator clock unavailable; capacity state was not changed"
                    ) from exc
                entry = {
                    "limit": int(result.get("limit", limit) or 0),
                    "expires_at": issued_at + float(
                        result.get("expires_in_seconds", ttl_seconds) or 0.0),
                    "target_key": str(result.get("target_key", target_key) or ""),
                    "model": str(result.get("model", model) or ""),
                    "reason": str(result.get("reason", reason) or "")[:256],
                }
                merged = dict(self.record())
                merged[target_id] = entry
                self._mark(target_key, PUBLISHING, target_id=target_id,
                           limit=entry["limit"])
                try:
                    receipt = self._publish_locked(merged)
                except ControlError as exc:
                    if exc.code == "override_reconcile_required":
                        # UNCERTAIN: reinstate neither side. The Python
                        # entry stays (validation/projection only in Go
                        # mode); the durable intent stays for
                        # reconciliation. Fail closed with the ambiguity
                        # named; the pending transaction is reported.
                        self._mark(target_key, RECONCILE_REQUIRED,
                                   target_id=target_id,
                                   limit=entry["limit"], error=exc.code)
                        raise
                    if previous_python is not None:
                        controller.restore_target_capacity_override(
                            target_key, previous_python)
                    else:
                        controller.clear_target_capacity_override(
                            target_key, "go policy publication failed")
                    self._mark(target_key, ABORTED, reason=exc.code)
                    self._durable_audit(
                        "capacity_override", target_key,
                        {**intent_detail,
                         "outcomes": {"target": "rolled_back",
                                      "go_target": exc.code}},
                        phase="outcome")
                    raise
                self._mark(target_key, COMMITTED, target_id=target_id,
                           policy_revision=receipt.get("policy_revision"))
                self._forget(target_key)
                self._schedule_expiry_locked(
                    target_id, float(result.get("expires_in_seconds",
                                                ttl_seconds) or 0.0))
                go_policy = {
                    "policy_revision": receipt.get("policy_revision"),
                    "fingerprint": receipt.get("fingerprint"),
                }
            result["runtime_generation"] = generation
            result["go_policy"] = go_policy
            result["audit_persisted"] = self._durable_audit(
                "capacity_override", target_key, {
                    **intent_detail, "outcomes": {
                        "target": True,
                        **({"go_policy_revision":
                            go_policy["policy_revision"]}
                           if go_policy else {})},
                }, phase="outcome")
            result["audit_intent_persisted"] = True
            return result

    # -- clear ------------------------------------------------------------------

    def clear_override(self, target_key: str, reason: str,
                       expected_generation) -> dict:
        with self._lock:
            self._check_generation(expected_generation)
            controller = self._target_controller(target_key)
            generation = self._active_generation()
            intent_detail = {
                "operation": "clear_override", "generation": generation,
                "reason": str(reason or "")[:256],
            }
            if not self._durable_audit(
                    "capacity_override_clear", target_key, intent_detail,
                    phase="intent"):
                raise ControlError(
                    "audit_unavailable",
                    "durable intent was not recorded; capacity state was not changed")
            self._mark(target_key, PREPARED, operation="clear_override",
                       generation=generation)
            go_policy = None
            if self._go_required():
                # Sidecar first: nothing to validate on clear, and a
                # failed publish leaves the Python entry (and its
                # enforcement) untouched instead of cleared-but-enforced.
                try:
                    target_id = _canonical_target_id(target_key)
                except ValueError:
                    target_id = None
                if target_id is not None and target_id in self.record():
                    merged = {key: value
                              for key, value in self.record().items()
                              if key != target_id}
                    self._mark(target_key, PUBLISHING, target_id=target_id)
                    try:
                        receipt = self._publish_locked(merged)
                    except ControlError as exc:
                        if exc.code == "override_reconcile_required":
                            # UNCERTAIN: the pruned intent stays durable
                            # and the live entry stays enforced; a
                            # reconcile must settle which is true.
                            self._mark(target_key, RECONCILE_REQUIRED,
                                       target_id=target_id, error=exc.code)
                            raise
                        # Definitive failure: the durable record was
                        # restored by _publish_locked; the Python entry
                        # was never cleared.
                        self._mark(target_key, ABORTED, reason=exc.code)
                        self._durable_audit(
                            "capacity_override_clear", target_key,
                            {**intent_detail,
                             "outcomes": {"target": "retained",
                                          "go_target": exc.code}},
                            phase="outcome")
                        raise
                    self._mark(target_key, COMMITTED,
                               target_id=target_id)
                    self._forget(target_key)
                    self.cancel_timer(target_id)
                    go_policy = {
                        "policy_revision": receipt.get("policy_revision"),
                        "fingerprint": receipt.get("fingerprint"),
                    }
            result = controller.clear_target_capacity_override(
                target_key, reason)
            result["runtime_generation"] = generation
            result["go_policy"] = go_policy
            result["audit_persisted"] = self._durable_audit(
                "capacity_override_clear", target_key, {
                    **intent_detail, "outcomes": {"target": True},
                }, phase="outcome")
            result["audit_intent_persisted"] = True
            return result

    # -- TTL sweeper --------------------------------------------------------------

    def expire(self, target_id: str) -> None:
        """TTL sweeper: remove an expired cap via the policy transaction.

        Background best-effort under the publication lock. Failures
        keep the (expired but still enforced, i.e. conservative) entry
        in the record and on disk, so a restart reconciles it rather
        than silently dropping an enforced cap.
        """
        with self._lock:
            now = time.time()
            try:
                record = dict(self.record())
            except Exception:
                return
            entry = record.get(str(target_id))
            if not isinstance(entry, dict):
                self.cancel_timer(target_id)
                return
            try:
                if float(entry.get("expires_at", 0.0)) > now:
                    return
            except (TypeError, ValueError):
                return
            merged = {key: value for key, value in record.items()
                      if key != target_id}
            try:
                receipt = self._publish_locked(merged)
            except Exception:
                return
            self.cancel_timer(target_id)
            self._durable_audit(
                "capacity_override",
                str(entry.get("target_key") or target_id),
                {"operation": "expire_override",
                 "generation": self._active_generation(),
                 "limit": entry.get("limit"),
                 "outcomes": {
                     "target": "expired",
                     "go_policy_revision": receipt.get("policy_revision")}},
                phase="outcome")

    # -- reconciliation ------------------------------------------------------------

    def reconcile_pending(self) -> dict:
        """Retire ambiguous transactions after a VERIFIED publication.

        The install-time publication reconciles the durable intent
        against the caps the authority enforces and verifies its
        readback; once that has committed, an ambiguous override
        transaction is settled -- the record describes what is
        enforced. This NEVER claims an outcome the sidecar has not
        verified: it only retires the pending marker after a verified
        commit.
        """
        with self._lock:
            settled = {}
            for target_id, entry in list(self._transactions.items()):
                if entry.get("state") == RECONCILE_REQUIRED:
                    self._transactions.pop(target_id, None)
                    settled[target_id] = entry
            return {"reconciled": settled}
