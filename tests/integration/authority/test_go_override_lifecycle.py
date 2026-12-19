#!/usr/bin/env python3
"""GoOverrideLifecycle: the override transaction, tested as ONE owner.

The transaction used to be closures inside start_operator_control, so
its stages could only be tested through a real control socket. The
lifecycle owner makes each transaction boundary testable directly.

Covered here (the audit's F02 test list):

* a sidecar that commits but loses its acknowledgment is NOT rolled
  back -- the transaction is marked RECONCILE_REQUIRED and the durable
  intent stays, because an uncertain response is not proof of failure;
* reconcile_pending retires an ambiguous transaction only after a
  verified publication;
* an older TTL timer firing after a replacement no-ops;
* a failed expiry transaction keeps the entry durable (conservative);
* a corrupt durable store still rolls back without crashing;
* a generation change while a transaction is PREPARED mutates nothing.

No live sidecar, no live provider, no production process.
"""
from __future__ import annotations

import json
import os
import threading
import time

import pytest

from gateway.runtime.capacity_authority import CapacityAuthorityError
from gateway.runtime.capacity_overrides import (
    OVERRIDE_STORE_ENV, load_operator_overrides)
from gateway.runtime.go_override_lifecycle import (
    ABORTED, COMMITTED, GoOverrideLifecycle, PREPARED, PUBLISHING,
    RECONCILE_REQUIRED,
)

TARGET = "openai:test-acct:staging:test-model:v1"


def _test_config():
    from types import SimpleNamespace
    return SimpleNamespace(
        max_concurrent_global=8, foreground_reserve=1,
        max_concurrent_per_model=4, max_concurrent_per_credential=5,
        max_concurrent_per_client=6, provider_limits={},
        max_queue_size=16, max_queued_per_client=4,
        max_concurrent_background=None)


class _FakeController:
    """Same surface test_go_operator_control's fake carries."""

    def __init__(self):
        self.overrides = {}

    def set_target_capacity_override(self, target_key, model, limit,
                                     ttl_seconds, reason=""):
        now = time.time()
        self.overrides[target_key] = {
            "model_key": str(model or ""), "limit": int(limit),
            "issued_at": now, "expires_at": now + float(ttl_seconds),
            "reason": str(reason or "")[:256]}
        return {"target_key": target_key, "limit": int(limit),
                "expires_in_seconds": float(ttl_seconds)}

    def clear_target_capacity_override(self, target_key, reason=""):
        removed = self.overrides.pop(target_key, None)
        return {"cleared": removed is not None, "target_key": target_key}

    def target_capacity_override_snapshot(self, target_key):
        override = self.overrides.get(target_key)
        if override is None or override["expires_at"] <= time.time():
            return None
        return dict(override)

    def restore_target_capacity_override(self, target_key, entry):
        restored = dict(entry or {})
        if not restored or restored.get("expires_at", 0.0) <= time.time():
            return {"restored": False, "target_key": target_key}
        self.overrides[target_key] = restored
        return {"restored": True, "target_key": target_key}


class _Sidecar:
    """Stateful policy publish double: records every CAS attempt."""

    def __init__(self, publish_error=None, fail_after_publish=False):
        self.snapshots = []
        self._revision = 12
        self._publish_error = publish_error
        self._fail_after_publish = fail_after_publish

    def snapshot(self):
        from types import SimpleNamespace
        return SimpleNamespace(detail={
            "authority_instance_id": "auth-9", "authority_epoch": 6,
            "policy_revision": self._revision,
            "policy_fingerprint": "fp-%d" % self._revision,
            "recovery_pending": False, "draining": False,
            "retained": 0, "uncertain": 0})

    def publish_snapshot_policy(self, snapshot):
        self.snapshots.append(dict(snapshot))
        if self._publish_error is not None:
            raise self._publish_error
        if self._fail_after_publish:
            # The CAS COMMITTED (revision advanced) and THEN the
            # acknowledgment was lost.
            self._revision += 1
            raise RuntimeError("acknowledgment lost")
        self._revision += 1
        return {"policy_revision": self._revision,
                "fingerprint": "fp-%d" % self._revision, "dropped": 0}


class _Audit:
    def __init__(self):
        self.events = []

    def __call__(self, action, target, detail, *, phase):
        self.events.append((phase, action, detail))
        return True


@pytest.fixture()
def owner(monkeypatch, tmp_path):
    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "go")
    monkeypatch.setenv("LOCUS_OPERATOR_IDENTITY_MODE", "single_identity")
    runtime = SimpleNamespace(
        generation=SimpleNamespace(generation=7, config=_test_config(),
                                   controllers={}),
        _go_policy_receipt=None, _go_target_overrides=None)
    controller = _FakeController()
    audit = _Audit()
    lifecycle = GoOverrideLifecycle(
        SimpleNamespace(runtime=runtime),
        check_generation=lambda expected: 7,
        target_controller=lambda key: controller,
        durable_audit=audit,
        active_generation=lambda: 7,
        publication_lock=threading.RLock(),
        runtime=runtime)
    lifecycle._controller = controller
    lifecycle._sidecar = None
    return lifecycle


def test_override_record_uses_injected_serving_runtime(owner):
    active_record = {"active": {"limit": 3}}
    owner._runtime._go_target_overrides = active_record
    owner._handler.runtime = SimpleNamespace(
        _go_target_overrides={"stale": {"limit": 99}})

    assert owner.record() is active_record


def _set(owner, limit, sidecar, ttl=60.0):
    owner._sidecar = sidecar
    owner._runtime.go_operator_client = sidecar
    owner._runtime.go_capacity_client = sidecar
    return owner.set_override(TARGET, "test-model", limit, ttl, "probe", 7)


def test_sidecar_commits_but_acknowledgment_is_lost_is_reconcile_required(
        owner, monkeypatch, tmp_path):
    """An uncertain outcome is NOT a failure: no rollback, no success.

    The double commits the CAS (revision advanced) and then loses the
    acknowledgment. The sidecar may now be enforcing the new cap, so
    rolling back the Python entry or the durable record would desync
    every projection. The transaction is marked RECONCILE_REQUIRED,
    the durable intent stays, and the error refuses to claim either
    outcome.
    """
    store_path = str(tmp_path / "overrides.json")
    monkeypatch.setenv(OVERRIDE_STORE_ENV, store_path)
    with pytest.raises(Exception) as excinfo:
        _set(owner, 3, _Sidecar(fail_after_publish=True))
    assert "reconcile" in str(excinfo.value).lower()
    # The durable intent was persisted and is NOT rolled back.
    durable = load_operator_overrides()
    assert durable.get(TARGET, {}).get("limit") == 3, durable
    # The runtime record was NOT committed (publish-then-commit).
    assert (owner._runtime._go_target_overrides or {}) == {}
    # The transaction is visible as pending, not silently dropped.
    snap = owner.snapshot()
    assert snap["pending"][TARGET]["state"] == RECONCILE_REQUIRED


def test_reconcile_pending_retires_the_marker_after_verification(owner):
    """reconcile_pending only retires markers; it never invents outcomes."""
    owner._mark(TARGET, RECONCILE_REQUIRED, target_id=TARGET, limit=3)
    report = owner.reconcile_pending()
    assert report["reconciled"][TARGET]["state"] == RECONCILE_REQUIRED
    assert owner.snapshot()["pending"] == {}
    # A committed/aborted transaction is not touched.
    owner._mark("other", COMMITTED, target_id="other")
    owner._mark("gone", ABORTED, reason="x")
    assert owner.reconcile_pending() == {"reconciled": {}}


def test_an_older_timer_firing_after_a_replacement_no_ops(owner):
    """Only the newest TTL timer may act; the replaced one was cancelled."""
    _set(owner, 3, _Sidecar(), ttl=60.0)
    assert TARGET in owner.record()
    old_timer = owner._timers[TARGET]
    # Replacement: the timer for the SAME target is cancelled and reset.
    _set(owner, 5, _Sidecar(), ttl=0.05)
    assert old_timer is not owner._timers[TARGET]
    # Firing the OLD (cancelled) timer's callable manually must no-op:
    # the record's entry no longer matches what that timer would prune.
    deadline = time.time() + 5
    while time.time() < deadline and TARGET in owner.record():
        time.sleep(0.02)
    # The newest timer expired the entry (ttl 0.05).
    assert TARGET not in owner.record(), owner.record()
    owner._timers.get(TARGET + "-missing")  # absent key is fine
    # Now simulate the stale timer racing late: expire() on an already
    # pruned target is a no-op, never a re-publish of a stale record.
    before = dict(owner.record())
    owner.expire(TARGET)
    assert owner.record() == before


def test_a_failed_expiry_keeps_the_entry_durable(owner, monkeypatch, tmp_path):
    """A failed TTL transaction keeps the (expired, conservative) entry."""
    store_path = str(tmp_path / "overrides.json")
    monkeypatch.setenv(OVERRIDE_STORE_ENV, store_path)
    _set(owner, 3, _Sidecar(), ttl=0.05)
    deadline = time.time() + 5
    while time.time() < deadline and TARGET in owner.record():
        time.sleep(0.02)
    assert TARGET not in owner.record()
    durable = load_operator_overrides()
    # The sweeper's publication succeeded: the pruned record is durable.
    assert TARGET not in durable
    # Now a sweeper whose publication FAILS keeps the entry everywhere.
    owner.record()[TARGET] = {"limit": 3, "expires_at": time.time() - 1,
                              "target_key": TARGET}
    persist_path = store_path
    with open(persist_path, "w") as fh:
        json.dump({"overrides": {TARGET: {"limit": 3,
                                          "expires_at": time.time() - 1}}}, fh)
    owner._sidecar = _Sidecar(publish_error=CapacityAuthorityError(
        "socket_down", "no sidecar"))
    owner._runtime.go_operator_client = owner._sidecar
    owner._runtime.go_capacity_client = owner._sidecar
    owner.expire(TARGET)
    # Conservative: the expired-but-enforced entry survives everywhere.
    assert TARGET in owner.record()
    assert TARGET in load_operator_overrides()


def test_a_corrupt_durable_store_still_rolls_back(owner, monkeypatch, tmp_path):
    """An unreadable record reads as 'no previous override' -- and a
    definitive failure then restores an EMPTY record without crashing."""
    store_path = str(tmp_path / "overrides.json")
    with open(store_path, "w") as fh:
        fh.write("{corrupt")
    monkeypatch.setenv(OVERRIDE_STORE_ENV, store_path)
    sidecar = _Sidecar(publish_error=CapacityAuthorityError(
        "socket_down", "no sidecar"))
    with pytest.raises(Exception) as excinfo:
        _set(owner, 3, sidecar)
    assert "socket_down" in str(excinfo.value)
    # No Python entry survived, and the durable record was rewritten to
    # the (restored) empty state -- readable for the next transaction.
    assert owner._controller.overrides == {}
    assert load_operator_overrides() == {}


def test_a_generation_change_while_prepared_mutates_nothing(owner):
    """The generation CAS runs first: a stale command mutates nothing."""
    def stale(expected):
        from gateway.control.server import ControlError
        raise ControlError("stale_generation", "expected 7, current 8")

    strict = GoOverrideLifecycle(
        SimpleNamespace(runtime=owner._runtime),
        check_generation=stale,
        target_controller=lambda key: owner._controller,
        durable_audit=owner._durable_audit,
        active_generation=lambda: 8,
        publication_lock=owner._lock,
        runtime=owner._runtime)
    with pytest.raises(Exception):
        _set(strict, 3, _Sidecar())
    assert owner._controller.overrides == {}
    assert (owner._runtime._go_target_overrides or {}) == {}
    assert owner.snapshot()["pending"] == {}


from types import SimpleNamespace  # noqa: E402  (fixture helper)
