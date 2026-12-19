"""The broker startup lock must be mandatory and its regression must bite.

A real ``flock`` held by ANOTHER PROCESS must refuse ``OperatorBroker.start()``
before anything at the socket path is bound, replaced, or removed.  The
negative control restores the original fail-open behavior and proves the
held-lock acceptance condition catches it.
"""
from __future__ import annotations

import os
import subprocess
import sys
import time

import pytest

from gateway.runtime import operator_broker as broker_mod


class _FakeAuthority:
    def snapshot(self):
        return type("S", (), {"detail": {
            "authority_instance_id": "inst-1",
            "authority_epoch": 3,
            "policy_revision": 1,
            "policy_fingerprint": "fp"}})()

    def publish_snapshot_policy(self, snapshot):
        return {"policy_revision": 1}

    def prepare_policy(self, snapshot):
        return {"policy_revision": 1, "valid": True}

    def activate_policy(self, snapshot, expected):
        return {"policy_revision": 2}

    def set_drain(self, draining):
        return {"draining": bool(draining)}


_HOLDER_SOURCE = (
    "import fcntl, os, sys, time\n"
    "lock_path = sys.argv[1]\n"
    "ready_path = sys.argv[2]\n"
    "fd = os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o600)\n"
    "fcntl.flock(fd, fcntl.LOCK_EX)\n"
    "open(ready_path, 'w').write('ready')\n"
    "time.sleep(300)\n"
)


def _start_lock_holder(lock_path: str, ready_path: str) -> subprocess.Popen:
    """A REAL other process holding a REAL ``flock`` on the lock file."""
    holder = subprocess.Popen(
        [sys.executable, "-c", _HOLDER_SOURCE, lock_path, ready_path])
    deadline = time.time() + 5.0
    while time.time() < deadline and not os.path.exists(ready_path):
        time.sleep(0.02)
    assert os.path.exists(ready_path), "the lock holder never started"
    return holder


def _startup_outcome(broker):
    """The regression's acceptance condition, as a measurable outcome.

    Returns ``(refused, path_touched)``:

    * ``refused`` -- startup rejected the unavailable startup lock;
    * ``path_touched`` -- something was bound or left at the socket path.

    The regression's requirement is ``refused and not path_touched``.  The
    negative control evaluates the SAME condition against the restored
    defect, so the control proves the requirement has teeth rather than
    merely restating the code.
    """
    original = broker_mod.BROKER_START_LOCK_TIMEOUT_S
    broker_mod.BROKER_START_LOCK_TIMEOUT_S = 0.2
    try:
        try:
            broker.start()
        except broker_mod.OperatorBrokerStartupLockUnavailable:
            return (True, os.path.exists(broker.socket_path))
        else:
            touched = os.path.exists(broker.socket_path)
            broker.stop()
            return (False, touched)
    finally:
        broker_mod.BROKER_START_LOCK_TIMEOUT_S = original


def test_a_held_external_lock_prevents_broker_startup(tmp_path):
    """A real held lock in another process must refuse startup fail-closed.

    The lock is held through a REAL ``flock`` in a REAL other process, and the
    assertion is exactly the acceptance condition the earlier lock test
    missed: ``start()`` must reject the lock refusal instead of continuing.
    """
    sock_path = str(tmp_path / "broker.sock")
    lock_path = sock_path + broker_mod.BROKER_START_LOCK_SUFFIX
    ready_path = str(tmp_path / "lock-held.marker")
    holder = _start_lock_holder(lock_path, ready_path)
    try:
        assert not os.path.exists(sock_path), (
            "the test requires an empty socket path")
        broker = broker_mod.OperatorBroker(sock_path, _FakeAuthority())
        refused, touched = _startup_outcome(broker)
        assert refused is True, (
            "a broker that could not acquire the startup lock must refuse "
            "to start")
        assert touched is False, (
            "a refused startup must abort BEFORE binding: the socket path "
            "must be untouched")
    finally:
        holder.kill()
        holder.wait(5.0)


def test_the_fail_open_behavior_fails_the_lock_regression(tmp_path):
    """The negative control: the original fail-open defect breaks the rule.

    This restores the original behavior in-process by making lock acquisition
    silently return ``None``, which the original ``start()`` ignored.  The
    SAME acceptance condition is then evaluated: it must now be VIOLATED, so
    the held-lock regression would fail against the defect.  That is what
    proves the regression is not vacuous.
    """
    sock_path = str(tmp_path / "broker.sock")
    lock_path = sock_path + broker_mod.BROKER_START_LOCK_SUFFIX
    ready_path = str(tmp_path / "lock-held-negative.marker")
    holder = _start_lock_holder(lock_path, ready_path)
    broker = broker_mod.OperatorBroker(sock_path, _FakeAuthority())
    original_method = broker._startup_lock
    original_timeout = broker_mod.BROKER_START_LOCK_TIMEOUT_S
    try:
        # THE FAIL-OPEN RESTORATION: the original defect returned None and
        # the caller ignored it.
        broker._startup_lock = lambda path: None
        broker_mod.BROKER_START_LOCK_TIMEOUT_S = 0.2
        try:
            refused, touched = _startup_outcome(broker)
        finally:
            broker._startup_lock = original_method
            broker_mod.BROKER_START_LOCK_TIMEOUT_S = original_timeout

        assert refused is False, (
            "fail-open must let the broker start despite the held lock; "
            "otherwise the control proves nothing")
        assert touched is True, (
            "fail-open must bind the socket path; that is the defect the "
            "held-lock regression catches")
        # THE REGRESSION'S REQUIREMENT, evaluated in the defective state:
        # it is VIOLATED here, so the held-lock regression would fail.
        requirement_holds = refused and not touched
        assert requirement_holds is False, (
            "the held-lock regression must FAIL while fail-open is "
            "restored: the defect it guards is present")
    finally:
        broker_mod.BROKER_START_LOCK_TIMEOUT_S = original_timeout
        holder.kill()
        holder.wait(5.0)
