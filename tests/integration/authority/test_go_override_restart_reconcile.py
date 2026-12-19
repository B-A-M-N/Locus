"""Operator target overrides must not disagree with the installed caps.

Operator target overrides are PROCESS-LOCAL: the record and its TTL
timers live in the running gateway. A restart loses that state, so the
question is not "did the override survive?" but "does the recorded
receipt still describe what the authority enforces?"

These tests prove the reconciliation reports honestly and that an
override which is NOT in force after a restart is discarded rather
than left in a record that claims it is.
"""
from __future__ import annotations

import time
from types import SimpleNamespace

from gateway.runtime.composition import reconcile_go_target_overrides


class _FakeAuthority:
    """A sidecar client double reporting its installed target caps.

    The installed caps live in the authority's CAPACITY view, not in
    its health view. The fake used to expose them through
    ``snapshot().detail``, which MASKED the defect: the reconciliation
    read the health body, where the sidecar never reports them, so
    every real override looked unknown.
    """

    def __init__(self, installed: dict) -> None:
        self.installed = installed

    def capacity(self):
        return {
            "installed_target_caps": dict(self.installed),
            "policy_revision": 3,
        }

    def snapshot(self):
        return SimpleNamespace(detail={
            "policy_revision": 3,
        })


def _overrides():
    return {
        "tgt-a": {"limit": 2, "expires_at": time.time() + 3600.0,
                  "target_key": "tgt-a", "model": "m", "reason": "incident"},
    }


def test_an_override_still_in_force_is_reported_as_such():
    """The recorded override matches the installed cap."""
    report = reconcile_go_target_overrides(
        _FakeAuthority({"tgt-a": 2}), _overrides())
    assert report["checked"] == 1
    assert report["in_force"] == 1
    assert report["discarded"] == 0


def test_an_override_not_in_force_after_restart_is_discarded():
    """A cap the authority does not enforce is NOT reported as in force."""
    # The authority enforces a different cap (or none): the override
    # did not survive the restart.
    report = reconcile_go_target_overrides(
        _FakeAuthority({"tgt-a": 9}), _overrides())
    assert report["checked"] == 1
    assert report["in_force"] == 0
    assert report["discarded"] == 1


def test_an_expired_override_is_not_claimed_in_force():
    """An expired override is neither in force nor resurrected."""
    overrides = {"tgt-a": {"limit": 2, "expires_at": time.time() - 1.0}}
    report = reconcile_go_target_overrides(
        _FakeAuthority({"tgt-a": 2}), overrides)
    assert report["expired"] == 1
    assert report["in_force"] == 0


def test_unreadable_installed_caps_claim_nothing_in_force():
    """When the authority does not report its caps, nothing is claimed."""

    class _NoCaps:
        def snapshot(self):
            return SimpleNamespace(detail={})

    report = reconcile_go_target_overrides(_NoCaps(), _overrides())
    assert report["in_force"] == 0
    assert report["discarded"] == 1


def test_no_overrides_is_a_noop():
    """Nothing recorded: nothing to reconcile."""
    report = reconcile_go_target_overrides(_FakeAuthority({}), {})
    assert report["checked"] == 0
    assert report["in_force"] == 0


def test_the_installed_caps_are_read_from_the_capacity_view():
    """The installed caps come from the CAPACITY view, not the health one.

    The sidecar reports ``installed_target_caps`` in its capacity view.
    Reading them from the health body always yielded nothing, so every
    override looked unknown and the reconciliation could never prove a
    cap was in force.
    """
    class _HealthOnly(_FakeAuthority):
        def capacity(self):
            return {}

    report = reconcile_go_target_overrides(
        _HealthOnly({"tgt-a": 2}), _overrides())
    assert report["checked"] == 1
    assert report["in_force"] == 0, (
        "with no capacity view the cap is NOT proven in force")
    assert report["discarded"] == 1, (
        "an unprovable cap is DISCARDED through an explicit transition, "
        "never reported as in force")
