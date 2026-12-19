import threading

import pytest

from gateway.admission_target_pauses import AdmissionTargetPauses


def test_target_pause_extends_deadline_and_tracks_latest_reason():
    owner = AdmissionTargetPauses(threading.RLock())

    assert owner.pause("target", 12.0, "429") == 12.0
    assert owner.pause("target", 10.0, "provider_route_exhausted") == 12.0
    assert owner.until("target") == 12.0
    assert owner.reason("target") == "provider_route_exhausted"


def test_all_targets_must_be_paused_beyond_now():
    owner = AdmissionTargetPauses(threading.RLock())
    owner.pause("a", 10.0, "429")
    owner.pause("b", 10.0, "429")

    assert owner.all_paused({"a", "b"}, 9.99)
    assert not owner.all_paused({"a", "b"}, 10.0)
    assert not owner.all_paused(set(), 0.0)


def test_pruning_and_clear_remove_both_deadline_and_reason():
    owner = AdmissionTargetPauses(threading.RLock())
    owner.pause("keep", 12.0, "429")
    owner.pause("remove", 13.0, "429")
    owner.retain({"keep"})

    assert dict(owner.snapshot()) == {"keep": 12.0}
    assert dict(owner.reason_snapshot()) == {"keep": "429"}
    with pytest.raises(TypeError):
        owner.snapshot()["new"] = 1.0
    owner.clear("keep")
    assert not owner.snapshot()
    assert not owner.reason_snapshot()
