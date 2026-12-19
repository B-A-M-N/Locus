import threading

import pytest

from gateway.admission_target_scopes import AdmissionTargetScopes


def test_scope_membership_is_copied_and_read_only():
    owner = AdmissionTargetScopes(threading.RLock())
    source = {"scope": {"target-a"}}
    owner.replace(source)

    source["scope"].add("target-b")
    snapshot = owner.snapshot()
    assert owner.targets_for("scope") == frozenset({"target-a"})
    assert snapshot == {"scope": frozenset({"target-a"})}
    with pytest.raises(TypeError):
        snapshot["other"] = frozenset({"target-c"})


def test_unique_and_shared_scope_authority_fails_closed_for_overflow():
    owner = AdmissionTargetScopes(threading.RLock())
    owner.replace(
        {"unique": {"target-a"}, "shared": {"target-a", "target-b"}},
        {"overflow"},
    )

    assert owner.has_unique_owner("unique", "target-a")
    assert not owner.has_unique_owner("shared", "target-a")
    assert owner.is_shared("shared")
    assert owner.is_shared("overflow")
    assert not owner.has_unique_owner("overflow", "target-a")
    assert owner.valid_targets() == frozenset({"target-a", "target-b"})
