"""Contracts for shared-scope target failure evidence ownership."""
import threading

from gateway.admission_target_failure_ledger import (
    AdmissionTargetFailureLedger,
)


def test_shared_scope_contracts_only_after_every_registered_target_fails():
    ledger = AdmissionTargetFailureLedger(threading.RLock())
    targets = {"target-a", "target-b"}

    assert not ledger.record_and_check(
        "scope", "target-a", targets, now=10.0, window=5.0)
    assert not ledger.record_and_check(
        "scope", "unregistered", targets, now=11.0, window=5.0)
    assert ledger.record_and_check(
        "scope", "target-b", targets, now=12.0, window=5.0)


def test_failure_window_keeps_the_inclusive_expiry_boundary():
    ledger = AdmissionTargetFailureLedger(threading.RLock())
    targets = {"target-a", "target-b"}

    assert not ledger.record_and_check(
        "scope", "target-a", targets, now=10.0, window=5.0)
    assert ledger.record_and_check(
        "scope", "target-b", targets, now=15.0, window=5.0)
    assert not ledger.record_and_check(
        "scope", None, targets, now=15.001, window=5.0)


def test_success_clears_only_that_targets_failure_evidence():
    ledger = AdmissionTargetFailureLedger(threading.RLock())
    targets = {"target-a", "target-b"}

    assert not ledger.record_and_check(
        "scope", "target-a", targets, now=10.0, window=5.0)
    ledger.clear("scope", "target-a")
    assert not ledger.record_and_check(
        "scope", "target-b", targets, now=11.0, window=5.0)
    assert ledger.record_and_check(
        "scope", "target-a", targets, now=12.0, window=5.0)


def test_reconciliation_prunes_removed_scope_targets_and_keeps_valid_evidence():
    ledger = AdmissionTargetFailureLedger(threading.RLock())
    old_targets = {"target-a", "target-b"}
    assert not ledger.record_and_check(
        "scope", "target-a", old_targets, now=10.0, window=10.0)
    assert ledger.record_and_check(
        "scope", "target-b", old_targets, now=11.0, window=10.0)

    new_targets = {"target-b", "target-c"}
    ledger.retain_registered_targets({"scope": new_targets})
    assert not ledger.record_and_check(
        "scope", None, new_targets, now=12.0, window=10.0)
    assert ledger.record_and_check(
        "scope", "target-c", new_targets, now=12.0, window=10.0)

    ledger.retain_registered_targets({})
    assert not ledger.record_and_check(
        "scope", "target-c", new_targets, now=13.0, window=10.0)
