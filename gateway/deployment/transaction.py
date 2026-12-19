"""One journaled upgrade transaction over explicit host operations.

The transaction owns ordering and durable intent. A host adapter owns staging,
systemd, authenticated admission control, and live identity observations.
Adapters are injected so the same protocol can be fault-tested without touching
the operator's units or sending inference traffic.
"""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
from typing import Any, Protocol

from gateway.deployment.journal import (
    DeploymentState,
    create_transaction,
    load_transaction,
    transition_transaction,
)
from gateway.deployment.locking import deployment_execution_lock


class UpgradeOperations(Protocol):
    """Side effects required by one upgrade, implemented by a host adapter."""

    def preflight(self) -> Mapping[str, Any]: ...
    def stage_and_qualify(self, record: Mapping[str, Any]) -> Mapping[str, Any]: ...
    def record_rollback_checkpoint(self, record: Mapping[str, Any]) -> Mapping[str, Any]: ...
    def drain_and_fence(self, record: Mapping[str, Any]) -> Mapping[str, Any]: ...
    def activate_paused(self, record: Mapping[str, Any]) -> Mapping[str, Any]: ...
    def verify_paused_candidate(self, record: Mapping[str, Any]) -> Mapping[str, Any]: ...
    def authorize_candidate(self, record: Mapping[str, Any]) -> Mapping[str, Any]: ...
    def resume_candidate(self, record: Mapping[str, Any]) -> Mapping[str, Any]: ...
    def verify_serving_candidate(self, record: Mapping[str, Any]) -> Mapping[str, Any]: ...
    def fence_ingress(self, record: Mapping[str, Any]) -> Mapping[str, Any]: ...
    def restore_previous_paused(self, record: Mapping[str, Any]) -> Mapping[str, Any]: ...
    def verify_paused_previous(self, record: Mapping[str, Any]) -> Mapping[str, Any]: ...
    def resume_previous(self, record: Mapping[str, Any]) -> Mapping[str, Any]: ...
    def verify_serving_previous(self, record: Mapping[str, Any]) -> Mapping[str, Any]: ...


class RollbackOperations(UpgradeOperations, Protocol):
    """Upgrade adapter with a read-only plan for restoring the prior release."""

    def preflight_rollback(self, active_record: Mapping[str, Any]) -> Mapping[str, Any]: ...


_PREFLIGHT_FIELDS = {
    "candidate_release_identity", "previous_active_release", "unit_identities",
    "effective_commands", "configuration_checks", "credential_presence_checks",
    "preflight_runtime_evidence",
}


def _require_evidence(value: Any, operation: str) -> Mapping[str, Any]:
    if not isinstance(value, Mapping) or value.get("verified") is not True:
        raise ValueError(f"{operation} did not return verified evidence")
    return value


def _reason_code(error: Exception) -> str:
    name = type(error).__name__.lower()
    return "".join(character if character.isalnum() or character == "_" else "_"
                   for character in name)[:64] or "operation_failed"


def _transition(path: Path, record: Mapping[str, Any], state: DeploymentState,
                **updates: Any) -> dict[str, Any]:
    return transition_transaction(
        path, state, updates=updates,
        expected_revision=int(record["revision"]))


def _journal_rollback_checkpoint(path: Path, record: Mapping[str, Any],
                                 operations: UpgradeOperations) -> dict[str, Any]:
    """Persist an idempotent host checkpoint before any drain or unit action."""
    checkpoint = _checked_action(operations, "record_rollback_checkpoint", record)
    previous = record.get("previous_active_release") or {}
    identity = _assert_release_identity(
        checkpoint.get("release_identity"), previous, "record_rollback_checkpoint")
    checks = dict(record.get("configuration_checks") or {})
    checks["rollback_checkpoint"] = "VERIFIED"
    return _transition(
        path, record, DeploymentState.CHECKPOINTED,
        configuration_checks=checks,
        rollback_checkpoint={
            "verified": True,
            "release_identity": dict(identity),
            "evidence_id": checkpoint.get("evidence_id"),
            "recovery_reference": checkpoint.get("recovery_reference"),
        })


def _checked_action(operations: UpgradeOperations, name: str,
                   record: Mapping[str, Any]) -> Mapping[str, Any]:
    result = getattr(operations, name)(record)
    return _require_evidence(result, name)


def _assert_release_identity(actual: Any, expected: Mapping[str, Any],
                             operation: str) -> Mapping[str, Any]:
    actual = _require_evidence(actual, operation)
    complete = ("release_id", "commit", "artifact_digest", "release_root")
    if any(not isinstance(actual.get(field), str) or not actual.get(field)
           for field in complete):
        raise ValueError(f"{operation} omitted a complete verified release identity")
    planned = ("release_id", "commit", "artifact_digest", "release_root")
    compared = [field for field in planned if field in expected]
    if any(not expected.get(field) or actual.get(field) != expected.get(field)
           for field in compared):
        raise ValueError(f"{operation} release identity does not match the verified manifest")
    return actual


def _unit_updates(evidence: Mapping[str, Any]) -> dict[str, Any]:
    updates = {}
    if "unit_identities" in evidence:
        updates["unit_identities"] = evidence["unit_identities"]
    if "effective_commands" in evidence:
        updates["effective_commands"] = evidence["effective_commands"]
    return updates


def _verified_unit_updates(evidence: Mapping[str, Any], operation: str) -> dict[str, Any]:
    updates = _unit_updates(evidence)
    units = updates.get("unit_identities")
    commands = updates.get("effective_commands")
    if (not isinstance(units, Mapping) or not units
            or not isinstance(commands, Mapping) or not commands
            or set(units) != set(commands)):
        raise ValueError(f"{operation} did not return complete live unit identities and commands")
    return updates


def _require_pre_activation_unit_snapshot(record: Mapping[str, Any]) -> None:
    """Refuse rollback when an older journal cannot name the prior processes."""
    identities = record.get("pre_activation_unit_identities")
    commands = record.get("pre_activation_effective_commands")
    if (not isinstance(identities, Mapping) or not identities
            or not isinstance(commands, Mapping) or not commands
            or set(identities) != set(commands)):
        raise ValueError(
            "pre-activation unit identity is unavailable; refusing guessed rollback")


def _drain_fence_updates(evidence: Mapping[str, Any]) -> dict[str, Any]:
    """Persist only bounded, content-free evidence for the closed admission gate."""
    fields = ("fence_owner", "control_peer_pid", "runtime_generation",
              "serving_authority", "active", "queued", "route_count",
              "authority_instance_id", "authority_epoch", "policy_revision",
              "policy_fingerprint")
    return {"drain_fence_evidence": {
        "evidence_version": 1,
        **{field: evidence.get(field) for field in fields},
    }}


def _complete_rollback(path: Path, record: dict[str, Any],
                       operations: UpgradeOperations, error: Exception) -> dict[str, Any]:
    """Restore the previous verified release or leave ingress fenced."""
    state = DeploymentState(record["state"])
    if state == DeploymentState.STAGED and record.get("rollback_checkpoint") is None:
        try:
            # Checkpoint publication is idempotent by transaction ID. If the
            # process died after private files committed but before this
            # journal transition, reuse and record that exact checkpoint.
            record = _journal_rollback_checkpoint(path, record, operations)
            state = DeploymentState(record["state"])
        except Exception as checkpoint_error:
            record = _transition(
                path, record, DeploymentState.RECOVERY_REQUIRED,
                activation_result={"verified": False,
                                   "reason_code": _reason_code(checkpoint_error)},
                rollback_result={"verified": False,
                                 "reason_code": _reason_code(checkpoint_error)},
                drain_state="unknown", ingress_fence_state="requested")
            state = DeploymentState.RECOVERY_REQUIRED
    if state == DeploymentState.PREFLIGHT:
        blocked = _transition(
            path, record, DeploymentState.RECOVERY_REQUIRED,
            activation_result={"verified": False, "reason_code": _reason_code(error)})
        return {"ok": False, "state": blocked["state"],
                "transaction_id": blocked["transaction_id"],
                "reason_code": _reason_code(error)}

    if state == DeploymentState.DRAINING:
        record = _transition(
            path, record, DeploymentState.RECOVERY_REQUIRED,
            activation_result={"verified": False, "reason_code": _reason_code(error)},
            drain_state="unknown", ingress_fence_state="requested")
        record = _transition(
            path, record, DeploymentState.ROLLING_BACK,
            ingress_fence_state="requested")
    elif state not in {DeploymentState.RECOVERY_REQUIRED,
                       DeploymentState.ROLLING_BACK}:
        record = _transition(
            path, record, DeploymentState.ROLLING_BACK,
            activation_result={"verified": False, "reason_code": _reason_code(error)},
            drain_state="unknown", ingress_fence_state="requested")
    elif state == DeploymentState.RECOVERY_REQUIRED:
        record = _transition(
            path, record, DeploymentState.ROLLING_BACK,
            activation_result={"verified": False, "reason_code": _reason_code(error)},
            ingress_fence_state="requested")

    try:
        fence = _checked_action(operations, "fence_ingress", record)
        if (fence.get("ingress_fence_state") != "confirmed"
                or fence.get("drain_state") != "confirmed"):
            raise ValueError("rollback ingress fence was not explicitly confirmed")
        record = _transition(
            path, record, DeploymentState.RECOVERY_REQUIRED,
            ingress_fence_state="confirmed", drain_state="confirmed",
            **_drain_fence_updates(fence),
            **_unit_updates(fence))
        # The temporary recovery marker is persisted before restoring units.
        # It keeps an interrupted rollback visibly fenced and reconcilable.
        record = _transition(
            path, record, DeploymentState.ROLLING_BACK,
            ingress_fence_state="confirmed")
        _require_pre_activation_unit_snapshot(record)
        restored = _checked_action(operations, "restore_previous_paused", record)
        previous = record.get("previous_active_release") or {}
        _assert_release_identity(restored.get("release_identity"), previous,
                                 "restore_previous_paused")
        restored_units = _verified_unit_updates(
            restored, "restore_previous_paused")
        record = _transition(
            path, record, DeploymentState.ROLLING_BACK, **restored_units)
        paused = _checked_action(operations, "verify_paused_previous", record)
        _assert_release_identity(paused.get("release_identity"), previous,
                                 "verify_paused_previous")
        paused_units = _verified_unit_updates(paused, "verify_paused_previous")
        pause_result = {
            "verified": True,
            "release_id": str(previous["release_id"]),
            "evidence_id": str(paused.get("evidence_id") or "rollback_paused_verified"),
        }
        record = _transition(
            path, record, DeploymentState.ROLLING_BACK,
            rollback_paused_evidence=pause_result, **paused_units)
        _checked_action(operations, "resume_previous", record)
        served = _checked_action(operations, "verify_serving_previous", record)
        _assert_release_identity(served.get("release_identity"), previous,
                                 "verify_serving_previous")
        live_updates = _verified_unit_updates(served, "verify_serving_previous")
        completed = _transition(
            path, record, DeploymentState.ACTIVE,
            drain_state="restored", ingress_fence_state="restored",
            **live_updates,
            rollback_result={
                "verified": True,
                "release_id": str(previous["release_id"]),
                "evidence_id": str(served.get("evidence_id") or "rollback_verified"),
            })
        return {"ok": False, "rolled_back": True, "state": completed["state"],
                "transaction_id": completed["transaction_id"],
                "reason_code": _reason_code(error)}
    except Exception as rollback_error:
        latest = load_transaction(path)
        if latest["state"] != DeploymentState.RECOVERY_REQUIRED.value:
            latest = _transition(
                path, latest, DeploymentState.RECOVERY_REQUIRED,
                rollback_result={"verified": False,
                                 "reason_code": _reason_code(rollback_error)})
        return {"ok": False, "rolled_back": False, "state": latest["state"],
                "transaction_id": latest["transaction_id"],
                "reason_code": _reason_code(rollback_error)}


def _upgrade_locked(path: str | Path, operations: UpgradeOperations, *,
                    operation: str = "upgrade") -> dict[str, Any]:
    """Run a single verified upgrade; rollback or remain recovery-gated on error.

    ``preflight`` is read-only. The initial journal is durable before staging.
    Every later host effect is preceded by its typed transition. The backend
    must keep inference traffic fenced until candidate identity and readiness
    have been confirmed, and must verify rollback against the saved release.
    """
    target = Path(path)
    facts = operations.preflight()
    if not isinstance(facts, Mapping) or set(facts) != _PREFLIGHT_FIELDS:
        raise ValueError("preflight must return the complete deployment evidence contract")
    previous = facts.get("previous_active_release")
    if not isinstance(previous, Mapping) or previous.get("verified") is not True:
        raise ValueError("upgrade requires a previously verified active release")
    candidate = facts.get("candidate_release_identity")
    if (not isinstance(candidate, Mapping)
            or candidate.get("verified") is not False
            or any(not isinstance(candidate.get(field), str)
                   or not candidate.get(field)
                   for field in ("release_id", "commit", "release_root"))):
        raise ValueError(
            "preflight candidate must identify its release, commit, and target path")
    record = create_transaction(
        target,
        candidate_release_identity=candidate,
        previous_active_release=previous,
        unit_identities=facts["unit_identities"],
        effective_commands=facts["effective_commands"],
        configuration_checks=facts["configuration_checks"],
        credential_presence_checks=facts["credential_presence_checks"],
        preflight_runtime_evidence=facts["preflight_runtime_evidence"],
        operation=operation,
    )

    try:
        staged = _checked_action(operations, "stage_and_qualify", record)
        staged_identity = staged.get("candidate_release_identity")
        if not isinstance(staged_identity, Mapping) or staged_identity.get("verified") is not True:
            raise ValueError("isolated candidate qualification did not verify its release identity")
        _assert_release_identity(staged_identity, candidate, "stage_and_qualify")
        candidate = dict(staged_identity)
        record = _transition(
            target, record, DeploymentState.STAGED,
            candidate_release_identity=candidate)

        record = _journal_rollback_checkpoint(target, record, operations)
        record = _transition(
            target, record, DeploymentState.DRAINING,
            drain_state="requested", ingress_fence_state="requested")
        drained = _checked_action(operations, "drain_and_fence", record)
        if drained.get("drain_state") != "confirmed" or drained.get(
                "ingress_fence_state") != "confirmed":
            raise ValueError("drain or ingress fence was not confirmed")
        record = _transition(
            target, record, DeploymentState.DRAINED,
            drain_state="confirmed", ingress_fence_state="confirmed",
            **_drain_fence_updates(drained))

        record = _transition(target, record, DeploymentState.ACTIVATING)
        activation = _checked_action(operations, "activate_paused", record)
        record = _transition(
            target, record, DeploymentState.VERIFYING,
            activation_result={"verified": False, "reason_code": "candidate_paused_pending"},
            **_unit_updates(activation))
        paused = _checked_action(operations, "verify_paused_candidate", record)
        _assert_release_identity(paused.get("release_identity"), candidate,
                                 "verify_paused_candidate")
        authorization = _checked_action(operations, "authorize_candidate", record)
        record = _transition(
            target, record, DeploymentState.ACTIVATION_AUTHORIZED,
            candidate_permit={
                "verified": True,
                "evidence_id": authorization.get("evidence_id"),
            })
        _checked_action(operations, "resume_candidate", record)
        serving = _checked_action(operations, "verify_serving_candidate", record)
        _assert_release_identity(serving.get("release_identity"), candidate,
                                 "verify_serving_candidate")
        live_updates = _verified_unit_updates(serving, "verify_serving_candidate")
        record = _transition(
            target, record, DeploymentState.ACTIVE,
            drain_state="restored", ingress_fence_state="restored",
            **live_updates,
            activation_result={
                "verified": True,
                "release_id": str(candidate["release_id"]),
                "evidence_id": str(serving.get("evidence_id") or "activation_verified"),
            })
        return {"ok": True, "state": record["state"],
                "transaction_id": record["transaction_id"],
                "release_id": candidate["release_id"]}
    except Exception as error:
        return _complete_rollback(target, record, operations, error)


def upgrade(path: str | Path, operations: UpgradeOperations) -> dict[str, Any]:
    """Serialize one upgrade against other upgrades and recovery runs."""
    with deployment_execution_lock(path):
        return _upgrade_locked(path, operations)


def _active_release(record: Mapping[str, Any]) -> tuple[Mapping[str, Any], Mapping[str, Any]]:
    """Return the verified live release and the last other verified release."""
    activation = record.get("activation_result") or {}
    rollback = record.get("rollback_result") or {}
    candidate = record.get("candidate_release_identity") or {}
    previous = record.get("previous_active_release") or {}
    if (activation.get("verified") is True and rollback.get("verified") is not True
            and candidate.get("verified") is True and previous.get("verified") is True):
        return candidate, previous
    raise ValueError(
        "active deployment journal does not prove a successfully activated current release; "
        "automatic rollback history cannot be used to reactivate the failed candidate")


def _rollback_locked(path: str | Path, operations: RollbackOperations) -> dict[str, Any]:
    """Create a new verified deployment transaction targeting the prior release."""
    target = Path(path)
    active_record = load_transaction(target)
    if active_record.get("state") != DeploymentState.ACTIVE.value:
        raise ValueError("rollback requires a completed active deployment transaction")
    current, rollback_target = _active_release(active_record)
    facts = operations.preflight_rollback(active_record)
    if not isinstance(facts, Mapping) or set(facts) != _PREFLIGHT_FIELDS:
        raise ValueError("rollback preflight must return the complete deployment evidence contract")
    planned_current = facts.get("previous_active_release")
    planned_target = facts.get("candidate_release_identity")
    _assert_release_identity(planned_current, current, "rollback preflight current release")
    if (not isinstance(planned_target, Mapping)
            or planned_target.get("release_id") != rollback_target.get("release_id")
            or planned_target.get("commit") != rollback_target.get("commit")
            or planned_target.get("artifact_digest") != rollback_target.get("artifact_digest")
            or planned_target.get("verified") is not False):
        raise ValueError("rollback preflight does not identify the journaled prior release")

    class _RollbackPlan:
        """Bind the checked rollback plan while forwarding host operations."""
        def preflight(self):
            return facts

        def __getattr__(self, name):
            return getattr(operations, name)

    return _upgrade_locked(target, _RollbackPlan(), operation="rollback")


def rollback(path: str | Path, operations: RollbackOperations) -> dict[str, Any]:
    """Rollback the last active transaction under the shared execution lock.

    The operation creates and journals a new transaction. It never edits the
    completed transaction in place and never infers the live release from a
    symlink or label alone; the adapter must verify the full identity tuple.
    """
    with deployment_execution_lock(path):
        return _rollback_locked(path, operations)


def _recover_without_previous(path: Path, record: dict[str, Any],
                              operations: UpgradeOperations) -> dict[str, Any]:
    """Keep dispatch fenced when the prior release cannot be proven/restored."""
    if record["state"] != DeploymentState.RECOVERY_REQUIRED.value:
        record = _transition(
            path, record, DeploymentState.RECOVERY_REQUIRED,
            activation_result={"verified": False,
                               "reason_code": "previous_release_unverified"},
            drain_state="unknown", ingress_fence_state="requested",
            rollback_result={"verified": False,
                             "reason_code": "previous_release_unverified"})
    else:
        record = _transition(
            path, record, DeploymentState.RECOVERY_REQUIRED,
            ingress_fence_state="requested")
    try:
        evidence = _checked_action(operations, "fence_ingress", record)
        if (evidence.get("ingress_fence_state") != "confirmed"
                or evidence.get("drain_state") != "confirmed"):
            raise ValueError("ingress fence was not explicitly confirmed")
        record = _transition(
            path, record, DeploymentState.RECOVERY_REQUIRED,
            ingress_fence_state="confirmed", drain_state="confirmed",
            **_drain_fence_updates(evidence),
            **_unit_updates(evidence))
        fenced = True
    except Exception:
        latest = load_transaction(path)
        if latest["state"] == DeploymentState.RECOVERY_REQUIRED.value:
            latest = _transition(
                path, latest, DeploymentState.RECOVERY_REQUIRED,
                ingress_fence_state="unknown", drain_state="unknown")
        record = latest
        fenced = False
    return {"ok": False, "rolled_back": False,
            "ingress_fenced": fenced,
            "state": DeploymentState.RECOVERY_REQUIRED.value,
            "transaction_id": record["transaction_id"],
            "reason_code": "previous_release_unverified"}


def _recover_locked(path: str | Path, operations: UpgradeOperations) -> dict[str, Any]:
    """Reconcile an interrupted upgrade by restoring its verified previous release.

    Recovery never infers which process is serving from a journal state alone.
    The adapter must fence ingress, restore the journaled release, and verify
    the live process and open-admission postcondition before the journal closes.
    """
    target = Path(path)
    record = load_transaction(target)
    state = DeploymentState(record["state"])
    if state == DeploymentState.ACTIVE:
        return {"ok": True, "state": state.value,
                "transaction_id": record["transaction_id"], "already_complete": True}
    previous = record.get("previous_active_release")
    if not isinstance(previous, Mapping) or previous.get("verified") is not True:
        return _recover_without_previous(target, record, operations)
    if state == DeploymentState.PREFLIGHT:
        record = _transition(
            target, record, DeploymentState.RECOVERY_REQUIRED,
            activation_result={"verified": False, "reason_code": "interrupted_preflight"})
    result = _complete_rollback(
        target, record, operations, RuntimeError("interrupted_transaction"))
    result["recovered"] = bool(result.get("rolled_back"))
    return result


def recover(path: str | Path, operations: UpgradeOperations) -> dict[str, Any]:
    """Serialize crash recovery against any concurrent upgrade/recovery."""
    with deployment_execution_lock(path):
        return _recover_locked(path, operations)
