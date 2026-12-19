"""The rotation transaction: promote a validated replacement, retire the old.

The transaction is the five-step contract:

1. Store the replacement secret as a NEW version, initially inactive
   (`stage_candidate`).
2. Validate it against the intended provider/account using an authorized,
   minimal-cost check — when the provider exposes a supported validation
   API. When it does not, the transaction degrades HONESTLY: the outcome
   and audit records say validation was not performed and why.
3. Atomically promote the candidate and stop assigning the old version to
   new requests (`activate` under the manager lock — a concurrent reader
   sees the old version or the new one, never a half-applied state).
4. Let existing requests using the old key finish: the old version's
   secret is retained and resolvable via its record (draining), until
   explicitly purged.
5. Revoke the old key at the provider and record the outcome — performed
   when the provider supports it, and otherwise recorded as NOT performed
   with the reason.

Provider-side rotation automation depends on whether the provider exposes
a supported credential-management API; this transaction never pretends
otherwise. There is deliberately NO path that rotates a credential
because a rate limit was hit.
"""

from __future__ import annotations

from dataclasses import dataclass, field
import math
import threading
from typing import TYPE_CHECKING, List, Optional
import time

from gateway.credentials.audit import (
    ACTION_ROTATED,
    ACTION_ROTATE_FAILED,
)
from gateway.credentials.providers import ProviderCredentialAdapter
from gateway.credentials.store import (
    STATUS_ACTIVE, STATUS_INACTIVE, CredentialNotFound, CredentialRecord, SecretValue,
    secret_equals,
)
from gateway.credentials.credential_lifecycle import StaleCredentialCandidate

if TYPE_CHECKING:  # pragma: no cover - type-check only
    from gateway.credentials.manager import CredentialManager


#: Transaction phases, recorded in order on the transaction object.
PHASE_CANDIDATE_STAGED = "candidate_staged"
PHASE_CANDIDATE_RESUMED = "candidate_resumed"
PHASE_ALREADY_ACTIVE = "already_active"
PHASE_VALIDATED = "validated"
PHASE_VALIDATION_UNAVAILABLE = "validation_unavailable"
PHASE_PROMOTED = "promoted"
PHASE_DRAINING = "draining"
PHASE_PROVIDER_REVOKED = "provider_revoked"
PHASE_COMPLETED = "completed"
PHASE_ABORTED = "aborted"

# Provider validators are adapters and may perform network I/O. Run at most
# this many checks concurrently so a timed-out, non-cancellable adapter cannot
# leave an unbounded number of worker threads behind.
_VALIDATION_WORKER_LIMIT = 4
_VALIDATION_WORKERS = threading.BoundedSemaphore(_VALIDATION_WORKER_LIMIT)
_DEFAULT_VALIDATION_TIMEOUT_S = 10.0
_MAX_VALIDATION_TIMEOUT_S = 60.0


def _validation_timeout(value: float) -> float:
    try:
        timeout = float(value)
    except (TypeError, ValueError):
        raise ValueError(
            "provider validation timeout must be between 0 and 60 seconds"
        ) from None
    if (not math.isfinite(timeout) or timeout <= 0.0
            or timeout > _MAX_VALIDATION_TIMEOUT_S):
        raise ValueError(
            "provider validation timeout must be between 0 and 60 seconds"
        )
    return timeout


def _validate_with_timeout(adapter, candidate, secret, timeout_s: float):
    """Call a provider validator with a bounded wait and bounded workers.

    Adapter APIs are synchronous and cannot be forcibly cancelled safely. A
    timed-out validator therefore remains isolated in a daemon worker, while
    the rotation caller fails closed and never promotes its candidate. The
    semaphore bounds those still-running calls across the process.
    Returns ``(outcome, state)`` where state is empty, ``timed_out``, or
    ``capacity_limited``.
    """
    if not _VALIDATION_WORKERS.acquire(blocking=False):
        return None, "capacity_limited"

    finished = threading.Event()
    result = {}

    def run_validation():
        try:
            result["outcome"] = adapter.validate(candidate, secret)
        except BaseException as exc:  # keep worker failures out of stderr
            result["error"] = exc
        finally:
            _VALIDATION_WORKERS.release()
            finished.set()

    worker = threading.Thread(
        target=run_validation, name="locus-credential-validation", daemon=True)
    try:
        worker.start()
    except BaseException:
        _VALIDATION_WORKERS.release()
        return None, "capacity_limited"
    if not finished.wait(timeout_s):
        return None, "timed_out"
    if "error" in result:
        return _validation_from_exception(result["error"]), ""
    return result.get("outcome"), ""


@dataclass(frozen=True)
class RotationOutcome:
    """What actually happened during a rotation.

    `provider_revocation_performed` is False when the provider does not
    expose a supported credential-revocation API — `reason` then records
    why, and the audit trail carries the same statement. The transaction
    never claims a provider-side revocation it did not perform.
    """

    success: bool
    promoted: Optional[CredentialRecord]
    retired: Optional[CredentialRecord]
    validation_performed: bool
    validation_detail: str
    provider_revocation_performed: bool
    provider_revocation_detail: str
    failure_reason: str = ""
    provider_revocation_status: str = "not_applicable"

    def as_dict(self) -> dict:
        return {
            "success": self.success,
            "failure_reason": self.failure_reason,
            "promoted": (
                self.promoted.as_dict() if self.promoted is not None else None
            ),
            "retired": (
                self.retired.as_dict() if self.retired is not None else None
            ),
            "validation_performed": self.validation_performed,
            "validation_detail": self.validation_detail,
            "provider_revocation_performed": self.provider_revocation_performed,
            "provider_revocation_detail": self.provider_revocation_detail,
            "provider_revocation_status": self.provider_revocation_status,
        }


class RotationTransaction:
    """Runs the five-step rotation against a `CredentialManager`.

    The manager lock is never held across provider I/O: validation and
    provider-side revocation happen outside the lock; only the promotion
    (step 3) is atomic under the lock. If concurrent validation allows a
    newer staged version to promote first, the older candidate is rejected
    rather than rolling the active lineage backward.
    """

    def __init__(
        self,
        manager: "CredentialManager",
        provider: str,
        account: str,
        new_secret: SecretValue | str,
        *,
        actor: str = "",
        emergency: bool = False,
        drain_timeout_s: float = 30.0,
        require_provider_validation: bool = False,
        validation_timeout_s: float = _DEFAULT_VALIDATION_TIMEOUT_S,
        require_provider_revocation: bool = False,
        max_age_seconds: int | None = None,
        retired_secret_retention_seconds: int = 0,
    ) -> None:
        self._manager = manager
        self._provider = provider
        self._account = account
        self._new_secret = new_secret
        self._actor = actor
        #: Emergency revocation revokes the retired key immediately and
        #: may interrupt in-flight work. Normal rotation drains first.
        self._emergency = bool(emergency)
        self._require_provider_validation = bool(require_provider_validation)
        self._require_provider_revocation = bool(require_provider_revocation)
        if max_age_seconds is not None and (
                isinstance(max_age_seconds, bool)
                or not isinstance(max_age_seconds, int)
                or max_age_seconds <= 0):
            raise ValueError("rotation maximum age must be a positive integer")
        self._max_age_seconds = max_age_seconds
        if (isinstance(retired_secret_retention_seconds, bool)
                or not isinstance(retired_secret_retention_seconds, int)
                or retired_secret_retention_seconds < 0):
            raise ValueError("retired secret retention must be non-negative")
        self._retired_secret_retention_seconds = (
            retired_secret_retention_seconds)
        self._validation_timeout_s = _validation_timeout(validation_timeout_s)
        try:
            self._drain_timeout_s = max(0.0, float(drain_timeout_s))
        except (TypeError, ValueError):
            self._drain_timeout_s = 30.0
        self.phase: str = "not_started"
        self.phases: List[str] = []
        self.outcome: Optional[RotationOutcome] = None

    # -- helpers -------------------------------------------------------------

    def _enter(self, phase: str) -> None:
        self.phase = phase
        self.phases.append(phase)

    def _finish(self, outcome: RotationOutcome) -> RotationOutcome:
        self.outcome = outcome
        return outcome

    # -- the transaction -------------------------------------------------------

    def run(self) -> RotationOutcome:
        manager = self._manager
        actor = self._actor

        # A retry after a crash following promotion must not create another
        # version for the value that is already active. Provider revocation
        # may have reached the provider before the crash; never infer or
        # replay that side effect from an idempotent no-op.
        active, already_active = manager.active_matches(
            self._provider, self._account, self._new_secret)
        if already_active and active is not None:
            self._enter(PHASE_ALREADY_ACTIVE)
            self._enter(PHASE_COMPLETED)
            previous = self._recorded_revocation(active)
            revocation_status = (
                "reconciliation_required"
                if previous is not None and previous.get("status") == "pending"
                else (previous.get("status") if previous is not None
                      else "not_applicable")
            )
            retired = None
            if previous is not None and previous.get("credential_id"):
                try:
                    retired = manager.get_record(
                        previous["credential_id"], previous.get("version"))
                except CredentialNotFound:
                    # Retired metadata can be archived independently from
                    # this operation record; its revocation state remains
                    # reportable even when the old row is no longer present.
                    retired = None
            if (previous is not None and retired is not None
                    and previous.get("status") in {
                        "promotion_pending", "draining", "deferred",
                    }):
                return self._resume_retirement(active, retired)
            return self._finish(RotationOutcome(
                success=True,
                promoted=active,
                # parent_version may name an abandoned staged candidate,
                # not the version that was active before promotion. Do not
                # guess retired lineage state without a durable transaction
                # record identifying it.
                retired=retired,
                validation_performed=False,
                validation_detail=(
                    "the requested value is already active; no new "
                    "validation or promotion was performed"
                ),
                provider_revocation_performed=False,
                provider_revocation_detail=(
                    previous.get("detail", "") if previous is not None else
                    "no provider revocation operation was recorded; no "
                    "provider revocation is inferred or replayed"
                ),
                provider_revocation_status=revocation_status,
            ))

        # Step 0: resolve the lineage this rotation replaces.
        lineage_id, _current = manager._current_lineage(self._provider, self._account)

        adapter = None
        if self._require_provider_revocation:
            # This policy is a precondition for accepting a replacement. Do
            # not persist a candidate secret when the required provider-side
            # operation is structurally unavailable.
            adapter = manager.provider_adapter(self._provider)
            if not adapter.supports_revoke():
                return self._finish(RotationOutcome(
                    success=False, promoted=None, retired=None,
                    validation_performed=False,
                    validation_detail="rotation policy requires provider revocation",
                    provider_revocation_performed=False,
                    provider_revocation_detail=(
                        "provider does not support the required revocation operation"),
                    failure_reason="required provider revocation is unsupported",
                    provider_revocation_status="unsupported",
                ))

        # Step 1: replacement secret as a NEW version, initially inactive.
        candidate, resumed = self._stage_or_resume_candidate(lineage_id)
        self._enter(
            PHASE_CANDIDATE_RESUMED if resumed else PHASE_CANDIDATE_STAGED
        )

        # Resolve management capabilities only after durable local staging.
        # If the process stops here, recovery can find and reuse the candidate
        # rather than losing the operator's one-shot submission.
        if adapter is None:
            adapter = manager.provider_adapter(self._provider)

        # Step 2: authorized, minimal-cost provider-side validation — when
        # the provider supports it. Otherwise degrade honestly: proceed,
        # recording that validation was NOT performed and why.
        if adapter.supports_validate():
            try:
                secret = manager.secret_for(candidate)
            except Exception:
                secret = None
            validation, validation_state = _validate_with_timeout(
                adapter, candidate, secret, self._validation_timeout_s)
            if validation_state == "timed_out":
                return self._abort(
                    candidate,
                    "provider candidate validation timed out; candidate was not promoted",
                    validation_performed=True,
                    validation_detail=(
                        "provider candidate validation timed out; "
                        "candidate was not promoted"),
                )
            if validation_state == "capacity_limited":
                return self._abort(
                    candidate,
                    "provider candidate validation capacity is unavailable; "
                    "candidate was not promoted",
                    validation_performed=False,
                    validation_detail=(
                        "provider candidate validation capacity is "
                        "unavailable; candidate was not promoted"),
                )
            if validation is None or not validation.performed or not validation.ok:
                return self._abort(
                    candidate,
                    "candidate validation failed; provider did not confirm validity",
                    validation_performed=bool(
                        validation is not None and validation.performed),
                    validation_detail="provider did not confirm candidate validity",
                )
            validation_performed = validation.performed
            validation_detail = "provider confirmed candidate validity"
            self._enter(PHASE_VALIDATED)
        else:
            validation_performed = False
            validation_detail = (
                f"provider '{self._provider}' does not expose a supported "
                "credential-validation API; the candidate was promoted "
                "WITHOUT provider-side verification"
            )
            if self._require_provider_validation:
                return self._abort(
                    candidate,
                    "candidate promotion requires provider-side validation, "
                    "but this provider has no supported validation API",
                    validation_performed=False,
                    validation_detail=validation_detail,
                )
            self._enter(PHASE_VALIDATION_UNAVAILABLE)

        # Record the transaction intent before promotion. If the process
        # stops after activation but before draining, a retry can identify
        # the retired version and safely resume because no provider call has
        # started yet.
        # Resolve the actual active prior version in the candidate's lineage
        # while holding the same lock through intent persistence and promote.
        # `_current_lineage` can select an inactive staged candidate after a
        # restart, which must never be recorded as retiring itself.
        promotion_error = None
        with manager._lock:
            active_prior = next((
                record for record in manager._records.get(
                    candidate.credential_id, {}).values()
                if (record.version != candidate.version
                    and record.status == STATUS_ACTIVE)
            ), None)
            if active_prior is not None:
                self._record_revocation_operation(
                    candidate, active_prior, status="promotion_pending",
                )
            # Step 3: atomic promotion; new assignments move to the new
            # version immediately.
            try:
                promoted, retired, newly_promoted = manager._activate_rotation_candidate(
                    candidate.credential_id, candidate.version, actor=actor,
                    retired_secret_retention_seconds=(
                        self._retired_secret_retention_seconds),
                )
            except StaleCredentialCandidate as exc:
                # A concurrent promotion can make this staged candidate stale
                # while provider validation is in flight. Keep the newer active
                # version and leave this candidate inactive; report the failed
                # promotion as an ordinary, secret-free transaction outcome.
                if active_prior is not None:
                    self._record_revocation_operation(
                        candidate, active_prior, status="not_promoted",
                        expected_status="promotion_pending",
                    )
                promotion_error = exc
        if promotion_error is not None:
            return self._abort(
                candidate,
                f"candidate promotion failed: {type(promotion_error).__name__}",
                validation_performed=validation_performed,
                validation_detail=validation_detail,
            )
        self._enter(PHASE_PROMOTED)
        if not newly_promoted:
            # The winning transaction owns draining, provider revocation, and
            # the single ACTION_ROTATED record. Do not duplicate any of them.
            self._enter(PHASE_COMPLETED)
            return self._finish(RotationOutcome(
                success=True,
                promoted=promoted,
                retired=None,
                validation_performed=validation_performed,
                validation_detail=validation_detail,
                provider_revocation_performed=False,
                provider_revocation_detail=(
                    "candidate was already promoted by a concurrent "
                    "rotation; its retired-key revocation outcome belongs "
                    "to that transaction"
                ),
            ))

        # Step 4: drain and retire the old key. The durable operation is
        # already present before entering this phase.
        self._enter(PHASE_DRAINING)
        (revocation_status, revocation_performed,
         revocation_detail, drain_detail) = self._finish_retirement(
            promoted, retired, adapter)
        if retired is not None:
            self._enter(PHASE_PROVIDER_REVOKED)

        outcome = RotationOutcome(
            success=True,
            promoted=promoted,
            retired=retired,
            validation_performed=validation_performed,
            validation_detail=validation_detail,
            provider_revocation_performed=revocation_performed,
            provider_revocation_detail=revocation_detail,
            provider_revocation_status=revocation_status,
        )
        manager._audit.append(
            ts=manager._now(),
            action=ACTION_ROTATED,
            credential_id=promoted.credential_id,
            version=promoted.version,
            provider=promoted.provider,
            account=promoted.account,
            actor=actor or "unspecified",
            detail=(
                f"rotation completed; retired version="
                f"{retired.version if retired else None}; "
                f"validation_performed={validation_performed}; "
                f"emergency={self._emergency}; drain={drain_detail}; "
                f"provider_revocation_status={revocation_status}; "
                f"provider_revocation_performed={revocation_performed}"
                + (
                    f"; provider revocation NOT performed: {revocation_detail}"
                    if retired is not None and not revocation_performed
                    else ""
                )
            ),
        )
        self._enter(PHASE_COMPLETED)
        return self._finish(outcome)

    def _finish_retirement(self, promoted, retired, adapter):
        """Drain, then attempt the provider call with a durable intent."""
        if retired is None:
            return (
                "not_applicable", False,
                "no prior version existed to revoke (bootstrap rotation)",
                "no prior version to drain",
            )

        self._record_revocation_operation(
            promoted, retired, status="draining",
            expected_statuses={"promotion_pending", "deferred", "draining"},
        )
        drain_detail = "emergency rotation skipped the drain"
        if not self._emergency:
            drain_detail = self._drain_retired(retired)
        if not self._emergency and not drain_detail.startswith("drained:"):
            detail = f"provider revocation deferred: {drain_detail}"
            self._record_revocation_operation(
                promoted, retired, status="deferred",
                expected_status="draining",
            )
            return "deferred", False, detail, drain_detail

        if not adapter.supports_revoke():
            status, performed, detail = self._revoke_retired(adapter, retired)
            self._record_revocation_operation(
                promoted, retired, status=status,
                expected_status="draining",
            )
            return status, performed, detail, drain_detail

        # Persist before the provider call. A crash after this point leaves
        # an uncertain operation that must be reconciled; it must never be
        # replayed automatically.
        self._record_revocation_operation(
            promoted, retired, status="revoking", expected_status="draining",
        )
        status, performed, detail = self._revoke_retired(adapter, retired)
        terminal = status
        try:
            self._record_revocation_operation(
                promoted, retired, status=terminal,
                expected_status="revoking",
            )
        except RuntimeError:
            # A concurrent durable state change wins. Never replace an
            # operator reconciliation or another terminal result.
            status, performed = "reconciliation_required", False
            detail = "provider revocation outcome is uncertain; reconcile the recorded operation"
        return status, performed, detail, drain_detail

    def _resume_retirement(self, promoted, retired) -> RotationOutcome:
        """Resume only states known to precede provider-side revocation."""
        status, performed, detail, _drain = self._finish_retirement(
            promoted, retired, self._manager.provider_adapter(promoted.provider))
        self._enter(PHASE_ALREADY_ACTIVE)
        self._enter(PHASE_COMPLETED)
        self._manager._audit.append(
            ts=self._manager._now(), action="rotation_resumed",
            credential_id=promoted.credential_id,
            version=promoted.version, provider=promoted.provider,
            account=promoted.account, actor=self._actor or "unspecified",
            detail=f"provider_revocation_status={status}",
        )
        return self._finish(RotationOutcome(
            success=True, promoted=promoted, retired=retired,
            validation_performed=False,
            validation_detail=(
                "rotation was already promoted; recovery resumed retirement "
                "without revalidating or creating a new version"
            ),
            provider_revocation_performed=performed,
            provider_revocation_detail=detail,
            provider_revocation_status=status,
        ))

    def _revocation_operation_id(self, promoted, retired) -> str:
        return (
            f"rotation-revocation:{promoted.credential_id}:"
            f"{promoted.version}:{retired.credential_id}:{retired.version}"
        )

    def _record_revocation_operation(
        self, promoted, retired, *, status: str,
        expected_status: str | None = None,
        expected_statuses: set[str] | None = None,
    ) -> dict:
        """Durably create/update a secret-free provider revocation record."""
        manager = self._manager
        operation_id = self._revocation_operation_id(promoted, retired)
        existing = manager._store.get_operation(operation_id)
        now = manager._now()
        record = {
            "operation_id": operation_id,
            "kind": "rotation_revocation",
            "provider": retired.provider,
            "account": retired.account,
            "fingerprint": retired.fingerprint,
            "status": status,
            "created_at": (existing.get("created_at", now)
                           if existing is not None else now),
            "updated_at": now,
            "credential_id": retired.credential_id,
            "version": retired.version,
            "related_credential_id": promoted.credential_id,
            "related_version": promoted.version,
            "actor": self._actor or "unspecified",
            # Provider adapters may return arbitrary response text. Keep
            # operation storage content-free and expose only this bounded
            # status vocabulary through operator status.
            "detail": {
                "pending": "provider revocation is pending; automatic replay is prohibited",
                "revoking": "provider revocation call is in progress",
                "verified": "provider confirmed revocation",
                "failed": "provider did not confirm revocation",
                "unsupported": "provider revocation is unsupported",
                "deferred": "provider revocation deferred until drain is confirmed",
                "reconciliation_required": "provider revocation outcome is uncertain; operator reconciliation required; automatic replay is prohibited",
            }.get(status, "provider revocation outcome recorded"),
        }
        if existing is not None:
            identity_fields = (
                "kind", "provider", "account", "fingerprint",
                "credential_id", "version", "related_credential_id",
                "related_version",
            )
            if any(existing.get(key) != record.get(key)
                   for key in identity_fields):
                raise RuntimeError(
                    "rotation operation id conflicts with an existing "
                    "credential operation"
                )
        if existing is None:
            manager._store.put_operation(record)
        elif existing.get("status") == status:
            return existing
        else:
            allowed = set(expected_statuses or ())
            if expected_status is not None:
                allowed.add(expected_status)
            if existing.get("status") not in allowed:
                raise RuntimeError(
                    "rotation operation changed before its next transition"
                )
            updated = manager._store.transition_operation(
                operation_id,
                expected_status=existing["status"],
                status=status,
                updated_at=now,
                detail=record["detail"],
            )
            if updated is None:
                raise RuntimeError(
                    "rotation operation changed before its next transition"
                )
            return updated
        return record

    def _recorded_revocation(self, promoted) -> dict | None:
        """Find the operation tied to this exact promoted credential."""
        matches = [
            operation for operation in self._manager._store.list_operations()
            if operation.get("kind") == "rotation_revocation"
            and operation.get("related_credential_id")
            == promoted.credential_id
            and operation.get("related_version") == promoted.version
        ]
        if not matches:
            return None
        return max(matches, key=lambda operation: (
            float(operation.get("created_at", 0.0)),
            str(operation.get("operation_id", "")),
        ))

    def _stage_or_resume_candidate(
        self, lineage_id: str | None
    ) -> tuple[CredentialRecord, bool]:
        """Reuse an exact latest staged candidate after a pre-promotion crash.

        Candidate lookup and staging share the manager lock so concurrent
        rotations cannot both miss the same recoverable version. Provider
        validation stays outside this lock, per the rotation lock contract.
        """
        manager = self._manager
        wrapped = SecretValue.wrap(self._new_secret)
        with manager._lock:
            if lineage_id is not None:
                by_version = manager._records.get(lineage_id) or {}
                if by_version:
                    latest = by_version[max(by_version)]
                    if (
                        latest.provider == self._provider
                        and latest.account == self._account
                        and latest.status == STATUS_INACTIVE
                        and latest.fingerprint == wrapped.fingerprint()
                    ):
                        try:
                            staged_secret = manager.secret_for(latest)
                        except Exception:
                            staged_secret = None
                        if staged_secret is not None and secret_equals(
                            staged_secret, wrapped
                        ):
                            return latest, True
            return manager.stage_candidate(
                self._provider,
                self._account,
                wrapped,
                lineage_id=lineage_id,
                actor=self._actor,
                expires_at=(manager._now() + self._max_age_seconds
                            if self._max_age_seconds is not None else None),
            ), False

    # -- steps -----------------------------------------------------------------

    def _drain_retired(self, retired) -> str:
        """Wait (bounded) for in-flight leases to release the retired version.

        Returns a human-readable drain outcome. Only the explicit
        ``drained:`` result proves zero leases; timeout or an unavailable
        check must defer provider revocation. Never raises.
        """
        try:
            deadline = time.monotonic() + self._drain_timeout_s
            while True:
                try:
                    remaining = self._manager.inflight_count(
                        retired.credential_id, retired.version)
                except Exception:
                    return "drain check unavailable; zero leases not confirmed"
                if remaining == 0:
                    return "drained: no in-flight leases on retired version"
                if remaining < 0:
                    return ("drain check returned an invalid negative lease "
                            "count; zero leases not confirmed")
                if time.monotonic() >= deadline:
                    return (
                        f"drain timed out with {remaining} in-flight "
                        f"lease(s) remaining"
                    )
                time.sleep(min(0.5, max(0.05, deadline - time.monotonic())))
        except Exception as exc:
            return ("drain check failed; zero leases not confirmed: "
                    f"{type(exc).__name__}")

    def _revoke_retired(
        self, adapter: ProviderCredentialAdapter, retired: CredentialRecord
    ) -> tuple[str, bool, str]:
        """Attempt the provider-side revocation of the retired version,
        returning (status, performed, detail) with an honest status."""
        if not adapter.supports_revoke():
            detail = (
                "provider does not expose a supported credential-revocation "
                "API; the retired key was NOT revoked at the provider"
            )
            return "unsupported", False, detail
        try:
            secret = self._manager.secret_for(retired)
        except Exception:
            secret = None
        try:
            result = adapter.revoke(retired, secret)
        except Exception as exc:
            return "reconciliation_required", False, (
                "provider revocation outcome is uncertain; automatic replay is prohibited"
            )
        if result.performed:
            self._manager._audit.append(
                ts=self._manager._now(),
                action="revoked",
                credential_id=retired.credential_id,
                version=retired.version,
                provider=retired.provider,
                account=retired.account,
                actor=self._actor or "unspecified",
                detail="provider confirmed revocation",
            )
            return "verified", True, "provider confirmed revocation"
        return "failed", False, "provider did not confirm revocation"

    def _abort(
        self, candidate: CredentialRecord, reason: str, *,
        validation_performed: bool = True,
        validation_detail: str = "",
    ) -> RotationOutcome:
        """Abort before promotion while keeping the candidate unassignable."""
        self._enter(PHASE_ABORTED)
        self._manager._audit.append(
            ts=self._manager._now(),
            action=ACTION_ROTATE_FAILED,
            credential_id=candidate.credential_id,
            version=candidate.version,
            provider=candidate.provider,
            account=candidate.account,
            actor=self._actor or "unspecified",
            detail=reason,
        )
        return self._finish(
            RotationOutcome(
                success=False,
                promoted=None,
                retired=None,
                validation_performed=validation_performed,
                validation_detail=validation_detail or reason,
                provider_revocation_performed=False,
                provider_revocation_detail="rotation aborted before promotion",
                failure_reason=reason,
            )
        )


def _validation_from_exception(exc: Exception) -> "ValidationOutcome":
    from gateway.credentials.providers import ValidationOutcome

    return ValidationOutcome(
        performed=True,
        ok=False,
        detail=f"provider validation attempt failed: {type(exc).__name__}",
    )
