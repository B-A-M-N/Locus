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
from typing import TYPE_CHECKING, List, Optional
import time

from gateway.credentials.audit import (
    ACTION_ROTATED,
    ACTION_ROTATE_FAILED,
)
from gateway.credentials.providers import ProviderCredentialAdapter
from gateway.credentials.store import CredentialRecord, SecretValue

if TYPE_CHECKING:  # pragma: no cover - type-check only
    from gateway.credentials.manager import CredentialManager


#: Transaction phases, recorded in order on the transaction object.
PHASE_CANDIDATE_STAGED = "candidate_staged"
PHASE_VALIDATED = "validated"
PHASE_VALIDATION_UNAVAILABLE = "validation_unavailable"
PHASE_PROMOTED = "promoted"
PHASE_DRAINING = "draining"
PHASE_PROVIDER_REVOKED = "provider_revoked"
PHASE_COMPLETED = "completed"
PHASE_ABORTED = "aborted"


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
        }


class RotationTransaction:
    """Runs the five-step rotation against a `CredentialManager`.

    The manager lock is never held across provider I/O: validation and
    provider-side revocation happen outside the lock; only the promotion
    (step 3) is atomic under the lock. Concurrent rotations of the same
    lineage serialize at the promotion step.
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
    ) -> None:
        self._manager = manager
        self._provider = provider
        self._account = account
        self._new_secret = new_secret
        self._actor = actor
        #: Emergency revocation revokes the retired key immediately and
        #: may interrupt in-flight work. Normal rotation drains first.
        self._emergency = bool(emergency)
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

        # Step 0: resolve the lineage this rotation replaces.
        lineage_id, current = manager._current_lineage(self._provider, self._account)

        # Step 1: replacement secret as a NEW version, initially inactive.
        candidate = manager.stage_candidate(
            self._provider,
            self._account,
            self._new_secret,
            lineage_id=lineage_id,
            actor=actor,
        )
        self._enter(PHASE_CANDIDATE_STAGED)

        # Step 2: authorized, minimal-cost provider-side validation — when
        # the provider supports it. Otherwise degrade honestly: proceed,
        # recording that validation was NOT performed and why.
        adapter = manager.provider_adapter(self._provider)
        if adapter.supports_validate():
            try:
                secret = manager.secret_for(candidate)
            except Exception:
                secret = None
            try:
                validation = adapter.validate(candidate, secret)
            except Exception as exc:
                validation = _validation_from_exception(exc)
            if not validation.ok:
                return self._abort(
                    candidate,
                    f"candidate validation failed: {validation.detail}",
                )
            validation_performed = validation.performed
            validation_detail = validation.detail
            self._enter(PHASE_VALIDATED)
        else:
            validation_performed = False
            validation_detail = (
                f"provider '{self._provider}' does not expose a supported "
                "credential-validation API; the candidate was promoted "
                "WITHOUT provider-side verification"
            )
            self._enter(PHASE_VALIDATION_UNAVAILABLE)

        # Step 3: atomic promotion; new assignments move to the new
        # version immediately.
        promoted, retired = manager.activate(
            candidate.credential_id, candidate.version, actor=actor
        )
        self._enter(PHASE_PROMOTED)

        # Step 4: draining — existing leases keep the old version's
        # secret until they release it. Revocation must wait for
        # in-flight use to drain (bounded); revoking underneath live
        # requests would break them. Emergency revocation skips the
        # drain explicitly and may interrupt in-flight work.
        self._enter(PHASE_DRAINING)
        drain_detail = "no prior version to drain"
        if retired is not None and not self._emergency:
            drain_detail = self._drain_retired(retired)

        # Step 5: revoke the old key at the provider and record the
        # outcome honestly.
        revocation_performed = False
        revocation_detail = "no prior version existed to revoke (bootstrap rotation)"
        if retired is not None:
            if not self._emergency and "timed out" in drain_detail:
                # Leases still in flight: do NOT revoke underneath
                # them. The retired version stays resolvable for
                # draining leases; a later rotation purges it.
                revocation_detail = (
                    f"provider revocation deferred: {drain_detail}"
                )
            else:
                revocation_performed, revocation_detail = self._revoke_retired(
                    adapter, retired
                )
            self._enter(PHASE_PROVIDER_REVOKED)

        outcome = RotationOutcome(
            success=True,
            promoted=promoted,
            retired=retired,
            validation_performed=validation_performed,
            validation_detail=validation_detail,
            provider_revocation_performed=revocation_performed,
            provider_revocation_detail=revocation_detail,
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

    # -- steps -----------------------------------------------------------------

    def _drain_retired(self, retired) -> str:
        """Wait (bounded) for in-flight leases to release the retired version.

        Returns a human-readable drain outcome. Never raises; a timeout
        defers provider revocation rather than breaking live requests.
        """
        try:
            deadline = time.monotonic() + self._drain_timeout_s
            while True:
                try:
                    remaining = self._manager.inflight_count(
                        retired.credential_id, retired.version)
                except Exception:
                    return "drain check unavailable; assuming drained"
                if remaining <= 0:
                    return "drained: no in-flight leases on retired version"
                if time.monotonic() >= deadline:
                    return (
                        f"drain timed out with {remaining} in-flight "
                        f"lease(s) remaining"
                    )
                time.sleep(min(0.5, max(0.05, deadline - time.monotonic())))
        except Exception as exc:
            return f"drain check failed: {type(exc).__name__}"

    def _revoke_retired(
        self, adapter: ProviderCredentialAdapter, retired: CredentialRecord
    ) -> tuple[bool, str]:
        """Attempt the provider-side revocation of the retired version,
        returning (performed, detail) with an honest detail either way."""
        if not adapter.supports_revoke():
            detail = (
                "provider does not expose a supported credential-revocation "
                "API; the retired key was NOT revoked at the provider"
            )
            return False, detail
        try:
            secret = self._manager.secret_for(retired)
        except Exception:
            secret = None
        try:
            result = adapter.revoke(retired, secret)
        except Exception as exc:
            return False, (
                "provider-side revocation attempt failed: "
                f"{type(exc).__name__}"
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
                detail=f"provider-side revocation performed: {result.detail}",
            )
            return True, result.detail
        return False, result.detail

    def _abort(
        self, candidate: CredentialRecord, reason: str
    ) -> RotationOutcome:
        """Validation failed: the candidate stays INACTIVE (never
        assignable), the currently active version is untouched, and the
        failure is audited."""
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
                validation_performed=True,
                validation_detail=reason,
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
