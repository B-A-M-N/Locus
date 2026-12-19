"""Application flow for committing a validated batch submission.

HTTP routes bind identity and generation before calling this module. This
owner applies early feedback limits, freezes the submission's generation
policy, and commits through the shared service. The store/service remain the
authoritative owners of atomic capacity and durable state.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Optional

from gateway.batch.submission_limits import check_submission_limits


@dataclass(frozen=True)
class SubmissionFlowResult:
    record: Any = None
    created: bool = False
    status: Optional[int] = None
    code: str = ""
    message: str = ""

    @property
    def accepted(self) -> bool:
        return self.status is None


def submit_validated_batch(*, service: Any, submission: Any,
                           principal: Any, client_key: Any,
                           policy: dict) -> SubmissionFlowResult:
    """Apply common submission policy and persist one validated job.

    Both client and operator endpoints enter here only after their own
    identity, route, and native-executor checks have succeeded.
    """
    failure = check_submission_limits(service, policy, submission)
    if failure is not None:
        return _limit_result(failure)

    profile = policy.get("provider_profiles", {}).get(submission.provider)
    provider_cap = (
        profile.max_active_jobs
        if profile and getattr(profile, "max_active_jobs", None) is not None
        else 0
    )
    submission_policy = submission_policy_from_generation(
        policy, provider_max_active_jobs=provider_cap)
    try:
        record, created = service.submit_job(
            submission=submission,
            principal=principal,
            client_key=client_key,
            policy=submission_policy,
        )
    except Exception as exc:
        result = _submission_error(exc)
        if result is None:
            raise
        return result
    return SubmissionFlowResult(record=record, created=created)


def submission_policy_from_generation(
    policy: dict, *, provider_max_active_jobs: int = 0,
) -> Any:
    """Build the immutable staging snapshot owned by one submission."""
    from gateway.batch.policy import BatchSubmissionPolicy

    return BatchSubmissionPolicy.from_generation_policy(
        policy, provider_max_active_jobs=provider_max_active_jobs)


def _limit_result(failure: Any) -> SubmissionFlowResult:
    if failure.kind == "active_jobs":
        return SubmissionFlowResult(
            status=429, code="batch_capacity_exceeded",
            message=(f"Too many active batch jobs "
                    f"({failure.observed}/{failure.maximum})."))
    if failure.kind == "provider_active_jobs":
        return SubmissionFlowResult(
            status=429, code="batch_capacity_exceeded",
            message=(f"Too many active batch jobs for provider "
                    f"'{failure.provider}' "
                    f"({failure.observed}/{failure.maximum})."))
    if failure.kind == "provider_request_count":
        return SubmissionFlowResult(
            status=400, code="batch_too_large",
            message=(f"Batch job carries {failure.observed} requests; the provider "
                    f"maximum is {failure.maximum}."))
    if failure.kind == "job_size":
        return SubmissionFlowResult(
            status=400, code="batch_too_large",
            message=(f"Batch job carries {failure.observed} requests; "
                    f"the configured maximum is {failure.maximum}."))
    if failure.kind == "provider_payload_bytes":
        return SubmissionFlowResult(
            status=400, code="batch_payload_too_large",
            message=(f"Batch payload is {failure.observed} bytes; the provider "
                    f"maximum is {failure.maximum}."))
    if failure.kind == "total_payload_bytes":
        return SubmissionFlowResult(
            status=400, code="batch_payload_too_large",
            message=(f"Batch payload is {failure.observed} bytes; the configured "
                    f"total cap is {failure.maximum}."))
    raise AssertionError(f"unknown batch submission limit kind: {failure.kind}")


def _submission_error(exc: Exception) -> Optional[SubmissionFlowResult]:
    from gateway.batch.store import (
        BatchCapacityExceeded, BatchStagingError, IdempotencyConflict,
        PayloadStagingTooLarge,
    )
    from gateway.security.auth import (
        AuthenticationFailed, AuthorizationDenied, PrincipalError,
    )
    from gateway.accounting.budget_types import BudgetExceededError
    from gateway.batch.native_common import BatchBudgetNotConfigured

    if isinstance(exc, BatchCapacityExceeded):
        return SubmissionFlowResult(
            status=429, code="batch_capacity_exceeded", message=str(exc))
    if isinstance(exc, PayloadStagingTooLarge):
        return SubmissionFlowResult(status=400, code="batch_payload_too_large", message=str(exc))
    if isinstance(exc, IdempotencyConflict):
        return SubmissionFlowResult(status=409, code="batch_idempotency_conflict", message=str(exc))
    if isinstance(exc, BatchStagingError):
        return SubmissionFlowResult(status=503, code="batch_staging_failed", message=str(exc))
    if isinstance(exc, BudgetExceededError):
        return SubmissionFlowResult(status=429, code="budget_exceeded", message=str(exc))
    if isinstance(exc, BatchBudgetNotConfigured):
        return SubmissionFlowResult(status=503, code="batch_budget_not_configured", message=str(exc))
    if isinstance(exc, AuthenticationFailed):
        return SubmissionFlowResult(status=401, code="invalid_batch_client", message=str(exc))
    if isinstance(exc, AuthorizationDenied):
        return SubmissionFlowResult(status=403, code="batch_authorization_denied", message=str(exc))
    if isinstance(exc, PrincipalError):
        return SubmissionFlowResult(status=exc.status, code=exc.code, message=str(exc))
    return None
