"""Read-only early rejection policy for batch submission envelopes."""

from __future__ import annotations

import json
from typing import Any, NamedTuple, Optional


class SubmissionLimitFailure(NamedTuple):
    """A typed first-failure result; HTTP handlers own error framing."""

    kind: str
    observed: int
    maximum: int
    provider: str = ""


def check_submission_limits(
    service: Any,
    policy: dict,
    submission: Any,
) -> Optional[SubmissionLimitFailure]:
    """Apply the shared early limits in their existing order.

    These reads improve rejection feedback; `BatchSubmissionService` and the
    store still own atomic capacity enforcement at durable submission.
    """
    max_active = policy["max_active_jobs"]
    if max_active > 0:
        active = service.active_job_count()
        if active >= max_active:
            return SubmissionLimitFailure(
                "active_jobs", active, max_active)

    profile = policy.get("provider_profiles", {}).get(submission.provider)
    if profile is not None:
        max_provider_active = getattr(profile, "max_active_jobs", None)
        if max_provider_active is not None and max_provider_active > 0:
            active = sum(
                1 for job in service.store.list_jobs()
                if not job.terminal and job.provider == submission.provider)
            if active >= max_provider_active:
                return SubmissionLimitFailure(
                    "provider_active_jobs", active, max_provider_active,
                    submission.provider)
        max_requests = getattr(profile, "max_requests_per_batch", None)
        if (max_requests is not None and max_requests > 0
                and len(submission.requests) > max_requests):
            return SubmissionLimitFailure(
                "provider_request_count", len(submission.requests),
                max_requests, submission.provider)

    max_job_size = policy["max_job_size"]
    if max_job_size > 0 and len(submission.requests) > max_job_size:
        return SubmissionLimitFailure(
            "job_size", len(submission.requests), max_job_size)

    total_bytes = len(json.dumps(
        [dict(request) for request in submission.requests],
        separators=(",", ":"), sort_keys=True).encode("utf-8"))
    max_provider_bytes = (getattr(profile, "max_payload_bytes", None)
                          if profile is not None else None)
    if (max_provider_bytes is not None and max_provider_bytes > 0
            and total_bytes > max_provider_bytes):
        return SubmissionLimitFailure(
            "provider_payload_bytes", total_bytes, max_provider_bytes,
            submission.provider)
    max_total_bytes = policy.get("max_total_payload_bytes", 16 * 1024 * 1024)
    if total_bytes > max_total_bytes:
        return SubmissionLimitFailure(
            "total_payload_bytes", total_bytes, max_total_bytes)
    return None
