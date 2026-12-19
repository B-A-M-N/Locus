"""The submission's OWN staging policy -- immutable, per-generation.

ONE mutable resource, one writer: the staging caps and TTL belong to
the SUBMISSION, not to the process-wide
:class:`~gateway.batch.service.BatchSubmissionService`. The service is
shared across runtime generations, so a handler that wrote its
generation's policy onto the shared service let a submission staged
under generation A be committed with generation B's caps and retention
-- whichever generation applied policy last won.

The handler therefore builds ONE frozen snapshot from the request's
pinned generation and passes it into
:meth:`~gateway.batch.service.BatchSubmissionService.submit_job`. The
values are validated here, once, at construction: a corrupt numeric
policy fails closed before any durable write, exactly as the store's
validators require.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping

from gateway.batch.store import (
    BatchStagingError, _validate_cap, _validate_ttl,
)

__all__ = ["BatchSubmissionPolicy"]


@dataclass(frozen=True)
class BatchSubmissionPolicy:
    """The staging and capacity policy ONE submission is committed under.

    Constructed from the submission's pinned runtime generation's batch
    policy (plus the provider profile, where one exists). Immutable by
    design: a reload replaces the object; it never rewrites a snapshot
    another request is already holding.
    """

    max_staged_payload_bytes: int
    staging_ttl_seconds: float
    max_active_jobs: int = 0
    max_provider_active_jobs: int = 0

    def __post_init__(self) -> None:
        # Fail closed on corrupt numeric policy: bool/str/out-of-range
        # are rejected here, before any durable write can observe them.
        try:
            object.__setattr__(
                self, "max_staged_payload_bytes",
                _validate_cap(self.max_staged_payload_bytes))
            object.__setattr__(
                self, "staging_ttl_seconds",
                _validate_ttl(self.staging_ttl_seconds))
            object.__setattr__(
                self, "max_active_jobs", max(0, int(self.max_active_jobs)))
            object.__setattr__(
                self, "max_provider_active_jobs",
                max(0, int(self.max_provider_active_jobs)))
        except ValueError as exc:
            raise BatchStagingError(str(exc)) from exc

    @classmethod
    def from_generation_policy(
        cls,
        policy: Mapping[str, Any],
        *,
        provider_max_active_jobs: int = 0,
    ) -> "BatchSubmissionPolicy":
        """Snapshot the handler's batch policy dict for ONE submission.

        ``policy`` is the dict ``GatewayBatchMixin._batch_policy`` builds
        from the pinned generation's config. The provider profile's
        ``max_active_jobs`` (already resolved by the caller) travels with
        the snapshot so a replay of the same submission cannot observe a
        different provider cap after a reload.
        """
        return cls(
            max_staged_payload_bytes=policy.get(
                "max_total_payload_bytes", 16 * 1024 * 1024),
            staging_ttl_seconds=policy.get(
                "staging_retention_seconds", 86400.0),
            max_active_jobs=policy.get("max_active_jobs", 0),
            max_provider_active_jobs=provider_max_active_jobs,
        )
