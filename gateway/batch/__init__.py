"""First-class asynchronous batch inference.

Reuses Locus's existing authorization, admission, provider, capability, and
durable-store infrastructure instead of building a parallel execution engine.

- :mod:`gateway.batch.job` -- durable job record / result / usage model.
- :mod:`gateway.batch.store` -- the single durable authority for job
  lifecycle and idempotency.
- :mod:`gateway.batch.service` -- fail-closed submission and the
  gateway-managed execution strategy over the existing inference path.

Native batch delegation is capability-gated per provider/credential via
:data:`gateway.providers.types.FEATURE_NATIVE_BATCH`; a provider that does
not declare it uses the gateway-managed strategy only.
"""
from gateway.batch.job import (
    BatchExecutionMode, BatchJobRecord, BatchJobState, BatchRequestResult,
    JobUsageSummary, RequestOutcome, UsageFigure, UsageProvenance,
)
from gateway.batch.service import (
    BatchJobAlreadyTerminal, BatchJobNotFound, BatchSubmission,
    BatchSubmissionService,
)
from gateway.batch.store import BatchJobStore, default_job_store_path

__all__ = [
    "BatchExecutionMode", "BatchJobAlreadyTerminal", "BatchJobNotFound",
    "BatchJobRecord", "BatchJobState",
    "BatchJobStore", "BatchRequestResult", "BatchSubmission",
    "BatchSubmissionService", "JobUsageSummary", "RequestOutcome",
    "UsageFigure", "UsageProvenance", "default_job_store_path",
]