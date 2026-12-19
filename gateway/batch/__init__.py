"""First-class asynchronous batch inference.

Reuses Locus's existing authorization, admission, provider, capability, and
durable-store infrastructure instead of building a parallel execution engine.

- :mod:`gateway.batch.job` -- durable job record / result / usage model.
- :mod:`gateway.batch.store` -- the single durable authority for job
  lifecycle and idempotency.
- :mod:`gateway.batch.service` -- fail-closed submission and the
  gateway-managed execution strategy over the existing inference path.

Native batch delegation requires BOTH a provider capability declaration
(:data:`gateway.providers.types.FEATURE_NATIVE_BATCH`) AND an operator
allowlist entry (``batch_native_providers``); a provider that does not
declare it, or is not allowlisted, uses the gateway-managed strategy only.
See ``gateway/batch/README.md`` for the state machine and contracts.
"""
from gateway.batch.job import (
    MICRODOLLARS_PER_USD, BatchExecutionMode, BatchJobRecord, BatchJobState,
    BatchRecordCorruptionError, BatchRequestResult, JobUsageSummary,
    RequestOutcome, UsageFigure, UsageProvenance, micros_to_usd,
    reserve_micros_from_usd, usd_to_micros,
)
from gateway.batch.policy import BatchSubmissionPolicy
from gateway.batch.service import (
    BatchJobAlreadyClaimed, BatchJobAlreadyTerminal, BatchJobNotFound,
    BatchJobNotRunnable, BatchSubmission, BatchSubmissionService,
    RetentionResult, RetentionStageResult,
)
from gateway.batch.openrouter_executor import OpenRouterNativeBatchExecutor
from gateway.batch.anthropic_executor import AnthropicNativeBatchExecutor
from gateway.batch.openai_executor import OpenAINativeBatchExecutor
from gateway.batch.budget import BatchBudget, reserve_batch_budget
from gateway.batch.headroom import ForegroundHeadroomGuard
from gateway.batch.supervisor import NativeBatchSupervisor
from gateway.batch.native_common import BatchResultArtifactError
from gateway.batch.store import (
    BatchExecutorAuthority, BatchJobStore, BatchPayloadCleanupError,
    BatchStagingError, IdempotencyConflict, PayloadStagingTooLarge,
    default_job_store_path,
)
__all__ = [
    "MICRODOLLARS_PER_USD", "AnthropicNativeBatchExecutor",
    "BatchBudget", "BatchExecutionMode", "BatchJobAlreadyClaimed",
    "BatchJobAlreadyTerminal", "BatchJobNotFound", "BatchJobNotRunnable",
    "BatchJobRecord", "BatchJobState",
    "BatchJobStore", "BatchPayloadCleanupError", "BatchRecordCorruptionError", "BatchRequestResult",
    "BatchResultArtifactError", "BatchStagingError", "BatchSubmission",
    "BatchSubmissionService", "ForegroundHeadroomGuard", "JobUsageSummary",
    "RetentionResult", "RetentionStageResult",
    "OpenAINativeBatchExecutor", "OpenRouterNativeBatchExecutor",
    "PayloadStagingTooLarge",
    "IdempotencyConflict", "RequestOutcome", "UsageFigure", "UsageProvenance",
    "default_job_store_path",
    "micros_to_usd", "reserve_batch_budget", "reserve_micros_from_usd", "usd_to_micros",
]
