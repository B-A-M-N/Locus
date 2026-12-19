"""Compose durable cancellation intent with native provider cancellation."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable, Optional

from gateway.batch.job import (
    BatchExecutionMode, BatchJobRecord, BatchJobState,
)
from gateway.batch.native_common import (
    BatchCredentialUnavailable, BatchProviderRetryableError,
    BatchProviderTerminalError, BatchUpstreamNotFound,
)


@dataclass(frozen=True)
class ProviderCancellationError:
    status: int
    code: str
    message: str


@dataclass(frozen=True)
class ProviderCancellationResult:
    record: Optional[BatchJobRecord]
    action: str
    error: Optional[ProviderCancellationError] = None


def dispatch_native_provider_cancel(
        record: BatchJobRecord, *, principal: Any, generation: Any,
        policy: Any, executor_factory: Callable[..., Any],
        get_job: Callable[[str], Optional[BatchJobRecord]]) -> ProviderCancellationResult:
    """Issue provider cancellation only for supported native executors.

    The caller must first persist cancellation intent through the batch
    service. If current generation bindings cannot construct the executor or
    the provider outcome is ambiguous, the durable flag remains set for the
    polling/reconciliation owner.
    """
    provider = str(record.provider or "").strip().lower()
    if (record.mode != BatchExecutionMode.NATIVE
            or provider not in ("anthropic", "openai")):
        return ProviderCancellationResult(record, "cancellation_requested")
    if principal is None or generation is None:
        return ProviderCancellationResult(
            record, "cancellation_requested",
            ProviderCancellationError(
                503, "batch_provider_cancel_unavailable",
                "Cancellation intent was recorded, but provider cancellation "
                "could not be dispatched."))

    try:
        executor = executor_factory(
            provider=provider, principal=principal,
            environment=record.environment, generation=generation,
            policy=policy)
    except Exception:
        executor = None
    if executor is None:
        return ProviderCancellationResult(
            get_job(record.job_id), "cancellation_requested",
            ProviderCancellationError(
                503, "batch_provider_cancel_unavailable",
                "Cancellation intent was recorded, but provider cancellation "
                "could not be dispatched."))

    try:
        updated, action = executor.request_cancel(record.job_id)
        current = updated or get_job(record.job_id)
        if current is not None and current.state in (
                BatchJobState.COMPLETED, BatchJobState.FAILED,
                BatchJobState.CANCELLED):
            return ProviderCancellationResult(current, "terminal")
        return ProviderCancellationResult(current, action)
    except BatchUpstreamNotFound:
        updated = get_job(record.job_id)
        if updated is not None and updated.state in (
                BatchJobState.COMPLETED, BatchJobState.FAILED,
                BatchJobState.CANCELLED):
            return ProviderCancellationResult(updated, "terminal")
        return ProviderCancellationResult(
            updated, "cancellation_requested",
            ProviderCancellationError(
                409, "batch_provider_cancel_target_unknown",
                "Cancellation intent was recorded, but the provider batch "
                "could not be confirmed."))
    except BatchProviderRetryableError:
        return ProviderCancellationResult(
            get_job(record.job_id), "cancellation_requested",
            ProviderCancellationError(
                503, "batch_provider_cancel_unavailable",
                "Cancellation intent was recorded, but the provider did not "
                "confirm cancellation. The job remains subject to polling."))
    except BatchCredentialUnavailable:
        return ProviderCancellationResult(
            get_job(record.job_id), "cancellation_requested",
            ProviderCancellationError(
                503, "batch_provider_cancel_unavailable",
                "Cancellation intent was recorded, but the managed provider "
                "credential is unavailable."))
    except BatchProviderTerminalError:
        return ProviderCancellationResult(
            get_job(record.job_id), "cancellation_requested",
            ProviderCancellationError(
                502, "batch_provider_cancel_rejected",
                "Cancellation intent was recorded, but the provider rejected "
                "the cancellation request."))
    except Exception:
        return ProviderCancellationResult(
            get_job(record.job_id), "cancellation_requested",
            ProviderCancellationError(
                503, "batch_provider_cancel_unavailable",
                "Cancellation intent was recorded, but the provider outcome "
                "could not be confirmed."))
