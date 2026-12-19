"""Bounded, content-free HTTP projections for durable batch job records."""

from __future__ import annotations

from collections import Counter
from collections.abc import Sequence
from typing import Any, Dict

from gateway.batch.job import BatchRequestResult, RequestOutcome


DETAIL_RESULTS_CAP = 400


def result_counts(results: Sequence[BatchRequestResult]) -> Dict[str, int]:
    """Summarize terminal outcomes without exposing request or response data."""
    counts = Counter(result.outcome.value for result in results)
    return {
        "total": len(results),
        "completed": counts.get(RequestOutcome.COMPLETED.value, 0),
        "failed": counts.get(RequestOutcome.FAILED.value, 0),
        "uncertain": counts.get(RequestOutcome.UNCERTAIN.value, 0),
        "cancelled": counts.get(RequestOutcome.CANCELLED.value, 0),
    }


def job_summary(record: Any) -> Dict[str, Any]:
    """Return the allowlisted bounded summary used by operator list pages."""
    return {
        "job_id": record.job_id,
        "client": record.client,
        "provider": record.provider,
        "account": record.account,
        "environment": record.environment,
        "mode": record.mode.value,
        "state": record.state.value,
        "cancel_requested": record.cancel_requested,
        "request_count": record.request_count,
        "upstream_batch_id": getattr(record, "upstream_batch_id", ""),
        "submit_attempts": int(getattr(record, "submit_attempts", 0) or 0),
        "results": result_counts(record.results),
        "usage": record.usage.to_dict(),
        "created_at": record.created_at,
        "updated_at": record.updated_at,
    }


def job_detail(record: Any) -> Dict[str, Any]:
    """Return an allowlisted detail projection with a bounded result window."""
    results = record.results
    truncated = len(results) > DETAIL_RESULTS_CAP
    shown = [
        {
            "index": result.index,
            "outcome": result.outcome.value,
            "status": result.status,
            "provider": result.provider,
            "account": result.account,
            "model": result.model,
            "error_kind": result.error_kind,
            "error_code": result.error_code,
            "duration_ms": result.duration_ms,
            "usage": result.usage.to_dict(),
        }
        for result in results[:DETAIL_RESULTS_CAP]
    ]
    return {
        "job_id": record.job_id,
        "client": record.client,
        "provider": record.provider,
        "account": record.account,
        "environment": record.environment,
        "mode": record.mode.value,
        "state": record.state.value,
        "idempotency_key": record.idempotency_key,
        "upstream_batch_id": record.upstream_batch_id,
        "cancel_requested": record.cancel_requested,
        "request_count": record.request_count,
        "requests": [
            {"index": item.get("index"), "model": item.get("model")}
            for item in (record.requests or [])
        ],
        "results": shown,
        "results_truncated": truncated,
        "result_summary": result_counts(record.results),
        "usage": record.usage.to_dict(),
        "created_at": record.created_at,
        "updated_at": record.updated_at,
    }
