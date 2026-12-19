"""Canonical JSON and SQLite-row codec for durable batch job records."""
from __future__ import annotations

import json
from typing import Any, Dict, Mapping, Optional, Sequence

from gateway.batch.job import (
    BatchExecutionMode,
    BatchJobRecord,
    BatchJobState,
    BatchRecordCorruptionError,
    BatchRequestResult,
    JobUsageSummary,
)


def serialize(value: Any) -> str:
    return json.dumps(value, separators=(",", ":"), sort_keys=True)


def deserialize(value: Optional[str]) -> Any:
    if not value:
        return None
    try:
        return json.loads(value)
    except (json.JSONDecodeError, TypeError, ValueError):
        return None


def execution_mode(value: Any) -> BatchExecutionMode:
    for mode in BatchExecutionMode:
        if mode.value == value:
            return mode
    raise BatchRecordCorruptionError(
        f"unknown persisted batch execution mode {value!r}")


def job_state(value: Any) -> BatchJobState:
    for state in BatchJobState:
        if state.value == value:
            return state
    raise BatchRecordCorruptionError(
        f"unknown persisted batch job state {value!r}")


def hydrate(row: Mapping[str, Any],
            result_rows: Sequence[Mapping[str, Any]]) -> BatchJobRecord:
    """Map one persisted job and its already-ordered result rows to a record.

    Optional capacity columns and ``submit_attempts`` default for historical
    rows. SQL access, result ordering, and transaction ownership stay in the
    store and its result repository.
    """
    keys = row.keys()
    record = BatchJobRecord(
        job_id=str(row["job_id"]),
        client=str(row["client"]),
        environment=str(row["environment"]),
        provider=str(row["provider"]),
        account=str(row["account"]),
        mode=execution_mode(row["mode"]),
        state=job_state(row["state"]),
        idempotency_key=str(row["idempotency_key"]),
        upstream_batch_id=str(row["upstream_batch_id"]),
        submit_attempts=(int(row["submit_attempts"] or 0)
                         if "submit_attempts" in keys else 0),
        cancel_requested=bool(row["cancel_requested"]),
        requests=deserialize(row["requests_json"]) or [],
        usage=JobUsageSummary.from_dict(deserialize(row["usage_json"])),
        created_at=float(row["created_at"]),
        updated_at=float(row["updated_at"]),
        request_count=int(row["request_count"] or 0),
        model=(str(row["capacity_model"] or "")
               if "capacity_model" in keys else ""),
        models=(list(deserialize(row["capacity_models_json"]) or [])
                if "capacity_models_json" in keys else []),
        target_id=(str(row["capacity_target_id"] or "")
                   if "capacity_target_id" in keys else ""),
        endpoint=(str(row["capacity_endpoint"] or "")
                  if "capacity_endpoint" in keys else ""),
        credential_scope=(str(row["capacity_credential_scope"] or "")
                          if "capacity_credential_scope" in keys else ""),
        runtime_generation=(int(row["capacity_runtime_generation"] or 0)
                            if "capacity_runtime_generation" in keys else 0),
    )
    record.results = [
        BatchRequestResult.from_dict(item)
        for item in (deserialize(result["result_json"]) for result in result_rows)
        if isinstance(item, dict)
    ]
    return record
