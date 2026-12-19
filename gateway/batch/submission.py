"""Validate batch submission envelopes and bind their pinned capacity scope."""
from __future__ import annotations

import json
from collections.abc import Mapping
from typing import Any
from uuid import uuid4

from gateway.batch.execution_context import resolve_batch_capacity_scope
from gateway.batch.job import BatchExecutionMode
from gateway.batch.service import BatchSubmission


def validate_batch_submission(data: Mapping, *, principal: str,
                              environment: str, mode: BatchExecutionMode,
                              generation: Any) -> BatchSubmission:
    """Validate a parsed envelope and bind it to one runtime generation."""
    provider = data.get("provider")
    account = data.get("account")
    idempotency_key = data.get("idempotency_key", "")
    requests = data.get("requests")
    if not isinstance(provider, str) or not provider or len(provider) > 96:
        raise ValueError("'provider' must be a non-empty string")
    if not isinstance(account, str) or not account or len(account) > 96:
        raise ValueError("'account' must be a non-empty string")
    if idempotency_key is None:
        idempotency_key = ""
    if not isinstance(idempotency_key, str) or len(idempotency_key) > 200:
        raise ValueError("'idempotency_key' must be a string <= 200 chars")
    if not isinstance(requests, list) or not requests:
        raise ValueError("'requests' must be a non-empty array")
    if any(not isinstance(item, Mapping) for item in requests):
        raise ValueError("every request must be a JSON object")

    for item in requests:
        try:
            size = len(json.dumps(
                dict(item), separators=(",", ":")).encode("utf-8"))
        except (TypeError, ValueError):
            raise ValueError("every request must be JSON-serializable")
        if size > 1_000_000:
            raise ValueError("each request must be at most 1MB serialized")
        model = item.get("model")
        if model is not None and (not isinstance(model, str) or len(model) > 200):
            raise ValueError("'model' must be a string <= 200 chars")

    declared_models = sorted({
        str(item.get("model") or "").strip()
        for item in requests
        if isinstance(item, Mapping) and str(item.get("model") or "").strip()
    })
    model = declared_models[0] if declared_models else ""
    if len(declared_models) > 1:
        raise ValueError(
            "a native batch job may declare only one executable model "
            "(got %d: %s); one model-scoped capacity permit cannot "
            "represent independent per-model ceilings"
            % (len(declared_models), ", ".join(declared_models)))
    scope = resolve_batch_capacity_scope(
        model=model, provider=str(provider), account=str(account),
        environment=environment, generation=generation)
    return BatchSubmission(
        client=principal,
        environment=environment,
        provider=str(provider),
        account=str(account),
        idempotency_key=str(idempotency_key or ""),
        mode=mode,
        requests=[dict(item) for item in requests],
        job_id=str(uuid4().hex),
        model=scope["model"],
        models=declared_models,
        target_id=scope["target_id"],
        endpoint=scope["endpoint"],
        credential_scope=scope["credential_scope"],
        runtime_generation=scope["runtime_generation"],
    )
