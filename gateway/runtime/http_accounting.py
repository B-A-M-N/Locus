"""Provider usage normalization and operational request recording."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Dict


@dataclass
class UsageRecordContext:
    handler: Any
    client: str
    environment: str
    log_entry: Any
    views: Any


def usage_provenance_fields(result: Any) -> Dict[str, Any]:
    fields: Dict[str, Any] = {}
    usage = getattr(result, "usage", None)
    if usage is None:
        return fields
    for name in ("input_tokens", "output_tokens",
                 "cached_input_tokens", "cache_write_tokens"):
        token = getattr(usage, name, None)
        value = getattr(token, "value", None)
        if value is None:
            continue
        fields[name] = value
        provenance = getattr(
            getattr(token, "provenance", None), "value", "") or ""
        if provenance:
            fields[name + "_provenance"] = provenance
    return fields



def apply_usage_to_log_entry(log_entry: Any, result: Any) -> None:
    from gateway.providers.base import UsageProvenance
    from gateway.usage import (
        _cache_evidence,
        _cache_ratio,
        _cache_usage_anomaly,
    )
    usage = getattr(result, "usage", None)
    if usage is None:
        return

    def _reported(name: str) -> Any:
        token = getattr(usage, name, None)
        if (getattr(token, "provenance", None)
                is UsageProvenance.REPORTED):
            value = getattr(token, "value", None)
            if (isinstance(value, int)
                    and not isinstance(value, bool) and value >= 0):
                return value
        return None

    input_count = _reported("input_tokens")
    if input_count is not None:
        log_entry.actual_input_tokens = input_count
    output_count = _reported("output_tokens")
    if output_count is not None:
        log_entry.actual_output_tokens = output_count
    raw = getattr(usage, "raw", None)
    block = dict(raw) if isinstance(raw, dict) else {}
    evidence = _cache_evidence(block)
    if evidence.anomaly:
        log_entry.cache_usage_anomaly = evidence.anomaly
    if not evidence.reported and evidence.raw is None:
        return
    if (evidence.raw is not None
            and evidence.raw != evidence.authoritative):
        log_entry.raw_cached_input_tokens = evidence.raw
    if evidence.authoritative is not None:
        log_entry.cached_input_tokens = evidence.authoritative
    total = (input_count if input_count is not None else -1)
    log_entry.cache_ratio = _cache_ratio(
        (evidence.authoritative
         if evidence.authoritative is not None else -1),
        total,
    )
    if evidence.authoritative is not None:
        anomaly = _cache_usage_anomaly(
            evidence.authoritative, total)
        if anomaly:
            log_entry.cache_usage_anomaly = anomaly



def record_request_views(context: UsageRecordContext) -> None:
    H = context.handler
    client = context.client
    env = context.environment
    log_entry = context.log_entry
    views = context.views
    try:
        attempts = getattr(log_entry, "physical_attempts", None) or []
        if attempts:
            last = attempts[-1]
            if last.get("downstream_status") is None:
                last["downstream_status"] = (
                    log_entry.downstream_status)
            if not last.get("gateway_error_code"):
                code = log_entry.gateway_error_code or ""
                if code:
                    last["gateway_error_code"] = code
            if last.get("downstream_bytes") is None:
                last["downstream_bytes"] = (
                    log_entry.downstream_bytes)
    except Exception:
        pass
    if views is None:
        return
    try:
        views.record_client_request(
            client,
            tokens=max(0, int(log_entry.actual_output_tokens or 0)),
        )
    except Exception:
        pass
    try:
        status_snapshot = H._ctl().get_status()
        views.set_route_capacity(
            env,
            int(status_snapshot.get("active_upstream", 0)),
            int(status_snapshot.get("active_upstream", 0)),
            int(status_snapshot.get("max_concurrent_global", 0)),
        )
    except Exception:
        pass
