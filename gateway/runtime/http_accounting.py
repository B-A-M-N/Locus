"""Provider usage normalization and operational request recording."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Dict, Mapping


@dataclass
class UsageRecordContext:
    handler: Any
    client: str
    environment: str
    log_entry: Any
    views: Any
    controller: Any = None


def usage_provenance_fields(result: Any) -> Dict[str, Any]:
    fields: Dict[str, Any] = {}
    usage = getattr(result, "usage", None)
    if usage is None:
        return fields
    for name in ("input_tokens", "output_tokens",
                 "cached_input_tokens", "cache_read_tokens",
                 "cache_write_tokens"):
        token = getattr(usage, name, None)
        value = getattr(token, "value", None)
        if value is None:
            continue
        fields[name] = value
        provenance = getattr(
            getattr(token, "provenance", None), "value", "") or ""
        if provenance:
            fields[name + "_provenance"] = provenance
    cache = _cache_telemetry(result, usage)
    raw = getattr(usage, "raw", {})
    raw_cache_fields: Dict[str, Any] = {}
    if isinstance(raw, Mapping):
        from gateway.usage import CACHE_TELEMETRY_FIELDS
        for field in CACHE_TELEMETRY_FIELDS:
            value = raw
            for part in field.split("."):
                value = value.get(part) if isinstance(value, Mapping) else None
            if isinstance(value, bool) or (isinstance(value, int) and value >= 0):
                raw_cache_fields[field] = value
    fields.update({
        "cache_observation_state": cache.observation_state,
        "cache_read_provenance": cache.read_provenance,
        "cache_write_provenance": cache.write_provenance,
        "cache_accounting_basis": cache.accounting_basis,
        "cache_eligible_input_provenance": cache.eligible_input_provenance,
        "raw_cache_fields": raw_cache_fields,
    })
    if cache.read_tokens is not None:
        fields["cache_read_tokens"] = cache.read_tokens
    if cache.raw_read_tokens is not None:
        fields["raw_cache_read_tokens"] = cache.raw_read_tokens
    if cache.write_tokens is not None:
        fields["cache_write_tokens"] = cache.write_tokens
    if cache.raw_write_tokens is not None:
        fields["raw_cache_write_tokens"] = cache.raw_write_tokens
    if cache.eligible_input_tokens is not None:
        fields["cache_eligible_input_tokens"] = cache.eligible_input_tokens
    if cache.anomaly:
        fields["cache_usage_anomaly"] = cache.anomaly
    for source_name, field_name in (
        ("opencode_cost_usd", "opencode_cost_usd"),
        ("opencode_list_cost_usd", "opencode_list_cost_usd"),
        ("opencode_allowance_usd", "opencode_allowance_usd"),
    ):
        value = getattr(usage, source_name, None)
        if value is not None:
            fields[field_name] = str(value)
    billing_source = str(getattr(usage, "opencode_billing_source", "") or "")
    if billing_source:
        fields["opencode_billing_source"] = billing_source
    estimated = getattr(usage, "opencode_cost_estimated", None)
    if isinstance(estimated, bool):
        fields["opencode_cost_estimated"] = estimated
    return fields



def apply_usage_to_log_entry(log_entry: Any, result: Any) -> None:
    from gateway.providers.base import UsageProvenance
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
    cache = _cache_telemetry(result, usage)
    log_entry.raw_cache_fields = usage_provenance_fields(result).get(
        "raw_cache_fields", {})
    log_entry.cache_observation_state = cache.observation_state
    log_entry.cache_read_provenance = cache.read_provenance
    log_entry.cache_write_provenance = cache.write_provenance
    log_entry.cache_accounting_basis = cache.accounting_basis
    log_entry.cache_eligible_input_provenance = (
        cache.eligible_input_provenance)
    log_entry.cache_read_tokens = (
        cache.read_tokens if cache.read_tokens is not None else -1)
    log_entry.cache_write_tokens = (
        cache.write_tokens if cache.write_tokens is not None else -1)
    log_entry.cache_eligible_input_tokens = (
        cache.eligible_input_tokens
        if cache.eligible_input_tokens is not None else -1)
    log_entry.raw_cache_read_tokens = (
        cache.raw_read_tokens if cache.raw_read_tokens is not None else -1)
    log_entry.raw_cache_write_tokens = (
        cache.raw_write_tokens if cache.raw_write_tokens is not None else -1)
    # Keep the former cache field names as compatibility aliases.
    log_entry.cached_input_tokens = log_entry.cache_read_tokens
    log_entry.raw_cached_input_tokens = log_entry.raw_cache_read_tokens
    log_entry.cache_usage_anomaly = cache.anomaly or ""
    for name in (
        "opencode_cost_usd", "opencode_list_cost_usd",
        "opencode_allowance_usd",
    ):
        value = getattr(usage, name, None)
        setattr(log_entry, name, str(value) if value is not None else "")
    log_entry.opencode_billing_source = str(
        getattr(usage, "opencode_billing_source", "") or "")
    estimated = getattr(usage, "opencode_cost_estimated", None)
    log_entry.opencode_cost_estimated = (
        estimated if isinstance(estimated, bool) else None)
    eligible, read = cache.eligible_input_tokens, cache.read_tokens
    if (cache.observation_state in {"HIT", "MISS"}
            and cache.eligible_input_provenance == "reported"
            and eligible is not None and eligible > 0 and read is not None):
        log_entry.cache_ratio = read / eligible
    else:
        log_entry.cache_ratio = -1.0


def _cache_telemetry(result: Any, usage: Any):
    """Return normalized cache evidence; never parse provider raw usage here."""
    from gateway.providers.base import CacheTelemetry, TokenCount, UsageProvenance

    cache = getattr(usage, "cache_telemetry", None)
    has_fields = any(getattr(usage, name, None) is not None for name in (
        "cache_read_tokens", "cached_input_tokens", "cache_write_tokens"))
    if isinstance(cache, CacheTelemetry) and (
            cache.observation_state != "UNKNOWN" or not has_fields):
        return cache

    read = (getattr(usage, "cache_read_tokens", None)
            or getattr(usage, "cached_input_tokens", None))
    write = getattr(usage, "cache_write_tokens", None)
    input_tokens = getattr(usage, "input_tokens", None)
    provider = str(
        getattr(getattr(result, "target", None), "provider", "")
        or getattr(result, "adapter_name", "") or "")
    if "anthropic" in provider.lower():
        if all(token is not None
               and getattr(token, "provenance", None) is UsageProvenance.REPORTED
               for token in (input_tokens, read, write)):
            eligible = TokenCount(
                input_tokens.value + read.value + write.value,
                UsageProvenance.REPORTED,
            )
        else:
            eligible = None
        basis = "anthropic_input_plus_cache_read_plus_cache_write"
    else:
        eligible = input_tokens
        basis = "reported_input_includes_cache_read"
    return CacheTelemetry.from_tokens(
        read=read, write=write, eligible_input=eligible,
        accounting_basis=basis,
    )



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
        controller = (context.controller if context.controller is not None
                      else H._ctl())
        status_snapshot = controller.get_status()
        views.set_route_capacity(
            env,
            int(status_snapshot.get("active_upstream", 0)),
            int(status_snapshot.get("active_upstream", 0)),
            int(status_snapshot.get("max_concurrent_global", 0)),
        )
    except Exception:
        pass
