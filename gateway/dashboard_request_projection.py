"""Public, allowlisted projection for one dashboard request summary."""
from __future__ import annotations

import math
from typing import Any, Dict, Optional


REQUEST_SUMMARY_TEXT_LIMITS = {
    "request_id": 128,
    "provider": 128,
    "model": 128,
    "outcome": 64,
    "delivery_outcome": 64,
    "latency_classification": 32,
}


def number(value: Any) -> Optional[float]:
    if isinstance(value, bool):
        return None
    try:
        result = float(value)
        return result if math.isfinite(result) else None
    except (TypeError, ValueError, OverflowError):
        return None


def integer(value: Any, default: Optional[int] = None) -> Optional[int]:
    if isinstance(value, bool):
        return default
    try:
        return int(value)
    except (TypeError, ValueError, OverflowError):
        return default


def bounded_text(value: Any, limit: int) -> str:
    if isinstance(value, (dict, list, tuple)) or value is None:
        return ""
    return str(value)[:limit]


def project_request_summary(logical_id: Any, completed: Any,
                            payload: Dict[str, Any]) -> Dict[str, Any]:
    """Return only approved, bounded request-summary fields."""
    item = payload
    return {
        "request_id": bounded_text(
            logical_id, REQUEST_SUMMARY_TEXT_LIMITS["request_id"]),
        "timestamp": number(completed),
        "provider": bounded_text(
            item.get("provider"), REQUEST_SUMMARY_TEXT_LIMITS["provider"]),
        "model": bounded_text(
            item.get("model"), REQUEST_SUMMARY_TEXT_LIMITS["model"]),
        "outcome": bounded_text(
            item.get("final_gateway_outcome"),
            REQUEST_SUMMARY_TEXT_LIMITS["outcome"]),
        "duration_ms": number(item.get("duration_ms")),
        "admission_wait_ms": number(item.get("admission_wait_ms")),
        "upstream_service_ms": number(item.get("upstream_service_ms")),
        "delivery_outcome": bounded_text(
            item.get("downstream_outcome"),
            REQUEST_SUMMARY_TEXT_LIMITS["delivery_outcome"]),
        "attempt_count": integer(item.get("physical_attempt_count"), 0),
        "input_tokens": item.get("input_tokens"),
        "estimated_input_tokens": item.get("estimated_input_tokens"),
        "admission_token_weight": item.get("admission_token_weight"),
        "cached_input_tokens": item.get("cache_read_tokens"),
        "cache_read_provenance": item.get("cache_read_provenance", "absent"),
        "output_tokens": item.get("output_tokens"),
        "output_tokens_provenance": item.get(
            "output_tokens_provenance", "absent"),
        "cache_write_tokens": item.get("cache_write_tokens"),
        "cache_write_provenance": item.get("cache_write_provenance", "absent"),
        "cache_eligible_input_tokens": item.get(
            "cache_eligible_input_tokens"),
        "cache_eligible_input_provenance": item.get(
            "cache_eligible_input_provenance", "absent"),
        "cache_anomaly": item.get("cache_anomaly", ""),
        "context_prompt_estimate": item.get("context_prompt_estimate"),
        "context_prompt_upper_bound": item.get("context_prompt_upper_bound"),
        "context_reserved_output_tokens": item.get(
            "context_reserved_output_tokens"),
        "context_estimation_basis": item.get(
            "context_estimation_basis", "unknown"),
        "context_capacity": item.get("context_capacity", "unknown"),
        "input_policy_limit": item.get("input_policy_limit"),
        "input_policy_limit_source": item.get("input_policy_limit_source", "unset"),
        "uncached_input_tokens": (
            max(0, item["input_tokens"] - item["cache_read_tokens"])
            if isinstance(item.get("input_tokens"), int)
            and isinstance(item.get("cache_read_tokens"), int)
            and item.get("cache_read_provenance") == "reported"
            else None),
        "caller_identity": item.get("caller_identity", ""),
        "caller_identity_mode": item.get("caller_identity_mode", "unknown"),
        "client_key_id": item.get("client_key_id", ""),
        "peer_address": item.get("peer_address", ""),
        "peer_port": item.get("peer_port", 0),
        "source_ip": item.get("source_ip", ""),
        "source_ip_evidence": item.get("source_ip_evidence", "unknown"),
        "client_machine_label": item.get("client_machine_label", ""),
        "client_machine_evidence": item.get("client_machine_evidence", "unknown"),
        "provider_destination_host": item.get("provider_destination_host", ""),
        "upstream_peer_address": item.get("upstream_peer_address", ""),
        "outbound_local_address": item.get("outbound_local_address", ""),
        "public_egress_address": item.get("public_egress_address", ""),
        "outbound_address_evidence": item.get(
            "outbound_address_evidence", "unknown"),
        "muse_instance_id": item.get("muse_instance_id", ""),
        "muse_session_id": item.get("muse_session_id", ""),
        "resolved_model": item.get("resolved_model", ""),
        "request_fingerprint": item.get("request_fingerprint", ""),
        "input_policy_state": item.get("input_policy_state", "not_evaluated"),
        "estimated_request_cost_usd": item.get("estimated_request_cost_usd"),
        "request_cost_provenance": item.get(
            "request_cost_provenance", "unavailable"),
        "request_cost_warning": item.get("request_cost_warning", False),
        "latency_classification": bounded_text(
            item.get("latency_classification") or "UNKNOWN",
            REQUEST_SUMMARY_TEXT_LIMITS["latency_classification"]),
    }
