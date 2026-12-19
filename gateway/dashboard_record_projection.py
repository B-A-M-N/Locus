"""Allowlisted, secret-safe request and attempt record projections."""
from __future__ import annotations

import hashlib
import ipaddress
import json
import math
import re
from typing import Any, Dict, List, Optional, Sequence, Tuple

from gateway.observability.logentry import client_correlation_id


def _safe_text(value: Any, limit: int = 512) -> str:
    if value is None:
        return ""
    if isinstance(value, (dict, list, tuple)):
        return ""
    return str(value)[:limit]


def _safe_ip(value: Any) -> str:
    if not isinstance(value, str) or len(value) > 128:
        return ""
    try:
        return ipaddress.ip_address(value.strip()).compressed
    except ValueError:
        return ""


def _safe_hostname(value: Any) -> str:
    if not isinstance(value, str) or not value or len(value) > 253:
        return ""
    if any(char.isspace() or ord(char) < 32 for char in value) or "@" in value:
        return ""
    try:
        parsed = ipaddress.ip_address(value)
        return parsed.compressed
    except ValueError:
        pass
    if not all(label and len(label) <= 63 and
               all(char.isalnum() or char in "-." for char in label)
               for label in value.rstrip(".").split(".")):
        return ""
    return value.rstrip(".").lower()


def _integer(value: Any) -> Optional[int]:
    if isinstance(value, bool):
        return None
    try:
        number = int(value)
        return number if number >= 0 else None
    except (TypeError, ValueError, OverflowError):
        return None


def _number(value: Any) -> Optional[float]:
    if isinstance(value, bool):
        return None
    try:
        number = float(value)
        return number if number >= 0 and number < float("inf") else None
    except (TypeError, ValueError, OverflowError):
        return None


def _tri_bool(value: Any) -> Optional[int]:
    if value is True:
        return 1
    if value is False:
        return 0
    return None


def _outcome_category(source: Dict[str, Any]) -> str:
    """Map one finalized logical request to its attribution category."""
    outcome = _safe_text(source.get("final_gateway_outcome"), 64) or "unknown"
    failure = _safe_text(
        source.get("failure_category") or source.get("upstream_failure_category"), 64)
    denied = _tri_bool(source.get("admission_denied"))
    if outcome == "success":
        return "verified_success"
    if outcome in {"upstream_error", "upstream_incomplete"}:
        return "upstream_failure"
    if outcome == "client_disconnected":
        return "client_disconnect"
    if outcome == "uncertain_outcome":
        return "uncertain_outcome"
    if outcome == "precommit_failed":
        return "precommit_failure"
    if outcome == "delivery_failed":
        return "delivery_failure"
    if denied == 1 or outcome in {"denied", "route_disabled"} or failure == "gateway_capacity":
        return "admission_denial"
    if outcome == "unknown":
        return "unknown"
    return "other_failure"


def _credential_ref(value: Any) -> str:
    """Re-fingerprint a log credential identity for the operator display."""
    source = _safe_text(value, 256)
    if not source or source == "[redacted]":
        return ""
    return hashlib.sha256(source.encode("utf-8")).hexdigest()[:16]


def _opaque_hex(value: Any, length: int) -> str:
    """Accept only fixed-width opaque fingerprints already emitted by Locus."""
    source = _safe_text(value, length).lower()
    if len(source) != length or any(ch not in "0123456789abcdef" for ch in source):
        return ""
    return source


def _token(record: Dict[str, Any], name: str) -> Optional[int]:
    value = _integer(record.get(name))
    if value is None:
        # Older/newer serializers may store a normalized TokenCount object.
        item = record.get(name)
        if isinstance(item, dict) and item.get("provenance") == "reported":
            value = _integer(item.get("value"))
    provenance = _safe_text(record.get(name + "_provenance"), 24).lower()
    return value if provenance in ("reported", "") else None


def _cache_fields(record: Dict[str, Any]) -> Dict[str, Any]:
    read = _integer(record.get("cache_read_tokens"))
    if read is None:
        read = _integer(record.get("cached_input_tokens"))
    write = _integer(record.get("cache_write_tokens"))
    raw_read = _integer(record.get("raw_cache_read_tokens") or
                        record.get("raw_cached_input_tokens"))
    raw_write = _integer(record.get("raw_cache_write_tokens"))
    eligible = _integer(record.get("cache_eligible_input_tokens"))
    read_provenance = _safe_text(record.get("cache_read_provenance"), 24) or (
        "reported" if read is not None else "absent")
    write_provenance = _safe_text(record.get("cache_write_provenance"), 24) or (
        "reported" if write is not None else "absent")
    eligible_provenance = _safe_text(
        record.get("cache_eligible_input_provenance"), 24) or (
            "reported" if eligible is not None else "absent")
    return {
        "cache_read_tokens": read if read_provenance == "reported" else None,
        "cache_write_tokens": write if write_provenance == "reported" else None,
        "raw_cache_read_tokens": raw_read,
        "raw_cache_write_tokens": raw_write,
        "cache_read_provenance": read_provenance,
        "cache_write_provenance": write_provenance,
        "cache_observation_state": _safe_text(
            record.get("cache_observation_state"), 24).upper() or (
                "HIT" if read is not None and read > 0 else
                "MISS" if read is not None else "UNKNOWN"),
        "cache_eligible_input_tokens": (
            eligible if eligible_provenance == "reported" else None),
        "cache_eligible_input_provenance": eligible_provenance,
        "cache_accounting_basis": _safe_text(
            record.get("cache_accounting_basis"), 80) or "unknown",
        "cache_anomaly": _safe_text(
            record.get("cache_usage_anomaly") or record.get("cache_anomaly"), 160),
    }


def _raw_cache_fields(record: Dict[str, Any]) -> Dict[str, Any]:
    from gateway.usage import CACHE_TELEMETRY_FIELDS
    source = record.get("raw_cache_fields")
    if not isinstance(source, dict):
        return {}
    result = {}
    for name in CACHE_TELEMETRY_FIELDS:
        value = source.get(name)
        if isinstance(value, bool) or (isinstance(value, int) and 0 <= value <= 10**15):
            result[name] = value
    return result


def _safe_attempt(source: Dict[str, Any], logical_id: str, number: int,
                  parent: Dict[str, Any]) -> Dict[str, Any]:
    environment = _safe_text(source.get("environment") or parent.get("environment"), 128)
    provider = _safe_text(source.get("provider") or source.get("served_provider") or
                          parent.get("served_provider") or parent.get("provider_id"), 128)
    account = _safe_text(source.get("account") or parent.get("account"), 128)
    route = _safe_text(source.get("route_id") or source.get("endpoint_id") or
                       parent.get("endpoint_id") or parent.get("provider_id"), 128)
    model = _safe_text(source.get("served_model") or source.get("resolved_model") or
                       source.get("model") or parent.get("served_model") or
                       parent.get("resolved_model") or parent.get("model"), 128)
    cache = _cache_fields(source)
    attempt_id = _safe_text(source.get("request_id") or source.get("attempt_id"), 128)
    if not attempt_id:
        attempt_id = "%s#a%d" % (logical_id, number)
    wait_poll_mode = source.get("upstream_wait_poll_mode")
    if wait_poll_mode not in {
            "unknown", "disabled", "socket_unavailable", "selectable",
            "select_failed"}:
        wait_poll_mode = "unknown"
    payload = {
        "attempt_id": attempt_id, "attempt": number,
        "execution_outcome": (
            source.get("execution_outcome")
            if source.get("execution_outcome") in {
                "not_sent", "not_executed", "executed", "unknown"}
            else "unknown"),
        "upstream_request_id": _safe_text(
            source.get("upstream_request_id"), 128),
        "environment": environment, "provider": provider, "account": account,
        "route": route, "model": model,
        "credential_reference": _credential_ref(
            source.get("credential_id") or parent.get("credential_id")),
        "client_credential_reference": _credential_ref(
            parent.get("credential_id")),
        "upstream_credential_mode": (
            source.get("upstream_credential_mode")
            if source.get("upstream_credential_mode") in {
                "env", "managed", "passthrough", "unknown"} else "unknown"),
        "upstream_credential_reference": _opaque_hex(
            source.get("upstream_credential_reference"), 16),
        "upstream_credential_version_reference": _opaque_hex(
            source.get("upstream_credential_version_reference"), 16),
        "upstream_credential_fingerprint": _opaque_hex(
            source.get("upstream_credential_fingerprint"), 12),
        "resolved_model": _safe_text(
            source.get("resolved_model") or parent.get("resolved_model"), 128),
        "served_model": _safe_text(
            source.get("served_model") or parent.get("served_model"), 128),
        "served_provider": _safe_text(
            source.get("served_provider") or parent.get("served_provider"), 128),
        "served_endpoint_id": _safe_text(
            source.get("served_endpoint_id") or parent.get("served_endpoint_id"), 128),
        "upstream_status": _integer(source.get("upstream_status")),
        "downstream_status": _integer(source.get("downstream_status")),
        "failure_category": _safe_text(source.get("failure_category"), 64),
        "gateway_error_code": _safe_text(source.get("gateway_error_code"), 96),
        "upstream_service_ms": _number(source.get("upstream_service_ms")),
        "header_latency_ms": _number(source.get("header_latency_ms")),
        "first_event_latency_ms": _number(source.get("first_event_latency_ms")),
        "first_upstream_byte_latency_ms": _number(
            source.get("first_upstream_byte_latency_ms")),
        "first_reasoning_latency_ms": _number(
            source.get("first_reasoning_latency_ms")),
        "first_answer_or_tool_latency_ms": _number(
            source.get("first_answer_or_tool_latency_ms")),
        "reasoning_to_answer_or_tool_ms": _number(
            source.get("reasoning_to_answer_or_tool_ms")),
        "first_downstream_commit_latency_ms": _number(
            source.get("first_downstream_commit_latency_ms")),
        "semantic_output_to_commit_ms": _number(
            source.get("semantic_output_to_commit_ms")),
        "upstream_body_stream_ms": _number(
            source.get("upstream_body_stream_ms")),
        "output_tokens": _integer(source.get("output_tokens")),
        "output_tokens_provenance": (
            source.get("output_tokens_provenance")
            if source.get("output_tokens_provenance") in {
                "reported", "estimated"} else "absent"),
        "reported_output_tokens_per_stream_second": _number(
            source.get("reported_output_tokens_per_stream_second")),
        "max_upstream_chunk_gap_ms": _number(
            source.get("max_upstream_chunk_gap_ms")),
        "precommit_hold_ms": _number(source.get("precommit_hold_ms")),
        "gateway_parse_cpu_ms": _number(source.get("gateway_parse_cpu_ms")),
        "downstream_write_block_ms": _number(
            source.get("downstream_write_block_ms")),
        "downstream_write_count": _integer(
            source.get("downstream_write_count")),
        "downstream_write_attempt_bytes": _integer(
            source.get("downstream_write_attempt_bytes")),
        "downstream_write_bytes_per_attempt": _number(
            source.get("downstream_write_bytes_per_attempt")),
        "downstream_write_attempt_span_ms": _number(
            source.get("downstream_write_attempt_span_ms")),
        "downstream_write_attempts_per_second": _number(
            source.get("downstream_write_attempts_per_second")),
        "retry_delay_ms": _number(source.get("retry_delay_ms")),
        "latency_classification": (
            source.get("latency_classification")
            if source.get("latency_classification") in {
                "UPSTREAM_SLOW", "GATEWAY_PARSE_SLOW",
                "PRECOMMIT_WITHHELD", "ADMISSION_WAIT",
                "RETRY_DELAY", "DOWNSTREAM_BACKPRESSURE",
                "UPSTREAM_HEADERS", "UPSTREAM_FIRST_BYTE",
                "UPSTREAM_GENERATION", "UPSTREAM_CONNECTION", "UNKNOWN",
            } else "UNKNOWN"),
        "transport_connect_setup_ms": _number(
            source.get("transport_connect_setup_ms")),
        "transport_request_write_ms": _number(
            source.get("transport_request_write_ms")),
        "transport_response_headers_wait_ms": _number(
            source.get("transport_response_headers_wait_ms")),
        "transport_failure_phase": (
            source.get("transport_failure_phase")
            if source.get("transport_failure_phase") in {
                "connect_tls", "request_write", "response_headers",
                "mid_body", "unknown"} else "unknown"),
        "transport_connection_reused": _tri_bool(
            source.get("transport_connection_reused")),
        "downstream_bytes": _integer(source.get("downstream_bytes")),
        "upstream_bytes": _integer(source.get("upstream_bytes")),
        "body_finished": _tri_bool(source.get("body_finished")),
        "terminal_event_present": _tri_bool(source.get("terminal_event_present")),
        "upstream_wait_poll_mode": wait_poll_mode,
        "upstream_wait_poll_count": _integer(
            source.get("upstream_wait_poll_count")),
        "downstream_disconnect_detected_by_wait_poll": _tri_bool(
            source.get("downstream_disconnect_detected_by_wait_poll")),
        "downstream_disconnect_probe_failed": _tri_bool(
            source.get("downstream_disconnect_probe_failed")),
        "downstream_disconnect_detected_after_attempt_ms": _number(
            source.get("downstream_disconnect_detected_after_attempt_ms")),
        "disconnect_to_attempt_result_ms": _number(
            source.get("disconnect_to_attempt_result_ms")),
        "retry_decision": _safe_text(source.get("retry_decision"), 96),
        "raw_cache_fields": _raw_cache_fields(source),
        **cache,
    }
    return {
        "attempt_id": attempt_id, "logical_id": logical_id,
        "attempt_number": number, "environment": environment,
        "provider": provider, "account": account, "route": route,
        "model": model, "credential_ref": payload["credential_reference"],
        "upstream_status": payload["upstream_status"],
        "downstream_status": payload["downstream_status"],
        "failure_category": payload["failure_category"],
        "gateway_error_code": payload["gateway_error_code"],
        "upstream_service_ms": payload["upstream_service_ms"],
        "header_latency_ms": payload["header_latency_ms"],
        "first_event_latency_ms": payload["first_event_latency_ms"],
        "first_upstream_byte_latency_ms": payload[
            "first_upstream_byte_latency_ms"],
        "first_reasoning_latency_ms": payload[
            "first_reasoning_latency_ms"],
        "first_answer_or_tool_latency_ms": payload[
            "first_answer_or_tool_latency_ms"],
        "reasoning_to_answer_or_tool_ms": payload[
            "reasoning_to_answer_or_tool_ms"],
        "first_downstream_commit_latency_ms": payload[
            "first_downstream_commit_latency_ms"],
        "semantic_output_to_commit_ms": payload[
            "semantic_output_to_commit_ms"],
        "upstream_body_stream_ms": payload["upstream_body_stream_ms"],
        "output_tokens": payload["output_tokens"],
        "output_tokens_provenance": payload["output_tokens_provenance"],
        "reported_output_tokens_per_stream_second": payload[
            "reported_output_tokens_per_stream_second"],
        "max_upstream_chunk_gap_ms": payload[
            "max_upstream_chunk_gap_ms"],
        "precommit_hold_ms": payload["precommit_hold_ms"],
        "gateway_parse_cpu_ms": payload["gateway_parse_cpu_ms"],
        "downstream_write_block_ms": payload[
            "downstream_write_block_ms"],
        "downstream_write_count": payload["downstream_write_count"],
        "downstream_write_attempt_bytes": payload[
            "downstream_write_attempt_bytes"],
        "downstream_write_bytes_per_attempt": payload[
            "downstream_write_bytes_per_attempt"],
        "downstream_write_attempt_span_ms": payload[
            "downstream_write_attempt_span_ms"],
        "downstream_write_attempts_per_second": payload[
            "downstream_write_attempts_per_second"],
        "latency_classification": payload["latency_classification"],
        "transport_connect_setup_ms": payload["transport_connect_setup_ms"],
        "transport_request_write_ms": payload["transport_request_write_ms"],
        "transport_response_headers_wait_ms": payload[
            "transport_response_headers_wait_ms"],
        "transport_failure_phase": payload["transport_failure_phase"],
        "transport_connection_reused": payload["transport_connection_reused"],
        "downstream_bytes": payload["downstream_bytes"],
        "upstream_bytes": payload["upstream_bytes"],
        "body_finished": payload["body_finished"],
        "terminal_event_present": payload["terminal_event_present"],
        "upstream_wait_poll_mode": payload["upstream_wait_poll_mode"],
        "upstream_wait_poll_count": payload["upstream_wait_poll_count"],
        "downstream_disconnect_detected_by_wait_poll": payload[
            "downstream_disconnect_detected_by_wait_poll"],
        "downstream_disconnect_probe_failed": payload[
            "downstream_disconnect_probe_failed"],
        "downstream_disconnect_detected_after_attempt_ms": payload[
            "downstream_disconnect_detected_after_attempt_ms"],
        "disconnect_to_attempt_result_ms": payload[
            "disconnect_to_attempt_result_ms"],
        "retry_decision": payload["retry_decision"], **cache,
        "payload": json.dumps(payload, separators=(",", ":"), sort_keys=True),
    }


def safe_request_record(source: Dict[str, Any]) -> Tuple[Dict[str, Any], List[Dict[str, Any]]]:
    logical_id = _safe_text(source.get("logical_request_id") or source.get("request_id"), 128)
    if not logical_id:
        raise ValueError("missing stable logical request identifier")
    started = _number(source.get("timestamp_started"))
    completed = _number(source.get("timestamp_completed")) or started
    if completed is None:
        raise ValueError("missing request timestamp")
    attempts_source = source.get("physical_attempts")
    if not isinstance(attempts_source, list):
        attempts_source = []
    attempts = [_safe_attempt(item, logical_id, number, source)
                for number, item in enumerate(attempts_source, 1)
                if isinstance(item, dict)]
    last_attempt = attempts[-1] if attempts else {}
    dominant_attempt = max(
        attempts,
        key=lambda item: (
            _number(item.get("upstream_service_ms")) or 0.0,
            int(item.get("attempt_number") or 0)),
        default={},
    )
    cache = _cache_fields(source)
    outcome = _safe_text(source.get("final_gateway_outcome"), 64) or "unknown"
    failure_category = _safe_text(
        source.get("failure_category") or source.get("upstream_failure_category"), 64)
    outcome_category = _outcome_category(source)
    provider = _safe_text(source.get("served_provider") or source.get("provider_id") or
                          last_attempt.get("provider"), 128)
    environment = _safe_text(source.get("environment") or
                              last_attempt.get("environment"), 128)
    account = _safe_text(source.get("account") or
                         last_attempt.get("account"), 128)
    route = _safe_text(source.get("endpoint_id") or source.get("provider_id") or
                       last_attempt.get("route"), 128)
    peer_address = _safe_ip(source.get("peer_address"))
    peer_port = _integer(source.get("peer_port"))
    if peer_port is None or not 1 <= peer_port <= 65535:
        peer_port = 0
    source_ip = _safe_ip(source.get("source_ip"))
    source_evidence = source.get("source_ip_evidence")
    if source_evidence not in {"direct_peer", "trusted_proxy", "loopback"}:
        source_ip, source_evidence = "", "unknown"
    elif not source_ip or not peer_address or not peer_port:
        source_ip, source_evidence = "", "unknown"
    elif source_evidence == "loopback":
        try:
            parsed_source = ipaddress.ip_address(source_ip)
            mapped_source = getattr(parsed_source, "ipv4_mapped", None)
            if (not (parsed_source.is_loopback or
                     (mapped_source is not None and mapped_source.is_loopback))
                    or source_ip != peer_address):
                source_ip, source_evidence = "", "unknown"
        except ValueError:
            source_ip, source_evidence = "", "unknown"
    elif source_evidence == "direct_peer":
        try:
            parsed_source = ipaddress.ip_address(source_ip)
            mapped_source = getattr(parsed_source, "ipv4_mapped", None)
            if (source_ip != peer_address or parsed_source.is_loopback
                    or (mapped_source is not None and mapped_source.is_loopback)):
                source_ip, source_evidence = "", "unknown"
        except ValueError:
            source_ip, source_evidence = "", "unknown"
    muse_instance_id = client_correlation_id(source.get("muse_instance_id"))
    muse_session_id = client_correlation_id(source.get("muse_session_id"))
    muse_thread_id = client_correlation_id(source.get("muse_thread_id"))
    muse_turn_id = client_correlation_id(source.get("muse_turn_id"))
    muse_request_kind = (
        source.get("muse_request_kind")
        if source.get("muse_request_kind") in {
            "user_turn", "continuation", "tool_recovery", "subagent"}
        else "")
    muse_correlation_present = any((
        muse_instance_id, muse_session_id, muse_thread_id, muse_turn_id,
        muse_request_kind))
    payload = {
        "logical_request_id": logical_id,
        "request_id": _safe_text(source.get("request_id"), 128),
        "upstream_request_id": _safe_text(
            source.get("upstream_request_id") or
            dominant_attempt.get("upstream_request_id"), 128),
        "timestamp_started": started, "timestamp_completed": completed,
        "runtime_generation": _integer(source.get("runtime_generation")),
        "build_commit": _safe_text(source.get("build_commit"), 128),
        "code_identity": _safe_text(source.get("code_identity"), 128),
        # Muse IDs are client-asserted grouping labels. Keep them separate
        # from client_credential_reference, which is derived from auth.
        "muse_instance_id": muse_instance_id,
        "muse_session_id": muse_session_id,
        "muse_thread_id": muse_thread_id,
        "muse_turn_id": muse_turn_id,
        "muse_request_kind": muse_request_kind,
        "caller_identity": _safe_text(source.get("client"), 96),
        "caller_identity_mode": (
            source.get("client_identity_mode")
            if source.get("client_identity_mode") in {"authenticated", "cooperative"}
            else "unknown"),
        "client_key_id": (
            _opaque_hex(source.get("client_key_id"), 32)
            if source.get("client_identity_mode") == "authenticated" else ""),
        "peer_address": peer_address,
        "peer_port": peer_port,
        "source_ip": source_ip,
        "source_ip_evidence": source_evidence,
        # No authenticated device registry is configured. Never promote an
        # IP address or a client-supplied label into a physical machine name.
        "client_machine_label": "",
        "client_machine_evidence": "unknown",
        "provider_destination_host": _safe_hostname(
            source.get("provider_destination_host")),
        "upstream_peer_address": _safe_ip(source.get("upstream_peer_address")),
        "outbound_local_address": _safe_ip(source.get("outbound_local_address")),
        "public_egress_address": _safe_ip(source.get("public_egress_address")),
        "outbound_address_evidence": (
            source.get("outbound_address_evidence")
            if source.get("outbound_address_evidence") in {
                "socket_peer", "independent_network_observation"}
            else "unknown"),
        "request_fingerprint": _opaque_hex(source.get("request_fingerprint"), 64),
        "muse_correlation_trust": (
            "client_asserted" if muse_correlation_present else "absent"),
        "environment": environment,
        "provider": provider,
        "account": account,
        "route": route,
        "model": _safe_text(source.get("served_model") or source.get("resolved_model") or source.get("model") or last_attempt.get("model"), 128),
        "requested_model": _safe_text(source.get("model"), 128),
        "resolved_model": _safe_text(source.get("resolved_model"), 128),
        "credential_reference": (_credential_ref(source.get("credential_id")) or
                                 last_attempt.get("credential_ref", "")),
        "client_credential_reference": _credential_ref(
            source.get("credential_id")),
        "upstream_credential_mode": (
            source.get("upstream_credential_mode")
            if source.get("upstream_credential_mode") in {
                "env", "managed", "passthrough", "unknown"}
            else last_attempt.get("upstream_credential_mode", "unknown")),
        "upstream_credential_reference": _opaque_hex(
            source.get("upstream_credential_reference") or
            last_attempt.get("upstream_credential_reference"), 16),
        "upstream_credential_version_reference": _opaque_hex(
            source.get("upstream_credential_version_reference") or
            last_attempt.get("upstream_credential_version_reference"), 16),
        "upstream_credential_fingerprint": _opaque_hex(
            source.get("upstream_credential_fingerprint") or
            last_attempt.get("upstream_credential_fingerprint"), 12),
        "served_model": _safe_text(
            source.get("served_model") or last_attempt.get("served_model"), 128),
        "served_provider": _safe_text(
            source.get("served_provider") or last_attempt.get("served_provider"), 128),
        "served_endpoint_id": _safe_text(
            source.get("served_endpoint_id") or
            last_attempt.get("served_endpoint_id"), 128),
        "final_gateway_outcome": outcome,
        "outcome_category": outcome_category,
        "failure_category": failure_category,
        "gateway_error_code": _safe_text(source.get("gateway_error_code"), 96),
        "provider_error_code": _safe_text(source.get("provider_error_code"), 96),
        "http_status": _integer(source.get("http_status")),
        "upstream_status": _integer(source.get("upstream_status") or source.get("last_upstream_status")),
        "downstream_status": _integer(source.get("downstream_status")),
        "duration_ms": _number(source.get("duration_ms")),
        "proxy_entry_to_first_attempt_start_ms": _number(
            source.get("proxy_entry_to_first_attempt_start_ms")),
        "proxy_entry_to_admission_ms": _number(
            source.get("proxy_entry_to_admission_ms")),
        "admission_return_to_first_attempt_start_ms": _number(
            source.get("admission_return_to_first_attempt_start_ms")),
        "admission_wait_ms": _number(source.get("admission_wait_ms")),
        "entered_queue": _tri_bool(source.get("entered_queue")),
        "queue_wait_ms": _number(source.get("queue_wait_ms")),
        "admission_denied": _tri_bool(source.get("admission_denied")),
        "queue_rejection_reason": _safe_text(
            source.get("queue_rejection_reason"), 96),
        "upstream_service_ms": _number(source.get("upstream_service_ms")),
        "dominant_latency_attempt": _integer(
            dominant_attempt.get("attempt_number")),
        "header_latency_ms": _number(dominant_attempt.get("header_latency_ms")),
        "first_upstream_byte_latency_ms": _number(
            dominant_attempt.get("first_upstream_byte_latency_ms")),
        "first_reasoning_latency_ms": _number(
            dominant_attempt.get("first_reasoning_latency_ms")),
        "first_answer_or_tool_latency_ms": _number(
            dominant_attempt.get("first_answer_or_tool_latency_ms")),
        "reasoning_to_answer_or_tool_ms": _number(
            dominant_attempt.get("reasoning_to_answer_or_tool_ms")),
        "first_downstream_commit_latency_ms": _number(
            dominant_attempt.get("first_downstream_commit_latency_ms")),
        "semantic_output_to_commit_ms": _number(
            dominant_attempt.get("semantic_output_to_commit_ms")),
        "upstream_body_stream_ms": _number(
            dominant_attempt.get("upstream_body_stream_ms")),
        "output_tokens": _integer(dominant_attempt.get("output_tokens")),
        "output_tokens_provenance": (
            dominant_attempt.get("output_tokens_provenance")
            if dominant_attempt.get("output_tokens_provenance") in {
                "reported", "estimated"} else "absent"),
        "reported_output_tokens_per_stream_second": _number(
            dominant_attempt.get(
                "reported_output_tokens_per_stream_second")),
        "max_upstream_chunk_gap_ms": _number(
            dominant_attempt.get("max_upstream_chunk_gap_ms")),
        "precommit_hold_ms": _number(
            dominant_attempt.get("precommit_hold_ms")),
        "gateway_parse_cpu_ms": _number(
            dominant_attempt.get("gateway_parse_cpu_ms")),
        "downstream_write_block_ms": _number(
            dominant_attempt.get("downstream_write_block_ms")),
        "transport_connect_setup_ms": _number(
            dominant_attempt.get("transport_connect_setup_ms")),
        "transport_request_write_ms": _number(
            dominant_attempt.get("transport_request_write_ms")),
        "transport_response_headers_wait_ms": _number(
            dominant_attempt.get("transport_response_headers_wait_ms")),
        "transport_failure_phase": dominant_attempt.get(
            "transport_failure_phase", "unknown"),
        "transport_connection_reused": _tri_bool(
            dominant_attempt.get("transport_connection_reused")),
        "latency_classification": dominant_attempt.get(
            "latency_classification", "UNKNOWN"),
        "downstream_outcome": _safe_text(source.get("downstream_outcome"), 64),
        "delivery_evidence": (
            source.get("delivery_evidence")
            if source.get("delivery_evidence") in {
                "non_stream_delivery_unmeasured",
                "upstream_terminal_seen_downstream_disconnected",
                "upstream_terminal_seen_delivery_failed",
                "delivery_failed_before_upstream_terminal",
                "upstream_terminal_and_gateway_write_complete",
                "downstream_disconnected_before_upstream_terminal",
                "upstream_terminal_missing", "stream_outcome_uncertain",
                "stream_delivery_unverified"} else "stream_delivery_unverified"),
        "input_tokens": _integer(source.get("actual_input_tokens")),
        "estimated_input_tokens": _integer(
            source.get("estimated_actual_input_tokens")),
        "admission_token_weight": _integer(source.get("conservative_admission_cost")),
        "input_policy_mode": (
            source.get("input_policy_mode")
            if source.get("input_policy_mode") in {"observe", "enforce"}
            else "unknown"),
        "input_policy_state": (
            source.get("input_policy_state")
            if source.get("input_policy_state") in {
                "not_evaluated", "within_limit", "warning", "exceeded_observed",
                "exceeded_enforced"}
            else "unknown"),
        "input_policy_limit": _integer(source.get("input_policy_limit")),
        "input_policy_limit_source": _safe_text(
            source.get("input_policy_limit_source"), 32) or "unset",
        "input_policy_estimate_basis": _safe_text(
            source.get("input_policy_estimate_basis"), 96),
        "context_capacity": (
            source.get("context_capacity")
            if source.get("context_capacity") in {
                "verified", "unknown", "not_checked"} else "unknown"),
        "context_prompt_estimate": _integer(source.get("context_prompt_estimate")),
        "context_prompt_upper_bound": _integer(
            source.get("context_prompt_upper_bound")),
        "context_reserved_output_tokens": _integer(
            source.get("context_reserved_output_tokens")),
        "context_estimation_basis": _safe_text(
            source.get("context_estimation_basis"), 96),
        "estimated_request_cost_usd": _number(
            source.get("estimated_request_cost_usd")),
        "request_cost_provenance": (
            source.get("request_cost_provenance")
            if source.get("request_cost_provenance") in {"estimated", "unavailable"}
            else "unavailable"),
        "request_cost_warning": _tri_bool(source.get("request_cost_warning")) == 1,
        "physical_attempt_count": len(attempts) or _integer(source.get("physical_attempt_count")) or 0,
        "lifecycle_attempt_count": _integer(
            source.get("lifecycle_attempt_count")) or 0,
        "retry_count": sum(1 for item in attempts if item["attempt_number"] > 1),
        "retry_decision": _safe_text(source.get("retry_decision"), 96),
        "raw_cache_fields": _raw_cache_fields(source),
        "stream_requested": bool(source.get("stream_requested")),
        "body_finished": _tri_bool(source.get("body_finished")),
        "terminal_event_present": _tri_bool(source.get("terminal_event_present")),
        **cache,
    }
    row = {
        "logical_id": logical_id, "request_id": payload["request_id"],
        "started": started, "completed": completed,
        "environment": payload["environment"], "provider": provider,
        "account": payload["account"], "route": payload["route"],
        "model": payload["model"], "resolved_model": payload["resolved_model"],
        "credential_ref": payload["credential_reference"], "outcome": outcome,
        "outcome_category": outcome_category,
        "client_key_id": payload["client_key_id"],
        "failure_category": payload["failure_category"],
        "gateway_error_code": payload["gateway_error_code"],
        "provider_error_code": payload["provider_error_code"],
        "http_status": payload["http_status"], "upstream_status": payload["upstream_status"],
        "downstream_status": payload["downstream_status"], "duration_ms": payload["duration_ms"],
        "admission_wait_ms": payload["admission_wait_ms"],
        "entered_queue": payload["entered_queue"],
        "queue_wait_ms": payload["queue_wait_ms"],
        "admission_denied": payload["admission_denied"],
        "queue_rejection_reason": payload["queue_rejection_reason"],
        "upstream_service_ms": payload["upstream_service_ms"],
        "downstream_outcome": payload["downstream_outcome"],
        "attempt_count": payload["physical_attempt_count"], "retry_count": payload["retry_count"],
        "retry_decision": payload["retry_decision"],
        "stream_requested": int(payload["stream_requested"]),
        "body_finished": payload["body_finished"],
        "terminal_event_present": payload["terminal_event_present"],
        **cache, "payload": json.dumps(payload, separators=(",", ":"), sort_keys=True),
    }
    return row, attempts
