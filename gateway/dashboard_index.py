"""Bounded, incremental SQLite index for sanitized gateway request records.

This index belongs to the local dashboard process. It is deliberately kept
off the inference request path and stores only a small allowlisted projection
of the existing sanitized JSONL log.
"""
from __future__ import annotations

import glob
import hashlib
import ipaddress
import json
import os
import sqlite3
import stat
import threading
import time
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

from gateway.environment import gateway_env
from gateway.runtime.entrypoint_policies import default_request_log_path
from gateway.observability.logentry import client_correlation_id

SCHEMA_VERSION = 1
# Version of the record-shape understanding used to classify telemetry
# lines. Bump it whenever the classifier changes what it accepts, so an
# existing index re-reads the source under the new rules and its
# malformed/event counters describe the current classifier instead of a
# retired one.
RECORD_CLASSIFIER_VERSION = 2
MAX_RECORD_BYTES = 2 * 1024 * 1024
DEFAULT_BATCH_RECORDS = 256
DEFAULT_BATCH_BYTES = 8 * 1024 * 1024
MAX_INGESTION_ISSUES = 500

# Operational telemetry events are finalized operational facts, not finalized
# logical requests. They must never pass through safe_request_record().
_OPERATIONAL_EVENT_TYPES = frozenset({"admission_queued", "retry_admission_queued"})

# Compat: the record schema the index was built against. When the writer
# starts emitting a record shape the projection does not understand, the
# index must recognize that shape as an operational event rather than
# counting it as a malformed request. Older gateway builds wrote
# admission_queued events without the ``event_type`` key this release
# added, so those legacy lines were counted as invalid_schema and the
# malformed counter grew without bound even though nothing was corrupt.
#
# Every event shape this index has ever seen carries a stable identifier
# and a timestamp, but no completed-request outcome. A record with those
# markers and no request outcome is an operational event under either
# schema, so it is classified by shape instead of by a key that only
# newer writers set.
_EVENT_ONLY_KEYS = frozenset({"event_type", "queue_depth", "queue_wait_budget_seconds"})


def is_operational_event(record: Dict[str, Any]) -> bool:
    """Return True when a parsed telemetry record is an operational event.

    A record is an operational event when it declares ``event_type`` or
    when it carries the legacy admission-queue shape: a stable request
    identifier, a timestamp, and queue bookkeeping, but no completed
    request outcome. Request records always carry an outcome, so the
    two shapes stay disjoint.
    """
    if not isinstance(record, dict):
        return False
    if record.get("event_type") in _OPERATIONAL_EVENT_TYPES:
        return True
    if record.get("event_type"):
        # An event type this release does not know by name is still an
        # event: it is not a finalized request.
        return True
    if record.get("final_gateway_outcome"):
        return False
    has_identifier = bool(
        record.get("logical_request_id") or record.get("request_id"))
    has_timestamp = bool(
        record.get("timestamp") or record.get("timestamp_started") or
        record.get("timestamp_completed"))
    has_event_markers = bool(
        _EVENT_ONLY_KEYS.intersection(record))
    return has_identifier and has_timestamp and has_event_markers

_REQUEST_COLUMNS = (
    "logical_id", "request_id", "started", "completed", "environment",
    "provider", "account", "route", "model", "resolved_model",
    "credential_ref", "outcome", "outcome_category", "failure_category", "gateway_error_code",
    "provider_error_code", "http_status", "upstream_status",
    "downstream_status", "duration_ms", "admission_wait_ms",
    "entered_queue", "queue_wait_ms", "admission_denied",
    "queue_rejection_reason",
    "upstream_service_ms", "downstream_outcome", "attempt_count",
    "retry_count", "retry_decision", "stream_requested", "body_finished",
    "terminal_event_present", "cache_read_tokens", "cache_write_tokens",
    "raw_cache_read_tokens", "raw_cache_write_tokens",
    "cache_read_provenance", "cache_write_provenance",
    "cache_observation_state", "cache_eligible_input_tokens",
    "cache_eligible_input_provenance", "cache_accounting_basis",
    "cache_anomaly", "payload",
)

_ATTEMPT_COLUMNS = (
    "attempt_id", "logical_id", "attempt_number", "environment", "provider",
    "account", "route", "model", "credential_ref", "upstream_status",
    "downstream_status", "failure_category", "gateway_error_code",
    "upstream_service_ms", "header_latency_ms", "first_event_latency_ms",
    "downstream_bytes", "upstream_bytes", "body_finished",
    "terminal_event_present", "retry_decision", "cache_read_tokens",
    "cache_write_tokens", "raw_cache_read_tokens", "raw_cache_write_tokens",
    "cache_read_provenance",
    "cache_write_provenance", "cache_observation_state",
    "cache_eligible_input_tokens", "cache_eligible_input_provenance",
    "cache_accounting_basis", "cache_anomaly", "payload",
)

_CREATE_REQUESTS = """CREATE TABLE IF NOT EXISTS requests (
 logical_id TEXT PRIMARY KEY, request_id TEXT NOT NULL, started REAL,
 completed REAL NOT NULL, environment TEXT NOT NULL, provider TEXT NOT NULL,
 account TEXT NOT NULL, route TEXT NOT NULL, model TEXT NOT NULL,
 resolved_model TEXT NOT NULL, credential_ref TEXT NOT NULL,
 outcome TEXT NOT NULL, outcome_category TEXT NOT NULL DEFAULT 'unknown',
 failure_category TEXT NOT NULL,
 gateway_error_code TEXT NOT NULL, provider_error_code TEXT NOT NULL,
 http_status INTEGER, upstream_status INTEGER, downstream_status INTEGER,
 duration_ms REAL, admission_wait_ms REAL, upstream_service_ms REAL,
 entered_queue INTEGER, queue_wait_ms REAL, admission_denied INTEGER,
 queue_rejection_reason TEXT NOT NULL DEFAULT '',
 downstream_outcome TEXT NOT NULL, attempt_count INTEGER NOT NULL,
 retry_count INTEGER NOT NULL, retry_decision TEXT NOT NULL,
 stream_requested INTEGER NOT NULL, body_finished INTEGER,
 terminal_event_present INTEGER, cache_read_tokens INTEGER,
 cache_write_tokens INTEGER, raw_cache_read_tokens INTEGER,
 raw_cache_write_tokens INTEGER, cache_read_provenance TEXT NOT NULL,
 cache_write_provenance TEXT NOT NULL, cache_observation_state TEXT NOT NULL,
 cache_eligible_input_tokens INTEGER,
 cache_eligible_input_provenance TEXT NOT NULL,
 cache_accounting_basis TEXT NOT NULL, cache_anomaly TEXT NOT NULL,
 payload TEXT NOT NULL
)"""

_CREATE_ATTEMPTS = """CREATE TABLE IF NOT EXISTS attempts (
 attempt_id TEXT PRIMARY KEY, logical_id TEXT NOT NULL, attempt_number INTEGER NOT NULL,
 environment TEXT NOT NULL, provider TEXT NOT NULL, account TEXT NOT NULL,
 route TEXT NOT NULL, model TEXT NOT NULL, credential_ref TEXT NOT NULL,
 upstream_status INTEGER, downstream_status INTEGER,
 failure_category TEXT NOT NULL, gateway_error_code TEXT NOT NULL,
 upstream_service_ms REAL, header_latency_ms REAL, first_event_latency_ms REAL,
 downstream_bytes INTEGER, upstream_bytes INTEGER, body_finished INTEGER,
 terminal_event_present INTEGER, retry_decision TEXT NOT NULL,
 cache_read_tokens INTEGER, cache_write_tokens INTEGER,
 raw_cache_read_tokens INTEGER, raw_cache_write_tokens INTEGER,
 cache_read_provenance TEXT NOT NULL, cache_write_provenance TEXT NOT NULL,
 cache_observation_state TEXT NOT NULL, cache_eligible_input_tokens INTEGER,
 cache_eligible_input_provenance TEXT NOT NULL,
 cache_accounting_basis TEXT NOT NULL, cache_anomaly TEXT NOT NULL,
 payload TEXT NOT NULL,
 FOREIGN KEY(logical_id) REFERENCES requests(logical_id) ON DELETE CASCADE
)"""


def default_index_path(home: Optional[str] = None) -> str:
    home = os.path.expanduser("~") if home is None else home
    explicit = (gateway_env("DASHBOARD_INDEX_PATH", "") or "").strip()
    if explicit:
        return os.path.abspath(os.path.expanduser(explicit))
    state = os.environ.get("XDG_STATE_HOME") or os.path.join(home, ".local", "state")
    return os.path.join(state, "locus", "dashboard-telemetry.sqlite3")


def default_log_path(home: Optional[str] = None,
                     repo_root: Optional[str] = None) -> str:
    explicit = (gateway_env("LOG_FILE", "") or "").strip()
    if explicit:
        return os.path.abspath(os.path.expanduser(explicit))
    return default_request_log_path(home=home, repo_root=repo_root)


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


class SQLiteTelemetryIndex:
    """Persistent incremental index with bounded JSONL ingestion batches."""

    def __init__(self, log_path: Optional[str] = None,
                 database_path: Optional[str] = None, *,
                 max_records: int = DEFAULT_BATCH_RECORDS,
                 max_bytes: int = DEFAULT_BATCH_BYTES) -> None:
        self.log_path = os.path.abspath(log_path or default_log_path())
        self.database_path = os.path.abspath(database_path or default_index_path())
        self.max_records = max(1, int(max_records))
        self.max_bytes = max(MAX_RECORD_BYTES, int(max_bytes))
        self.max_line_bytes = MAX_RECORD_BYTES
        self._write_lock = threading.Lock()
        self._schema_ready = False
        self._last_poll: Dict[str, Any] = {}
        self.gateway_source_match: Optional[bool] = None

    def _connect(self) -> sqlite3.Connection:
        parent = os.path.dirname(self.database_path)
        os.makedirs(parent, mode=0o700, exist_ok=True)
        try:
            os.chmod(parent, 0o700)
        except OSError:
            pass
        conn = sqlite3.connect(self.database_path, timeout=2.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout=2000")
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA foreign_keys=ON")
        if not self._schema_ready:
            conn.executescript(
                _CREATE_REQUESTS + ";" + _CREATE_ATTEMPTS + ";"
                "CREATE INDEX IF NOT EXISTS idx_requests_completed ON requests(completed DESC, logical_id DESC);"
                "CREATE INDEX IF NOT EXISTS idx_requests_identity ON requests(environment, provider, account, model, completed DESC);"
                "CREATE INDEX IF NOT EXISTS idx_requests_outcome ON requests(outcome, completed DESC);"
                "CREATE INDEX IF NOT EXISTS idx_attempts_logical ON attempts(logical_id, attempt_number);"
                "CREATE TABLE IF NOT EXISTS index_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);"
                "CREATE TABLE IF NOT EXISTS source_files (device INTEGER NOT NULL, inode INTEGER NOT NULL, path TEXT NOT NULL, offset INTEGER NOT NULL DEFAULT 0, last_size INTEGER NOT NULL DEFAULT 0, last_ingested REAL, malformed INTEGER NOT NULL DEFAULT 0, dropped INTEGER NOT NULL DEFAULT 0, invalid_json INTEGER NOT NULL DEFAULT 0, invalid_schema INTEGER NOT NULL DEFAULT 0, oversized INTEGER NOT NULL DEFAULT 0, events INTEGER NOT NULL DEFAULT 0, last_seen REAL NOT NULL DEFAULT 0, missing INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(device,inode));"
                "CREATE TABLE IF NOT EXISTS ingestion_issues (issue_id INTEGER PRIMARY KEY, device INTEGER NOT NULL, inode INTEGER NOT NULL, byte_offset INTEGER NOT NULL, reason TEXT NOT NULL, observed_at REAL NOT NULL, record_timestamp REAL);"
                "CREATE INDEX IF NOT EXISTS idx_ingestion_issues_observed ON ingestion_issues(observed_at DESC,issue_id DESC);"
            )
            # Existing per-user telemetry databases are upgraded in place.
            # SQLite cannot add multiple columns to an existing table in the
            # CREATE statement above, so ensure the queue evidence columns
            # before the request projection is used.
            request_columns = {
                row["name"] for row in conn.execute(
                    "PRAGMA table_info(requests)").fetchall()
            }
            source_columns = {row["name"] for row in conn.execute(
                "PRAGMA table_info(source_files)").fetchall()}
            for name in ("invalid_json", "invalid_schema", "oversized", "events"):
                if name not in source_columns:
                    conn.execute(
                        f"ALTER TABLE source_files ADD COLUMN {name} INTEGER NOT NULL DEFAULT 0")
            migrate_outcomes = "outcome_category" not in request_columns
            for name, declaration in (
                ("outcome_category", "TEXT NOT NULL DEFAULT 'unknown'"),
                ("entered_queue", "INTEGER"),
                ("queue_wait_ms", "REAL"),
                ("admission_denied", "INTEGER"),
                ("queue_rejection_reason", "TEXT NOT NULL DEFAULT ''"),
            ):
                if name not in request_columns:
                    conn.execute(
                        f"ALTER TABLE requests ADD COLUMN {name} {declaration}")
            if migrate_outcomes:
                cursor = conn.execute(
                    "SELECT logical_id,payload FROM requests")
                while True:
                    batch = cursor.fetchmany(512)
                    if not batch:
                        break
                    conn.executemany(
                        "UPDATE requests SET outcome_category=? WHERE logical_id=?",
                        [(_outcome_category(json.loads(row["payload"])),
                          row["logical_id"]) for row in batch],
                    )
            conn.execute("INSERT OR REPLACE INTO index_meta(key,value) VALUES('schema_version',?)", (str(SCHEMA_VERSION),))
            # Compat: when the record classifier changes, the per-source
            # counters describe how the retired classifier read those
            # bytes. Reset the ingestion cursors and the counters so the
            # next pass re-reads each source under the current rules and
            # the reported malformed/event counts match this classifier.
            # The request and attempt projections are keyed by primary
            # key and re-inserted with INSERT OR IGNORE, so re-reading a
            # source updates counters without duplicating or deleting
            # any historical request row.
            classifier_row = conn.execute(
                "SELECT value FROM index_meta WHERE key='record_classifier_version'"
            ).fetchone()
            stored_classifier = (classifier_row["value"] if classifier_row else None)
            if stored_classifier != str(RECORD_CLASSIFIER_VERSION):
                conn.execute(
                    "UPDATE source_files SET offset=0, last_size=0, "
                    "malformed=0, dropped=0, invalid_json=0, invalid_schema=0, "
                    "oversized=0, events=0, missing=0, last_ingested=NULL")
                conn.execute("DELETE FROM ingestion_issues")
                conn.execute(
                    "INSERT OR REPLACE INTO index_meta(key,value) "
                    "VALUES('record_classifier_version',?)",
                    (str(RECORD_CLASSIFIER_VERSION),))
            conn.commit()
            self._schema_ready = True
        try:
            os.chmod(self.database_path, 0o600)
        except OSError:
            pass
        return conn

    @staticmethod
    def _candidate_logs(path: str) -> Tuple[List[str], bool]:
        candidates: List[str] = []
        compressed = False
        for candidate in glob.glob(path + ".*"):
            if candidate.endswith((".gz", ".zst", ".xz")):
                compressed = True
                continue
            try:
                if stat.S_ISREG(os.stat(candidate).st_mode):
                    candidates.append(candidate)
            except OSError:
                continue
        try:
            if stat.S_ISREG(os.stat(path).st_mode):
                candidates.append(path)
        except OSError:
            pass
        candidates.sort(key=lambda name: (os.stat(name).st_mtime_ns, name))
        return candidates, compressed

    def _insert_record(self, conn: sqlite3.Connection, source: Dict[str, Any]) -> bool:
        request, attempts = safe_request_record(source)
        values = [request.get(name) for name in _REQUEST_COLUMNS]
        placeholders = ",".join("?" for _ in _REQUEST_COLUMNS)
        cursor = conn.execute(
            "INSERT OR IGNORE INTO requests (" + ",".join(_REQUEST_COLUMNS) +
            ") VALUES (" + placeholders + ")", values)
        if cursor.rowcount == 0:
            return False
        for attempt in attempts:
            vals = [attempt.get(name) for name in _ATTEMPT_COLUMNS]
            marks = ",".join("?" for _ in _ATTEMPT_COLUMNS)
            conn.execute(
                "INSERT OR IGNORE INTO attempts (" + ",".join(_ATTEMPT_COLUMNS) +
                ") VALUES (" + marks + ")", vals)
        return True

    @staticmethod
    def _record_ingestion_issue(conn: sqlite3.Connection, device: int,
                                inode: int, byte_offset: int, reason: str,
                                observed_at: float,
                                record_timestamp: Optional[float] = None) -> None:
        conn.execute(
            "INSERT INTO ingestion_issues(device,inode,byte_offset,reason,observed_at,record_timestamp) VALUES(?,?,?,?,?,?)",
            (device, inode, byte_offset, reason, observed_at, record_timestamp),
        )

    def ingest_once(self) -> Dict[str, Any]:
        """Index at most one byte/record-bounded batch; safe to call concurrently."""
        with self._write_lock:
            now = time.time()
            candidates, compressed = self._candidate_logs(self.log_path)
            conn = self._connect()
            records = bytes_read = new_requests = new_attempts = malformed = dropped = new_events = 0
            partial_line = False
            backlog = False
            seen: set = set()
            try:
                conn.execute("BEGIN IMMEDIATE")
                for candidate_number, path in enumerate(candidates):
                    info = os.stat(path)
                    dev, ino = int(info.st_dev), int(info.st_ino)
                    seen.add((dev, ino))
                    row = conn.execute(
                        "SELECT offset,last_size,malformed,dropped FROM source_files WHERE device=? AND inode=?",
                        (dev, ino),
                    ).fetchone()
                    offset = int(row["offset"]) if row else 0
                    old_malformed = int(row["malformed"]) if row else 0
                    old_dropped = int(row["dropped"]) if row else 0
                    if info.st_size < offset:
                        offset = 0  # copytruncate; stable IDs deduplicate replayed lines.
                    local_malformed = local_dropped = local_events = 0
                    local_invalid_json = local_invalid_schema = local_oversized = 0
                    last_ingested = None
                    with open(path, "rb") as stream:
                        stream.seek(offset)
                        while records < self.max_records and bytes_read < self.max_bytes:
                            line_start = stream.tell()
                            line = stream.readline(self.max_line_bytes + 1)
                            if not line:
                                break
                            bytes_read += len(line)
                            if not line.endswith(b"\n"):
                                if len(line) <= self.max_line_bytes:
                                    partial_line = True
                                    stream.seek(line_start)
                                    break
                                # Oversized record: drain only within this batch's
                                # byte budget. If unfinished, leave the checkpoint
                                # before it and report partial history.
                                while bytes_read < self.max_bytes and not line.endswith(b"\n"):
                                    rest = stream.readline(min(65536, self.max_bytes - bytes_read))
                                    if not rest:
                                        break
                                    line = rest
                                    bytes_read += len(rest)
                                if not line.endswith(b"\n"):
                                    partial_line = True
                                    stream.seek(line_start)
                                    break
                                local_dropped += 1
                                dropped += 1
                                local_oversized += 1
                                records += 1
                                self._record_ingestion_issue(
                                    conn, dev, ino, line_start, "oversized_record", now)
                                continue
                            if len(line) > self.max_line_bytes:
                                local_dropped += 1
                                dropped += 1
                                local_oversized += 1
                                records += 1
                                self._record_ingestion_issue(
                                    conn, dev, ino, line_start, "oversized_record", now)
                                continue
                            parsed = None
                            reason = ""
                            try:
                                parsed = json.loads(line)
                                if not isinstance(parsed, dict):
                                    reason = "invalid_schema"
                                else:
                                    if is_operational_event(parsed):
                                        # Operational event, not a finalized request:
                                        # count it without touching the request
                                        # projection or the malformed counters.
                                        local_events += 1
                                        new_events += 1
                                    else:
                                        _completed = _number(
                                            parsed.get("timestamp_completed") or
                                            parsed.get("timestamp_started"))
                                        if self._insert_record(conn, parsed):
                                            new_requests += 1
                                            attempts = parsed.get("physical_attempts")
                                            new_attempts += len(attempts) if isinstance(attempts, list) else 0
                                            last_ingested = _completed
                            except json.JSONDecodeError:
                                reason = "invalid_json"
                            except (ValueError, TypeError, OverflowError):
                                reason = "invalid_schema"
                            if reason:
                                local_malformed += 1
                                malformed += 1
                                if reason == "invalid_json":
                                    local_invalid_json += 1
                                else:
                                    local_invalid_schema += 1
                                timestamp = (_number(
                                    parsed.get("timestamp_completed") or
                                    parsed.get("timestamp_started"))
                                    if isinstance(parsed, dict) else None)
                                self._record_ingestion_issue(
                                    conn, dev, ino, line_start, reason, now, timestamp)
                            records += 1
                        new_offset = stream.tell()
                    current_size = os.stat(path).st_size
                    if new_offset < current_size:
                        backlog = True
                    conn.execute(
                        "INSERT INTO source_files(device,inode,path,offset,last_size,last_ingested,malformed,dropped,invalid_json,invalid_schema,oversized,events,last_seen,missing) "
                        "VALUES(?,?,?,?,?,?,?,?,?,?,?,?, ?,0) ON CONFLICT(device,inode) DO UPDATE SET "
                        "path=excluded.path,offset=excluded.offset,last_size=excluded.last_size,"
                        "last_ingested=COALESCE(excluded.last_ingested,source_files.last_ingested),"
                        "malformed=source_files.malformed+excluded.malformed,"
                        "dropped=source_files.dropped+excluded.dropped,"
                        "invalid_json=source_files.invalid_json+excluded.invalid_json,"
                        "invalid_schema=source_files.invalid_schema+excluded.invalid_schema,"
                        "oversized=source_files.oversized+excluded.oversized,"
                        "events=source_files.events+excluded.events,"
                        "last_seen=excluded.last_seen,missing=0",
                        (dev, ino, path, new_offset, current_size, last_ingested,
                         local_malformed, local_dropped, local_invalid_json,
                         local_invalid_schema, local_oversized, local_events, now),
                    )
                    if records >= self.max_records or bytes_read >= self.max_bytes:
                        if candidate_number < len(candidates) - 1:
                            backlog = True
                        break
                conn.execute("UPDATE source_files SET missing=1 WHERE last_seen < ?", (now,))
                conn.execute(
                    "DELETE FROM ingestion_issues WHERE issue_id NOT IN "
                    "(SELECT issue_id FROM ingestion_issues ORDER BY issue_id DESC LIMIT ?)",
                    (MAX_INGESTION_ISSUES,),
                )
                conn.commit()
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()
            self._last_poll = {
                "records_read": records, "bytes_read": bytes_read,
                "new_requests": new_requests, "new_attempts": new_attempts,
                "new_events": new_events,
                "malformed_records": malformed, "dropped_records": dropped,
                "partial_line": partial_line, "backlog": backlog,
                "compressed_rotation_present": compressed,
                "checked_at": now,
            }
            return dict(self._last_poll)

    def completeness(self) -> Dict[str, Any]:
        """Return index freshness and known history gaps without exposing paths."""
        conn = self._connect()
        try:
            stats = conn.execute(
                "SELECT COUNT(*) AS n, MIN(completed) AS first_ts, MAX(completed) AS last_ts FROM requests"
            ).fetchone()
            source = conn.execute(
                "SELECT COUNT(*) AS n, SUM(malformed) AS malformed, SUM(dropped) AS dropped, "
                "SUM(invalid_json) AS invalid_json, SUM(invalid_schema) AS invalid_schema, SUM(oversized) AS oversized, "
                "SUM(events) AS events, "
                "SUM(CASE WHEN missing=1 AND offset<last_size THEN 1 ELSE 0 END) AS lost, "
                "SUM(CASE WHEN missing=0 AND offset<last_size THEN 1 ELSE 0 END) AS backlog, "
                "MAX(last_ingested) AS last_ingested FROM source_files"
            ).fetchone()
            try:
                source_rows = conn.execute(
                    "SELECT device,inode,path,offset,last_size,last_ingested,missing FROM source_files ORDER BY last_seen DESC"
                ).fetchall()
            except Exception:
                source_rows = []
        finally:
            conn.close()
        # Live backlog: compare each tracked source's indexed offset against
        # the file's CURRENT size. The stored last_size is from the last
        # ingest batch, so a log that grew after that batch (or an indexer
        # that has not run for a while) would otherwise read as caught up.
        last_poll = dict(self._last_poll)
        live_backlog = bool(source["backlog"] or last_poll.get("backlog"))
        bytes_behind = 0
        live_sources: List[Dict[str, Any]] = []
        # Explicit verification: a stat/inode failure must read as
        # unverified, never as caught-up. Only basename identities leave
        # this boundary (no sensitive filesystem paths).
        verification_failures: List[Dict[str, Any]] = []
        # Fully consumed historical sources that have since rotated away
        # are retained as informational warnings only: they carry no
        # unindexed bytes, so they must not invalidate a verified,
        # caught-up current source. Missing sources with unindexed
        # bytes (lost) and unread/unverifiable sources remain failures.
        consumed_missing_sources: List[Dict[str, Any]] = []
        verified_sources = 0
        for row in source_rows:
            identity = os.path.basename(str(row["path"]))
            if row["missing"]:
                try:
                    fully_consumed = (int(row["offset"])
                                      >= int(row["last_size"]))
                except (TypeError, ValueError):
                    fully_consumed = False
                if fully_consumed:
                    consumed_missing_sources.append({
                        "source_identity": identity,
                        "reason": "fully_consumed_missing"})
                    continue
                verification_failures.append({
                    "source_identity": identity, "reason": "source_missing"})
                continue
            path = row["path"]
            try:
                info = os.stat(path)
            except (OSError, TypeError, ValueError):
                verification_failures.append({
                    "source_identity": identity, "reason": "stat_failed"})
                continue
            if (int(row["device"]) != int(info.st_dev)
                    or int(row["inode"]) != int(info.st_ino)):
                # Replaced by a different file (rotation); offset no
                # longer applies. Leave the historical record alone.
                verification_failures.append({
                    "source_identity": identity,
                    "reason": "identity_changed"})
                continue
            verified_sources += 1
            try:
                behind = max(0, int(info.st_size) - int(row["offset"]))
            except (TypeError, ValueError):
                verification_failures.append({
                    "source_identity": identity,
                    "reason": "offset_unreadable"})
                continue
            if behind:
                live_backlog = True
                bytes_behind += behind
            live_sources.append({
                "source_identity": identity,
                "offset": int(row["offset"]),
                "current_size": int(info.st_size),
                "bytes_behind": behind,
                "last_ingested_at": row["last_ingested"],
            })
        issue_count_values = {
            "invalid_json": int(source["invalid_json"] or 0),
            "invalid_schema": int(source["invalid_schema"] or 0),
            "oversized_record": int(source["oversized"] or 0),
        }
        issue_count_values = {
            reason: count for reason, count in issue_count_values.items() if count
        }
        recent_issue_rows = self.query(
            "SELECT reason,observed_at,record_timestamp FROM ingestion_issues ORDER BY observed_at DESC,issue_id DESC LIMIT 50")
        configured = bool(self.log_path)
        exists = os.path.isfile(self.log_path)
        malformed = int(source["malformed"] or 0)
        dropped = int(source["dropped"] or 0)
        classified_issue_count = sum(issue_count_values.values())
        lost = int(source["lost"] or 0)
        backlog = live_backlog
        compressed = bool(last_poll.get("compressed_rotation_present"))
        partial_line = bool(last_poll.get("partial_line"))
        partial = (not configured or not exists or malformed > 0 or dropped > 0 or
                   lost > 0 or backlog or compressed or partial_line)
        now = time.time()
        last_ingested = source["last_ingested"]
        recent_issues = [{
            "reason": item["reason"],
            "encountered_at": item["observed_at"],
            "record_timestamp": item["record_timestamp"],
            "time_range_known": item["record_timestamp"] is not None,
        } for item in recent_issue_rows]
        if partial_line:
            recent_issues.insert(0, {
                "reason": "incomplete_line",
                "encountered_at": last_poll.get("checked_at"),
                "record_timestamp": None,
                "time_range_known": False,
                "current": True,
            })
        return {
            "configured": configured,
            "available": exists,
            "indexed_requests": int(stats["n"] or 0),
            "indexed_from": stats["first_ts"],
            "last_ingested_at": last_ingested,
            "last_checked_at": last_poll.get("checked_at"),
            "age_seconds": max(0.0, now - last_ingested) if last_ingested else None,
            "lag_seconds": max(0.0, now - last_ingested) if backlog and last_ingested else (0.0 if not backlog else None),
            "source_identity": os.path.basename(self.log_path),
            "live_sources": live_sources,
            "bytes_behind": bytes_behind,
            # Caught-up (backlog/partial above) is distinct from verified:
            # every tracked source that is not a fully consumed missing
            # historical source must have passed stat+inode.
            "verification_state": ("verified" if verified_sources > 0
                                   and not verification_failures else "unverified"),
            "verification_failures": verification_failures,
            "consumed_missing_sources": consumed_missing_sources,
            "verified_sources": verified_sources,
            "partial": partial,
            "partial_line": partial_line,
            "backlog": backlog,
            "lost_rotated_sources": lost,
            "malformed_records": malformed,
            "dropped_records": dropped,
            "operational_events": int(source["events"] or 0),
            "historical_integrity_issues": malformed + dropped,
            "ingestion_issue_counts": issue_count_values,
            "unclassified_legacy_issues": max(0, malformed + dropped - classified_issue_count),
            "recent_ingestion_issues": recent_issues[:50],
            "compressed_rotation_present": compressed,
            "gateway_source_match": self.gateway_source_match,
            "batch": last_poll,
            "message": (
                "Request log is not configured or available." if not exists else
                f"Indexer is caught up; {malformed + dropped} historical record(s) have integrity issues and current-window completeness is unknown." if (malformed + dropped and not backlog and not partial_line) else
                "History has gaps, malformed records, or unindexed content." if partial else
                "All currently available newline-terminated records are indexed."
            ),
        }

    def query(self, sql: str, params: Sequence[Any] = ()) -> List[Dict[str, Any]]:
        """Execute a module-owned, parameterized read query."""
        conn = self._connect()
        try:
            return [dict(row) for row in conn.execute(sql, tuple(params)).fetchall()]
        finally:
            conn.close()

    def get_request(self, logical_id: str) -> Optional[Dict[str, Any]]:
        rows = self.query("SELECT payload FROM requests WHERE logical_id=?", (logical_id,))
        if not rows:
            return None
        payload = json.loads(rows[0]["payload"])
        payload["attempts"] = [
            json.loads(row["payload"]) for row in self.query(
                "SELECT payload FROM attempts WHERE logical_id=? ORDER BY attempt_number",
                (logical_id,),
            )
        ]
        return payload

    def count_rows(self) -> int:
        rows = self.query("SELECT COUNT(*) AS n FROM requests")
        return int(rows[0]["n"])


__all__ = [
    "SCHEMA_VERSION", "SQLiteTelemetryIndex", "default_index_path",
    "default_log_path", "safe_request_record",
]
