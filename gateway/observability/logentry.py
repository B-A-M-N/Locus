"""The structured request-log record and the log-field bounding rules.

Owner: ``gateway.observability``. The request log is the gateway's primary
diagnostic sink, so the record shape and the bounds that keep a
client-supplied string from being amplified into megabytes of disk live
together here rather than in the HTTP layer.

``RequestLogEntry`` describes ONE logical request (with its physical
attempts). The client-supplied fields (``endpoint``, ``model``,
``resolved_model``) are bounded by :func:`bounded_log_field` before they
reach the record, so the log line cannot be amplified by an arbitrarily long
identifier, while two distinct long identifiers still stay distinguishable.
"""

from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

__all__ = [
    "MAX_LOG_FIELD_LENGTH",
    "RequestLogEntry",
    "bounded_log_field",
    "opaque_credential_reference",
    "counting_body_iter",
]

#: The log-entry fields ``endpoint``, ``model`` and ``resolved_model`` carry
#: CLIENT-SUPPLIED strings (the request path and the body's model id). A
#: single 1 MiB model id is written twice into the JSONL line, so unbounded
#: values turn one request into megabytes of disk. Values at or below this
#: length are kept verbatim; longer ones are folded to the SAME bounded
#: shape the admission controller already uses for its model-state key
#: (``gateway/admission.py``): <first 64>#<sha256 hex[:32]>. The hash (not a
#: plain truncation) keeps two different long ids from collapsing onto one
#: log key. Routing, admission keying and the upstream body still see the
#: ORIGINAL value -- this bound applies to the log record only.
MAX_LOG_FIELD_LENGTH = 128
_LOG_FIELD_PREFIX_LENGTH = 64
MAX_CORRELATION_ID_LENGTH = 96
_CORRELATION_ID = re.compile(r"^[A-Za-z0-9_.:#-]{1,96}$")


def bounded_log_field(value: str) -> str:
    """Bound one client-supplied log field.

    Values of at most MAX_LOG_FIELD_LENGTH (128) characters pass through
    byte-identical; a longer value is replaced by the 97-character form
    ``<first 64>#<sha256[:32]>`` so the log line cannot be amplified by an
    arbitrarily long id while two distinct long ids still stay
    distinguishable.
    """
    if value is None or len(value) <= MAX_LOG_FIELD_LENGTH:
        return value
    digest = hashlib.sha256(value.encode("utf-8")).hexdigest()[:32]
    return value[:_LOG_FIELD_PREFIX_LENGTH] + "#" + digest


def opaque_credential_reference(identity: str, version: str = "") -> str:
    """Fingerprint an upstream credential identity/version, never its secret."""
    identity = str(identity or "")
    if not identity:
        return ""
    material = identity + ("\0" + str(version) if version else "")
    return hashlib.sha256(material.encode("utf-8")).hexdigest()[:16]


def client_correlation_id(value: Any) -> str:
    """Accept a bounded client-asserted correlation token, never authority.

    Invalid or oversized values are dropped instead of truncated so two
    different session identities cannot collapse onto the same log key.
    Callers must keep these values separate from authenticated identity.
    """
    if not isinstance(value, str):
        return ""
    value = value.strip()
    return value if _CORRELATION_ID.fullmatch(value) else ""


def delivery_evidence(entry: Any) -> str:
    """Describe observed stream/delivery facts without claiming client receipt."""
    if not bool(getattr(entry, "stream_requested", False)):
        return "non_stream_delivery_unmeasured"
    terminal = getattr(entry, "terminal_event_present", None)
    downstream = str(getattr(entry, "downstream_outcome", "") or "")
    outcome = str(getattr(entry, "final_gateway_outcome", "") or "")
    if terminal is True and downstream == "disconnected":
        return "upstream_terminal_seen_downstream_disconnected"
    if terminal is True and (downstream == "delivery_failed"
                             or outcome == "delivery_failed"):
        return "upstream_terminal_seen_delivery_failed"
    if terminal is True and outcome == "success":
        return "upstream_terminal_and_gateway_write_complete"
    if terminal is False and (downstream == "delivery_failed"
                              or outcome == "delivery_failed"):
        return "delivery_failed_before_upstream_terminal"
    if terminal is False and downstream == "disconnected":
        return "downstream_disconnected_before_upstream_terminal"
    if terminal is False:
        return "upstream_terminal_missing"
    if outcome in {"uncertain_outcome", "client_disconnected"}:
        return "stream_outcome_uncertain"
    return "stream_delivery_unverified"


def counting_body_iter(body_iter, counter):
    """Wrap an upstream body iterator, counting bytes as they are read.

    ``counter`` is a one-element list; ``counter[0]`` accumulates
    ``len(chunk)`` for every chunk the upstream produced. This must wrap
    the raw ``_forward`` iterator BEFORE ``redact_stream``: redaction
    replaces secret bytes with ``[redacted]``, so counting after redaction
    would measure the redacted length, not what the upstream actually
    sent. Downstream emission is a separate counter.
    """
    for chunk in body_iter:
        counter[0] += len(chunk)
        yield chunk


@dataclass
class RequestLogEntry:
    """One physical HTTP attempt to FreeInference."""
    request_id: str = ""
    logical_request_id: str = ""
    incoming_request_id: str = ""
    monotonic_started: float = 0.0
    monotonic_completed: float = 0.0
    timestamp_started: float = 0.0
    timestamp_completed: float = 0.0
    duration_ms: float = 0.0
    #: Time from proxy-handler entry to the first provider-send boundary.
    #: Admission wait is also recorded separately for attribution.
    proxy_entry_to_first_attempt_start_ms: Optional[float] = None
    proxy_entry_to_admission_ms: Optional[float] = None
    admission_return_to_first_attempt_start_ms: Optional[float] = None
    admission_state: str = ""
    admission_wait_ms: float = 0.0
    # Queue-entry evidence is tri-state on disk: None means an older record
    # did not capture it, while new admission decisions set True/False.
    entered_queue: Optional[bool] = None
    queue_wait_ms: Optional[float] = None
    admission_denied: Optional[bool] = None
    queue_rejection_reason: str = ""
    #: Upstream service time for the final physical attempt, measured from the
    #: monotonic per-attempt start. Deliberately separate from ``duration_ms``
    #: (whole logical request) and ``admission_wait_ms`` (queue) so a slow
    #: request can be attributed to the provider or to the gateway's own queue.
    upstream_service_ms: float = 0.0
    stream_requested: bool = False
    client: str = ""
    #: Accepted TCP peer and effective source evidence. These are provenance
    #: only: IP addresses never authenticate a caller or identify a machine.
    peer_address: str = ""
    peer_port: int = 0
    source_ip: str = ""
    source_ip_evidence: str = "unknown"
    client_machine_label: str = ""
    client_machine_evidence: str = "unknown"
    #: Hostname selected by the configured bound route. This is the intended
    #: destination, not proof of DNS resolution, remote peer, or public egress.
    provider_destination_host: str = ""
    upstream_peer_address: str = ""
    outbound_local_address: str = ""
    public_egress_address: str = ""
    outbound_address_evidence: str = "unknown"
    #: Non-reversible fingerprint of the inbound caller credential, when the
    #: client used authenticated identity mode. This is not the upstream
    #: provider credential selected by routing.
    credential_id: str = ""
    #: Public opaque key-version identifier for verifier-backed application
    #: keys. Empty for ordinary credentials; never contains key material.
    client_key_id: str = ""
    #: Outbound provider credential identity is recorded separately from the
    #: inbound caller identity. References are hashes of routing identity and
    #: version; the key fingerprint hashes the selected secret without storing
    #: it. Empty fingerprint means the outbound credential was not known.
    upstream_credential_mode: str = ""
    upstream_credential_reference: str = ""
    upstream_credential_version_reference: str = ""
    upstream_credential_fingerprint: str = ""
    #: Which identity policy produced this principal: "cooperative" or
    #: "authenticated".
    client_identity_mode: str = ""
    # Client-asserted Muse correlation only. These values are untrusted
    # grouping metadata and must never influence authorization or scheduling.
    muse_instance_id: str = ""
    muse_session_id: str = ""
    muse_thread_id: str = ""
    muse_turn_id: str = ""
    muse_request_kind: str = ""
    session_id: str = ""
    # Cache-affinity outcome for this logical request (observability only).
    # "applied" / "not_applied" / "" plus the bounded detail reason.
    affinity_action: str = ""
    affinity_detail: str = ""
    runtime_generation: int = 0
    # Effective unknown-execution replay policy pinned to this request's
    # runtime generation. Optional to preserve the distinction between
    # legacy records that never captured the policy and current records.
    lifecycle_v2: Optional[bool] = None
    build_commit: str = ""
    code_identity: str = ""
    endpoint: str = ""
    model: str = ""
    resolved_model: str = ""
    # Served-backend identity, propagated from HI's sanitized response headers
    # (X-Locus-Served-*). ``model``/``resolved_model`` are what the CLIENT asked
    # for; these name the endpoint/provider that actually served the request.
    # Empty when the upstream did not emit them (e.g. a non-HI upstream) — never
    # inferred from owned_by or the route label.
    served_model: str = ""
    served_endpoint_id: str = ""
    served_provider: str = ""
    http_status: int = 0
    upstream_status: int = 0
    downstream_status: int = 0
    last_upstream_status: int = 0
    gateway_error_code: str = ""
    upstream_failure_category: str = ""
    rate_limit_scope: str = ""
    rate_limit_scope_source: str = ""
    retry_not_before: str = ""
    retry_admission_reason: str = ""
    remaining_retry_budget_ms: int = 0
    physical_attempt_count: int = 0
    # Coordinator lifecycle slots can include a pre-dispatch refusal. Keep
    # them separate from provider-adapter attempt results above.
    lifecycle_attempt_count: int = 0
    estimated_tokens_basis: str = "serialized_json_bytes_conservative_estimate"
    provider_error_code: str = ""
    provider_error_type: str = ""
    request_fingerprint: str = ""
    repeated_submission_count: int = 0
    seconds_since_previous_identical_request: float = -1.0
    attempt: int = 1
    request_body_size: int = 0
    wire_payload_bytes: int = 0
    estimated_input_tokens: int = 0
    estimated_actual_input_tokens: int = 0
    raw_estimated_input_tokens: int = 0
    conservative_admission_cost: int = 0
    actual_input_tokens: int = -1
    actual_output_tokens: int = -1
    token_estimator_calibration_samples: int = 0
    actual_token_estimate_basis: str = "serialized_bytes_fallback"
    input_policy_mode: str = "observe"
    input_policy_state: str = "not_evaluated"
    input_policy_limit: int = 0
    input_policy_limit_source: str = "unset"
    input_policy_estimate_basis: str = ""
    context_capacity: str = "not_checked"
    context_prompt_estimate: int = -1
    context_prompt_upper_bound: int = -1
    context_reserved_output_tokens: int = -1
    context_estimation_basis: str = ""
    estimated_request_cost_usd: float | None = None
    request_cost_provenance: str = "unavailable"
    request_cost_warning: bool = False
    request_kind: str = ""
    request_priority: int = 1
    request_size_bucket: str = ""
    active_upstream_count: int = 0
    admission_concurrency: Optional[int] = None
    dispatch_concurrency: Optional[int] = None
    dispatch_start_monotonic: Optional[float] = None
    dispatch_end_monotonic: Optional[float] = None
    queue_depth: int = 0
    rate_limit_headers: Dict[str, str] = field(default_factory=dict)
    retry_after: str = ""
    error: str = ""
    failure_category: str = ""
    circuit_id: str = ""
    circuit_state: str = ""
    provider_id: str = ""
    endpoint_id: str = ""
    is_retry: bool = False
    header_latency_ms: float = 0.0
    first_event_latency_ms: float = 0.0
    last_event_at: float = 0.0
    upstream_bytes: int = 0
    downstream_bytes: int = 0
    terminal_event_present: Optional[bool] = None
    headers_committed: bool = False
    body_finished: bool = False
    cancellation_cause: str = ""
    upstream_outcome: str = ""
    downstream_outcome: str = ""
    delivery_evidence: str = ""
    retry_budget_exhausted: bool = False
    upstream_request_id: str = ""
    timeout_phase: str = ""
    retry_decision: str = ""
    final_gateway_outcome: str = ""
    physical_attempts: List[Dict[str, Any]] = field(default_factory=list)
    stream_diagnostics: Dict[str, Any] = field(default_factory=dict)
    # Provider semantic-outcome telemetry. Recorded separately from model
    # context so cache collapse / warmup storms are diagnosable without ever
    # injecting diagnostic text into the transcript.
    stub_reason: str = ""
    stub_text_length: int = 0
    logical_status: int = 0
    # Shared-guard decision fields. Populated when runaway_guard is active.
    guard_disposition: str = ""
    guard_detector: str = ""
    guard_fingerprint: str = ""
    guard_reason: str = ""
    cached_input_tokens: int = -1
    raw_cached_input_tokens: int = -1
    cache_read_tokens: int = -1
    raw_cache_read_tokens: int = -1
    cache_read_provenance: str = "absent"
    cache_write_tokens: int = -1
    raw_cache_write_tokens: int = -1
    cache_write_provenance: str = "absent"
    cache_observation_state: str = "UNKNOWN"
    cache_eligible_input_tokens: int = -1
    cache_eligible_input_provenance: str = "absent"
    cache_accounting_basis: str = "unknown"
    raw_cache_fields: Dict[str, Any] = field(default_factory=dict)
    usage_observation: str = ""
    output_tokens: int = -1
    cache_ratio: float = -1.0
    cache_usage_anomaly: str = ""
    opencode_cost_usd: str = ""
    opencode_list_cost_usd: str = ""
    opencode_billing_source: str = ""
    opencode_cost_estimated: Optional[bool] = None
    opencode_allowance_usd: str = ""
    fuse_wasted_tokens: int = 0
    fuse_tripped: bool = False
    account: str = ""
    environment: str = ""
    dispatch_target_key: str = ""










# ===========================================================================
# Streaming helpers
# ===========================================================================
