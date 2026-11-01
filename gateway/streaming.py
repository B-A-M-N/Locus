"""Compatibility facade for split gateway streaming modules."""
from __future__ import annotations

from gateway.streaming_diagnostics import StreamDiagnostics
from gateway.streaming_transport import (
    _upstream_body, normalize_upstream_open,
)
from gateway.streaming_writer import (
    StreamResponseWriter, _classify_terminal, _resolve_route_adapter,
)
from gateway.streaming_usage import JSONUsageCollector, _provider_usage
from gateway.streaming_guard import (
    GuardOutcome, IncrementalPhraseMatcher, IncrementalStreamEvidence,
    StubEvidence, TerminalGuardVerdict, accumulated_output_text,
    accumulated_stub_match, classify_terminal_guard, guard_outcome_of,
    is_local_precommit_failure, scan_precommit_window, stub_evidence_for,
    _legacy_classify_terminal, _legacy_non_progressing,
    _accumulated_stub_reason, _match_is_quoted, _terminal_stub_level,
)
from gateway.streaming_sse import (
    SSEFrameTooLarge, _find_sse_boundary, _iter_sse_events,
    _parse_sse_event, _sse_data_has_structured_json_error,
)
from gateway.streaming_semantics import (
    _extract_output_text, _payload_has_tool, _sse_has_assistant_output,
    _sse_is_responses_start, _sse_terminal_result,
)

# Backward-compatible diagnostic seam used by the bridgeless fallback tests.
from gateway.guard import _RG
