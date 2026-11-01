"""Compatibility surface for the split gateway transport primitives."""
from __future__ import annotations

from gateway.transport_reader import (
    DownstreamClientDisconnected, _AccountedRawShim, _AccountedUpstreamReader,
    _BufferedSocketReadiness, _install_accounted_upstream_reader,
    _iter_bytes, _iter_read, _set_transport_timeout, _transport_socket,
)
from gateway.transport_outcomes import (
    OutcomeEvidence, classify_dispatch_url_error, classify_transport_failure,
    classify_url_error_reason, transport_diagnostic_suffix,
)
from gateway.control.body import (
    CommitViolationError, ControlBodyError, read_control_body,
    _CONTROL_BODY_CHUNK, _control_declared_length, _control_transfer_encoding,
)
from gateway.transport_commit import BufferedByteBudget, ResponseCommit
