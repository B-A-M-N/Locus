"""Dispatch and transport failure evidence classification."""
from __future__ import annotations

import enum
import errno
import http.client
import socket
from typing import Any, Dict


@enum.unique
class OutcomeEvidence(enum.Enum):
    """What is actually KNOWN about whether the upstream executed an attempt.

    The transport is the only layer that observes the dispatch boundary, so
    it owns this vocabulary. ``NOT_SENT`` requires positive proof that no
    byte could have reached the provider (DNS failure, refused connection);
    every other failure of the dispatch itself is ``UNKNOWN``. A URL error
    after bytes were transmitted must never masquerade as proof of
    non-execution -- that label would authorize a duplicate inference.
    """

    NOT_SENT = "not_sent"          # positively established: never dispatched
    NOT_EXECUTED = "not_executed"  # authoritative upstream evidence: not run
    EXECUTED = "executed"          # authoritative evidence: it ran
    UNKNOWN = "unknown"            # transmission/execution cannot be proven


#: errno values that prove no TCP connection ever existed, hence no byte
#: could have been transmitted. Everything else is conservatively UNKNOWN.
_PRE_DISPATCH_ERRNOS = frozenset({
    errno.ECONNREFUSED,
    errno.EHOSTUNREACH,
    errno.ENETUNREACH,
    errno.EHOSTDOWN,
    errno.ENETDOWN,
})


def classify_url_error_reason(reason: object) -> OutcomeEvidence:
    """Classify a ``urllib.error.URLError`` reason into outcome evidence.

    This reason-only helper is safe only when the caller already knows the
    failure occurred before HTTP request bytes could be written. Send-boundary
    code should use :func:`classify_dispatch_url_error` with its phase.

    Only failures that prove the dispatch never happened return
    ``NOT_SENT``: DNS resolution failure and a refused/unreachable network
    path. Timeouts, resets, broken pipes, TLS failures and anything
    unrecognized return ``UNKNOWN`` -- the request may have been transmitted
    in whole or in part, so a retry is unsafe without further authority.
    """
    if isinstance(reason, socket.gaierror):
        return OutcomeEvidence.NOT_SENT
    if isinstance(reason, ConnectionRefusedError):
        return OutcomeEvidence.NOT_SENT
    if isinstance(reason, OSError):
        if reason.errno in _PRE_DISPATCH_ERRNOS:
            return OutcomeEvidence.NOT_SENT
        return OutcomeEvidence.UNKNOWN
    return OutcomeEvidence.UNKNOWN


def classify_dispatch_url_error(reason: object, *, phase: str) -> OutcomeEvidence:
    """Classify a URL error using the observed dispatch phase.

    Errno alone is insufficient after an HTTP write has begun: an unreachable
    network error can arrive while waiting for headers even though the
    provider received the request. Only DNS failure (which precedes socket
    dispatch) is safe without a phase. Other pre-dispatch errno classes are
    accepted only when the transport positively reports connect/TLS setup.
    """
    if phase in {"request_write", "response_headers", "mid_body"}:
        return OutcomeEvidence.UNKNOWN
    if phase == "connect_tls":
        return classify_url_error_reason(reason)
    if isinstance(reason, socket.gaierror):
        return OutcomeEvidence.NOT_SENT
    return OutcomeEvidence.UNKNOWN


#: Failure phases for bounded upstream-transport diagnostics. The pool
#: request path reports ``connect_tls`` (fresh socket, handshake never
#: completed), ``request_write``, or ``response_headers`` (status line /
#: headers not yet received); pooled body reads report ``mid_body``.
#: Anything else reports ``unknown`` -- never a guessed phase.
_TRANSPORT_PHASES = frozenset(
    {"connect_tls", "request_write", "response_headers", "mid_body"})

#: Lowercase substrings identifying a TLS-layer failure. Matched only;
#: the exception text itself is never echoed into diagnostics.
_TRANSPORT_TLS_MARKERS = (
    "ssl",
    "tls",
    "bad record mac",
    "wrong version number",
    "certificate",
    "handshake",
    "eof occurred in violation",
    "unexpected eof",
)


def classify_transport_failure(
    exc: BaseException,
    *,
    phase: str = "unknown",
    reused: bool = False,
) -> Dict[str, Any]:
    """Bounded, content-free transport-failure diagnostic (no secrets).

    Returns ``{"phase", "category", "reused"}`` where phase is one of
    ``connect_tls`` / ``request_write`` / ``response_headers`` / ``mid_body`` (else
    ``unknown``) and category is one of ``dns`` / ``refused`` /
    ``timeout`` / ``tls`` / ``transport_reset`` / ``http_protocol`` /
    ``unknown``. Classification uses only the exception type and a
    fixed allowlist of substrings; no exception text, URL, header, or
    credential ever enters the diagnostic.
    """
    safe_phase = phase if phase in _TRANSPORT_PHASES else "unknown"
    category = "unknown"
    try:
        name = type(exc).__name__ or ""
    except Exception:
        name = ""
    try:
        text = str(exc).lower()[:200]
    except Exception:
        text = ""
    blob = ("%s %s" % (name, text)).lower()
    try:
        if isinstance(exc, socket.gaierror) or (
                "name resolution" in text) or ("nodename nor servname" in text):
            category = "dns"
        elif isinstance(exc, ConnectionRefusedError) or (
                "connection refused" in text):
            category = "refused"
        elif isinstance(exc, (socket.timeout, TimeoutError)) or (
                "timed out" in text):
            category = "timeout"
        elif (name == "SSLError"
                or "sslerror" in name.lower()
                or any(marker in blob
                       for marker in _TRANSPORT_TLS_MARKERS)):
            category = "tls"
        elif isinstance(exc, (ConnectionResetError, BrokenPipeError)) or (
                "reset by peer" in text) or ("broken pipe" in text):
            category = "transport_reset"
        elif isinstance(exc, http.client.HTTPException) or (
                "httpconnection" in name.lower()):
            category = "http_protocol"
    except Exception:
        category = "unknown"
    try:
        reused_flag = bool(reused)
    except Exception:
        reused_flag = False
    return {
        "phase": safe_phase,
        "category": category,
        "reused": reused_flag,
    }


def transport_diagnostic_suffix(exc: BaseException) -> str:
    """Bounded ``[phase=.. category=.. reused=..]`` suffix, or ``""``."""
    try:
        diagnostic = getattr(exc, "_gw_transport_diagnostic", None)
        if not isinstance(diagnostic, dict):
            return ""
        phase = str(diagnostic.get("phase", "unknown"))
        if phase not in _TRANSPORT_PHASES and phase != "unknown":
            return ""
        category = str(diagnostic.get("category", "unknown"))
        reused = bool(diagnostic.get("reused", False))
        return " [phase=%s category=%s reused=%s]" % (
            phase, category, str(reused).lower())
    except Exception:
        return ""


