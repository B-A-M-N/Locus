"""Control-plane HTTP parsing and small response payload helpers."""
from __future__ import annotations

import json
import time
from typing import Any, Dict, Tuple


#: Administrative control-plane body ceiling. Deliberately far below the
#: (potentially large) inference body limit.
CONTROL_BODY_MAX_BYTES = 64 * 1024

#: Precommit stall grace: a held SSE prefix that sees no decisive
#: classification within this long is FAILED CLOSED -- never released
#: live. Fast-complete bodies (stubs included) classify in
#: milliseconds, so this only affects genuinely stalled slow-start
#: streams. Trade-off (acknowledged, enforced): no finite inspection
#: period can guarantee classification of arbitrarily delayed or
#: adversarially fragmented content while also guaranteeing immediate
#: live forwarding. The gate therefore withholds headers until
#: progress or a classified terminal, and a stall without sufficient
#: progress evidence terminates with a typed upstream-incomplete /
#: gateway-timeout outcome BEFORE headers commit. The fuse, guard
#: telemetry, and spend-uncertainty accounting still apply, and
#: execution evidence stays EXECUTED (a stall never proves the
#: provider never ran).
#:
#: Legitimate slow streams remain supported through an explicit
#: opt-in: ``FI_GW_PRECOMMIT_BEST_EFFORT=1`` restores best-effort
#: early forwarding after the grace (documented as NOT guaranteeing
#: stub suppression). The default (unset/``0``) is fail-closed.

# Long-context Responses streams may emit large setup/reasoning frames before
# the first answer delta. Keep the fail-closed inspection buffer bounded while
# accommodating those real provider streams.










class ControlBodyError(ValueError):
    """Typed control-body failure with an HTTP status and code."""

    def __init__(self, status: int, code: str, message: str):
        super().__init__(message)
        self.status = status
        self.code = code


def _has_content_length(headers: Any) -> bool:
    """Case-insensitive Content-Length presence check (no body read)."""
    if headers is None:
        return False
    get = getattr(headers, "get", None)
    if callable(get):
        for key in ("Content-Length", "content-length", "CONTENT-LENGTH"):
            try:
                if get(key) is not None:
                    return True
            except Exception:
                continue
        try:
            items = headers.items()
        except Exception:
            return False
        for k, _v in items:
            try:
                if isinstance(k, str) and k.lower() == "content-length":
                    return True
            except Exception:
                continue
        return False
    try:
        return "Content-Length" in headers
    except Exception:
        return False


def read_control_body(handler: Any, *, max_bytes: int = CONTROL_BODY_MAX_BYTES,
                      timeout: float = 10.0) -> bytes:
    """Bounded control-plane body reader (HTTP translation layer).

    The authoritative byte discipline lives in
    :func:`gateway.transport.read_control_body`; this wrapper only
    adapts handler-shaped input and translates its typed failures into
    the HTTP-layer :class:`ControlBodyError` (status + code + message)
    the endpoints serialize. Kept here so control endpoints never
    touch ``rfile`` directly.

    - Missing Content-Length -> b"" (no body): an absent reload body
      means "rebuild from the current environment", a long-standing
      tolerance preserved here.
    - Invalid or negative length -> 400; above the administrative
      ceiling -> 413 without buffering; contradictory framing -> 400;
      stalled/truncated upload -> 408/400 after the bounded deadline.
    """
    headers = getattr(handler, "headers", {}) or {}
    if not _has_content_length(headers):
        return b""
    from gateway.transport import (
        ControlBodyError as _TransportBodyError,
    )
    from gateway.transport import read_control_body as _read_bounded

    deadline = time.monotonic() + max(0.1, float(timeout))
    try:
        return _read_bounded(
            handler.rfile, headers,
            max_bytes=max_bytes, deadline=deadline)
    except _TransportBodyError as exc:
        status = getattr(exc, "status", 400)
        if status == 408:
            code = "control_body_timeout"
        elif status == 413:
            code = "control_body_too_large"
        else:
            code = "invalid_control_body"
            status = 400
        raise ControlBodyError(status, code, str(exc))


def parse_reload_envelope(raw: bytes) -> Tuple[Dict[str, Any], Any]:
    """Parse an admin-reload body into (config kwargs, expected gen).

    Returns ``({}, None)`` for an empty body. Raises
    :class:`ControlBodyError` (400) for non-JSON payloads, non-object
    envelopes, non-object ``config`` members, or a malformed
    ``expected_generation`` -- all before any installation is attempted.
    """
    if not raw.strip():
        return {}, None
    try:
        parsed = json.loads(raw.decode("utf-8"))
    except (ValueError, UnicodeDecodeError) as exc:
        raise ControlBodyError(400, "invalid_reload_payload", str(exc))
    if not isinstance(parsed, dict):
        raise ControlBodyError(400, "invalid_reload_payload",
                               "reload body must be a JSON object")
    candidate_kwargs = parsed.get("config") or {}
    if not isinstance(candidate_kwargs, dict):
        raise ControlBodyError(400, "invalid_reload_payload",
                               "'config' must be a JSON object")
    expected_generation = parsed.get("expected_generation")
    if expected_generation is not None:
        if (isinstance(expected_generation, bool)
                or not isinstance(expected_generation, int)
                or expected_generation < 1):
            raise ControlBodyError(
                400, "invalid_reload_payload",
                "'expected_generation' must be a positive integer")
    return candidate_kwargs, expected_generation


def parse_reload_body(raw: bytes) -> Dict[str, Any]:
    """Parse an admin-reload body into candidate config kwargs."""
    candidate_kwargs, _expected = parse_reload_envelope(raw)
    return candidate_kwargs


def liveness_payload(health_service: Any) -> Tuple[int, bytes]:
    payload = health_service.liveness() if health_service is not None else {
        "status": "healthy", "process_alive": True}
    body = str(payload.get("status", "healthy")).encode("ascii")
    status = 200 if payload.get("process_alive", True) else 503
    return status, body


def readiness_payload(health_service: Any) -> Tuple[int, bytes]:
    if health_service is not None:
        payload = health_service.readiness()
    else:
        payload = {"status": "unknown", "ready": False,
                   "core_usable": [], "degraded_providers": []}
    body = json.dumps(payload, indent=2).encode("utf-8")
    return (200 if payload.get("ready") else 503), body


def error_payload(status: int, code: str, message: str) -> bytes:
    """Build a gateway JSON error body."""
    return json.dumps(
        {"error": {"code": code, "message": message, "status": status}}
    ).encode("utf-8")
