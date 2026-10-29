"""gateway.runtime.http — HTTP translation for control and proxy endpoints.

Translates HTTP input into coordinator requests and serializes results.
Owns no model router, spend ledger, or admission policy.
"""

from __future__ import annotations

import json
from typing import Any, Dict, Optional, Tuple

#: Administrative control-plane body ceiling. Deliberately far below the
#: (potentially large) inference body limit.
CONTROL_BODY_MAX_BYTES = 64 * 1024


class ControlBodyError(ValueError):
    """Typed control-body failure with an HTTP status and code."""

    def __init__(self, status: int, code: str, message: str):
        super().__init__(message)
        self.status = status
        self.code = code


def read_control_body(handler: Any, *, max_bytes: int = CONTROL_BODY_MAX_BYTES,
                      timeout: float = 10.0) -> bytes:
    """Bounded control-plane body reader owned by the runtime HTTP layer.

    - Missing Content-Length -> b"" (no body).
    - Invalid or negative length -> 400.
    - Length above the administrative ceiling -> 413 without buffering it.
    - Stalled upload -> 408 after the bounded deadline.
    """
    raw_length = handler.headers.get("Content-Length")
    if raw_length is None:
        return b""
    try:
        length = int(raw_length)
    except (TypeError, ValueError):
        raise ControlBodyError(400, "invalid_content_length",
                               "invalid Content-Length")
    if length < 0:
        raise ControlBodyError(400, "invalid_content_length",
                               "invalid Content-Length")
    if length == 0:
        return b""
    if length > max_bytes:
        raise ControlBodyError(413, "control_body_too_large",
                               "control body exceeds administrative ceiling")
    deadline = __import__("time").monotonic() + max(0.1, float(timeout))
    body_parts: list = []
    remaining = length
    connection = getattr(handler, "connection", None)
    rfile = handler.rfile
    try:
        while remaining:
            time_left = deadline - __import__("time").monotonic()
            if time_left <= 0:
                raise ControlBodyError(408, "control_body_timeout",
                                       "control body read timeout")
            if connection is not None:
                try:
                    connection.settimeout(time_left)
                except Exception:
                    pass
            chunk = rfile.read(min(remaining, 65536))
            if not chunk:
                raise ControlBodyError(400, "control_body_truncated",
                                       "control body ended before Content-Length bytes")
            body_parts.append(chunk)
            remaining -= len(chunk)
    finally:
        try:
            if connection is not None:
                header_timeout = getattr(
                    getattr(handler, "config", None),
                    "request_header_timeout", 15.0)
                connection.settimeout(header_timeout)
        except Exception:
            pass
    body = b"".join(body_parts)
    if len(body) != length:
        raise ControlBodyError(400, "control_body_truncated",
                               "control body ended before Content-Length bytes")
    return body


def parse_reload_body(raw: bytes) -> Dict[str, Any]:
    """Parse an admin-reload body into candidate config kwargs."""
    if not raw.strip():
        return {}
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
    return json.dumps(
        {"error": {"code": code, "message": message, "status": status}}
    ).encode("utf-8")
