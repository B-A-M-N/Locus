"""Edge request-target gate: origin-form validation and proxy-shape routing.

Extracted from gateway.runtime.handler_request. The two predicates are pure
module functions; the three self-based send/log methods live on
GatewayEdgeGateMixin. Stdlib only; no gateway imports.
"""

from __future__ import annotations

import json
import logging
import re

from gateway.security.http_framing import (
    HttpFramingError, inspect_framing, validate_host_authority,
)

logger = logging.getLogger("locus")


def _log_unsupported_http_method(method: str, request_target: str) -> None:
    """Emit one bounded JSON diagnostic for a method rejected at the edge."""
    raw_method = str(method or "")[:32].upper()
    safe_method = "".join(
        char if char.isascii() and (
            char.isalnum() or char in "!#$%&'*+-.^_`|~"
        ) else "?"
        for char in raw_method
    )
    pathname = str(request_target or "").split("?", 1)[0]
    safe_route = "".join(
        char if char.isascii() and (char.isalnum() or char in "/._:-") else "?"
        for char in pathname
    )[:160]
    logger.warning("%s", json.dumps({
        "event": "unsupported_http_method",
        "method": safe_method or "UNKNOWN",
        "route": safe_route or "/",
        "status": 501,
        # Retain a human-searchable summary for existing log queries while
        # keeping the record itself valid structured JSON.
        "summary": (
            f"method={safe_method or 'UNKNOWN'} "
            f"route={safe_route or '/'} status=501"
        ),
    }, separators=(",", ":")))


def is_origin_form_target(path: str, requestline: str) -> bool:
    """Reject absolute-form and authority-form request targets.

    ``path`` correctly rejects absolute-form targets (e.g.
    ``http://evil.invalid/x``), which do not start with "/" at all. It
    CANNOT reject authority-form targets: CPython's stdlib
    ``BaseHTTPRequestHandler.parse_request`` normalizes a leading ``//``
    to a single ``/`` BEFORE the handler runs (gh-87389), so a
    protocol-relative target such as ``//evil.invalid/x`` reaches this
    method already rewritten to ``/evil.invalid/x``. The raw request
    line is therefore inspected instead: it still carries the original
    target. A leading ``//`` (authority-form) or a scheme separator
    ``://`` (absolute-form) is rejected; a ``//`` that appears only
    mid-path (e.g. ``/v1/models//x``) is not a target-form violation
    and is accepted. An ``OPTIONS *`` target is also accepted.
    """
    if not path.startswith("/") or path.startswith("//"):
        return False
    # Defensive: requestline has the form "METHOD TARGET HTTP/x.y"; a
    # missing or odd request line falls back to the path check.
    parts = (requestline or "").split()
    if len(parts) >= 2:
        raw_target = parts[1]
        if raw_target.startswith("//") or "://" in raw_target:
            return False
    return True


def is_proxy_path(path: str) -> bool:
    """True for any path this gateway proxies: primary or an environment.

    Accepts the primary surfaces (/v1..., /anthropic/v1...) and any
    ``/<segment>/v1...`` shape, where ``<segment>`` names an environment.
    An explicitly named but unconfigured environment therefore reaches
    _proxy() and is rejected there with a local configuration error naming
    the available environments, instead of masquerading as a 404 or being
    served by the primary environment.
    """
    for surface in ("/v1", "/anthropic/v1", "/v1beta"):
        if path == surface or path.startswith(surface + "/"):
            return True
    # ``/<segment>/v1`` or ``/<segment>/anthropic/v1`` asks for an
    # environment; whether it exists is decided in _proxy(), not here.
    segments = [seg for seg in path.split("/") if seg]
    if len(segments) >= 2 and re.fullmatch(
        r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}", segments[0]
    ):
        if segments[1] in {"v1", "v1beta", "anthropic"}:
            return True
        # Jev uses a typed, non-v1 Decisions endpoint. Keep this exact
        # shape behind the same configured-environment routing checks as
        # the versioned provider surfaces; resolve_route() strips the
        # environment prefix and binds its adapter and credential.
        if segments[1:] == ["api", "alpha", "decisions"]:
            return True
    return False


class GatewayEdgeGateMixin:
    """Edge-target gate methods for the request handler."""

    def _is_origin_form_target(self) -> bool:
        return is_origin_form_target(
            getattr(self, "path", ""),
            getattr(self, "requestline", ""),
        )

    def _listener_port(self) -> int:
        """Actual local port of this accepted connection."""
        try:
            return int(self.connection.getsockname()[1])
        except (AttributeError, OSError, IndexError, TypeError, ValueError):
            return int(self.server.server_address[1])

    def _validate_request_envelope(self) -> bool:
        """Central ingress check: Host authority, then raw header framing.

        Runs once per request after parsing and before ANY endpoint dispatch
        (data plane, control plane, unsupported methods). On rejection a
        local error is sent, the connection is closed, and False is returned
        so residual bytes are never interpreted as another request.
        """
        try:
            validate_host_authority(
                self.headers, self._listener_port(),
                getattr(self, "request_version", "HTTP/1.1"))
            inspect_framing(self.headers, getattr(self, "command", None))
        except HttpFramingError as exc:
            self._send_envelope_rejection(exc)
            return False
        return True

    def _send_envelope_rejection(self, exc: HttpFramingError) -> None:
        body = json.dumps({
            "error": {
                "type": "invalid_request_error",
                "code": exc.code,
                "error_code": exc.code,
                "message": exc.message,
            }
        }, separators=(",", ":")).encode("utf-8")
        self.close_connection = True
        try:
            self.send_response(exc.status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(body)
        except (OSError, TimeoutError):
            pass

    def _send_invalid_target(self) -> None:
        """Return a local error without reflecting an untrusted request target."""
        body = json.dumps({
            "error": {
                "type": "invalid_request_error",
                "code": "invalid_request_target",
                "message": "Only origin-form request targets are accepted.",
            }
        }).encode("utf-8")
        self.send_response(400)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(body)
        self.close_connection = True

    def _send_unsupported_method(self) -> None:
        """Reject an unsupported method without reflecting request data.

        Close the connection because the body, if any, is intentionally left
        unread. This prevents those bytes from being parsed as another request.
        """
        body = json.dumps({
            "error": {
                "type": "invalid_request_error",
                "code": "unsupported_http_method",
                "error_code": "unsupported_http_method",
                "message": "This HTTP method is not supported by the gateway.",
            }
        }, separators=(",", ":")).encode("utf-8")
        self.close_connection = True
        try:
            self.send_response(501)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(body)
        except (OSError, TimeoutError):
            # The peer may have closed while the local rejection was sent.
            pass

    def _is_proxy_path(self, path: str) -> bool:
        return is_proxy_path(path)


__all__ = [
    "_log_unsupported_http_method",
    "is_origin_form_target",
    "is_proxy_path",
    "GatewayEdgeGateMixin",
]
