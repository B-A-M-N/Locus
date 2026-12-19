"""Single HTTP request-framing and Host-authority validation authority.

Every HTTP surface (inference proxy, operator control, batch, dashboard)
consumes :func:`inspect_framing` so that one header set can never be read two
different ways. Validation is over the *raw* header multiplicity: a repeated
``Content-Length`` or ``Transfer-Encoding`` field is rejected rather than
resolved by a single-value lookup. Locus deliberately has no inbound chunk
decoder, so any transfer coding on a request is rejected; this module does
not introduce one.

:func:`validate_host_authority` is the DNS-rebinding boundary: the ``Host``
authority must name this loopback listener exactly. CORS is not relied upon.

Stdlib only; no gateway imports.
"""

from __future__ import annotations

import ipaddress
from dataclasses import dataclass
from typing import Any, Optional

#: Longest decimal Content-Length accepted before numeric conversion.
_MAX_LENGTH_DIGITS = 18
_MAX_HOST_LENGTH = 255


class HttpFramingError(ValueError):
    """Typed framing/authority rejection. The connection must be closed."""

    def __init__(self, status: int, code: str, message: str):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message


@dataclass(frozen=True)
class HttpFraming:
    """Validated framing: ``content_length`` is None when no length is declared."""

    content_length: Optional[int]


def header_values(headers: Any, name: str) -> list:
    """Return every value of header ``name`` (case-insensitive), in order."""
    if headers is None:
        return []
    wanted = name.lower()
    get_all = getattr(headers, "get_all", None)
    if callable(get_all):
        try:
            values = get_all(name)
        except Exception:
            values = None
        return list(values or [])
    items = getattr(headers, "items", None)
    if callable(items):
        try:
            pairs = list(items())
        except Exception:
            return []
        return [
            v for k, v in pairs
            if isinstance(k, str) and k.lower() == wanted
        ]
    return []


def inspect_framing(headers: Any, method: Optional[str] = None) -> HttpFraming:
    """Validate request framing from raw headers; never touches the body.

    Rejects (HTTP 400, ``ambiguous_http_framing`` family): repeated
    ``Content-Length``; any ``Transfer-Encoding`` (repeated, unsupported, or
    combined with ``Content-Length``); malformed, signed, comma-listed or
    non-ASCII lengths. If ``method`` is given and is bodyless (GET, HEAD),
    rejects declared positive body length.
    """
    transfer = header_values(headers, "Transfer-Encoding")
    lengths = header_values(headers, "Content-Length")
    if transfer:
        if len(transfer) > 1:
            raise HttpFramingError(
                400, "conflicting_transfer_encoding",
                "repeated Transfer-Encoding is not accepted")
        if lengths:
            raise HttpFramingError(
                400, "ambiguous_http_framing",
                "Transfer-Encoding with Content-Length is not accepted")
        raise HttpFramingError(
            400, "unsupported_transfer_encoding",
            "chunked request bodies are not supported "
            "(Transfer-Encoding rejected)")
    if not lengths:
        return HttpFraming(None)
    if len(lengths) > 1:
        raise HttpFramingError(
            400, "duplicate_content_length",
            "repeated Content-Length is not accepted")
    raw = lengths[0]
    if isinstance(raw, int) and not isinstance(raw, bool):
        value = raw
        if value < 0:
            raise HttpFramingError(
                400, "invalid_content_length", "invalid Content-Length")
        if method and method.upper() in ("GET", "HEAD") and value > 0:
            raise HttpFramingError(
                400, "unexpected_request_body",
                f"{method.upper()} requests cannot declare a message body")
        return HttpFraming(value)
    if not isinstance(raw, str):
        raise HttpFramingError(
            400, "invalid_content_length", "invalid Content-Length")
    text = raw.strip(" \t")
    if (not text or not text.isascii() or not text.isdigit()
            or len(text) > _MAX_LENGTH_DIGITS):
        raise HttpFramingError(
            400, "invalid_content_length", "invalid Content-Length")
    value = int(text, 10)
    if method and method.upper() in ("GET", "HEAD") and value > 0:
        raise HttpFramingError(
            400, "unexpected_request_body",
            f"{method.upper()} requests cannot declare a message body")
    return HttpFraming(value)


def _split_authority(host: str) -> tuple:
    """Return (hostname, port_text_or_None); raise on ambiguous syntax."""
    if host.startswith("["):
        end = host.find("]")
        if end < 0:
            raise ValueError("unterminated IPv6 literal")
        name = host[1:end]
        rest = host[end + 1:]
        if not rest:
            return name, None
        if not rest.startswith(":"):
            raise ValueError("junk after IPv6 literal")
        return name, rest[1:]
    if host.count(":") > 1:
        raise ValueError("ambiguous authority")
    if ":" in host:
        name, _, port = host.partition(":")
        return name, port
    return host, None


def validate_host_authority(headers: Any, listener_port: int,
                            http_version: str = "HTTP/1.1") -> None:
    """Require the Host header to name this loopback listener exactly.

    Accepts ``localhost``, IPv4 loopback literals and ``[::1]`` with the
    actual listener port (an omitted port means port 80). Rejects missing
    (HTTP/1.1), repeated, userinfo-bearing, malformed-port, non-loopback and
    otherwise ambiguous authorities. HTTP/1.0 may omit Host.
    """
    values = header_values(headers, "Host")
    if len(values) > 1:
        raise HttpFramingError(
            400, "invalid_host_authority", "repeated Host header")
    if not values:
        if str(http_version or "").upper() in {"HTTP/0.9", "HTTP/1.0"}:
            return
        raise HttpFramingError(
            400, "invalid_host_authority", "Host header required")
    host = values[0]
    bad = HttpFramingError(
        421, "invalid_host_authority",
        "Host does not identify this local gateway")
    if (not isinstance(host, str) or not host or len(host) > _MAX_HOST_LENGTH
            or not host.isascii()
            or any(c in host for c in "@/\\?#,; \t\r\n%")
            or any(ord(c) < 0x21 for c in host)):
        raise bad
    try:
        name, port_text = _split_authority(host)
    except ValueError:
        raise bad
    if port_text is None:
        port = 80
    elif port_text.isascii() and port_text.isdigit() and len(port_text) <= 5:
        port = int(port_text, 10)
    else:
        raise bad
    if port != int(listener_port):
        raise bad
    lowered = name.lower()
    if lowered == "localhost":
        return
    try:
        address = ipaddress.ip_address(name)
    except ValueError:
        raise bad
    if not address.is_loopback or getattr(address, "ipv4_mapped", None):
        raise bad


__all__ = [
    "HttpFraming",
    "HttpFramingError",
    "header_values",
    "inspect_framing",
    "validate_host_authority",
]
