"""Bounded response-body helpers shared by provider finalizers."""
from __future__ import annotations

from typing import Any, Optional


def response_is_sse(response: Any) -> bool:
    """Whether an upstream response declares an SSE body.

    Legacy parity: ``_forward`` keyed SSE terminal handling off the
    response content-type, not the request's ``stream`` flag. An
    SSE-speaking upstream on a non-stream request still needs terminal
    detection -- otherwise a truncation (or a clean EOF with no
    terminal marker) presents as a clean completion. Case-insensitive
    on both the header name and value.
    """
    try:
        headers = dict(getattr(response, "headers", None) or {})
    except Exception:
        return False
    for key, value in headers.items():
        if str(key).lower() == "content-type":
            return "text/event-stream" in str(value).lower()
    return False


MAX_RETAINED_STREAM_BYTES = 64 * 1024


def _read_bounded(raw: Any, bound: Optional[int]) -> bytes:
    out = bytearray()
    limit = (bound + 1) if bound is not None else None
    while True:
        chunk = raw.read(16384)
        if not chunk:
            break
        out += chunk
        if limit is not None and len(out) > limit:
            break
    return bytes(out)
