"""Provider-compatible request schema normalization."""
from __future__ import annotations

import json
import re
from typing import Tuple

UNSUPPORTED_UNICODE_PROPERTY = re.compile(r"\\[pP]\{[^{}]+\}")


def sanitize_unsupported_schema_patterns(body: bytes) -> "Tuple[bytes, int]":
    """Make tool-schema regex patterns compatible with the FI API validator."""
    try:
        request = json.loads(body)
    except (json.JSONDecodeError, UnicodeDecodeError):
        return body, 0

    if not isinstance(request, dict):
        return body, 0
    # Claude Code's server-side auto-mode review is an open protocol field.
    # Keep the entire request byte-for-byte intact when it is present; even a
    # well-intended schema cleanup must not mutate opaque classifier payloads.
    if "safeguards" in request:
        return body, 0

    changed = 0

    def visit(value):
        nonlocal changed
        if isinstance(value, dict):
            pattern = value.get("pattern")
            if isinstance(pattern, str):
                sanitized = UNSUPPORTED_UNICODE_PROPERTY.sub("", pattern)
                if sanitized != pattern:
                    value["pattern"] = sanitized
                    changed += 1
            for item in value.values():
                visit(item)
        elif isinstance(value, list):
            for item in value:
                visit(item)

    visit(request)
    if not changed:
        return body, 0
    try:
        return json.dumps(request, ensure_ascii=False, separators=(",", ":")).encode("utf-8"), changed
    except (TypeError, ValueError):
        return body, 0

