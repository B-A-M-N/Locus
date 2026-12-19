"""Decode the shared client/operator batch submission JSON envelope."""
from __future__ import annotations

import json
from collections.abc import Mapping


class BatchSubmissionEnvelopeError(ValueError):
    """The HTTP body is not a JSON object suitable for domain validation."""


def decode_batch_submission_body(body: bytes) -> Mapping:
    """Decode UTF-8 JSON and require a top-level object.

    Request framing, size limits, authentication, and HTTP error mapping stay
    in the handlers. This owner centralizes only the shared envelope boundary.
    """
    try:
        data = json.loads(body.decode("utf-8"))
    except (ValueError, UnicodeDecodeError):
        raise BatchSubmissionEnvelopeError(
            "Batch submission body must be valid JSON.") from None
    if not isinstance(data, Mapping):
        raise BatchSubmissionEnvelopeError(
            "Batch submission body must be a JSON object.")
    return data


__all__ = [
    "BatchSubmissionEnvelopeError",
    "decode_batch_submission_body",
]
