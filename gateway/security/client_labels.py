"""Validation for cooperative client labels.

These labels separate fairness and accounting identities; they are not
authentication. Keeping the exception and validator in this leaf module gives
the HTTP and security layers one canonical exception type without an import
cycle.
"""

from __future__ import annotations

import re

MAX_CLIENT_LABEL_BYTES = 64
CLIENT_LABEL_PATTERN = re.compile(r"\A[A-Za-z0-9][A-Za-z0-9._-]{0,63}\Z")


class ClientIdentityError(ValueError):
    """A caller-supplied client label cannot be used as an identity."""


def _validate_client_label(label: str) -> str:
    """Return a valid label unchanged; reject invalid labels without aliasing."""
    if not label:
        raise ClientIdentityError("client label must not be empty")
    encoded_length = len(label.encode("utf-8", errors="replace"))
    if encoded_length > MAX_CLIENT_LABEL_BYTES:
        raise ClientIdentityError(
            f"client label exceeds {MAX_CLIENT_LABEL_BYTES} UTF-8 bytes"
        )
    if not CLIENT_LABEL_PATTERN.fullmatch(label):
        raise ClientIdentityError(
            "client label may contain only letters, digits, '.', '_' and '-', "
            "must start with a letter or digit, and be at most "
            f"{MAX_CLIENT_LABEL_BYTES} characters"
        )
    return label


__all__ = [
    "CLIENT_LABEL_PATTERN",
    "MAX_CLIENT_LABEL_BYTES",
    "ClientIdentityError",
    "_validate_client_label",
]
