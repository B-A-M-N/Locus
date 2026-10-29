"""Sensitive-content hygiene for the observability layer.

Everything the operational views, health snapshots or audit records
contain must be free of: API keys, ``Authorization`` /
``Proxy-Authorization`` / cookie values, and prompt-like request content.

This module delegates value-based secret removal to
``gateway.security.secrets`` (``redact_text``, and its
``MIN_REDACTABLE_SECRET_LENGTH`` bound of 8) and adds the observability
specific parts:

- NAME-based scrubbing of structures: any mapping key that names a
  sensitive header or a credential/prompt field has its value replaced
  by ``[redacted]`` (or dropped, for prompt-like fields, because there
  is nothing useful left once the content is gone).
- VALUE-based scrubbing of free-text (error messages, detail strings):
  registered secret VALUES are replaced wherever they appear.

``gateway.security`` does not import this package, so the import is
cycle-free; it is NOT lazy because it is cheap and always needed.
"""

from __future__ import annotations

from typing import Any, Dict, FrozenSet, Iterable, List, Mapping, Optional

from gateway.security.secrets import (
    MIN_REDACTABLE_SECRET_LENGTH,
    REDACTED,
    SENSITIVE_HEADER_NAMES,
    redact_text,
)

__all__ = [
    "MIN_REDACTABLE_SECRET_LENGTH",
    "REDACTED",
    "PROMPT_FIELD_NAMES",
    "CREDENTIAL_FIELD_NAMES",
    "SENSITIVE_KEY_MARKERS",
    "register_secret",
    "known_secrets",
    "scrub_value",
    "scrub_structure",
    "is_prompt_field",
]

#: Prompt-like field names: request content must never reach a view, an
#: audit record, or a log line. The whole FIELD is dropped, not redacted:
#: a [redacted] placeholder still leaks the shape/size of a prompt.
PROMPT_FIELD_NAMES: FrozenSet[str] = frozenset({
    "prompt",
    "messages",
    "input",
    "instructions",
    "system",
    "content",
    "body",
    "query",
    "question",
    "text",
    "completion",
    "prefix",
    "suffix",
})

#: Credential-shaped field names: keep the field, destroy the value.
CREDENTIAL_FIELD_NAMES: FrozenSet[str] = frozenset({
    "api_key",
    "apikey",
    "api-key",
    "secret",
    "password",
    "token",
    "access_token",
    "refresh_token",
    "bearer",
    "credential",
    "credentials",
    "client_secret",
    "private_key",
})

#: Substrings that mark a key as carrying a sensitive value even when the
#: exact name is unknown (e.g. ``upstream_authorization``, ``sk_key``).
SENSITIVE_KEY_MARKERS: FrozenSet[str] = frozenset({
    "authorization",
    "api_key",
    "apikey",
    "api-key",
    "secret",
    "password",
    "token",
    "cookie",
    "credential",
    "private_key",
})

_SENSITIVE_NAME_KEYS = SENSITIVE_HEADER_NAMES | CREDENTIAL_FIELD_NAMES

_lock_guarded_state = None  # placeholder to keep module state explicit below


class _SecretRegistry:
    """Thread-safe registry of secret VALUES known to the observability layer."""

    def __init__(self) -> None:
        import threading

        self._lock = threading.Lock()
        self._secrets: List[str] = []

    def register(self, secret: str) -> None:
        if not isinstance(secret, str):
            return
        if len(secret) < MIN_REDACTABLE_SECRET_LENGTH:
            return
        with self._lock:
            if secret not in self._secrets:
                self._secrets.append(secret)

    def snapshot(self) -> List[str]:
        with self._lock:
            return list(self._secrets)


_registry = _SecretRegistry()


def register_secret(secret: str) -> None:
    """Register a secret VALUE so value-based scrubbing can remove it."""
    _registry.register(secret)


def known_secrets() -> List[str]:
    """Return the currently registered secret values (internal use only)."""
    return _registry.snapshot()


def is_prompt_field(name: str) -> bool:
    """True when `name` names a prompt-like field whose VALUE must be dropped."""
    return str(name).strip().lower() in PROMPT_FIELD_NAMES


def _is_sensitive_name(name: str) -> bool:
    lowered = str(name).strip().lower()
    if lowered in _SENSITIVE_NAME_KEYS:
        return True
    return any(marker in lowered for marker in SENSITIVE_KEY_MARKERS)


def scrub_value(value: str, secrets: Optional[Iterable[str]] = None) -> str:
    """Return `value` with registered secret occurrences replaced by REDACTED.

    Uses ``gateway.security.secrets.redact_text`` (and therefore honours
    ``MIN_REDACTABLE_SECRET_LENGTH``). Secret VALUES shorter than that bound
    are never value-matched — the same documented trade-off as upstream.
    """
    if not isinstance(value, str) or not value:
        return value
    pool = list(secrets) if secrets is not None else known_secrets()
    return redact_text(value, pool)


def scrub_structure(value: Any, secrets: Optional[Iterable[str]] = None) -> Any:
    """Deep-scrub `value`: drop prompt fields, redact sensitive names and values.

    Rules, applied recursively to dicts/lists/tuples:

    - a mapping key that is prompt-like: the ENTRY IS DROPPED entirely
      (there is no safe summary of request content to keep);
    - a mapping key that names a sensitive header/credential field:
      the value is replaced by ``[redacted]``;
    - any string: registered secret VALUES are replaced by ``[redacted]``.

    Non-mutating: the input structure is never modified.
    """
    return _scrub(value, secrets, _active=False)


def _scrub(value: Any, secrets: Optional[Iterable[str]], _active: bool) -> Any:
    pool: Optional[List[str]]
    if secrets is None:
        pool = None  # resolved lazily inside scrub_value
    else:
        pool = list(secrets)

    if isinstance(value, Mapping):
        out: Dict[Any, Any] = {}
        for key, item in value.items():
            if isinstance(key, str) and is_prompt_field(key):
                continue
            if isinstance(key, str) and _is_sensitive_name(key):
                out[key] = REDACTED
            else:
                out[key] = _scrub(item, pool, _active=True)
        return out
    if isinstance(value, (list, tuple)):
        scrubbed = [_scrub(item, pool, _active=True) for item in value]
        return type(value)(scrubbed) if isinstance(value, tuple) else scrubbed
    if isinstance(value, str):
        if pool is None:
            return scrub_value(value)
        return scrub_value(value, pool)
    return value
