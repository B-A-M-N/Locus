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

import re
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
    "prompt_text",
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

#: Field names that carry opaque, non-reversible credential fingerprints
#: by contract (truncated SHA-256), never raw secret material. They must
#: stay visible: audit, status, and receipt paths identify the spending
#: identity through them. Raw secret VALUES are still scrubbed by the
#: secret registry wherever they appear.
_FINGERPRINT_FIELD_NAMES: FrozenSet[str] = frozenset({
    "credential_id",
    "upstream_credential_reference",
    "upstream_credential_version_reference",
    "upstream_credential_fingerprint",
})

_NONSECRET_CREDENTIAL_METADATA_FIELDS: FrozenSet[str] = frozenset({
    "upstream_credential_mode",
})

#: Telemetry field names that contain the substring ``token`` but carry
#: no secret material: estimator basis labels, calibration counts,
#: throughput metrics, reservation counters, and the integer precommit
#: watchdog generation. Reviewed closed set — additions require the
#: same per-field review (name AND value type). Checked before any
#: substring rule so governor/calibration diagnostics stay visible.
#: Secret VALUES are still scrubbed wherever they appear via the
#: secret registry; this only suppresses the name-based ``[redacted]``.
_NONSECRET_TELEMETRY_FIELDS: FrozenSet[str] = frozenset({
    "estimated_tokens_basis",
    "actual_token_estimate_basis",
    "token_estimator_calibration_samples",
    "seconds_per_output_token",
    "output_token_reservations_total",
    "estimated_input_tokens_total",
    "precommit_timer_token",
    "input_policy_limit",
    "input_policy_limit_source",
    "input_policy_estimate_basis",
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
    # Reviewed nonsecret telemetry first: none of these collide with
    # exact credential names, and their values are labels/counters.
    if lowered in _NONSECRET_TELEMETRY_FIELDS:
        return False
    if lowered in _NONSECRET_CREDENTIAL_METADATA_FIELDS:
        return False
    if lowered in _SENSITIVE_NAME_KEYS:
        return True
    # Telemetry counts are not secret material: fields using the
    # codebase-wide ``*_tokens`` TokenCount convention (input_tokens,
    # output_tokens, cached_input_tokens, total_tokens) stay visible
    # so logs keep content-free diagnostics. Actual secret VALUES are
    # still scrubbed wherever they appear via the secret registry.
    if lowered == "tokens" or lowered.endswith("_tokens"):
        return False
    if lowered in _FINGERPRINT_FIELD_NAMES:
        return False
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


#: Allowlisted provider-error shapes, first match wins. Stored instead
#: of raw provider text so the log keeps categorical evidence without
#: URLs, credential-record identifiers, prompts, or key material.
_ERROR_CATEGORIES = (
    (r"daily.{0,20}limit|limit.{0,20}exceed|quota.{0,20}exceed|"
     r"insufficient.{0,20}quota|budget.{0,20}exceed", "quota_exhausted"),
    (r"rate.{0,10}limit|too many requests", "rate_limited"),
    (r"invalid.{0,20}(api[_-]?key|key|auth)|unauthorized|"
     r"authentication.{0,20}fail|forbidden", "auth_failure"),
    (r"timed? ?out|deadline.{0,20}exceed", "timeout"),
    (r"eof|connection.{0,20}reset|broken pipe|connection.{0,20}refused|"
     r"network.{0,20}unreachable", "connection"),
    (r"tls|ssl|certificate|handshake|bad record mac", "tls"),
    (r"model.{0,20}not.{0,20}found|no such model", "model_not_found"),
    (r"invalid.{0,20}request|bad request", "invalid_request"),
    (r"overloaded|service.{0,20}unavailable|server.{0,20}error|"
     r"bad gateway|gateway.{0,20}timeout", "provider_unavailable"),
)

_URL_RE = re.compile(r"https?://\S+")
_ID_RE = re.compile(
    r"(?i)\b((?:api[_-]?)?key|credential|record)[-_ ]?(id|key)?"
    r"\s*[:=]?\s*[\w\-.]{3,}")
_WS_RE = re.compile(r"\s+")


def sanitize_error_message(message: Any) -> str:
    """Reduce a raw provider error to a log-safe categorical value.

    Allowlisted shapes become a stable category token. Anything else
    keeps a URL-stripped, identifier-stripped, length-bounded snippet
    (prefixed ``unclassified:``) so new failure modes stay visible
    without retaining links, credential/record ids, or long text.
    """
    if not isinstance(message, str) or not message.strip():
        return ""
    lowered = message.lower()
    for pattern, category in _ERROR_CATEGORIES:
        if re.search(pattern, lowered):
            return category
    text = _URL_RE.sub("[url]", message)
    text = _ID_RE.sub(r"\1-[id]", text)
    text = _WS_RE.sub(" ", text).strip()
    return ("unclassified:" + text[:200]) if text else "unclassified"


def sanitize_log_record(record: Any) -> Any:
    """Scrub a log record for serialization: prompt/secret hygiene
    plus categorical error text.

    Applies :func:`scrub_structure`, then replaces free-text error
    fields (top-level ``error`` and each physical attempt's
    ``error``/``message``) with :func:`sanitize_error_message`
    output. Non-mutating.
    """
    clean = scrub_structure(record)
    if not isinstance(clean, dict):
        return clean
    error = clean.get("error")
    if isinstance(error, str) and error:
        clean["error"] = sanitize_error_message(error)
    attempts = clean.get("physical_attempts")
    if isinstance(attempts, list):
        for attempt in attempts:
            if not isinstance(attempt, dict):
                continue
            for key in ("error", "message"):
                value = attempt.get(key)
                if isinstance(value, str) and value:
                    attempt[key] = sanitize_error_message(value)
    return clean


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
