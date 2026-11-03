"""Secret redaction and non-reversible credential fingerprinting.

Why this module exists: credentials and gateway control headers must never
appear in logs, error messages or debug dumps.  Everything here errs on the
side of redaction — `redact_secret` replaces ANY input (including empty
strings) with the `REDACTED` marker, because the only safe thing to do with
a secret in a non-secret context is to destroy it.

`credential_fingerprint` gives audit logs a stable per-secret identifier
without revealing the secret: it is a truncated SHA-256, so rotating the
secret changes the fingerprint — exactly what credential-version auditing
needs — and the first 12 hex chars carry no reversible information.
"""

from __future__ import annotations

import hashlib
from typing import Dict, Iterable, Iterator, Mapping, Optional, Tuple

#: Marker substituted for every secret value.
REDACTED = "[redacted]"

#: Value-based redaction ignores secrets shorter than this. Why: the helpers
#: below replace every occurrence of a secret VALUE inside arbitrary response
#: bytes. A very short secret (1-3 characters) would match spuriously almost
#: everywhere and corrupt unrelated response content for the client while
#: offering no real credential protection. Real API keys are far longer than
#: this bound, and value-based redaction exists to stop the upstream ECHOING
#: a whole credential, not to scrub fragments.
#:
#: SHORT-CREDENTIAL COMPATIBILITY POLICY (documented where the exception
#: lives): value-based redaction CANNOT protect a credential shorter than
#: this bound — such a value is dropped from the redactable set, so an
#: upstream echo of it would cross the gateway->client boundary UNREDACTED.
#: That silent exception is closed by credential VALIDATION, not by weaker
#: redaction:
#:
#: - REAL credentials MUST be at least `MIN_CREDENTIAL_SECRET_LENGTH`
#:   characters (8). Startup validation (`validate_gateway_config`) rejects
#:   shorter ones with a `ValueError` naming the offending client.
#: - SHORT values are accepted ONLY as explicitly marked test/placeholder
#:   credentials: the secret must start with one of
#:   `TEST_CREDENTIAL_SECRET_PREFIXES` (e.g. ``test-...``). The marker is
#:   part of the VALUE so it survives config dumps, audits and rotation;
#:   an unmarked short secret is never assumed to be a test credential.
#: - Test/placeholder credentials MUST NOT protect real traffic: they exist
#:   for offline tests and local bring-up, and any deployment serving real
#:   upstream traffic must use full-length secrets (which value redaction
#:   then covers).
MIN_REDACTABLE_SECRET_LENGTH = 8

#: Minimum length for a REAL credential secret. Kept identical to
#: `MIN_REDACTABLE_SECRET_LENGTH` deliberately: a credential shorter than
#: the redaction bound could be echoed upstream-to-client unredacted, so it
#: must never be admitted as a real credential in the first place.
MIN_CREDENTIAL_SECRET_LENGTH = 8

#: Explicit markers for short test/placeholder credential secrets. A short
#: secret carrying one of these prefixes is an acknowledged test value; a
#: short secret WITHOUT such a prefix is rejected by validation.
TEST_CREDENTIAL_SECRET_PREFIXES = (
    "test-",
    "test_",
    "placeholder-",
    "placeholder_",
    "example-",
    "dev-",
)


def is_test_credential_secret(secret: str) -> bool:
    """Whether `secret` is explicitly marked as a test/placeholder value."""
    return (
        isinstance(secret, str)
        and secret.startswith(TEST_CREDENTIAL_SECRET_PREFIXES)
    )


def validate_credential_secret(secret: str, *, field: str = "credential") -> None:
    """Validate one credential secret against the compatibility policy.

    Raises `ValueError` when a REAL (unmarked) secret is shorter than
    `MIN_CREDENTIAL_SECRET_LENGTH`, or when the secret is empty. Short
    secrets explicitly marked with a `TEST_CREDENTIAL_SECRET_PREFIXES`
    prefix pass: they are acknowledged test/placeholder values, usable for
    offline tests and local bring-up but never for real traffic.
    """
    if not isinstance(secret, str) or not secret:
        raise ValueError(f"{field} secret must be non-empty")
    if len(secret) >= MIN_CREDENTIAL_SECRET_LENGTH:
        return
    if is_test_credential_secret(secret):
        return
    raise ValueError(
        f"{field} secret is {len(secret)} characters, below the minimum "
        f"{MIN_CREDENTIAL_SECRET_LENGTH} for a real credential: short "
        "values cannot be protected by value-based redaction and are "
        "accepted only as explicitly marked test/placeholder credentials "
        f"(prefix one of {', '.join(TEST_CREDENTIAL_SECRET_PREFIXES)})"
    )

#: Header names (lowercase) whose values must never leave a secret context.
SENSITIVE_HEADER_NAMES = frozenset({
    "authorization",
    "proxy-authorization",
    "x-api-key",
    "cookie",
    "set-cookie",
    "cookie2",
    "x-locus-gateway-credential",
    "x-locus-gateway-status-key",
    "x-fi-gateway-credential",
    "x-fi-gateway-status-key",
})


def redact_secret(value: Optional[str]) -> str:
    """Return the REDACTED marker. Any secret in a non-secret context is destroyed."""
    return REDACTED


def redact_headers(headers: Mapping[str, str]) -> Dict[str, str]:
    """Return a copy of `headers` with sensitive values replaced by REDACTED.

    Key matching is case-insensitive but the ORIGINAL key casing is preserved
    in the output; non-sensitive values are copied unchanged.  The input
    mapping is never mutated.
    """
    redacted: Dict[str, str] = {}
    for name, value in headers.items():
        if name.lower() in SENSITIVE_HEADER_NAMES:
            redacted[name] = REDACTED
        else:
            redacted[name] = value
    return redacted


def credential_fingerprint(secret: str) -> str:
    """Return a non-reversible, version-scoped identifier for `secret`.

    Truncated SHA-256: rotating the secret changes the fingerprint, which is
    exactly what credential-version audit needs.  It must never reveal the
    secret.
    """
    return hashlib.sha256(secret.encode("utf-8")).hexdigest()[:12]


# ===========================================================================
# Value-based redaction
#
# WHY THIS EXISTS (P0): the gateway sends credentials upstream, and an
# upstream can ECHO those credentials back — in a response header (e.g.
# ``X-Upstream-Authorization`` on a 401) or inside an error body ("invalid
# api key: <key>"). Those responses cross the gateway->client boundary, so
# an echoed credential is an exfiltration of the gateway's managed key.
# Name-based redaction cannot catch this: the echoing header's name is
# unknown and arbitrary. The only reliable invariant is value-based:
#
#   A credential value the gateway SENT upstream must not appear in any
#   byte that crosses the gateway->client boundary.
#
# These helpers implement that invariant for header maps, str/bytes blobs
# and byte streams (with a sliding window so a secret split across stream
# chunk boundaries is still caught). They are downstream-only: the gateway
# must still send the real credential upstream.
# ===========================================================================


def _usable_secrets(
    secrets: Iterable[str],
) -> Tuple[Tuple[str, bytes], ...]:
    """Normalize the secret collection: unique, non-trivial, utf-8 encoded.

    Empty and below-minimum secrets are dropped entirely — an empty secret
    would match everywhere and destroy every response. Order is by length
    descending so longer secrets win when one secret contains another (the
    later, shorter replacement could not resurrect a longer one's match
    anyway, but longest-first keeps the result deterministic).
    """
    unique: Dict[str, bytes] = {}
    for secret in secrets:
        if not isinstance(secret, str):
            continue
        if len(secret) < MIN_REDACTABLE_SECRET_LENGTH:
            continue
        unique.setdefault(secret, secret.encode("utf-8"))
    return tuple(sorted(unique.items(), key=lambda item: -len(item[0])))


def redact_text(value: str, secrets: Iterable[str]) -> str:
    """Return `value` with every secret VALUE occurrence replaced by REDACTED.

    Non-mutating: `value` and `secrets` are never modified. An empty secret
    collection, or one containing only empty/below-minimum secrets, returns
    the input unchanged.
    """
    usable = _usable_secrets(secrets)
    if not usable or not value:
        return value
    for secret, _encoded in usable:
        if secret in value:
            value = value.replace(secret, REDACTED)
    return value


def redact_bytes(value: bytes, secrets: Iterable[str]) -> bytes:
    """bytes counterpart of `redact_text` (response bodies are bytes).

    Secrets are utf-8 encoded once, up front, so scanning stays byte-exact
    and cheap. Non-mutating and a no-op for an empty secret collection.
    """
    usable = _usable_secrets(secrets)
    if not usable or not value:
        return value
    return _redact_bytes_with(value, [encoded for _s, encoded in usable])


def redact_header_values(
    headers: Mapping[str, str], secrets: Iterable[str]
) -> Dict[str, str]:
    """Return a copy of `headers` with secret occurrences removed by VALUE.

    This complements `redact_headers` (name-based): an upstream can echo a
    credential under an ARBITRARY header name (``X-Upstream-Authorization``,
    a provider's own error-header convention, ...), so name matching alone
    cannot stop credential exfiltration. Header NAMES and the overall shape
    are preserved — a client reading ``Retry-After`` or ``x-request-id``
    must still receive them — only the secret SUBSTRING in a value is
    replaced by REDACTED. Non-mutating.
    """
    usable = _usable_secrets(secrets)
    if not usable:
        return dict(headers)
    redacted: Dict[str, str] = {}
    for name, value in headers.items():
        for secret, _encoded in usable:
            if secret in value:
                value = value.replace(secret, REDACTED)
        redacted[name] = value
    return redacted


class StreamingRedactor:
    """Incremental form of :func:`redact_stream` for live relay.

    The generator form cannot be driven chunk-at-a-time by an upstream
    pump (it pulls input on its own schedule), so the per-attempt
    relay owns one of these instead: ``feed`` redacts each arriving
    chunk with the same sliding-window carry, ``flush`` emits the
    trailing carry at end of stream. Concatenating every ``feed``
    result plus ``flush`` reproduces :func:`redact_bytes` of the
    concatenated input, exactly like reassembling :func:`redact_stream`
    output. A no-op passthrough when the secret collection is empty.
    """

    def __init__(self, secrets: Iterable[str]) -> None:
        usable = _usable_secrets(secrets)
        self._encoded = [encoded for _secret, encoded in usable]
        self._window = (
            max(len(encoded) for encoded in self._encoded) - 1
            if self._encoded else 0
        )
        self._carried = b""

    def feed(self, chunk: bytes) -> bytes:
        """Redact one chunk; may withhold a straddle-in-progress tail."""
        if not self._encoded:
            return bytes(chunk)
        if not chunk:
            return b""
        buf = self._carried + chunk if self._carried else bytes(chunk)
        out = _redact_bytes_with(buf, self._encoded)
        # Hold back only an actual straddle-in-progress: the longest
        # suffix that could be completed by the next chunk.
        keep = 0
        for length in range(min(self._window, len(out)), 0, -1):
            suffix = out[-length:]
            if any(encoded.startswith(suffix)
                   for encoded in self._encoded):
                keep = length
                break
        if keep:
            emit, self._carried = out[:-keep], out[-keep:]
        else:
            emit, self._carried = out, b""
        return emit

    def flush(self) -> bytes:
        """Emit the trailing carry at end of stream."""
        carried, self._carried = self._carried, b""
        return carried


def redact_stream(
    chunks: Iterable[bytes], secrets: Iterable[str]
) -> Iterator[bytes]:
    """Redact a byte STREAM, catching secrets that straddle chunk boundaries.

    Why the sliding window: a naive per-chunk ``replace`` misses a secret
    split across two chunks (chunk A ends with a prefix of the secret, chunk
    B begins with its remainder) — exactly what a provider's streamed error
    message can produce. After redacting each chunk, the longest suffix that
    is a PROPER PREFIX of some secret is carried over into the next round, so
    any straddling occurrence is assembled and redacted before it is emitted;
    the trailing carry is flushed at end of stream. An upper bound on the
    carry is ``max(len(secret)) - 1`` bytes: a longer in-buffer span would be
    a complete occurrence and is redacted in place.

    The carry is adaptive, not fixed, so chunks that do not end inside a
    potential secret pass through whole — downstream consumers that treat
    each chunk as an SSE event (the gateway's terminal-event classifier)
    keep seeing event-aligned frames whenever the upstream emits them that
    way.

    Reassembling all yielded bytes reproduces ``redact_bytes`` of the
    concatenated input; chunk boundaries in the output may fall anywhere
    (including inside a REDACTED marker) and are safe to re-frame downstream.
    Non-mutating; a no-op passthrough for an empty secret collection.
    """
    redactor = StreamingRedactor(secrets)
    if not redactor._encoded:
        yield from chunks
        return
    for chunk in chunks:
        emit = redactor.feed(chunk)
        if emit:
            yield emit
    tail = redactor.flush()
    if tail:
        yield tail


def _redact_bytes_with(value: bytes, encoded_secrets: Iterable[bytes]) -> bytes:
    """Replace encoded secret occurrences in `value` with the REDACTED marker."""
    marker = REDACTED.encode("utf-8")
    for encoded in encoded_secrets:
        if encoded in value:
            value = value.replace(encoded, marker)
    return value
