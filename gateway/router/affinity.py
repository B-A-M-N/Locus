"""Cache-affinity memory and OpenRouter session derivation.

Owner: ``gateway.router``. This module owns two small, related pieces:

* :class:`CacheAffinityStore` — a process-local, bounded, expiring map from
  a protected session key to the previously selected route target. It is a
  *preference*, never an authorization: the resolver still applies the
  full permission / capability / context / budget / health pipeline to
  every candidate, and an affinity entry that is no longer eligible is
  simply ignored.

* :func:`derive_openrouter_session_id` — a provider-specific mapping that
  converts a client-supplied session identifier into a value that is
  stable across turns of one conversation but cannot be used by one
  authenticated principal to steer another principal's requests. OpenRouter
  uses ``session_id`` in the request body (which takes precedence) or an
  ``x-session-id`` header for provider sticky routing; Locus never forwards
  a raw client value upstream — it forwards the derived value, bound to
  the authenticated principal and the authorized provider/account/model.

What this module does NOT do:

* It never stores prompts, responses, or secrets. Store keys are HMAC
  digests; values are route identities (provider/account/model) only.
* It is opt-in (``LOCUS_CACHE_AFFINITY_ENABLED=1``) and disabled by
  default, so existing releases behave byte-identically until enabled.
* It never overrides an explicit provider/account/model selection, never
  bypasses circuit breakers, and never replays an UNKNOWN execution to
  chase a cache hit. An UNKNOWN attempt must not be replayed; a frozen
  candidate is written only after a validated completed execution and
  successful downstream delivery, then read only as a routing preference
  on the next logical request.

Provider-side cache facts this design assumes are documented in
``docs/credential-cache-affinity.md``. The store is deliberately minimal:
a single-process, in-memory map. Do not add a distributed coordinator —
the current architecture has no multi-process cache authority to join.
"""

from __future__ import annotations

import hashlib
import hmac
import math
import os
import secrets
import threading
import time
from dataclasses import dataclass
from typing import Dict, Optional, Tuple

__all__ = [
    "AffinityKey",
    "CacheAffinityStore",
    "CacheAffinityCandidate",
    "CacheAffinityTarget",
    "affinity_enabled",
    "affinity_max_entries",
    "affinity_ttl_seconds",
    "default_store",
    "derive_openrouter_session_id",
    "extract_client_session_id",
    "session_key_digest",
    "publish_successful_candidate",
]

# ---------------------------------------------------------------------------
# Configuration (opt-in, LOCUS_* prefix)
# ---------------------------------------------------------------------------

def affinity_enabled() -> bool:
    """Whether cache affinity is enabled. Default off (release parity)."""
    return os.environ.get("LOCUS_CACHE_AFFINITY_ENABLED", "") == "1"


def affinity_ttl_seconds() -> float:
    """Expiry for affinity entries. 600s matches OpenRouter's observed
    sticky-routing window; providers differ, but Locus-side affinity must
    not outlive upstream cache windows by an order of magnitude."""
    try:
        value = float(os.environ.get("LOCUS_CACHE_AFFINITY_TTL_S", "") or 600)
    except (TypeError, ValueError):
        return 600.0
    if not math.isfinite(value):
        return 600.0
    # Bound to a sane range so a misconfigured TTL cannot pin routes
    # indefinitely or disable expiry entirely.
    return min(max(value, 1.0), 86400.0)


def affinity_max_entries() -> int:
    """Upper bound on stored affinity entries (eviction policy)."""
    try:
        value = int(os.environ.get("LOCUS_CACHE_AFFINITY_MAX_ENTRIES", "") or 2048)
    except (TypeError, ValueError):
        return 2048
    return min(max(value, 1), 100000)


# ---------------------------------------------------------------------------
# Key derivation
# ---------------------------------------------------------------------------

# Process-local key material. A restart invalidates derived values, which
# is acceptable: upstream stickiness is short-lived (minutes), and a
# stable-but-guessable derivation would let one principal compute another
# principal's session key offline. The key is never persisted or logged.
_PROCESS_SECRET = secrets.token_bytes(32)
_PROCESS_SECRET_LOCK = threading.Lock()


def _process_secret() -> bytes:
    global _PROCESS_SECRET
    with _PROCESS_SECRET_LOCK:
        return _PROCESS_SECRET


def _test_reset_secret(value: bytes) -> None:
    """Test-only: replace process secret for deterministic assertions."""
    global _PROCESS_SECRET
    with _PROCESS_SECRET_LOCK:
        _PROCESS_SECRET = value


#: Maximum length OpenRouter documents for session_id (256 chars).
MAX_OPENROUTER_SESSION_ID = 256


def session_key_digest(client_session_id: str) -> str:
    """One-way digest of a raw client session id.

    Stored keys never contain the raw value, and the digest is not
    reversible without the process secret. The same raw value under a
    different authenticated scope yields a different key because the
    caller includes the scope in the HMAC message (see :func:`affinity_key`).
    """
    return hmac.new(
        _process_secret(),
        (client_session_id or "").encode("utf-8"),
        hashlib.sha256,
    ).hexdigest()


def derive_openrouter_session_id(
    *,
    principal_name: str,
    provider: str,
    account: str,
    model: str,
    client_session_id: str,
) -> str:
    """Derive the OpenRouter ``session_id`` for one logical request.

    Binds the value to the authenticated principal and the authorized
    provider/account/model scope so that two principals presenting the
    same client label cannot steer each other's sticky routing. Returns
    ``""`` when the client supplied no session id — callers must leave
    the upstream request without a session hint in that case (OpenRouter
    then falls back to message hashing / ``prompt_cache_key``, which
    teams already relying on those keep).

    The result is ``"locus-<32 hex chars>"`` (<= 256 chars, provider-safe).
    """
    if not client_session_id:
        return ""
    # Bind the derivation to the full authorized scope. Changing any one
    # of these produces an unrelated sticky key, which is exactly the
    # invalidation behavior required on provider/account/model change.
    message = "\x00".join(
        [
            str(principal_name or ""),
            str(provider or ""),
            str(account or ""),
            str(model or ""),
            str(client_session_id or ""),
        ]
    ).encode("utf-8")
    digest = hmac.new(_process_secret(), message, hashlib.sha256).hexdigest()
    return "locus-" + digest[:32]


def extract_client_session_id(payload, headers) -> str:
    """Extract the client session id, preferring the body field.

    Mirrors OpenRouter's documented precedence: a top-level ``session_id``
    in the request body wins over the ``x-session-id`` header. Only
    printable, bounded identifiers are accepted; anything else is treated
    as "no session" (never an error, never forwarded). The 256-character
    cap matches OpenRouter's limit.
    """
    # Body wins when present and usable.
    if isinstance(payload, dict):
        raw = payload.get("session_id")
        if isinstance(raw, str) and _usable_session_id(raw):
            return raw.strip()
    if headers is not None:
        try:
            items = dict(headers.items())
        except Exception:
            items = {}
        lowered = {str(k).lower(): v for k, v in items.items()}
        for name in ("x-session-id",):
            value = lowered.get(name)
            if isinstance(value, str) and _usable_session_id(value):
                return value.strip()
    return ""


def _usable_session_id(value: str) -> bool:
    text = (value or "").strip()
    if not text or len(text) > MAX_OPENROUTER_SESSION_ID:
        return False
    # Printable ASCII minus controls; no whitespace or path separators
    # that could smuggle a second meaning into a header value.
    return all(33 <= ord(ch) <= 126 for ch in text)


# ---------------------------------------------------------------------------
# Affinity store
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class AffinityKey:
    """Protected store key: authenticated scope + digest of the session."""

    principal: str
    provider: str
    account: str
    model_key: str
    session_digest: str

    def as_tuple(self) -> Tuple[str, str, str, str, str]:
        return (self.principal, self.provider, self.account,
                self.model_key, self.session_digest)


@dataclass(frozen=True)
class CacheAffinityTarget:
    """The remembered route target for one protected key."""

    provider: str
    account: str
    model_id: str  # upstream model id
    registry_model: str = ""  # gateway registry id (preferred match key)
    credential_lineage: str = ""  # bound credential identity/version (R28-06)


@dataclass(frozen=True)
class CacheAffinityCandidate:
    """Immutable request-local candidate, published only after success."""

    principal_name: str
    model_key: str
    client_session_id: str
    target: CacheAffinityTarget


def publish_successful_candidate(
    candidate: Optional[CacheAffinityCandidate],
    *, store: Optional[CacheAffinityStore] = None,
) -> bool:
    """Remember one bound target after the request's success is validated."""
    if candidate is None or not affinity_enabled():
        return False
    selected_store = store or default_store()
    selected_store.remember_route(
        principal_name=candidate.principal_name,
        provider="",
        account="",
        model_key=candidate.model_key,
        client_session_id=candidate.client_session_id,
        target=candidate.target,
    )
    return True


def affinity_key(
    *,
    principal_name: str,
    provider: str,
    account: str,
    model_key: str,
    client_session_id: str,
) -> Optional[AffinityKey]:
    """Build the protected key, or None when there is no usable session."""
    if not client_session_id:
        return None
    return AffinityKey(
        principal=str(principal_name or ""),
        provider=str(provider or ""),
        account=str(account or ""),
        model_key=str(model_key or ""),
        session_digest=session_key_digest(client_session_id),
    )


class CacheAffinityStore:
    """Bounded, expiring, thread-safe affinity map.

    Keyed by :class:`AffinityKey`; values are route identities only — no
    payload, prompt, response, or secret material is ever stored. At
    capacity, the oldest-by-expiry entry is evicted. All lookups are
    O(1); expiry is lazy on access plus periodic pruning on write.
    """

    def __init__(self, *, max_entries: Optional[int] = None,
                 ttl_seconds: Optional[float] = None) -> None:
        self._max_entries = (
            affinity_max_entries() if max_entries is None else max_entries
        )
        self._ttl_seconds = (
            affinity_ttl_seconds() if ttl_seconds is None else ttl_seconds
        )
        self._entries: Dict[Tuple[str, str, str, str, str],
                            Tuple[CacheAffinityTarget, float]] = {}
        self._lock = threading.Lock()

    # -- writes ----------------------------------------------------------

    def remember(self, key: AffinityKey,
                 target: CacheAffinityTarget) -> None:
        """Record (or refresh) the affinity target for a protected key."""
        now = time.monotonic()
        with self._lock:
            self._prune_locked(now)
            map_key = key.as_tuple()
            # Evict oldest-expiry first when full so a hot key refresh
            # never pushes out the entry being written.
            while len(self._entries) >= self._max_entries and map_key not in self._entries:
                oldest = min(self._entries, key=lambda k: self._entries[k][1])
                self._entries.pop(oldest, None)
            self._entries[map_key] = (target, now + self._ttl_seconds)

    def forget(self, key: AffinityKey) -> None:
        """Drop one entry (used when a target becomes ineligible)."""
        with self._lock:
            self._entries.pop(key.as_tuple(), None)

    # -- reads -----------------------------------------------------------

    def recall(self, key: AffinityKey) -> Optional[CacheAffinityTarget]:
        """Return the live target for a key, or None if absent/expired."""
        now = time.monotonic()
        with self._lock:
            entry = self._entries.get(key.as_tuple())
            if entry is None:
                return None
            target, expires_at = entry
            if expires_at <= now:
                self._entries.pop(key.as_tuple(), None)
                return None
            return target

    def recall_for_route(self, *, principal_name: str, provider: str,
                         account: str, model_key: str,
                         client_session_id: str,
                         credential_lineage: str = "") -> Optional[CacheAffinityTarget]:
        """Convenience: build the key and recall in one call.

        Disregards and invalidates the remembered target if ``credential_lineage``
        is supplied and disagrees with the stored target's lineage (R28-06).
        """
        key = affinity_key(
            principal_name=principal_name, provider=provider,
            account=account, model_key=model_key,
            client_session_id=client_session_id,
        )
        if key is None:
            return None
        target = self.recall(key)
        if (
            target is not None
            and credential_lineage
            and target.credential_lineage
            and target.credential_lineage != credential_lineage
        ):
            self.forget(key)
            return None
        return target

    def invalidate_credential_lineage(
        self,
        *,
        provider: str,
        account: str = "",
        credential_lineage: str = "",
    ) -> int:
        """Invalidate affinity entries affected by a credential or account change."""
        removed = 0
        with self._lock:
            for map_key in list(self._entries.keys()):
                target, _exp = self._entries[map_key]
                if target.provider != provider:
                    continue
                if account and target.account != account:
                    continue
                if credential_lineage and target.credential_lineage != credential_lineage:
                    continue
                self._entries.pop(map_key, None)
                removed += 1
        return removed

    def remember_route(self, *, principal_name: str, provider: str,
                       account: str, model_key: str,
                       client_session_id: str,
                       target: CacheAffinityTarget) -> None:
        """Convenience: build the key and remember in one call."""
        key = affinity_key(
            principal_name=principal_name, provider=provider,
            account=account, model_key=model_key,
            client_session_id=client_session_id,
        )
        if key is None:
            return
        self.remember(key, target)

    # -- introspection (tests / operators) --------------------------------

    def size(self) -> int:
        with self._lock:
            return len(self._entries)

    def _prune_locked(self, now: float) -> None:
        expired = [k for k, (_, exp) in self._entries.items() if exp <= now]
        for key in expired:
            self._entries.pop(key, None)


# Process-wide default stores. Tests inject their own instances.
_default_store = CacheAffinityStore()


def default_store() -> CacheAffinityStore:
    """Return the process-wide affinity store."""
    return _default_store


_default_locality_store: Optional[object] = None
_default_locality_lock = threading.Lock()


def default_locality_store():
    """Return the process-wide comparative CacheLocalityStore (LOC-R29-B01)."""
    global _default_locality_store
    with _default_locality_lock:
        if _default_locality_store is None:
            from gateway.router.cache_evidence import CacheLocalityStore
            _default_locality_store = CacheLocalityStore(
                max_entries=affinity_max_entries(),
                default_ttl_seconds=affinity_ttl_seconds(),
            )
        return _default_locality_store


def observe_cache_outcome(
    *,
    candidate: Optional[CacheAffinityCandidate],
    logical_request_id: str = "",
    attempt_id: str = "",
    cache_telemetry: object = None,
    prefix_characterization: object = None,
    predicted_reusable_tokens: Optional[float] = None,
    endpoint_id: Optional[str] = None,
    credential_lineage: str = "",
    locality_store: object = None,
) -> Optional[object]:
    """Publish validated terminal cache telemetry into the comparative locality store.

    Never learns positive locality from missing/unknown/conflicting telemetry,
    deduplicates by ``(logical_request_id, attempt_id)``, and never raises into
    request settlement.
    """
    if candidate is None:
        return None
    from gateway.router.cache_evidence import CacheDomain

    store = locality_store if locality_store is not None else default_locality_store()
    sess_digest = session_key_digest(candidate.client_session_id)
    target = candidate.target
    ser_ver = str(getattr(prefix_characterization, "serialization_version", "v1") or "v1")
    effective_lineage = str(
        credential_lineage or getattr(target, "credential_lineage", "") or ""
    )
    domain = CacheDomain(
        principal_id=str(candidate.principal_name or ""),
        session_digest=sess_digest,
        provider=str(target.provider or ""),
        account=str(target.account or ""),
        model_id=str(target.registry_model or target.model_id or candidate.model_key),
        credential_cache_scope=effective_lineage,
        endpoint_id=endpoint_id,
        serialization_version=ser_ver,
    )

    obs_state = str(getattr(cache_telemetry, "observation_state", "UNKNOWN") or "UNKNOWN").upper()
    read_tokens = getattr(cache_telemetry, "read_tokens", None)
    write_tokens = getattr(cache_telemetry, "write_tokens", None)
    eligible_input = getattr(cache_telemetry, "eligible_input_tokens", None)
    checkpoints = getattr(prefix_characterization, "prefix_checkpoints", ()) or ()
    cp_digests = tuple(getattr(cp, "digest", "") for cp in checkpoints if getattr(cp, "digest", ""))
    cp_tokens = tuple(int(getattr(cp, "cumulative_tokens", 0) or 0) for cp in checkpoints if getattr(cp, "digest", ""))

    return store.observe(
        domain=domain,
        logical_request_id=logical_request_id,
        attempt_id=attempt_id,
        observation_state=obs_state,
        input_tokens=eligible_input,
        cache_read_tokens=read_tokens,
        cache_write_tokens=write_tokens,
        checkpoint_digests=cp_digests,
        checkpoint_tokens=cp_tokens,
        predicted_reusable_tokens=predicted_reusable_tokens,
    )


@dataclass(frozen=True)
class PhysicalAttemptCacheCandidate:
    """Typed, immutable physical-attempt cache evidence candidate (LOC-R32-005).

    Constructed per physical attempt from the ACTUAL bound target, credential
    cache scope, and post-serialization prefix characterization. Replaced on
    retries or credential rebinding so terminal settlement teaches ONLY the
    physical attempt that actually completed.
    """

    logical_request_id: str
    attempt_id: str
    principal_name: str
    model_key: str
    client_session_id: str
    target: CacheAffinityTarget
    credential_cache_scope: str = ""
    serialized_prefix: Any = None
    predicted_reusable_tokens: Optional[float] = None

    def to_affinity_candidate(self) -> CacheAffinityCandidate:
        return CacheAffinityCandidate(
            principal_name=self.principal_name,
            model_key=self.model_key,
            client_session_id=self.client_session_id,
            target=CacheAffinityTarget(
                provider=self.target.provider,
                account=self.target.account,
                model_id=self.target.model_id,
                registry_model=self.target.registry_model,
                credential_lineage=self.credential_cache_scope or self.target.credential_lineage,
            ),
        )
