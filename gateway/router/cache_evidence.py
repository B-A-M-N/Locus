"""RouteWise-inspired comparative cache-locality evidence and survival estimator (LOC-R29-B, R30-005).

Deliberately names its persistent observation type ``CacheLocalityEvidence``
so it never collides with ``gateway/usage.py::CacheEvidence``.

Implements RouteWise PR #34 / #36 semantics + R30-005 hardening:
- Bounded ``OrderedDict`` storage for BOTH primary evidence AND survival buckets.
- Separate ``last_positive_cache_read_tokens`` vs ``last_reported_cache_read_tokens``
  so a miss decays confidence without zeroing out the positive residency baseline.
- Explicit validation of ``observation_state`` (unrecognized states rejected as invalid).
- Survival updates only when prefix checkpoints are compatible.
- Refuses to assume full input compatibility when required checkpoints are absent.
- Deduplicates terminal observations by ``(logical_request_id, attempt_id)``.
"""
from __future__ import annotations

from collections import OrderedDict, deque
from dataclasses import dataclass
import threading
import time
from typing import Any, Callable

SURVIVAL_BUCKET_BOUNDS_S: tuple[float, ...] = (
    30.0, 60.0, 120.0, 300.0, 600.0, 900.0, float("inf"),
)

_DEFAULT_BUCKET_PRIORS: tuple[float, ...] = (0.95, 0.90, 0.85, 0.75, 0.55, 0.35, 0.15)
_VALID_OBSERVATION_STATES = frozenset({"HIT", "MISS", "UNKNOWN", "CONFLICT", "UNSUPPORTED"})


def canonical_credential_cache_scope(
    credential_id: str = "",
    credential_version: Any = "",
) -> str:
    """Protected, secret-free credential cache-scope token (LOC-R32-001).

    Combines logical credential identity and version so rotating a credential
    for the same (provider, account, model) produces a distinct cache domain.
    """
    cid = str(credential_id or "").strip()
    cver = str(credential_version if credential_version is not None else "").strip()
    if cid and cver:
        return f"{cid}:{cver}"
    return cid or cver


@dataclass(frozen=True)
class CacheDestinationIdentity:
    """Canonical destination key for cache-aware routing (LOC-R31-002)."""

    environment: str
    provider: str
    account: str
    registry_model: str
    upstream_model: str
    credential_cache_scope: str = ""
    backend_id: str = ""
    serialization_version: str = "v1"

    def canonical_key(self) -> tuple[str, ...]:
        return (
            self.environment,
            self.provider,
            self.account,
            self.registry_model,
            self.upstream_model,
            self.credential_cache_scope,
            self.backend_id,
            self.serialization_version,
        )


@dataclass(frozen=True)
class CacheDomain:
    """Scoped cache domain preventing cross-tenant or cross-account leakage."""

    principal_id: str
    session_digest: str
    provider: str
    account: str
    model_id: str
    credential_cache_scope: str = ""
    endpoint_id: str | None = None
    serialization_version: str = "v1"

    def target_key(self) -> tuple[str, str, str, str, str]:
        return (
            self.provider,
            self.account,
            self.model_id,
            self.credential_cache_scope,
            self.endpoint_id or "",
        )

    def lineage_key(self) -> tuple[str, str, str, str]:
        return (
            self.principal_id,
            self.session_digest,
            self.model_id,
            self.serialization_version,
        )

    def full_key(self) -> tuple[str, ...]:
        return self.lineage_key() + self.target_key()


@dataclass(frozen=True)
class CacheLocalityEvidence:
    """Typed comparative locality observation for one cache domain."""

    domain: CacheDomain
    compatible_prefix_digest: str
    checkpoint_digests: tuple[str, ...]
    checkpoint_tokens: tuple[int, ...]
    last_reported_input_tokens: int | None
    last_reported_cache_read_tokens: int | None
    last_positive_cache_read_tokens: int | None
    last_reported_cache_write_tokens: int | None
    last_positive_at: float | None
    last_observed_at: float
    positive_samples: int
    negative_samples: int
    confidence: float
    expires_at: float
    reusable_ratio: float = 0.0

    def decayed_confidence(self, now: float, *, half_life_seconds: float = 300.0) -> float:
        if now >= self.expires_at or self.last_positive_at is None:
            return 0.0
        age = max(0.0, now - self.last_positive_at)
        decay = 0.5 ** (age / max(1.0, float(half_life_seconds)))
        return max(0.0, min(1.0, self.confidence * decay))


@dataclass(frozen=True)
class LocalityPrediction:
    """Conservative predicted reusable tokens and confidence for one destination."""

    domain: CacheDomain
    expected_reusable_tokens: float
    survival_probability: float
    confidence: float
    compatible_prefix_tokens: int
    observed_reusable_tokens: int
    evidence_freshness_seconds: float | None


class ResidencySurvivalEstimator:
    """Bounded empirical survival estimator over 7 elapsed-time buckets (R30-005)."""

    def __init__(self, *, max_domains: int = 2048) -> None:
        self._max_domains = max(1, int(max_domains))
        self._lock = threading.Lock()
        self._buckets: OrderedDict[tuple[str, str, str], list[list[float]]] = OrderedDict()

    @staticmethod
    def _bucket_index(elapsed_seconds: float) -> int:
        e = max(0.0, float(elapsed_seconds))
        for idx, bound in enumerate(SURVIVAL_BUCKET_BOUNDS_S):
            if e <= bound:
                return idx
        return len(SURVIVAL_BUCKET_BOUNDS_S) - 1

    def record(self, *, provider: str, account: str, model_id: str, elapsed_seconds: float, survived: bool) -> None:
        idx = self._bucket_index(elapsed_seconds)
        key = (provider, account, model_id)
        with self._lock:
            table = self._buckets.get(key)
            if table is None:
                while len(self._buckets) >= self._max_domains:
                    self._buckets.popitem(last=False)
                table = [[2.0 * p, 2.0] for p in _DEFAULT_BUCKET_PRIORS]
                self._buckets[key] = table
            else:
                self._buckets.move_to_end(key)
            table[idx][0] += 1.0 if survived else 0.0
            table[idx][1] += 1.0

    def survival_probability(self, *, provider: str, account: str, model_id: str, elapsed_seconds: float) -> float:
        idx = self._bucket_index(elapsed_seconds)
        key = (provider, account, model_id)
        with self._lock:
            table = self._buckets.get(key)
            if table is None:
                return _DEFAULT_BUCKET_PRIORS[idx]
            num, den = table[idx]
            return max(0.0, min(1.0, num / max(1e-6, den)))

    def domain_count(self) -> int:
        with self._lock:
            return len(self._buckets)


def _prefixes_compatible(
    old_digests: tuple[str, ...],
    new_digests: tuple[str, ...],
) -> bool:
    """Return True if two checkpoint chains share a common root prefix."""
    if not old_digests or not new_digests:
        return not old_digests and not new_digests
    return old_digests[0] == new_digests[0]


class CacheLocalityStore:
    """Bounded, O(1)-eviction comparative cache-locality evidence store."""

    MIN_USEFUL_CONFIDENCE = 0.05

    def __init__(
        self,
        *,
        max_entries: int = 4096,
        default_ttl_seconds: float = 600.0,
        half_life_seconds: float = 300.0,
        dedup_window: int = 4096,
        max_survival_domains: int = 2048,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._max_entries = max(16, int(max_entries))
        self._default_ttl = max(1.0, float(default_ttl_seconds))
        self._half_life = max(1.0, float(half_life_seconds))
        self._clock = clock
        self._lock = threading.Lock()
        self._entries: OrderedDict[tuple[str, ...], CacheLocalityEvidence] = OrderedDict()
        self._by_lineage: dict[tuple[str, str, str, str], set[tuple[str, ...]]] = {}
        self._dedup_set: set[tuple[str, str]] = set()
        self._dedup_order: deque[tuple[str, str]] = deque()
        self._dedup_max = max(64, int(dedup_window))
        self.survival = ResidencySurvivalEstimator(max_domains=max_survival_domains)

        self.positive_observations = 0
        self.negative_observations = 0
        self.unknown_observations = 0
        self.invalid_observations = 0
        self.deduplicated_observations = 0
        self.prediction_errors: deque[float] = deque(maxlen=512)

    def _evict_key_locked(self, full_key: tuple[str, ...]) -> None:
        ev = self._entries.pop(full_key, None)
        if ev is not None:
            lkey = ev.domain.lineage_key()
            bucket = self._by_lineage.get(lkey)
            if bucket is not None:
                bucket.discard(full_key)
                if not bucket:
                    self._by_lineage.pop(lkey, None)

    def _dedup_claim_locked(self, logical_request_id: str, attempt_id: str) -> bool:
        if not logical_request_id and not attempt_id:
            return True
        pair = (str(logical_request_id), str(attempt_id))
        if pair in self._dedup_set:
            self.deduplicated_observations += 1
            return False
        self._dedup_set.add(pair)
        self._dedup_order.append(pair)
        while len(self._dedup_order) > self._dedup_max:
            old = self._dedup_order.popleft()
            self._dedup_set.discard(old)
        return True

    def observe(
        self,
        *,
        domain: CacheDomain,
        logical_request_id: str,
        attempt_id: str,
        observation_state: str,
        input_tokens: int | None = None,
        cache_read_tokens: int | None = None,
        cache_write_tokens: int | None = None,
        checkpoint_digests: tuple[str, ...] = (),
        checkpoint_tokens: tuple[int, ...] = (),
        ttl_seconds: float | None = None,
        predicted_reusable_tokens: float | None = None,
    ) -> CacheLocalityEvidence | None:
        """Record one validated terminal cache observation using RouteWise PR #34 + R30-005 rules."""
        now = self._clock()
        state = str(observation_state or "UNKNOWN").strip().upper()
        ttl = self._default_ttl if ttl_seconds is None else max(1.0, float(ttl_seconds))

        with self._lock:
            if not self._dedup_claim_locked(logical_request_id, attempt_id):
                return self._entries.get(domain.full_key())

            # R30-005: Reject unrecognized observation states and malformed counts.
            if state not in _VALID_OBSERVATION_STATES or state == "CONFLICT":
                self.invalid_observations += 1
                return self._entries.get(domain.full_key())

            if (
                (input_tokens is not None and input_tokens < 0)
                or (cache_read_tokens is not None and cache_read_tokens < 0)
                or (cache_write_tokens is not None and cache_write_tokens < 0)
                or (len(checkpoint_tokens) > 0 and len(checkpoint_tokens) != len(checkpoint_digests))
            ):
                self.invalid_observations += 1
                return self._entries.get(domain.full_key())

            if state in {"UNKNOWN", "UNSUPPORTED"}:
                self.unknown_observations += 1
                return self._entries.get(domain.full_key())

            if state == "HIT" and (cache_read_tokens is None or cache_read_tokens <= 0):
                self.invalid_observations += 1
                return self._entries.get(domain.full_key())

            if (
                input_tokens is not None
                and cache_read_tokens is not None
                and input_tokens > 0
                and cache_read_tokens > input_tokens
            ):
                self.invalid_observations += 1
                return self._entries.get(domain.full_key())

            if predicted_reusable_tokens is not None and cache_read_tokens is not None:
                self.prediction_errors.append(abs(float(cache_read_tokens) - float(predicted_reusable_tokens)))

            full_key = domain.full_key()
            existing = self._entries.get(full_key)
            expired = existing is None or now >= existing.expires_at

            # R30-005: Only update survival statistics when prefix lineage is compatible.
            if (
                existing is not None
                and existing.last_positive_at is not None
                and not expired
                and _prefixes_compatible(existing.checkpoint_digests, checkpoint_digests)
            ):
                elapsed = max(0.0, now - existing.last_positive_at)
                survived = state == "HIT" and (cache_read_tokens or 0) > 0
                self.survival.record(
                    provider=domain.provider,
                    account=domain.account,
                    model_id=domain.model_id,
                    elapsed_seconds=elapsed,
                    survived=survived,
                )

            if state == "MISS":
                self.negative_observations += 1
                if expired or existing is None:
                    self._evict_key_locked(full_key)
                    return None
                decayed = existing.decayed_confidence(now, half_life_seconds=self._half_life)
                new_conf = decayed * 0.45
                if new_conf < self.MIN_USEFUL_CONFIDENCE:
                    self._evict_key_locked(full_key)
                    return None
                updated = CacheLocalityEvidence(
                    domain=domain,
                    compatible_prefix_digest=existing.compatible_prefix_digest,
                    checkpoint_digests=existing.checkpoint_digests,
                    checkpoint_tokens=existing.checkpoint_tokens,
                    last_reported_input_tokens=input_tokens if input_tokens is not None else existing.last_reported_input_tokens,
                    last_reported_cache_read_tokens=0,
                    # R30-005: Preserve last affirmative read count separately from miss!
                    last_positive_cache_read_tokens=existing.last_positive_cache_read_tokens,
                    last_reported_cache_write_tokens=cache_write_tokens,
                    last_positive_at=existing.last_positive_at,  # NEVER refreshed on miss!
                    last_observed_at=now,
                    positive_samples=existing.positive_samples,
                    negative_samples=existing.negative_samples + 1,
                    confidence=new_conf,
                    expires_at=existing.expires_at,  # NEVER extended on miss!
                    reusable_ratio=existing.reusable_ratio,
                )
                self._entries[full_key] = updated
                self._entries.move_to_end(full_key)
                return updated

            # Positive observation (state == "HIT")
            self.positive_observations += 1
            read_tok = int(cache_read_tokens or 0)
            in_tok = int(input_tokens) if (input_tokens is not None and input_tokens > 0) else read_tok
            ratio = max(0.0, min(1.0, read_tok / max(1, in_tok)))
            sample_strength = 0.20 + (0.75 * ratio)

            prev_conf = 0.0 if (expired or existing is None) else existing.decayed_confidence(now, half_life_seconds=self._half_life)
            prev_pos = 0 if (expired or existing is None) else existing.positive_samples
            prev_neg = 0 if (expired or existing is None) else existing.negative_samples
            new_conf = min(0.99, prev_conf + (1.0 - prev_conf) * sample_strength)
            leaf = checkpoint_digests[-1] if checkpoint_digests else (existing.compatible_prefix_digest if existing else "")

            updated = CacheLocalityEvidence(
                domain=domain,
                compatible_prefix_digest=leaf,
                checkpoint_digests=checkpoint_digests or (existing.checkpoint_digests if existing else ()),
                checkpoint_tokens=checkpoint_tokens or (existing.checkpoint_tokens if existing else ()),
                last_reported_input_tokens=in_tok,
                last_reported_cache_read_tokens=read_tok,
                last_positive_cache_read_tokens=read_tok,
                last_reported_cache_write_tokens=cache_write_tokens,
                last_positive_at=now,
                last_observed_at=now,
                positive_samples=prev_pos + 1,
                negative_samples=prev_neg,
                confidence=new_conf,
                expires_at=now + ttl,
                reusable_ratio=ratio,
            )

            while len(self._entries) >= self._max_entries and full_key not in self._entries:
                oldest_key = next(iter(self._entries))
                self._evict_key_locked(oldest_key)

            self._entries[full_key] = updated
            self._entries.move_to_end(full_key)
            self._by_lineage.setdefault(domain.lineage_key(), set()).add(full_key)
            return updated

    def predict_for_lineage(
        self,
        *,
        principal_id: str,
        session_digest: str,
        model_id: str,
        serialization_version: str = "v1",
        checkpoint_digests: tuple[str, ...] = (),
        checkpoint_tokens: tuple[int, ...] = (),
        estimated_input_tokens: int = 0,
        credential_cache_scope: str = "",
        provider: str = "",
        account: str = "",
        allow_shared_credential_cache: bool = False,
    ) -> list[LocalityPrediction]:
        """Return comparative locality predictions for all live destinations in a lineage.

        LOC-R31-005: Missing prefix checkpoints yield 0 compatible prefix tokens
        rather than assuming full-input compatibility.
        LOC-R32-001: Credential-scoped observations NEVER match an unscoped or
        different-credential query unless ``allow_shared_credential_cache=True``.
        """
        now = self._clock()
        lkey = (principal_id, session_digest, model_id, serialization_version)
        predictions: list[LocalityPrediction] = []
        with self._lock:
            keys = list(self._by_lineage.get(lkey, ()))
            for fk in keys:
                ev = self._entries.get(fk)
                if ev is None or now >= ev.expires_at or ev.last_positive_at is None:
                    self._evict_key_locked(fk)
                    continue
                if provider and ev.domain.provider != provider:
                    continue
                if account and ev.domain.account != account:
                    continue
                # LOC-R32-001: Enforce strict credential-domain isolation.
                if not allow_shared_credential_cache:
                    ev_scope = str(ev.domain.credential_cache_scope or "")
                    req_scope = str(credential_cache_scope or "")
                    if ev_scope and req_scope != ev_scope:
                        continue
                    if req_scope and ev_scope and req_scope != ev_scope:
                        continue
                q = ev.decayed_confidence(now, half_life_seconds=self._half_life)
                if q < self.MIN_USEFUL_CONFIDENCE:
                    self._evict_key_locked(fk)
                    continue
                elapsed = max(0.0, now - ev.last_positive_at)
                surv = self.survival.survival_probability(
                    provider=ev.domain.provider,
                    account=ev.domain.account,
                    model_id=ev.domain.model_id,
                    elapsed_seconds=elapsed,
                )
                # LOC-R31-005: Require BOTH observed and current prefix checkpoints;
                # absent checkpoints yield 0 compatible prefix tokens, never full input.
                if ev.checkpoint_digests and checkpoint_digests:
                    matched_tok = 0
                    for idx, (d_cur, d_old) in enumerate(zip(checkpoint_digests, ev.checkpoint_digests)):
                        if d_cur == d_old:
                            matched_tok = checkpoint_tokens[idx] if idx < len(checkpoint_tokens) else matched_tok
                        else:
                            break
                    compat_tokens = matched_tok
                else:
                    compat_tokens = 0

                obs_reusable = int(ev.last_positive_cache_read_tokens or 0)
                expected = float(min(compat_tokens, obs_reusable)) * surv * q
                predictions.append(
                    LocalityPrediction(
                        domain=ev.domain,
                        expected_reusable_tokens=round(expected, 2),
                        survival_probability=round(surv, 4),
                        confidence=round(q, 4),
                        compatible_prefix_tokens=int(compat_tokens),
                        observed_reusable_tokens=obs_reusable,
                        evidence_freshness_seconds=round(elapsed, 3),
                    )
                )
        predictions.sort(key=lambda p: (-p.expected_reusable_tokens, -p.confidence))
        return predictions

    def invalidate_credential_scope(self, *, provider: str, account: str = "", credential_cache_scope: str = "") -> int:
        removed = 0
        with self._lock:
            for fk in list(self._entries.keys()):
                ev = self._entries[fk]
                if ev.domain.provider != provider:
                    continue
                if account and ev.domain.account != account:
                    continue
                if credential_cache_scope and ev.domain.credential_cache_scope != credential_cache_scope:
                    continue
                self._evict_key_locked(fk)
                removed += 1
        return removed

    def size(self) -> int:
        with self._lock:
            return len(self._entries)

    def metrics_snapshot(self) -> dict[str, Any]:
        with self._lock:
            total_obs = (
                self.positive_observations
                + self.negative_observations
                + self.unknown_observations
                + self.invalid_observations
            )
            mae = (
                sum(self.prediction_errors) / len(self.prediction_errors)
                if self.prediction_errors
                else None
            )
            return {
                "active_entries": len(self._entries),
                "max_entries": self._max_entries,
                "survival_domains": self.survival.domain_count(),
                "positive_observations": self.positive_observations,
                "negative_observations": self.negative_observations,
                "unknown_observations": self.unknown_observations,
                "invalid_observations": self.invalid_observations,
                "deduplicated_observations": self.deduplicated_observations,
                "unknown_observation_ratio": round(
                    self.unknown_observations / max(1, total_obs), 4
                ) if total_obs > 0 else 0.0,
                "mean_absolute_prediction_error_tokens": round(mae, 2) if mae is not None else None,
            }


__all__ = [
    "CacheDestinationIdentity",
    "CacheDomain",
    "CacheLocalityEvidence",
    "CacheLocalityStore",
    "LocalityPrediction",
    "ResidencySurvivalEstimator",
    "SURVIVAL_BUCKET_BOUNDS_S",
    "canonical_credential_cache_scope",
]
