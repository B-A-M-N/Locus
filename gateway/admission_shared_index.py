"""Bounded identity keys and LRU index state for shared admission."""
from __future__ import annotations

import hashlib
from typing import Dict

from gateway.admission_route_state import _bounded_model_state_key

__all__ = [
    "BUDGET_CLIENT_KEY_PREFIX_LENGTH",
    "MAX_BUDGET_CLIENT_KEY_LENGTH",
    "MAX_BUDGET_TRACKED_ACCOUNTS",
    "MAX_BUDGET_TRACKED_CLIENTS",
    "MAX_BUDGET_TRACKED_MODELS",
    "MAX_BUDGET_TRACKED_PROVIDERS",
    "MAX_BUDGET_RPM_SAMPLES",
    "PRIORITY_AGING_SECONDS",
    "LATENCY_SERIES_VERSION",
    "MIN_TOKENS_FOR_THROUGHPUT_CONTRACTION",
    "SharedAdmissionIndexMixin",
    "_bounded_budget_identity_key",
]

#: Length bound for a SHARED-budget identity key (client or provider). Identities
#: are caller-supplied labels, so an unbounded key lets one caller pin unbounded
#: memory in the shared budget's per-client dicts. Same scheme as
#: ``_bounded_model_state_key``: short ids pass through byte-identical; long ids
#: map to a fixed-length prefix + "#" + 32 hex sha256 chars of the full id.
MAX_BUDGET_CLIENT_KEY_LENGTH = 128
BUDGET_CLIENT_KEY_PREFIX_LENGTH = 64
#: Cardinality bounds for the shared budget's per-identity state. Live
#: reservations are pinned and never evicted; idle identities are evicted LRU.
MAX_BUDGET_TRACKED_CLIENTS = 1024
MAX_BUDGET_TRACKED_PROVIDERS = 64
#: Cardinality bound for the shared budget's per-account state. Account
#: identities come from the router/model registry (``RouteTarget.account`` /
#: ``ModelSpec.account``) and are plumbed in by the caller; like every other
#: identity dimension they are caller-influenced strings and must not grow
#: memory without bound.
MAX_BUDGET_TRACKED_ACCOUNTS = 256
MAX_BUDGET_TRACKED_MODELS = 512
#: Maximum tokens/usage samples retained for spend/rpm accounting per client.
MAX_BUDGET_RPM_SAMPLES = 240
PRIORITY_AGING_SECONDS = 15.0
#: Typed governor latency series schema. Version 1 mixed raw service
#: seconds and seconds-per-output-token in one EWMA/median; version 2
#: keeps them in separate typed series. A stored version below this
#: resets that model's contraction series on first observation -- old
#: mixed-unit state is never carried into the new release.
LATENCY_SERIES_VERSION = 2
#: Minimum ACTUAL (provider-reported, never estimated) output tokens for
#: an observation to enter the throughput contraction series. Shorter
#: generations are dominated by fixed overhead, not decode throughput,
#: so their per-token rate must not trigger contraction. They still
#: record raw duration for observability.
MIN_TOKENS_FOR_THROUGHPUT_CONTRACTION = 32


def _bounded_budget_identity_key(identity: str) -> str:
    """Map a caller-supplied identity to a LENGTH-BOUNDED shared-budget key.

    Mirrors ``_bounded_model_state_key`` so a short identity keeps its exact
    string and a long one cannot inflate memory or collide with a short one.
    """
    if len(identity) <= MAX_BUDGET_CLIENT_KEY_LENGTH:
        return identity
    digest = hashlib.sha256(identity.encode("utf-8")).hexdigest()[:32]
    return identity[:BUDGET_CLIENT_KEY_PREFIX_LENGTH] + "#" + digest


class SharedAdmissionIndexMixin:
    @staticmethod
    def _client_key(client: str) -> str:
        return _bounded_budget_identity_key(client or "__anonymous__")

    @staticmethod
    def _provider_key(provider: str) -> str:
        return _bounded_budget_identity_key(provider or "__unknown__")

    @staticmethod
    def _model_key(model: str) -> str:
        return _bounded_model_state_key(model or "__unknown__")

    @staticmethod
    def _account_key(provider: str, account: str) -> str:
        """Render the exact provider/account scope used by Go policy."""
        from gateway.runtime.go_protocol import scope_key

        raw_scope = scope_key(
            provider or "__unknown__", account or "__no_account__")
        return _bounded_budget_identity_key(raw_scope)

    @classmethod
    def _credential_key(cls, provider: str, account: str,
                        credential: str) -> str:
        """Bounded credential scope; logical ID deliberately omits version."""
        return cls._SCOPE_SEP.join((
            cls._scoped_segment(cls._provider_key(provider)),
            cls._scoped_segment(
                _bounded_budget_identity_key(account or "__no_account__")),
            cls._scoped_segment(_bounded_budget_identity_key(
                credential or "__unknown_credential__")),
        ))

    def _touch_credential(self, key: str) -> None:
        self._credential_lru.pop(key, None)
        self._credential_lru[key] = None
        while len(self._credential_lru) > MAX_BUDGET_TRACKED_CLIENTS:
            victim = next((k for k in self._credential_lru
                           if self._active_by_credential.get(k, 0) == 0), None)
            if victim is None:
                break
            self._credential_lru.pop(victim, None)
            self._active_by_credential.pop(victim, None)

    #: Separator for qualified capacity keys. Segments are stripped of
    #: the separator before joining, so qualification is injective:
    #: distinct scope tuples never share a counter.
    _SCOPE_SEP = "\x1f"

    @classmethod
    def _scoped_segment(cls, segment: str) -> str:
        return segment.replace(cls._SCOPE_SEP, "_")

    @classmethod
    def _scoped_model_key(cls, provider: str, account: str,
                           model: str) -> str:
        """Model capacity key qualified by (provider, account, model).

        Two providers serving the same model name must not share model
        capacity or governor feedback: the counter is per serving scope,
        not per bare model string.
        """
        return cls._SCOPE_SEP.join((
            cls._scoped_segment(cls._provider_key(provider)),
            cls._scoped_segment(
                _bounded_budget_identity_key(account or "__no_account__")),
            cls._scoped_segment(cls._model_key(model)),
        ))

    @classmethod
    def _scoped_client_key(cls, provider: str, account: str,
                           client: str) -> str:
        """Compatibility alias; shared client allowances are gateway-wide."""
        del provider, account
        return cls._client_key(client)

    # ---- eviction (never discards a live reservation) ------------------

    def _rollback_counter(self, table: Dict[str, int], key: str) -> None:
        """Undo one increment of a level counter.

        Uses the same safe idiom as release(): a missing key is not an
        error, it simply means the level was never taken.
        """
        count = table.get(key, 0)
        if count > 1:
            table[key] = count - 1
        elif count == 1:
            table.pop(key, None)
    def _touch_client(self, key: str) -> None:
        self._client_lru.pop(key, None)
        self._client_lru[key] = None
        while len(self._client_lru) > MAX_BUDGET_TRACKED_CLIENTS:
            # Evict the least-recently-used IDLE client. A client with an
            # in-flight reservation is pinned: evicting it would drop a live
            # counter and leak the reservation permanently.
            victim = next(
                (
                    k for k in self._client_lru
                    if self._active_by_client.get(k, 0) == 0
                ),
                None,
            )
            if victim is None:
                break  # every tracked client is live; legitimate steady state
            self._client_lru.pop(victim, None)
            self._client_rpm.pop(victim, None)
            self._client_spend_usd.pop(victim, None)

    def _touch_model(self, key: str) -> None:
        self._model_lru.pop(key, None)
        self._model_lru[key] = None
        while len(self._model_lru) > MAX_BUDGET_TRACKED_MODELS:
            victim = next(
                (
                    k for k in self._model_lru
                    if self._active_by_model.get(k, 0) == 0
                ),
                None,
            )
            if victim is None:
                break
            self._model_lru.pop(victim, None)

    def _touch_provider(self, key: str) -> None:
        # Ordered dict used as LRU; idle providers evicted past the cap. The
        # VALUE is the live reservation count: touching must refresh the
        # recency WITHOUT resetting it (pop-then-insert would zero a live
        # counter and every later release would record a phantom anomaly).
        count = self._active_by_provider.get(key, 0)
        self._active_by_provider[key] = count
        self._active_by_provider.move_to_end(key)
        while len(self._active_by_provider) > MAX_BUDGET_TRACKED_PROVIDERS:
            victim = next(
                (
                    k for k, v in self._active_by_provider.items() if v == 0
                ),
                None,
            )
            if victim is None:
                break
            self._active_by_provider.pop(victim, None)

    def _touch_account(self, key: str) -> None:
        # Same discipline as _touch_client: LRU over IDLE accounts; a live
        # reservation pins its account exactly like a live client.
        self._account_lru.pop(key, None)
        self._account_lru[key] = None
        while len(self._account_lru) > MAX_BUDGET_TRACKED_ACCOUNTS:
            victim = next(
                (
                    k for k in self._account_lru
                    if self._active_by_account.get(k, 0) == 0
                ),
                None,
            )
            if victim is None:
                break
            self._account_lru.pop(victim, None)

