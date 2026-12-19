"""The ONE owner of per-provider background capacity for batch work.

Each production Runtime carries one ProviderCapacityOwner through startup,
generation publication, service initialization and managed execution. Its
authorities survive generation replacement without sharing ceilings with a
separate Runtime. ProviderCapacityRegistry remains a class-level compatibility
facade only for callers that do not have a Runtime.

Ownership preserved: only configuration publication or an authorized
policy governor sets or updates a ceiling; workers only acquire and
release slots; and a legacy worker passing ``limit`` cannot override
active policy. Contraction blocks new dispatch until active reservations
drain; expansion wakes waiters immediately.
"""
from __future__ import annotations

from typing import Any, Dict, Mapping, Optional


class ProviderCapacityAuthority:
    """Stable per-provider capacity authority across reloads and limit updates.

    Preserves active reservations across generation reloads and dynamic limit changes:
    - Contraction: lowering the limit blocks new dispatch until active reservations
      drain below the new ceiling, without discarding active permits.
    - Expansion: raising the limit immediately wakes waiting dispatchers.
    """

    def __init__(self, limit: int):
        import threading
        self.limit = max(1, int(limit))
        self.active = 0
        self._lock = threading.Lock()
        self._cond = threading.Condition(self._lock)

    def update_limit(self, new_limit: int) -> None:
        """Update the capacity ceiling, waking waiters if expanded."""
        with self._cond:
            old_limit = self.limit
            self.limit = max(1, int(new_limit))
            if self.limit > old_limit:
                self._cond.notify_all()

    def acquire(self, limit: Optional[int] = None, timeout: float = 60.0) -> bool:
        """Acquire a slot under the provider ceiling.

        Workers only request and release capacity; configuration publication is
        the sole authority for the ceiling. If a legacy worker passes limit, it
        is ignored to prevent stale configuration from overriding active policy.
        Blocks while active >= limit until a slot is released or timeout expires.
        """
        import time as _time
        deadline = _time.monotonic() + max(0.001, timeout)
        with self._cond:
            while self.limit > 0 and self.active >= self.limit:
                remaining = deadline - _time.monotonic()
                if remaining <= 0:
                    return False
                self._cond.wait(remaining)
            self.active += 1
            return True

    def release(self) -> None:
        """Release an active slot and notify waiting workers."""
        with self._cond:
            self.active = max(0, self.active - 1)
            self._cond.notify_all()


class ProviderCapacityOwner:
    """Own one runtime's stable provider-capacity authorities."""

    def __init__(self) -> None:
        import threading
        self._provider_authorities: Dict[str, ProviderCapacityAuthority] = {}
        self._provider_auth_lock = threading.Lock()

    def set_provider_capacity(self, provider: str, limit: int) -> ProviderCapacityAuthority:
        """Authoritative configuration publication entrypoint.

        Only configuration publication or an authorized policy governor may
        set or update the capacity ceiling for a provider.
        """
        if not provider:
            raise ValueError("provider must not be empty")
        effective_limit = max(1, int(limit))
        with self._provider_auth_lock:
            if provider not in self._provider_authorities:
                self._provider_authorities[provider] = ProviderCapacityAuthority(effective_limit)
            else:
                self._provider_authorities[provider].update_limit(effective_limit)
            return self._provider_authorities[provider]

    def get_provider_authority(self, provider: str, default_limit: Optional[int] = None) -> ProviderCapacityAuthority:
        """Obtain the stable ProviderCapacityAuthority for a provider without updating policy.

        If the authority does not exist yet, initializes it with default_limit or 1.
        Does NOT mutate an existing authority's ceiling.
        """
        with self._provider_auth_lock:
            if provider not in self._provider_authorities:
                self._provider_authorities[provider] = ProviderCapacityAuthority(default_limit or 1)
            return self._provider_authorities[provider]

    def _acquire_provider_slot(self, provider: str, limit: Optional[int] = None, timeout: float = 60.0) -> Optional[Any]:
        if not provider:
            return None
        auth = self.get_provider_authority(provider, default_limit=limit)
        acquired = auth.acquire(timeout=timeout)
        if not acquired:
            raise TimeoutError(f"Timed out waiting for provider {provider} background slot")
        return auth

    @staticmethod
    def _release_provider_slot(auth: Optional[Any]) -> None:
        if auth is not None and hasattr(auth, "release"):
            auth.release()


class ProviderCapacityRegistry:
    """Compatibility facade for callers without an application runtime.

    Production runtimes own a ``ProviderCapacityOwner``. This facade keeps
    the historical class-level API for direct service/test integrations.
    """

    _legacy_owner = ProviderCapacityOwner()
    _provider_authorities = _legacy_owner._provider_authorities

    @classmethod
    def set_provider_capacity(cls, provider: str, limit: int) -> ProviderCapacityAuthority:
        return cls._legacy_owner.set_provider_capacity(provider, limit)

    @classmethod
    def get_provider_authority(cls, provider: str, default_limit: Optional[int] = None) -> ProviderCapacityAuthority:
        return cls._legacy_owner.get_provider_authority(provider, default_limit)

    @classmethod
    def _acquire_provider_slot(cls, provider: str, limit: Optional[int] = None, timeout: float = 60.0) -> Optional[Any]:
        return cls._legacy_owner._acquire_provider_slot(
            provider, limit=limit, timeout=timeout)

    @staticmethod
    def _release_provider_slot(auth: Optional[Any]) -> None:
        ProviderCapacityOwner._release_provider_slot(auth)


def publish_batch_provider_capacities(
    profiles: Mapping[str, Any], *, owner: Any = None,
) -> None:
    """Apply the configured provider caps through the sole capacity owner.

    This is a generation-publication effect, not a handler projection. The
    registry keeps authorities stable so active reservations survive a
    contraction or reload; profiles omitted from the new generation are not
    mutated here because older-generation work may still hold their permits.
    New work in a generation without a profile does not request a provider
    slot (the batch runner receives no profile limit).
    """
    if not isinstance(profiles, Mapping):
        raise TypeError("batch provider profiles must be a mapping")
    for provider, profile in sorted(profiles.items()):
        limit = getattr(profile, "max_background_inflight", None)
        if limit is None:
            continue
        if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1:
            raise ValueError(
                "batch provider background limit must be a positive integer")
        publisher = owner or ProviderCapacityRegistry
        publisher.set_provider_capacity(provider, limit)
