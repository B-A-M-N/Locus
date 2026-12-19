"""Application-key rotation orchestration over the canonical verifier store."""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Callable, Optional, Tuple


@dataclass(frozen=True)
class RotateApplicationKey:
    """Validated values needed to rotate one active application key."""

    name: str
    key_id: Optional[str] = None
    staged: bool = False
    models: Optional[Tuple[str, ...]] = None
    providers: Optional[Tuple[str, ...]] = None
    accounts: Optional[Tuple[str, ...]] = None


@dataclass(frozen=True)
class RetireApplicationKeyRotation:
    """Proof-bound retirement of a staged predecessor; hide proof in repr."""

    name: str
    key_id: str
    successor_secret: str = field(repr=False)


class ClientKeyRotationService:
    """Resolve exact active keys, revalidate grants, and call the store owner.

    The injected restriction validator is shared with application-key
    issuance. Durable lineage, verifier state, and commit sequencing remain in
    the canonical ClientAPIKeyStore.
    """

    def __init__(self, config: Any, store: Any, *,
                 validate_restrictions: Callable[..., tuple[Any, Any]]) -> None:
        self.config = config
        self.store = store
        self._validate_restrictions = validate_restrictions

    def rotate(self, command: RotateApplicationKey):
        """Revalidate current grants before direct or staged rotation."""
        active_key = self._active_key(command.name, command.key_id)
        models = (command.models if command.models is not None
                  else active_key.models)
        providers = (command.providers if command.providers is not None
                     else active_key.providers)
        accounts = (command.accounts if command.accounts is not None
                    else active_key.accounts)
        providers, accounts = self._validate_restrictions(
            active_key.principal_id, active_key.environments,
            active_key.applications, models, providers, accounts)
        rotate = (self.store.stage_rotation if command.staged
                  else self.store.rotate)
        return rotate(
            command.name,
            self.config.production_environments,
            # Bind persistence to the exact key whose restrictions were
            # revalidated above. Passing None would let the store reselect a
            # different sole active key after a concurrent rotation.
            key_id=active_key.key_id,
            models=models,
            providers=providers,
            accounts=accounts,
            max_age_seconds=getattr(
                self.config, "client_key_max_age_seconds", None),
            renew_before_seconds=int(getattr(
                self.config, "client_key_renew_before_seconds", 0) or 0),
        )

    def retire_rotation(self, command: RetireApplicationKeyRotation):
        """Revalidate current grants before retiring a staged predecessor."""
        predecessor = next((key for key in self.store.list_keys()
                            if key.name == command.name
                            and key.key_id == command.key_id), None)
        if predecessor is None or predecessor.successor_key_id is None:
            raise ValueError("no staged replacement exists for this key")
        successor = next((key for key in self.store.list_keys()
                          if key.key_id == predecessor.successor_key_id), None)
        if successor is None:
            raise ValueError("staged replacement is unavailable")
        self._validate_restrictions(
            successor.principal_id, successor.environments,
            successor.applications, successor.models,
            successor.providers, successor.accounts)
        return self.store.retire_rotation(
            command.name, command.key_id, command.successor_secret)

    def _active_key(self, name: str, key_id: Optional[str]):
        active_keys = [key for key in self.store.list_keys()
                       if key.name == name and key.revoked_at is None]
        if key_id is not None:
            active_key = next((key for key in active_keys
                               if key.key_id == key_id), None)
        else:
            if len(active_keys) > 1:
                raise ValueError(
                    "multiple active keys exist for this client; specify key_id")
            active_key = active_keys[0] if active_keys else None
        if active_key is None:
            raise ValueError("no active key exists for this client")
        return active_key


__all__ = [
    "ClientKeyRotationService",
    "RetireApplicationKeyRotation",
    "RotateApplicationKey",
]
