"""Model registry: ModelSpec catalog and lookup (Phase 3b)."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, Iterable, List, Mapping, Optional

from gateway.models.aliases import AliasTable
from gateway.models.capabilities import ModelCapabilities

__all__ = [
    "ModelRegistryError",
    "UnknownModelError",
    "ModelSpec",
    "ModelRegistry",
]


class ModelRegistryError(Exception):
    """Base class for registry failures."""


class UnknownModelError(ModelRegistryError):
    """A requested model id is not in the registry."""


@dataclass(frozen=True)
class ModelSpec:
    """One registered model on one provider/account target.

    The five identities stay distinct here:
      * ``provider``  — the service implementation ("freeinference")
      * ``account``   — billing / rate-limit owner ("production")
      * ``model_id``  — the registry key the client may request
      * ``upstream_model_id`` — the upstream model id actually forwarded
      * ``aliases``   — logical alias membership (via the AliasTable)

    A credential is referenced by ``credential_id`` only; no secret lives here.
    """

    model_id: str
    provider: str
    account: str
    upstream_model_id: str = ""
    capabilities: ModelCapabilities = field(default_factory=ModelCapabilities)
    credential_id: str = ""
    environment: str = ""
    upstream_root: str = ""
    forwarded_path: str = ""
    aliases: tuple = ()
    equivalent_group: str = ""
    model_family: str = ""

    def __post_init__(self) -> None:
        if not self.upstream_model_id:
            object.__setattr__(self, "upstream_model_id", self.model_id)

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "ModelSpec":
        caps_raw = raw.get("capabilities")
        caps = caps_raw if isinstance(caps_raw, ModelCapabilities) else ModelCapabilities.from_dict(caps_raw)
        aliases = raw.get("aliases", ())
        if isinstance(aliases, str):
            aliases = (aliases,)
        return cls(
            model_id=raw["model_id"],
            provider=raw["provider"],
            account=raw["account"],
            upstream_model_id=raw.get("upstream_model_id", ""),
            capabilities=caps,
            credential_id=raw.get("credential_id", ""),
            environment=raw.get("environment", ""),
            upstream_root=raw.get("upstream_root", ""),
            forwarded_path=raw.get("forwarded_path", ""),
            aliases=tuple(aliases),
            equivalent_group=raw.get("equivalent_group", ""),
            model_family=raw.get("model_family", ""),
        )

    def as_dict(self) -> dict:
        return {
            "model_id": self.model_id,
            "provider": self.provider,
            "account": self.account,
            "upstream_model_id": self.upstream_model_id,
            "capabilities": self.capabilities.as_dict(),
            "credential_id": self.credential_id,
            "environment": self.environment,
            "aliases": list(self.aliases),
            "equivalent_group": self.equivalent_group,
            "model_family": self.model_family,
        }


class ModelRegistry:
    """Holds ModelSpecs keyed by model id; reports a catalog.

    Lookups of unknown models raise :class:`UnknownModelError` — never a
    silent default.
    """

    def __init__(self, specs: Iterable[ModelSpec | Mapping] = ()) -> None:
        self._specs: Dict[str, ModelSpec] = {}
        for spec in specs:
            if isinstance(spec, Mapping):
                spec = ModelSpec.from_dict(spec)
            self.register(spec)

    # -- mutation (at construction / reload time) --------------------------

    def register(self, spec: ModelSpec) -> None:
        if not isinstance(spec, ModelSpec):
            raise ModelRegistryError(
                f"register expects a ModelSpec, got {type(spec).__name__}"
            )
        if spec.model_id in self._specs:
            raise ModelRegistryError(f"duplicate model id: {spec.model_id!r}")
        self._specs[spec.model_id] = spec

    # -- lookups -----------------------------------------------------------

    def has(self, model_id: str) -> bool:
        return model_id in self._specs

    def get(self, model_id: str) -> ModelSpec:
        try:
            return self._specs[model_id]
        except KeyError:
            raise UnknownModelError(f"unknown model: {model_id!r}") from None

    def get_or_none(self, model_id: str) -> Optional[ModelSpec]:
        return self._specs.get(model_id)

    def all_ids(self) -> Tuple[str, ...]:
        return tuple(self._specs)

    def for_provider_account(self, provider: str, account: str) -> List[ModelSpec]:
        return [
            spec
            for spec in self._specs.values()
            if spec.provider == provider and spec.account == account
        ]

    def catalog(self) -> List[dict]:
        """Deterministic, sorted catalog for diagnostics/admin surfaces."""
        return [self._specs[key].as_dict() for key in sorted(self._specs)]

    def alias_table(self) -> AliasTable:
        """Build the AliasTable implied by each spec's alias membership."""
        grouped: Dict[str, List[str]] = {}
        for key in self._specs:
            for alias in self._specs[key].aliases:
                grouped.setdefault(alias, []).append(key)
        return AliasTable.build(grouped)

    def find_equivalents(self, spec: ModelSpec) -> List[str]:
        """Model ids in the same equivalent_group / model_family as ``spec``."""
        group = spec.equivalent_group or spec.model_family
        if not group:
            return []
        return sorted(
            other.model_id
            for other in self._specs.values()
            if other.model_id != spec.model_id
            and (other.equivalent_group or other.model_family) == group
        )

    def __contains__(self, model_id: object) -> bool:
        return isinstance(model_id, str) and model_id in self._specs

    def __len__(self) -> int:
        return len(self._specs)
