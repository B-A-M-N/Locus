"""Deterministic alias resolution (Phase 3b: model registry).

An alias maps a stable logical name to an ORDERED list of candidate targets.
Resolution is deterministic: the first candidate that still exists in the
registry wins, in declared order. An alias that resolves to nothing raises a
typed error — never a silent fall-through to another model.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Iterable, List, Sequence, Tuple

__all__ = [
    "AliasError",
    "AliasValidationError",
    "AliasResolutionError",
    "AliasTable",
    "DEFAULT_ALIAS",
]

DEFAULT_ALIAS = "default"

_ALIAS_MAX_LENGTH = 128
_ALIAS_FORBIDDEN = re.compile(r"[\x00-\x1f\x7f]")


class AliasError(Exception):
    """Base class for alias-table failures."""


class AliasValidationError(AliasError):
    """An alias name violates the naming rules."""


class AliasResolutionError(AliasError):
    """An alias exists but resolves to no known model target."""


def _validate_alias_name(name: str) -> str:
    if not isinstance(name, str):
        raise AliasValidationError(
            f"alias name must be a string, got {type(name).__name__}"
        )
    if not name.strip() or name != name.strip():
        raise AliasValidationError(f"alias name is empty or has edge whitespace: {name!r}")
    if any(ch.isspace() for ch in name):
        raise AliasValidationError(f"alias name must not contain whitespace: {name!r}")
    if _ALIAS_FORBIDDEN.search(name):
        raise AliasValidationError(f"alias name must not contain control characters: {name!r}")
    if len(name) > _ALIAS_MAX_LENGTH:
        raise AliasValidationError(
            f"alias name exceeds {_ALIAS_MAX_LENGTH} characters: {name[:32]!r}..."
        )
    return name


@dataclass(frozen=True)
class AliasTable:
    """Immutable alias -> ordered candidate-target mapping.

    Candidates are model ids (or registry keys). The table validates names at
    construction and preserves declaration order so resolution is
    deterministic.
    """

    mappings: Tuple[Tuple[str, Tuple[str, ...]], ...] = ()

    def __post_init__(self) -> None:
        seen = set()
        for name, candidates in self.mappings:
            _validate_alias_name(name)
            if name in seen:
                raise AliasValidationError(f"duplicate alias name: {name!r}")
            seen.add(name)
            if not candidates:
                raise AliasValidationError(f"alias {name!r} has no candidate targets")

    # -- construction -----------------------------------------------------

    @classmethod
    def build(cls, mapping) -> "AliasTable":
        """Build from a plain dict or iterable of (alias, candidates) pairs."""
        items: List[Tuple[str, Tuple[str, ...]]] = []
        if hasattr(mapping, "items"):
            iterator: Iterable = mapping.items()
        else:
            iterator = mapping
        for name, candidates in iterator:
            if isinstance(candidates, str):
                candidates = (candidates,)
            items.append((_validate_alias_name(name), tuple(candidates)))
        return cls(tuple(items))

    # -- lookups ----------------------------------------------------------

    def candidates(self, alias: str) -> Tuple[str, ...]:
        """Ordered candidates for an alias; raises on unknown alias."""
        _validate_alias_name(alias)
        for name, candidates in self.mappings:
            if name == alias:
                return candidates
        raise AliasResolutionError(f"unknown alias: {alias!r}")

    def has(self, alias: str) -> bool:
        if not isinstance(alias, str) or not alias:
            return False
        return any(name == alias for name, _ in self.mappings)

    def aliases(self) -> Tuple[str, ...]:
        return tuple(name for name, _ in self.mappings)

    def as_dict(self) -> dict:
        return {name: list(candidates) for name, candidates in self.mappings}

    def resolve(self, alias: str, is_known) -> str:
        """Resolve an alias to the first candidate known by ``is_known``.

        Deterministic: candidate order decides. Raises
        :class:`AliasResolutionError` when no candidate is known.
        """
        candidates = self.candidates(alias)
        for candidate in candidates:
            if is_known(candidate):
                return candidate
        raise AliasResolutionError(
            f"alias {alias!r} resolves to no known target "
            f"(candidates: {list(candidates)})"
        )
