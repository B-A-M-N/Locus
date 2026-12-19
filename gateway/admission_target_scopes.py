"""Authoritative bounded target membership for admission capacity scopes."""
from __future__ import annotations

import threading
from types import MappingProxyType
from typing import Any, Dict, Iterable, Mapping


class AdmissionTargetScopes:
    """Own configured target membership and ineligible-scope markers.

    The controller injects its existing reentrant lock so registry publication
    remains atomic with capacity overrides, pauses, and failure evidence.
    Callers receive immutable snapshots and cannot mutate authoritative state.
    """

    def __init__(self, lock: Any) -> None:
        self._lock = lock
        self._targets: Dict[str, frozenset[str]] = {}
        self._ineligible: frozenset[str] = frozenset()

    def replace(self, targets: Mapping[str, Iterable[str]],
                ineligible: Iterable[str] = ()) -> None:
        with self._lock:
            self._targets = {
                str(scope): frozenset(str(target) for target in members)
                for scope, members in targets.items()
            }
            self._ineligible = frozenset(str(scope) for scope in ineligible)

    def targets_for(self, scope: str) -> frozenset[str]:
        with self._lock:
            return self._targets.get(scope, frozenset())

    def snapshot(self) -> Mapping[str, frozenset[str]]:
        with self._lock:
            return MappingProxyType(dict(self._targets))

    def ineligible(self, scope: str) -> bool:
        with self._lock:
            return scope in self._ineligible

    def has_unique_owner(self, scope: str, target_key: str) -> bool:
        with self._lock:
            targets = self._targets.get(scope, ())
            return (scope not in self._ineligible and len(targets) == 1
                    and target_key in targets)

    def is_shared(self, scope: str) -> bool:
        with self._lock:
            return (scope in self._ineligible
                    or len(self._targets.get(scope, ())) > 1)

    def valid_targets(self) -> frozenset[str]:
        with self._lock:
            return frozenset(
                target for targets in self._targets.values() for target in targets
            )
