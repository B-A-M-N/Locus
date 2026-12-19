"""Target-scoped cooldown state used by admission policy."""
from __future__ import annotations

from types import MappingProxyType
from typing import Any, Iterable, Mapping


class AdmissionTargetPauses:
    """Own target cooldown timestamps and their operator-facing reasons.

    The controller injects its existing reentrant admission lock so target
    cooldown transitions remain serialized with model pauses and scope state.
    """

    def __init__(self, lock: Any) -> None:
        self._lock = lock
        self._until: dict[str, float] = {}
        self._reason: dict[str, str] = {}

    def pause(self, target_key: str, not_before: float, reason: str) -> float:
        """Extend the cooldown and record the latest policy reason."""
        with self._lock:
            value = max(self._until.get(target_key, 0.0), float(not_before))
            self._until[target_key] = value
            self._reason[target_key] = str(reason)
            return value

    def clear(self, target_key: str) -> None:
        with self._lock:
            self._until.pop(target_key, None)
            self._reason.pop(target_key, None)

    def until(self, target_key: str) -> float:
        with self._lock:
            return self._until.get(target_key, 0.0)

    def reason(self, target_key: str, default: str = "") -> str:
        with self._lock:
            return self._reason.get(target_key, default)

    def all_paused(self, targets: Iterable[str], now: float) -> bool:
        with self._lock:
            members = tuple(targets)
            return bool(members) and all(
                self._until.get(target, 0.0) > now for target in members
            )

    def retain(self, valid_targets: Iterable[str]) -> None:
        valid = frozenset(valid_targets)
        with self._lock:
            self._until = {
                target: value for target, value in self._until.items()
                if target in valid
            }
            self._reason = {
                target: value for target, value in self._reason.items()
                if target in valid
            }

    def snapshot(self) -> Mapping[str, float]:
        with self._lock:
            return MappingProxyType(dict(self._until))

    def reason_snapshot(self) -> Mapping[str, str]:
        with self._lock:
            return MappingProxyType(dict(self._reason))
