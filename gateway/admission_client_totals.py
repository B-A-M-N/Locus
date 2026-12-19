"""Bounded, loss-reconciled historical request totals by client."""
from __future__ import annotations

from collections import OrderedDict
from types import MappingProxyType
from typing import Any, Iterable, Mapping, Tuple


class AdmissionClientTotals:
    """Own client request history, aggregate folding, and rollback checkpoints."""

    def __init__(self, lock: Any, max_clients: int, aggregate_key: str) -> None:
        self._lock = lock
        self._max_clients = max(1, int(max_clients))
        self._aggregate_key = str(aggregate_key)
        self._totals: OrderedDict[str, int] = OrderedDict()

    def record(self, client: str) -> None:
        """Record one request and fold the oldest named client on overflow."""
        key = str(client)
        with self._lock:
            if key not in self._totals and len(self._totals) >= self._max_clients:
                victim = next(
                    (candidate for candidate in self._totals
                     if candidate != self._aggregate_key),
                    None,
                )
                if victim is not None:
                    self._totals[self._aggregate_key] = (
                        self._totals.get(self._aggregate_key, 0)
                        + self._totals.pop(victim)
                    )
            self._totals[key] = self._totals.get(key, 0) + 1

    def checkpoint(self) -> Tuple[Tuple[str, int], ...]:
        """Capture ordered history for atomic admission rollback."""
        with self._lock:
            return tuple(self._totals.items())

    def restore(self, checkpoint: Iterable[Tuple[str, int]]) -> None:
        """Restore the exact prior ordered history after failed admission."""
        with self._lock:
            self._totals.clear()
            self._totals.update(checkpoint)

    def snapshot(self) -> Mapping[str, int]:
        """Return an immutable snapshot for compatibility and status readers."""
        with self._lock:
            return MappingProxyType(dict(self._totals))
