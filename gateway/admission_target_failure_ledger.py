"""Bounded per-target failure evidence for shared admission scopes."""
from __future__ import annotations

from collections import defaultdict
from typing import Any, Dict, Mapping, Optional, Set


class AdmissionTargetFailureLedger:
    """Track recent target failures without owning scope membership.

    The controller supplies authoritative scope membership, the time source,
    and the active failure window. The existing controller lock is injected
    so reconciliation, failure recording, and success clearing remain
    serialized with related admission state transitions.
    """

    def __init__(self, lock: Any) -> None:
        self._lock = lock
        self._failures: Dict[str, Dict[str, float]] = defaultdict(dict)

    def retain_registered_targets(
            self, scope_targets: Mapping[str, Set[str]]) -> None:
        """Discard failure evidence for scopes or targets no longer registered."""
        with self._lock:
            self._failures = defaultdict(
                dict,
                {
                    scope: {
                        target: timestamp
                        for target, timestamp in failures.items()
                        if target in scope_targets[scope]
                    }
                    for scope, failures in self._failures.items()
                    if scope in scope_targets
                },
            )

    def clear(self, scope: str, target_key: str) -> None:
        """Clear one target's failure evidence after a successful request."""
        with self._lock:
            failures = self._failures.get(scope)
            if failures is not None:
                failures.pop(target_key, None)

    def record_and_check(self, scope: str, target_key: Optional[str],
                         eligible_targets: Set[str], now: float,
                         window: float) -> bool:
        """Return whether every registered target recently failed.

        Failures for targets outside the current authoritative membership are
        ignored. The failure-window boundary is inclusive, matching the
        controller's prior policy.
        """
        if not eligible_targets or len(eligible_targets) <= 1:
            return True
        with self._lock:
            failures = self._failures[scope]
            if target_key and target_key in eligible_targets:
                failures[target_key] = now
            active = {
                target
                for target, timestamp in list(failures.items())
                if now - timestamp <= window and target in eligible_targets
            }
            self._failures[scope] = {
                target: timestamp
                for target, timestamp in failures.items()
                if target in active
            }
            return eligible_targets.issubset(active)
