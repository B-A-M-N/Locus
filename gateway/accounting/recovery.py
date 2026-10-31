"""Fail-closed accounting recovery and generation-state handoff."""
from __future__ import annotations

from decimal import Decimal
from typing import Any, Dict, List, Optional

from gateway.accounting.budgets import BudgetDecision, BudgetPeriod, BudgetScope


class AccountingRecoveryMixin:
    def _refuse_if_degraded(
        self, *,
        client_identity: Optional[str] = None,
        provider: Optional[str] = None,
        account: Optional[str] = None,
        model: str = "",
    ) -> None:
        """Refuse new billable exposure while degraded (fail-closed)."""
        with self._recovery_lock:
            if not self._degraded:
                return
            latest = dict(self._degraded[-1])
        from gateway.accounting.budgets import AccountingDegradedError
        raise AccountingDegradedError(
            BudgetDecision(
                allowed=False,
                scope=BudgetScope.GLOBAL,
                period=BudgetPeriod.DAILY,
                limit=Decimal("0"),
                spend_so_far=Decimal("0"),
                projected_spend=Decimal("0"),
                client_identity=client_identity,
                provider=provider,
                reason=(
                    "accounting degraded: settlement persistence failed "
                    "during %(phase)s for attempt %(attempt_id)s "
                    "(%(error)s); new billable dispatches are refused "
                    "until recover() finishes the interrupted "
                    "settlements" % {
                        "phase": latest.get("phase"),
                        "attempt_id": latest.get("attempt_id"),
                        "error": latest.get("error"),
                    }
                ),
            )
        )

    def recover(self) -> List[Dict[str, Any]]:
        """Finish interrupted settlements; clear degradation when clean.

        Replays every (:meth:`settle`-interrupted) reservation/outcome
        pair. Each phase is idempotent -- liability retention dedupes by
        (reservation, attempt), the dispatch note only fills NULL
        columns, and the uncertain flip is monotonic -- so a partially
        persisted settlement completes without duplicating charges.

        Thread-safe: concurrent recoveries are serialized on
        ``_recovery_serial`` (held across drain, replay, AND merge),
        so a second recovery can never observe an empty pending list
        and clear the degraded fence while the first is still
        replaying ledger I/O. The pending list is drained atomically,
        replays run outside ``_recovery_lock`` (ledger I/O must never
        block new dispatches), and the results MERGE with failures
        that arrived mid-recovery -- never overwrite them. Degraded
        entries clear only for reservations THIS recovery replayed
        successfully -- never on the mere emptiness of the pending
        list. Returns the failure records still outstanding (empty
        when the service is clean again).
        """
        with self._recovery_serial:
            with self._recovery_lock:
                # In-place drain (never rebind): a next-generation
                # service sharing this state must see the same list
                # object.
                batch = list(self._pending_settles)
                del self._pending_settles[:]
            remaining: List[Dict[str, Any]] = []
            replayed_ok: set = set()
            for record in batch:
                reservation = record["reservation"]
                outcome = record["outcome"]
                try:
                    self._settle_retained(reservation, outcome)
                except Exception:
                    remaining.append(record)
                    continue
                replayed_ok.add(reservation.reservation_id)
                reservation.release()
            with self._recovery_lock:
                # Merge, never overwrite: failures that arrived while
                # this recovery replayed ledger I/O join the
                # still-failing ones. Dedupe by reservation (latest
                # outcome wins); the lists are updated in place so a
                # generation sharing this state (see
                # share_recovery_state_with) sees the same objects.
                # A degraded entry clears only when its reservation
                # was replayed clean by THIS recovery -- an empty
                # pending list alone never clears the fence.
                merged: Dict[str, Dict[str, Any]] = {}
                for record in list(remaining) + list(
                        self._pending_settles):
                    merged[record["reservation"].reservation_id] = record
                self._pending_settles[:] = list(merged.values())
                pending_ids = set(merged)
                self._degraded[:] = [
                    failure for failure in self._degraded
                    if failure.get("reservation_id") in pending_ids
                    or failure.get("reservation_id") not in replayed_ok
                ]
                outstanding = [
                    {
                        "phase": failure.get("phase"),
                        "attempt_id": failure.get("attempt_id"),
                        "error": failure.get("error"),
                    }
                    for failure in self._degraded
                ]
        return outstanding

    def share_recovery_state_with(self, previous: Any) -> bool:
        """Adopt a previous generation's unresolved recovery state.

        When the new service keeps the SAME ledger object (same books),
        the previous service's degraded/pending lists become this
        service's -- both generations then refuse, recover, and merge
        through one shared boundary, so a reload can neither silently
        clear degraded admission nor drop an interrupted settlement.
        The lists are adopted by reference (never copied or rebound).
        A different ledger means different books: returns False and
        shares nothing. Idempotent.
        """
        if previous is None or previous is self:
            return False
        if getattr(previous, "ledger", None) is not self._ledger:
            return False
        prev_lock = getattr(previous, "_recovery_lock", None)
        prev_pending = getattr(previous, "_pending_settles", None)
        prev_degraded = getattr(previous, "_degraded", None)
        prev_serial = getattr(previous, "_recovery_serial", None)
        if (prev_lock is None or not isinstance(prev_pending, list)
                or not isinstance(prev_degraded, list)
                or prev_serial is None):
            return False
        with prev_lock:
            if (prev_pending is self._pending_settles
                    and prev_degraded is self._degraded):
                self._recovery_serial = prev_serial
                return True
            # Own state is brand-new at build time, but merge for
            # safety rather than assuming it.
            for record in list(self._pending_settles):
                prev_pending.append(record)
            for failure in list(self._degraded):
                prev_degraded.append(failure)
            self._pending_settles = prev_pending
            self._degraded = prev_degraded
            self._recovery_lock = prev_lock
            self._recovery_serial = prev_serial
        return True

    def reconcile_unsettled(self) -> List[str]:
        """Mark dispatched-but-unsettled attempts UNCERTAIN; return them.

        Run at startup/recovery. Ledgers without lifecycle tracking
        report nothing unsettled.
        """
        reconcile = getattr(self._ledger, "reconcile_unsettled", None)
        if callable(reconcile):
            return list(reconcile())
        return []

