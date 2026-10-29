"""Append-only spend ledger.

Retains, per provider attempt: the normalized observation, the computed cost
(exact Decimal), the price-table version that priced it, and the identity
references (client, provider, account, model, route, credential ID + VERSION,
attempt number, wasted-attempt flag).

Security invariant: a credential VALUE is never stored. Only
``credential_id`` and ``credential_version`` identity strings are recorded.

Thread-safety: the gateway is threaded, so all mutations and aggregations run
under one re-entrant lock.
"""
from __future__ import annotations

import json
import threading
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal
from typing import List, Mapping, Optional

__all__ = ["SpendEntry", "SpendQuery", "SpendLedger"]


@dataclass(frozen=True)
class SpendEntry:
    """One priced observation in the ledger."""

    observation: object            # gateway.accounting.usage.UsageObservation
    cost: Optional[Decimal]        # None when the model had no price
    priced: bool
    price_version: str             # "" when unpriced
    provider: str
    account: str
    model: str
    route_id: str
    client_identity: str
    credential_id: str             # identity only — never a credential value
    credential_version: str
    attempt: int
    wasted: bool
    recorded_at: datetime

    def to_json(self) -> str:
        """Serialized form. Must contain identity references only."""
        return json.dumps(
            {
                "provider": self.provider,
                "account": self.account,
                "model": self.model,
                "route_id": self.route_id,
                "client_identity": self.client_identity,
                "credential_id": self.credential_id,
                "credential_version": self.credential_version,
                "attempt": self.attempt,
                "wasted": self.wasted,
                "cost": None if self.cost is None else str(self.cost),
                "priced": self.priced,
                "price_version": self.price_version,
                "recorded_at": self.recorded_at.isoformat(),
            },
            sort_keys=True,
        )


@dataclass(frozen=True)
class SpendQuery:
    """Filters for aggregation. Any field left None is not filtered on."""

    client_identity: Optional[str] = None
    provider: Optional[str] = None
    account: Optional[str] = None
    route_id: Optional[str] = None
    model: Optional[str] = None
    credential_id: Optional[str] = None
    exclude_wasted: bool = False


class SpendLedger:
    """Thread-safe, append-only spend ledger."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._entries: List[SpendEntry] = []

    # -- writes -------------------------------------------------------------

    def record(self, entry: SpendEntry) -> SpendEntry:
        """Append one priced entry. Returns the entry for chaining."""
        with self._lock:
            self._entries.append(entry)
        return entry

    def record_observation(
        self,
        observation,  # UsageObservation
        cost: Optional[Decimal],
        price_version: str,
    ) -> SpendEntry:
        """Append an observation together with its cost and price version."""
        entry = SpendEntry(
            observation=observation,
            cost=cost,
            priced=cost is not None,
            price_version=price_version,
            provider=observation.provider,
            account=observation.account,
            model=observation.model,
            route_id=observation.route_id,
            client_identity=observation.client_identity,
            credential_id=observation.credential_id,
            credential_version=observation.credential_version,
            attempt=observation.attempt,
            wasted=observation.wasted,
            recorded_at=observation.timestamp,
        )
        return self.record(entry)

    # -- reads --------------------------------------------------------------

    def entries(self, query: Optional[SpendQuery] = None) -> List[SpendEntry]:
        """Snapshot of matching entries (new list, caller-owned)."""
        query = query or SpendQuery()
        with self._lock:
            snapshot = list(self._entries)
        out = []
        for e in snapshot:
            if query.client_identity is not None and e.client_identity != query.client_identity:
                continue
            if query.provider is not None and e.provider != query.provider:
                continue
            if query.account is not None and e.account != query.account:
                continue
            if query.route_id is not None and e.route_id != query.route_id:
                continue
            if query.model is not None and e.model != query.model:
                continue
            if query.credential_id is not None and e.credential_id != query.credential_id:
                continue
            if query.exclude_wasted and e.wasted:
                continue
            out.append(e)
        return out

    def sum_spend(
        self,
        query: Optional[SpendQuery] = None,
        *,
        start: Optional[datetime] = None,
        end: Optional[datetime] = None,
    ) -> Decimal:
        """Exact Decimal sum of priced, non-None costs over the filters/period.

        Unpriced entries (cost is None) contribute nothing and are skipped.
        """
        total = Decimal("0")
        for e in self.entries(query):
            if e.cost is None:
                continue
            ts = e.recorded_at
            if ts.tzinfo is None:
                ts = ts.replace(tzinfo=timezone.utc)
            if start is not None and ts < start:
                continue
            if end is not None and ts >= end:
                continue
            total += e.cost
        return total

    def sum_spend_including_wasted(
        self, query: Optional[SpendQuery] = None, **period
    ) -> Decimal:
        """Same as sum_spend (wasted attempts are included by default — a
        wasted retry still consumed provider allowance)."""
        return self.sum_spend(query, **period)

    def __len__(self) -> int:
        with self._lock:
            return len(self._entries)
