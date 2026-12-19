"""Spend ledger value objects, row codecs, and idempotency helpers."""
from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Optional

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
    attempt_id: str = ""  # physical attempt name; "" means unattributed
    logical_id: str = ""  # logical request id; "" means unattributed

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
                "attempt_id": self.attempt_id,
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
    is_batch: Optional[bool] = None


def _parse_stored_ts(text: str) -> datetime:
    """Parse an ISO-8601 stored timestamp. Naive values read as UTC."""
    parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed


def _store_ts(value: datetime) -> str:
    """Render a datetime as ISO-8601 UTC text for storage."""
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    else:
        value = value.astimezone(timezone.utc)
    return value.isoformat()


class IdempotencyConflictError(Exception):
    """A reused attempt ID carries different accounting content.

    Raised by ``record_idempotent`` when ``attempt_id`` is already stored
    but the incoming entry disagrees on canonical identity (provider,
    account, model, route, client, attempt, wasted) or monetary fields
    (cost, priced flag, price version, usage detail). The existing stored
    entry is returned as ``existing`` and the rejected one as
    ``incoming``; nothing is overwritten. Callers must audit-log the
    conflict -- it signals either a caller bug (ID reuse) or two
    processes racing the same physical attempt with different data.
    """

    def __init__(self, attempt_id: str, existing, incoming) -> None:
        super().__init__(
            "idempotent attempt %r conflicts with stored record "
            "(provider/account/model/amount differ); refusing to "
            "overwrite" % (attempt_id,))
        self.attempt_id = attempt_id
        self.existing = existing
        self.incoming = incoming


def _reject_negative_cost(entry: Any) -> None:
    """Fail closed on a negative (or non-finite) ledger cost.

    All production costs come from :func:`compute_cost` over validated
    non-negative rates and counts, so a negative cost here is caller
    corruption — persisting it would silently erase a real liability.
    ``None`` (unpriced) is honest absence and stays allowed.
    """
    cost = getattr(entry, "cost", None)
    if cost is None:
        return
    if isinstance(cost, bool):
        raise ValueError(
            "ledger cost must be a non-negative Decimal, got %r" % (cost,))
    try:
        negative = bool(cost < 0)
    except Exception as exc:
        raise ValueError(
            "ledger cost must be a non-negative Decimal, got %r" % (cost,)
        ) from exc
    if negative:
        raise ValueError(
            "ledger cost must be non-negative, got %r" % (cost,))
    if isinstance(cost, Decimal) and not cost.is_finite():
        raise ValueError(
            "ledger cost must be finite, got %r" % (cost,))


def _audit_conflict(audit_log: Any, attempt_id: str,
                    existing, incoming) -> None:
    """Record an idempotency conflict on the audit sink, if any.

    Never raises: auditing is best-effort diagnostics, and a broken
    sink must not mask or transform the conflict itself. Only canonical
    accounting identities are logged -- no usage detail, no secrets.
    """
    if audit_log is None:
        return
    try:
        audit_log.record(
            "accounting.idempotency_conflict",
            actor="spend-ledger",
            target=attempt_id,
            detail={
                "existing": {
                    "provider": existing.provider,
                    "account": existing.account,
                    "model": existing.model,
                    "cost": (None if existing.cost is None
                             else str(existing.cost)),
                    "priced": bool(existing.priced),
                },
                "incoming": {
                    "provider": incoming.provider,
                    "account": incoming.account,
                    "model": incoming.model,
                    "cost": (None if incoming.cost is None
                             else str(incoming.cost)),
                    "priced": bool(incoming.priced),
                },
            },
        )
    except Exception:
        pass


def _canonical_key(entry: SpendEntry) -> tuple:
    """Identity + monetary content compared for idempotent conflicts."""
    from gateway.accounting.usage import encode_usage_detail

    return (
        entry.provider,
        entry.account,
        entry.model,
        entry.route_id,
        entry.client_identity,
        entry.credential_id,
        entry.credential_version,
        int(entry.attempt),
        bool(entry.wasted),
        None if entry.cost is None else str(entry.cost),
        bool(entry.priced),
        entry.price_version,
        encode_usage_detail(entry.observation),
        entry.logical_id or "",
    )


def _identity_observation(
    provider: str,
    account: str,
    model: str,
    route_id: str,
    client_identity: str,
    credential_id: str,
    credential_version: str,
    attempt: int,
    wasted: bool,
    timestamp: datetime,
    usage_detail: Optional[str] = None,
):
    """Rebuild an observation, restoring token detail when available.

    Rows written with a ``usage_detail`` payload restore every canonical
    token count with its provenance; older rows (NULL detail) fall back
    to the identity-only shape. ``raw_usage`` is never restored: it is
    never written to storage, so prompt content and credential values
    cannot leak back out of the ledger.
    """
    from gateway.accounting.usage import UsageObservation, decode_usage_detail

    token_fields: dict = {}
    if usage_detail:
        try:
            token_fields = decode_usage_detail(usage_detail)
        except ValueError:
            token_fields = {}
    return UsageObservation(
        provider=provider,
        account=account,
        model=model,
        route_id=route_id,
        client_identity=client_identity,
        credential_id=credential_id,
        credential_version=credential_version,
        attempt=attempt,
        wasted=wasted,
        timestamp=timestamp,
        raw_usage={},
        **token_fields,
    )


def _row_to_entry(row) -> SpendEntry:
    """Convert a storage row tuple back into a :class:`SpendEntry`."""
    (
        attempt_id,
        provider,
        account,
        model,
        route_id,
        client_identity,
        credential_id,
        credential_version,
        attempt,
        wasted,
        cost_text,
        priced,
        price_version,
        recorded_at_text,
        usage_detail,
        logical_id,
    ) = row
    recorded_at = _parse_stored_ts(recorded_at_text)
    cost = None if cost_text is None else Decimal(cost_text)
    return SpendEntry(
        observation=_identity_observation(
            provider,
            account,
            model,
            route_id,
            client_identity,
            credential_id,
            credential_version,
            int(attempt),
            bool(wasted),
            recorded_at,
            usage_detail,
        ),
        cost=cost,
        priced=bool(priced),
        price_version=price_version,
        provider=provider,
        account=account,
        model=model,
        route_id=route_id,
        client_identity=client_identity,
        credential_id=credential_id,
        credential_version=credential_version,
        attempt=int(attempt),
        wasted=bool(wasted),
        recorded_at=recorded_at,
        attempt_id=attempt_id if attempt_id else "",
        logical_id=logical_id if logical_id else "",
    )
