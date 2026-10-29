"""Versioned, provider-specific price tables.

Design invariants:

1. Pricing is per ``(provider, model)`` with input / output / cached-input /
   cache-write rates. Rates are exact :class:`decimal.Decimal` values; money
   arithmetic never goes through float.

2. "An unrecognized model must not silently inherit an unrelated price":
   ``lookup`` on an unknown ``(provider, model)`` returns an explicit
   :class:`NoPrice` result. There is no default rate, no wildcard fallback,
   no provider-level default. The caller observes a typed result with
   ``priced=False`` and can act on it (deny, flag, or record unpriced).

3. Versioning: a table is immutable. A pricing update produces a NEW
   :class:`PriceTable` (new version string) via :meth:`PriceTable.updated`.
   Observations and ledger entries record which version priced them, so
   historical spend stays reproducible.
"""
from __future__ import annotations

import threading
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Dict, Mapping, Optional, Tuple

__all__ = ["PriceVersion", "ModelPrice", "PriceTable", "NoPrice"]


@dataclass(frozen=True)
class ModelPrice:
    """Exact per-token rates (USD per token, as Decimal) for one model."""

    input_rate: Decimal
    output_rate: Decimal
    cached_input_rate: Decimal = Decimal("0")
    cache_write_rate: Decimal = Decimal("0")
    #: ``cached_input_rate`` applies to cache READS (tokens served from cache);
    #: ``cache_write_rate`` applies to tokens written into the provider cache.

    def __post_init__(self) -> None:
        for name in (
            "input_rate",
            "output_rate",
            "cached_input_rate",
            "cache_write_rate",
        ):
            value = getattr(self, name)
            if not isinstance(value, Decimal):
                raise TypeError(f"{name} must be Decimal, got {type(value)!r}")


@dataclass(frozen=True)
class PriceVersion:
    """Identity of one immutable pricing revision."""

    provider: str
    version: str


@dataclass(frozen=True)
class NoPrice:
    """Explicit no-price outcome for an unrecognized (provider, model).

    The caller receives this instead of another model's rate. ``priced`` is
    False; nothing about any other model is leaked.
    """

    priced: bool = False
    provider: str = ""
    model: str = ""
    reason: str = "unrecognized model: no price exists for this (provider, model)"


@dataclass(frozen=True)
class _Priced:
    """Successful lookup: the price plus the table version that supplied it."""

    priced: bool = True
    price: ModelPrice = field(default_factory=lambda: ModelPrice(
        input_rate=Decimal("0"), output_rate=Decimal("0")
    ))
    version: str = ""


#: Lookup result union. Callers branch on ``result.priced`` (True -> ``_Priced``
#: with a version, False -> :class:`NoPrice`). Exposed via ``PriceTable.lookup``.
LookupResult = object  # type: Tuple[_Priced, NoPrice] documented union


class PriceTable:
    """Immutable, versioned pricing for one provider.

    Thread-safe: reads require no lock (dict never mutated after publish);
    :meth:`updated` returns a NEW table rather than mutating this one.
    """

    def __init__(
        self,
        provider: str,
        version: str,
        rates: Mapping[str, ModelPrice],
        currency: str = "USD",
    ) -> None:
        if not provider:
            raise ValueError("provider is required")
        if not version:
            raise ValueError("version is required")
        for model, price in rates.items():
            if not isinstance(price, ModelPrice):
                raise TypeError(
                    f"rates[{model!r}] must be a ModelPrice, got {type(price)!r}"
                )
        self._provider = provider
        self._version = version
        self._rates: Dict[str, ModelPrice] = dict(rates)
        self._currency = currency

    @property
    def provider(self) -> str:
        return self._provider

    @property
    def version(self) -> str:
        return self._version

    @property
    def currency(self) -> str:
        return self._currency

    def lookup(self, model: str) -> object:
        """Explicit lookup: :class:`_Priced` or :class:`NoPrice`.

        An unknown model NEVER falls back to another model's rate.
        """
        price = self._rates.get(model)
        if price is None:
            return NoPrice(provider=self._provider, model=model)
        return _Priced(price=price, version=self._version)

    def updated(
        self,
        new_version: str,
        set_rates: Optional[Mapping[str, ModelPrice]] = None,
        remove_rates: Optional[Tuple[str, ...]] = None,
    ) -> "PriceTable":
        """Produce a NEW versioned table; this table is unchanged."""
        rates = dict(self._rates)
        if set_rates:
            rates.update(set_rates)
        if remove_rates:
            for model in remove_rates:
                rates.pop(model, None)
        return PriceTable(
            provider=self._provider,
            version=new_version,
            rates=rates,
            currency=self._currency,
        )


def compute_cost(
    price: ModelPrice,
    *,
    input_tokens: int = 0,
    output_tokens: int = 0,
    cache_read_tokens: int = 0,
    cache_write_tokens: int = 0,
) -> Decimal:
    """Exact Decimal cost for one observation. No float anywhere."""
    total = (
        Decimal(input_tokens) * price.input_rate
        + Decimal(output_tokens) * price.output_rate
        + Decimal(cache_read_tokens) * price.cached_input_rate
        + Decimal(cache_write_tokens) * price.cache_write_rate
    )
    return total


def observation_cost(
    observation,  # gateway.accounting.usage.UsageObservation
    table: PriceTable,
) -> Optional[Decimal]:
    """Cost an observation using the table's CURRENT version, or ``None``.

    An unrecognized model yields ``None`` — never another model's rate.
    Prefer :class:`gateway.accounting.ledger.SpendLedger.record`, which also
    pins the price version used.
    """
    result = table.lookup(observation.model)
    if not getattr(result, "priced", False):
        return None
    assert isinstance(result, _Priced)

    def _val(tc) -> int:
        return tc.value if tc is not None else 0

    cached_read = _val(observation.cache_read_tokens)
    if cached_read == 0:
        cached_read = _val(observation.cached_input_tokens)
    return compute_cost(
        result.price,
        input_tokens=_val(observation.input_tokens),
        output_tokens=_val(observation.output_tokens),
        cache_read_tokens=cached_read,
        cache_write_tokens=_val(observation.cache_write_tokens),
    )


class _LockPlaceholder:  # pragma: no cover - documents that tables are immutable
    """Tables are immutable, so no lock is required; kept for symmetry."""

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


_THREADING_NOTE = threading  # noqa: F841  (stdlib-only module reference)
