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


def lookup_result(table: PriceTable, observation) -> object:
    """Provider-aware price lookup for one observation.

    A composite catalog resolves the observation's own validated provider
    instead of failing closed as ambiguous; anything else (including an
    unpriced provider/model) yields :class:`NoPrice` with no cross-provider
    fallback.
    """
    provider_lookup = getattr(table, "lookup_for_provider", None)
    if callable(provider_lookup) and getattr(
            observation, "provider", ""):
        return provider_lookup(observation.provider, observation.model)
    return table.lookup(observation.model)


def _valid_count(tc) -> Optional[int]:
    """A token number usable for money math, or ``None``.

    REPORTED and ESTIMATED values both quantify spend; only ABSENT
    (``None``) and INVALID (non-int, bool, negative) do not. An
    invalid count poisons the whole observation -- corrupt usage is
    unknown spend, never negative spend or a silent zero.
    """
    if tc is None:
        return None
    value = getattr(tc, "value", None)
    if (isinstance(value, bool) or not isinstance(value, int)
            or value < 0):
        return None
    return value


def observation_cost(
    observation,  # gateway.accounting.usage.UsageObservation
    table: PriceTable,
) -> Optional[Decimal]:
    """Cost an observation using the table's CURRENT version, or ``None``.

    An unrecognized model yields ``None`` — never another model's rate.
    So does an INCOMPLETE observation: cost requires both input and
    output token counts (reported or estimated) with valid values. A
    missing count is honest absence, not a zero -- persisting it as
    $0.00 would erase a real liability. Cache counters are optional
    evidence (an absent cache category counts no cache discount or
    surcharge); a present-but-invalid counter poisons the observation
    to unknown like any other corrupt count. Prefer
    :class:`gateway.accounting.ledger.SpendLedger.record`, which also
    pins the price version used.
    """
    result = lookup_result(table, observation)
    if not getattr(result, "priced", False):
        return None
    assert isinstance(result, _Priced)

    input_tokens = _valid_count(
        getattr(observation, "input_tokens", None))
    output_tokens = _valid_count(
        getattr(observation, "output_tokens", None))
    if input_tokens is None or output_tokens is None:
        return None

    def _cache(tc) -> Optional[int]:
        if tc is None:
            return 0
        return _valid_count(tc)

    cache_read = _cache(getattr(observation, "cache_read_tokens", None))
    if cache_read == 0:
        cache_read = _cache(
            getattr(observation, "cached_input_tokens", None))
    cache_write = _cache(
        getattr(observation, "cache_write_tokens", None))
    if cache_read is None or cache_write is None:
        return None
    return compute_cost(
        result.price,
        input_tokens=input_tokens,
        output_tokens=output_tokens,
        cache_read_tokens=cache_read,
        cache_write_tokens=cache_write,
    )


class CompositePriceTable:
    """Multi-provider price catalog with fail-closed ambiguity.

    ``lookup(model)`` returns the single priced rate when exactly one
    configured provider prices that model name. Zero providers -- or
    MORE than one (the same model name priced by two providers) --
    yields :class:`NoPrice`: charging a model to the wrong provider's
    rate is worse than treating it as unpriced (strict mode then denies
    instead of mischarging). Tables are immutable; the composite holds
    references and never mutates them.
    """

    def __init__(self, tables: Mapping[str, PriceTable]) -> None:
        if not tables:
            raise ValueError("at least one provider table is required")
        for name, table in tables.items():
            if not name or not isinstance(table, PriceTable):
                raise TypeError(
                    "tables[%r] must be a PriceTable" % (name,))
        self._tables: Dict[str, PriceTable] = dict(tables)

    @property
    def providers(self) -> Tuple[str, ...]:
        """Configured provider names (sorted, caller-owned tuple)."""
        return tuple(sorted(self._tables))

    def lookup(self, model: object) -> object:
        priced = []
        for table in self._tables.values():
            result = table.lookup(model)  # type: ignore[arg-type]
            if getattr(result, "priced", False):
                priced.append(result)
        if len(priced) == 1:
            return priced[0]
        return NoPrice(
            provider="*" if len(priced) == 0 else "ambiguous",
            model=str(model),
            reason=(
                "unrecognized model: no price exists for this (provider, model)"
                if len(priced) == 0
                else "model %r is priced by multiple providers; "
                "refusing to guess which rate applies" % (model,)),
        )

    def lookup_for_provider(self, provider: object,
                            model: object) -> object:
        """Exact (provider, model) lookup: never ambiguous by construction.

        The caller names the provider it already validated (the executable
        target), so a model priced by several providers resolves to the
        one rate that applies instead of failing closed as ambiguous. An
        unknown provider -- or one that does not price the model -- still
        yields :class:`NoPrice`; nothing ever falls back to another
        provider's rate.
        """
        table = self._tables.get(str(provider or ""))
        if table is None:
            return NoPrice(provider=str(provider or ""),
                           model=str(model),
                           reason="provider %r has no price table"
                           % (provider,))
        return table.lookup(model)  # type: ignore[arg-type]


def _parse_rate(raw: object, field: str, where: str) -> Decimal:
    """Strict Decimal rate: JSON strings only, finite, non-negative.

    Floats are rejected outright -- a binary float is already an
    approximation before money math even starts.
    """
    if isinstance(raw, bool) or not isinstance(raw, str):
        raise ValueError(
            "%s: rate %r must be a JSON string, got %s"
            % (where, field, type(raw).__name__))
    try:
        value = Decimal(raw)
    except Exception as exc:
        raise ValueError(
            "%s: rate %r is not a valid decimal: %s"
            % (where, field, raw)) from exc
    if not value.is_finite() or value < 0:
        raise ValueError(
            "%s: rate %r must be finite and non-negative, got %s"
            % (where, field, raw))
    return value


def _parse_model_price(raw: object, where: str) -> ModelPrice:
    if not isinstance(raw, dict):
        raise ValueError("%s: model entry must be an object" % (where,))
    known = {"input_rate", "output_rate", "cached_input_rate",
             "cache_write_rate"}
    unknown = set(raw) - known
    if unknown:
        raise ValueError(
            "%s: unknown rate fields: %s" % (where, sorted(unknown)))
    for required in ("input_rate", "output_rate"):
        if required not in raw:
            raise ValueError(
                "%s: missing required rate %r" % (where, required))
    return ModelPrice(
        input_rate=_parse_rate(raw["input_rate"], "input_rate", where),
        output_rate=_parse_rate(raw["output_rate"], "output_rate", where),
        cached_input_rate=_parse_rate(
            raw.get("cached_input_rate", "0"),
            "cached_input_rate", where),
        cache_write_rate=_parse_rate(
            raw.get("cache_write_rate", "0"), "cache_write_rate", where),
    )


def _parse_provider_table(raw: object, where: str) -> PriceTable:
    """Parse one provider's ``{provider, version, currency?, rates}``."""
    if not isinstance(raw, dict):
        raise ValueError("%s: provider entry must be an object" % (where,))
    provider = raw.get("provider", "")
    version = raw.get("version", "")
    if not provider or not isinstance(provider, str):
        raise ValueError("%s: provider must be a non-empty string" % (where,))
    if not version or not isinstance(version, str):
        raise ValueError(
            "%s: version must be a non-empty string" % (where,))
    currency = raw.get("currency", "USD")
    if not isinstance(currency, str) or not currency:
        raise ValueError("%s: currency must be a non-empty string" % (where,))
    rates_raw = raw.get("rates")
    if not isinstance(rates_raw, dict) or not rates_raw:
        raise ValueError(
            "%s: rates must be a non-empty object" % (where,))
    rates = {}
    for model, entry in rates_raw.items():
        if not model or not isinstance(model, str):
            raise ValueError(
                "%s: model names must be non-empty strings" % (where,))
        rates[model] = _parse_model_price(
            entry, "%s model %r" % (where, model))
    return PriceTable(
        provider=provider, version=version, rates=rates,
        currency=currency)


def load_price_table(path) -> object:
    """Load and validate a price file; return PriceTable or composite.

    Accepted shapes (JSON)::

        {"provider": ..., "version": ..., "rates": {model: {...}}}
        {"version": ..., "providers": {name: {"version": ..., "rates": {...}}}}

    Every rate is a DECIMAL STRING (floats rejected), every model entry
    requires ``input_rate``/``output_rate``, unknown fields are rejected,
    and an empty catalog is rejected. Any violation raises
    :class:`ValueError` with the file path and location -- a bad price
    file must fail startup loudly, never load as silently-unpriced.
    """
    import json as _json

    name = str(path)
    try:
        with open(name, "r", encoding="utf-8") as handle:
            raw = _json.load(handle)
    except (OSError, ValueError) as exc:
        raise ValueError(
            "cannot load price file %r: %s" % (name, exc)) from exc
    if not isinstance(raw, dict):
        raise ValueError(
            "price file %r: top level must be an object" % (name,))
    if "providers" in raw:
        providers_raw = raw["providers"]
        if not isinstance(providers_raw, dict) or not providers_raw:
            raise ValueError(
                "price file %r: providers must be a non-empty object"
                % (name,))
        tables = {}
        for pname, pentry in providers_raw.items():
            if not pname or not isinstance(pname, str):
                raise ValueError(
                    "price file %r: provider names must be non-empty "
                    "strings" % (name,))
            entry = dict(pentry) if isinstance(pentry, dict) else pentry
            if isinstance(entry, dict) and "provider" not in entry:
                entry["provider"] = pname
            tables[pname] = _parse_provider_table(
                entry, "%s provider %r" % (name, pname))
        if len(tables) == 1:
            return next(iter(tables.values()))
        return CompositePriceTable(tables)
    return _parse_provider_table(raw, name)


class _LockPlaceholder:  # pragma: no cover - documents that tables are immutable
    """Tables are immutable, so no lock is required; kept for symmetry."""

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


_THREADING_NOTE = threading  # noqa: F841  (stdlib-only module reference)
