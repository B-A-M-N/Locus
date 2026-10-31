"""Strict JSON price catalog parser."""
from __future__ import annotations

from decimal import Decimal
from typing import Optional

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
    from gateway.accounting.pricing import ModelPrice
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
    from gateway.accounting.pricing import PriceTable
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
    from gateway.accounting.pricing import CompositePriceTable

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

