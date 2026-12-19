"""Normalized usage observations with per-field provenance.

Work package H: the generic FI estimator (``gateway.usage``) stays, but it is
no longer implicitly authoritative for every provider. Each token number in an
observation carries its OWN provenance, because a provider may report output
tokens while leaving cache-read unobservable.

Provenance rules (per field):
- REPORTED: the provider published this exact number in its usage block.
- ESTIMATED: the provider did NOT publish it and the gateway computed a
  fallback (currently via ``gateway.usage.estimate_tokens`` /
  ``estimate_serialized_input_tokens`` — the existing FI estimator, reused,
  never re-invented).
- ABSENT (``None``): the provider did not report it and no estimator was
  available. Absence is honest; a silent zero is not.

``UsageProvenance`` and ``TokenCount`` are REUSED from
``gateway.providers.base`` (import, not mirrored) so the accounting layer and
the adapter layer share one vocabulary. This module only READS that contract.

Stdlib + gateway-internal imports only; no scheduling/transport authority.
"""
from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Any, Callable, Dict, Mapping, Optional

from gateway.providers.base import CacheTelemetry, TokenCount, UsageProvenance
from gateway.usage import (
    estimate_serialized_input_tokens,
    estimate_tokens,
)

__all__ = [
    "UsageObservation",
    "normalize_usage",
    "extract_usage_block",
    "encode_usage_detail",
    "decode_usage_detail",
    "USAGE_DETAIL_VERSION",
    "OPENAI_USAGE_FIELDS",
    "ANTHROPIC_USAGE_FIELDS",
]

#: Version of the persisted usage-detail schema (see
#: :func:`encode_usage_detail`). Bump when the encoded shape changes; the
#: decoder rejects unknown versions loudly instead of misreading them.
USAGE_DETAIL_VERSION = 2
_LEGACY_USAGE_DETAIL_VERSION = 1
_OPENCODE_BILLING_SOURCES = frozenset({
    "free", "balance", "go", "go-plus", "byok",
})

#: Canonical token fields persisted with per-field provenance.
TOKEN_FIELDS = (
    "input_tokens",
    "output_tokens",
    "cached_input_tokens",
    "cache_read_tokens",
    "cache_write_tokens",
)


def encode_usage_detail(observation: Any) -> str:
    """Serialize an observation's token detail (versioned JSON, no secrets).

    Persists each canonical token field as ``{value, provenance}`` (or
    ``None`` when unobserved), attempt attribution, and a narrow validated
    OpenCode billing projection. Arbitrary ``raw_usage`` is deliberately
    EXCLUDED: it can carry prompt echoes, request IDs, or secrets and must
    never be persisted blindly.
    """
    tokens = {}
    for name in TOKEN_FIELDS:
        tc = getattr(observation, name, None)
        if tc is None:
            tokens[name] = None
        else:
            tokens[name] = {
                "value": int(tc.value),
                "provenance": str(tc.provenance.value
                                  if hasattr(tc.provenance, "value")
                                  else tc.provenance),
            }
    billing_source = str(
        getattr(observation, "opencode_billing_source", "") or "")
    if billing_source and billing_source not in _OPENCODE_BILLING_SOURCES:
        raise ValueError("unsupported OpenCode billing source")
    estimated = getattr(observation, "opencode_cost_estimated", None)
    if estimated is not None and not isinstance(estimated, bool):
        raise ValueError("OpenCode estimated-cost marker must be boolean")
    opencode = {
        "cost_usd": _encode_nonnegative_decimal(
            getattr(observation, "opencode_cost_usd", None)),
        "list_cost_usd": _encode_nonnegative_decimal(
            getattr(observation, "opencode_list_cost_usd", None)),
        "billing_source": billing_source,
        "estimated": estimated,
        "allowance_usd": _encode_nonnegative_decimal(
            getattr(observation, "opencode_allowance_usd", None)),
    }
    return json.dumps({
        "version": USAGE_DETAIL_VERSION,
        "tokens": tokens,
        "attempt": int(getattr(observation, "attempt", 1)),
        "wasted": bool(getattr(observation, "wasted", False)),
        "opencode": opencode,
    }, sort_keys=True)


def _encode_nonnegative_decimal(value: Any) -> Optional[str]:
    if value is None:
        return None
    if isinstance(value, bool):
        raise ValueError("OpenCode money must be a non-negative Decimal")
    try:
        parsed = value if isinstance(value, Decimal) else Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError) as exc:
        raise ValueError("OpenCode money must be a non-negative Decimal") from exc
    if not parsed.is_finite() or parsed < 0:
        raise ValueError("OpenCode money must be finite and non-negative")
    return str(parsed)


def _decode_nonnegative_decimal(value: Any) -> Optional[Decimal]:
    if value is None:
        return None
    if not isinstance(value, str) or not value or len(value) > 64:
        raise ValueError("unreadable OpenCode money field")
    try:
        parsed = Decimal(value)
    except InvalidOperation as exc:
        raise ValueError("unreadable OpenCode money field") from exc
    if not parsed.is_finite() or parsed < 0:
        raise ValueError("unreadable OpenCode money field")
    return parsed


def decode_usage_detail(text: str) -> Dict[str, Any]:
    """Decode :func:`encode_usage_detail` output into token fields.

    Returns ``{field_name: TokenCount | None}``. Raises :class:`ValueError`
    on unknown schema versions or malformed payloads -- a ledger row must
    never be misread silently.
    """
    try:
        payload = json.loads(text)
    except (ValueError, TypeError) as exc:
        raise ValueError("unreadable usage detail: %s" % (exc,)) from exc
    if not isinstance(payload, dict):
        raise ValueError("unreadable usage detail: not an object")
    version = payload.get("version")
    if version not in {USAGE_DETAIL_VERSION, _LEGACY_USAGE_DETAIL_VERSION}:
        raise ValueError(
            "unsupported usage detail version: %r"
            % (version,))
    tokens = payload.get("tokens")
    if not isinstance(tokens, dict):
        raise ValueError("unreadable usage detail: missing tokens")
    out: Dict[str, Any] = {}
    for name in TOKEN_FIELDS:
        item = tokens.get(name)
        if item is None:
            out[name] = None
        elif (isinstance(item, dict)
                and isinstance(item.get("value"), int)
                and not isinstance(item.get("value"), bool)
                and item.get("provenance") in ("reported", "estimated")):
            out[name] = TokenCount(
                value=item["value"],
                provenance=(UsageProvenance.REPORTED
                            if item["provenance"] == "reported"
                            else UsageProvenance.ESTIMATED),
            )
        else:
            raise ValueError(
                "unreadable usage detail for field %r" % (name,))
    if version == _LEGACY_USAGE_DETAIL_VERSION:
        return out
    opencode = payload.get("opencode")
    if not isinstance(opencode, dict):
        raise ValueError("unreadable usage detail: missing OpenCode metrics")
    source = opencode.get("billing_source", "")
    estimated = opencode.get("estimated")
    if (not isinstance(source, str)
            or source not in ("", *_OPENCODE_BILLING_SOURCES)
            or estimated is not None and not isinstance(estimated, bool)):
        raise ValueError("unreadable OpenCode billing metadata")
    out.update({
        "opencode_cost_usd": _decode_nonnegative_decimal(
            opencode.get("cost_usd")),
        "opencode_list_cost_usd": _decode_nonnegative_decimal(
            opencode.get("list_cost_usd")),
        "opencode_billing_source": source,
        "opencode_cost_estimated": estimated,
        "opencode_allowance_usd": _decode_nonnegative_decimal(
            opencode.get("allowance_usd")),
    })
    return out


#: Documented mapping of which canonical fields each provider shape reports.
OPENAI_USAGE_FIELDS = frozenset(
    {"input_tokens", "output_tokens", "cached_input_tokens"}
)
ANTHROPIC_USAGE_FIELDS = frozenset(
    {"input_tokens", "output_tokens", "cache_read_tokens", "cache_write_tokens"}
)


@dataclass(frozen=True)
class UsageObservation:
    """One normalized measurement of one provider attempt.

    Every token field is ``Optional[TokenCount]``: REPORTED when the provider
    published it, ESTIMATED when the gateway had to guess, ``None`` when the
    number is simply unobservable.

    ``credential_id``/``credential_version`` are identity references ONLY —
    a credential VALUE must never be stored here (or anywhere in accounting).
    """

    provider: str
    account: str
    model: str
    route_id: str
    client_identity: str
    credential_id: str
    credential_version: str
    attempt: int
    wasted: bool                      # retry that produced no client-visible output
    timestamp: datetime
    input_tokens: Optional[TokenCount] = None
    output_tokens: Optional[TokenCount] = None
    cached_input_tokens: Optional[TokenCount] = None
    cache_read_tokens: Optional[TokenCount] = None
    cache_write_tokens: Optional[TokenCount] = None
    cache_telemetry: CacheTelemetry = field(default_factory=CacheTelemetry)
    raw_usage: Mapping[str, Any] = field(default_factory=dict)
    opencode_cost_usd: Optional[Decimal] = None
    opencode_list_cost_usd: Optional[Decimal] = None
    opencode_billing_source: str = ""
    opencode_cost_estimated: Optional[bool] = None
    opencode_allowance_usd: Optional[Decimal] = None

    def reported_fields(self) -> tuple:
        """Names of the canonical fields the provider actually REPORTED."""
        names = (
            "input_tokens",
            "output_tokens",
            "cached_input_tokens",
            "cache_read_tokens",
            "cache_write_tokens",
        )
        reported = []
        for name in names:
            tc = getattr(self, name)
            if tc is not None and tc.provenance is UsageProvenance.REPORTED:
                reported.append(name)
        return tuple(reported)


def observation_from_attempt(
    result: Any,
    *,
    client_identity: str,
    account: str,
    model: str,
    route_id: str,
    provider: str = "",
    credential_id: str = "",
    credential_version: str = "",
    attempt: int = 1,
    wasted: bool = False,
    timestamp: Optional[datetime] = None,
) -> UsageObservation:
    """Build an observation from a provider execution result.

    The bridge between adapter-owned execution
    (``gateway.providers.execution``) and durable accounting: token
    numbers ride on the adapter's own :class:`TokenCount` values, so
    REPORTED stays reported and unobserved stays absent (never
    estimated, never zero-filled) through settlement.
    """
    usage = getattr(result, "usage", None)
    cache = getattr(usage, "cache_telemetry", None)
    effective_provider = (
        provider
        or getattr(getattr(result, "target", None), "provider", "")
        or str(getattr(usage, "provider", "") or "")
    )
    if (not isinstance(cache, CacheTelemetry)
            or (cache.observation_state == "UNKNOWN" and any(
                getattr(usage, name, None) is not None
                for name in ("cache_read_tokens", "cached_input_tokens",
                             "cache_write_tokens")))):
        input_tc = getattr(usage, "input_tokens", None)
        read_tc = (getattr(usage, "cache_read_tokens", None)
                   or getattr(usage, "cached_input_tokens", None))
        write_tc = getattr(usage, "cache_write_tokens", None)
        provider_name = effective_provider
        if "anthropic" in provider_name.lower():
            if all(tc is not None and tc.provenance is UsageProvenance.REPORTED
                   for tc in (input_tc, read_tc, write_tc)):
                eligible_tc = TokenCount(
                    input_tc.value + read_tc.value + write_tc.value,
                    UsageProvenance.REPORTED,
                )
            else:
                eligible_tc = None
            basis = "anthropic_input_plus_cache_read_plus_cache_write"
        else:
            eligible_tc = input_tc
            basis = "reported_input_includes_cache_read"
        cache = CacheTelemetry.from_tokens(
            read=read_tc, write=write_tc, eligible_input=eligible_tc,
            accounting_basis=basis,
        )
    return UsageObservation(
        provider=effective_provider,
        account=account,
        model=model,
        route_id=route_id,
        client_identity=client_identity,
        credential_id=credential_id,
        credential_version=credential_version,
        attempt=attempt,
        wasted=wasted,
        timestamp=timestamp or datetime.now(timezone.utc),
        input_tokens=getattr(usage, "input_tokens", None),
        output_tokens=getattr(usage, "output_tokens", None),
        cached_input_tokens=getattr(usage, "cached_input_tokens", None),
        cache_read_tokens=(
            getattr(usage, "cache_read_tokens", None)
            or (TokenCount(cache.read_tokens, UsageProvenance.REPORTED)
                if cache.read_tokens is not None else None)
        ),
        cache_write_tokens=getattr(usage, "cache_write_tokens", None),
        cache_telemetry=cache,
        opencode_cost_usd=getattr(usage, "opencode_cost_usd", None),
        opencode_list_cost_usd=getattr(usage, "opencode_list_cost_usd", None),
        opencode_billing_source=getattr(usage, "opencode_billing_source", ""),
        opencode_cost_estimated=getattr(usage, "opencode_cost_estimated", None),
        opencode_allowance_usd=getattr(usage, "opencode_allowance_usd", None),
    )


def extract_usage_block(payload: Any) -> Optional[Mapping[str, Any]]:
    """Pull the provider usage block out of a response payload, if present."""
    if not isinstance(payload, Mapping):
        return None
    for key in ("usage",):
        block = payload.get(key)
        if isinstance(block, Mapping):
            return block
    return None


def _int_or_none(value: Any) -> Optional[int]:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    if isinstance(value, float) and not value.is_integer():
        return None
    return int(value)


def _nested(block: Mapping[str, Any], dotted: str) -> Any:
    current: Any = block
    for part in dotted.split("."):
        if not isinstance(current, Mapping):
            return None
        current = current.get(part)
    return current


def normalize_usage(
    *,
    provider: str,
    account: str,
    model: str,
    route_id: str,
    client_identity: str,
    credential_id: str,
    credential_version: str,
    attempt: int,
    wasted: bool = False,
    usage_block: Optional[Mapping[str, Any]] = None,
    request_body: Optional[bytes] = None,
    now: Optional[Callable[[], datetime]] = None,
    raw_payload: Optional[Mapping[str, Any]] = None,
) -> UsageObservation:
    """Normalize a provider usage block into a :class:`UsageObservation`.

    Per-field provenance:
    - A number present in ``usage_block`` is REPORTED verbatim.
    - Anything the provider did NOT report is either ESTIMATED (input tokens
      only, when ``request_body`` is supplied, via the existing FI estimator
      ``gateway.usage.estimate_serialized_input_tokens``) or ABSENT. It is
      never silently treated as reported.

    Provider shapes understood:
    - OpenAI:   ``prompt_tokens`` / ``completion_tokens`` /
                ``prompt_tokens_details.cached_tokens``.
    - Anthropic: ``input_tokens`` / ``output_tokens`` /
                ``cache_read_input_tokens`` / ``cache_creation_input_tokens``.

    Note: Anthropic's ``input_tokens`` excludes cache tokens by contract; the
    cache categories are kept as separate canonical fields, matching the
    provider semantics rather than summing them into a generic input number.
    """
    block: Dict[str, Any] = dict(usage_block) if usage_block else {}
    ts = (now or (lambda: datetime.now(timezone.utc)))()

    def reported(value: Any) -> Optional[TokenCount]:
        n = _int_or_none(value)
        if n is None:
            return None
        return TokenCount(value=n, provenance=UsageProvenance.REPORTED)

    # --- provider-shape extraction (both shapes probed independently) -------
    openai_input = _int_or_none(block.get("prompt_tokens"))
    openai_output = _int_or_none(block.get("completion_tokens"))
    openai_cached = _int_or_none(
        _nested(block, "prompt_tokens_details.cached_tokens")
    )
    anthropic_input = _int_or_none(block.get("input_tokens"))
    anthropic_output = _int_or_none(block.get("output_tokens"))
    anthropic_cache_read = _int_or_none(block.get("cache_read_input_tokens"))
    anthropic_cache_write = _int_or_none(
        block.get("cache_creation_input_tokens")
    )

    input_tc: Optional[TokenCount]
    if openai_input is not None:
        input_tc = TokenCount(
            value=openai_input, provenance=UsageProvenance.REPORTED
        )
    elif anthropic_input is not None:
        input_tc = TokenCount(
            value=anthropic_input, provenance=UsageProvenance.REPORTED
        )
    elif request_body is not None:
        # No provider-reported input: ESTIMATED via the existing FI estimator.
        input_tc = TokenCount(
            value=estimate_serialized_input_tokens(request_body),
            provenance=UsageProvenance.ESTIMATED,
        )
    else:
        input_tc = None  # absent, honestly

    output_tc: Optional[TokenCount]
    if openai_output is not None:
        output_tc = TokenCount(
            value=openai_output, provenance=UsageProvenance.REPORTED
        )
    elif anthropic_output is not None:
        output_tc = TokenCount(
            value=anthropic_output, provenance=UsageProvenance.REPORTED
        )
    else:
        output_tc = None

    # Cache READ: OpenAI's cached_tokens IS a cache-read count.
    cache_read_tc: Optional[TokenCount]
    if openai_cached is not None:
        cache_read_tc = TokenCount(
            value=openai_cached, provenance=UsageProvenance.REPORTED
        )
    elif anthropic_cache_read is not None:
        cache_read_tc = TokenCount(
            value=anthropic_cache_read, provenance=UsageProvenance.REPORTED
        )
    else:
        cache_read_tc = None

    # Cached-input (OpenAI flat notion) and cache WRITE are only ever what the
    # provider explicitly reported. OpenAI has no write category; Anthropic has
    # no separate "cached input" distinct from its cache-read count.
    cached_input_tc = (
        TokenCount(value=openai_cached, provenance=UsageProvenance.REPORTED)
        if openai_cached is not None
        else None
    )
    from gateway.usage import normalize_cache_telemetry
    cache_telemetry = normalize_cache_telemetry(block, provider=provider)
    cache_read_tc = (
        TokenCount(cache_telemetry.read_tokens, UsageProvenance.REPORTED)
        if cache_telemetry.read_tokens is not None else None
    )
    cache_write_tc = (
        TokenCount(cache_telemetry.write_tokens, UsageProvenance.REPORTED)
        if cache_telemetry.write_tokens is not None else None
    )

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
        timestamp=ts,
        input_tokens=input_tc,
        output_tokens=output_tc,
        cached_input_tokens=cached_input_tc,
        cache_read_tokens=cache_read_tc,
        cache_write_tokens=cache_write_tc,
        cache_telemetry=cache_telemetry,
        raw_usage=block if raw_payload is None else dict(raw_payload),
    )


def estimate_request_tokens(body: bytes, chars_per_token: float = 3.5) -> int:
    """Re-exported FI estimator entry point (admission-style, 2x margin)."""
    return estimate_tokens(body, chars_per_token)


def _unused_json_guard() -> None:  # pragma: no cover - keeps json import tied
    json.dumps({})
