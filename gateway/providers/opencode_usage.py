"""Shared typed usage and billing normalization for OpenCode Console."""
from __future__ import annotations

from dataclasses import replace
from decimal import Decimal, InvalidOperation
from typing import Any, Dict

from gateway.providers.anthropic import AnthropicAdapter
from gateway.providers.base import (
    decode_json_body,
)
from gateway.providers.openai import OpenAIAdapter
from gateway.providers.openai_compatible import OpenAICompatibleAdapter
from gateway.providers.types import ProviderUsage, TokenCount, UsageProvenance
from gateway.usage import normalize_cache_telemetry


def protocol_parsers():
    """Construct the existing protocol owners used by Console dispatch."""
    return OpenAICompatibleAdapter(), OpenAIAdapter(), AnthropicAdapter()


def parse_opencode_usage(response, *, request=None, request_body=b""):
    """Normalize protocol usage and attach OpenCode's typed billing facts."""
    compat, responses, messages = protocol_parsers()
    if request is not None and request.endpoint == "gemini":
        parsed = _parse_gemini_usage(
            response, request=request, request_body=request_body, fallback=compat)
    elif request is not None and request.endpoint == "messages":
        parsed = messages.parse_usage(
            response, request=request, request_body=request_body)
    elif request is not None and request.endpoint == "responses":
        parsed = responses.parse_usage(
            response, request=request, request_body=request_body)
    else:
        parsed = compat.parse_usage(
            response, request=request, request_body=request_body)
    raw = parsed.raw if isinstance(parsed.raw, dict) else {}
    cache = normalize_cache_telemetry(
        with_opencode_cache(dict(raw)),
        provider=("anthropic" if request is not None
                  and request.endpoint == "messages" else "opencode"))
    read = parsed.cache_read_tokens or _reported(cache.read_tokens)
    write = parsed.cache_write_tokens or _reported(cache.write_tokens)
    parsed = replace(
        parsed,
        cache_read_tokens=read,
        cached_input_tokens=parsed.cached_input_tokens or read,
        cache_write_tokens=write,
        cache_telemetry=cache,
    )
    return attach_opencode_usage(parsed, raw)


def _parse_gemini_usage(response, *, request, request_body, fallback):
    """Read Gemini native usageMetadata without relabeling its protocol."""
    payload = decode_json_body(response)
    usage = payload.get("usageMetadata") if isinstance(payload, dict) else None
    if not isinstance(usage, dict):
        return fallback.parse_usage(
            response, request=request, request_body=request_body)
    raw = _gemini_usage_raw(payload, usage)
    cache = normalize_cache_telemetry(raw, provider="opencode")
    estimated_input = max(0, len(request_body) // 4)
    return ProviderUsage(
        input_tokens=TokenCount(
            raw.get("prompt_tokens", estimated_input),
            (UsageProvenance.REPORTED if "prompt_tokens" in raw
             else UsageProvenance.ESTIMATED)),
        output_tokens=TokenCount(
            raw.get("completion_tokens", 0),
            (UsageProvenance.REPORTED if "completion_tokens" in raw
             else UsageProvenance.ESTIMATED)),
        cached_input_tokens=_reported(cache.read_tokens),
        cache_read_tokens=_reported(cache.read_tokens),
        cache_write_tokens=_reported(cache.write_tokens),
        cache_telemetry=cache,
        model=request.model,
        raw=raw,
    )


def gemini_stream_usage(payload: Dict[str, Any]):
    """Build the same reported usage facts for a native Gemini SSE frame."""
    usage = payload.get("usageMetadata")
    if not isinstance(usage, dict):
        return None
    raw = _gemini_usage_raw(payload, usage)
    cache = normalize_cache_telemetry(raw, provider="opencode")
    return ProviderUsage(
        input_tokens=_reported(raw.get("prompt_tokens")),
        output_tokens=_reported(raw.get("completion_tokens")),
        cached_input_tokens=_reported(cache.read_tokens),
        cache_read_tokens=_reported(cache.read_tokens),
        cache_write_tokens=_reported(cache.write_tokens),
        cache_telemetry=cache,
        raw=raw,
    )


def _gemini_usage_raw(payload: Dict[str, Any], usage: Dict[str, Any]):
    raw = dict(usage)
    mapping = {
        "promptTokenCount": "prompt_tokens",
        "candidatesTokenCount": "completion_tokens",
        "cachedContentTokenCount": "cache_read_tokens",
    }
    for source, target in mapping.items():
        value = usage.get(source)
        if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
            raw[target] = value
    # The billing extension may be alongside usage metadata or at top level.
    for key in ("cost", "opencode"):
        if key in payload:
            raw[key] = payload[key]
    return raw


def _reported(value):
    return TokenCount(value, UsageProvenance.REPORTED) if value is not None else None


def attach_opencode_usage(usage, raw):
    """Attach only allowlisted, validated OpenCode billing fields."""
    if not isinstance(raw, dict):
        return usage
    opencode = raw.get("opencode")
    opencode = opencode if isinstance(opencode, dict) else {}
    source = str(opencode.get("billing_source") or "")
    if source not in {"free", "balance", "go", "go-plus", "byok"}:
        source = ""
    estimated = opencode.get("estimated")
    if not isinstance(estimated, bool):
        estimated = None
    return replace(
        usage,
        opencode_cost_usd=_money(raw.get("cost")),
        opencode_list_cost_usd=_money(opencode.get("list_cost")),
        opencode_billing_source=source,
        opencode_cost_estimated=estimated,
        opencode_allowance_usd=_money(opencode.get("allowance")),
    )


def _money(value):
    if isinstance(value, bool) or value is None:
        return None
    try:
        parsed = value if isinstance(value, Decimal) else Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        return None
    return parsed if parsed.is_finite() and parsed >= 0 else None


def with_opencode_cache(usage: dict) -> dict:
    """Expose Console cache counters to existing protocol usage parsers."""
    opencode = usage.get("opencode")
    tokens = opencode.get("tokens") if isinstance(opencode, dict) else None
    if not isinstance(tokens, dict):
        return usage
    read = tokens.get("cache_read")
    if isinstance(read, int) and not isinstance(read, bool) and read >= 0:
        usage.setdefault("cache_read_tokens", read)
    writes = [tokens.get("cache_write_5m"), tokens.get("cache_write_1h")]
    if all(isinstance(value, int) and not isinstance(value, bool) and value >= 0
           for value in writes):
        usage.setdefault("cache_write_tokens", sum(writes))
    return usage
