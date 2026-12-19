"""Bounded projection of OpenCode Console model catalogs.

This is an operator-triggered metadata read. It uses one explicitly selected
managed account, retains no catalog cache, and returns only model identity,
protocol, capacity, and Go entitlement metadata needed by the dashboard.
"""
from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any

from gateway.providers.base import ProviderCredential, ProviderRequest, ProviderTarget

CATALOG_URLS = {
    "opencode_zen": "https://opencode.ai/inference/v1/models",
    "opencode_go": "https://opencode.ai/inference/go/v1/models",
}
MAX_CATALOG_BYTES = 512 * 1024
MAX_PROJECTED_CATALOG_BYTES = 240 * 1024
MAX_MODELS = 1000
CATALOG_TIMEOUT_SECONDS = 6.0
LOCUS_USER_AGENT = "Locus/1.0.0"
_PROTOCOL_ORDER = (
    "chat-completions", "responses", "messages", "generate-content",
    "embeddings",
)
_LEGACY_PROTOCOLS = {
    "openai-chat": "chat-completions",
    "openai-chat-completions": "chat-completions",
    "openai-responses": "responses",
    "anthropic-messages": "messages",
    "google-generative-ai": "generate-content",
    "openai-embeddings": "embeddings",
}
_CHAT_PROTOCOLS = frozenset({
    "chat-completions", "responses", "messages", "generate-content",
})


class OpenCodeCatalogUnavailable(Exception):
    """A safe, content-free model catalog failure."""

    def __init__(self, code: str):
        super().__init__(code)
        self.code = code


def _nonnegative_int(value: Any) -> int | None:
    if isinstance(value, int) and not isinstance(value, bool) and 0 <= value <= 10**9:
        return value
    return None


def _api_protocols(value: Any) -> list[str]:
    """Return bounded protocol identifiers, never upstream URLs or SDK data."""
    if isinstance(value, dict):
        declared = value.keys()
    elif isinstance(value, str):
        declared = (value,)
    else:
        return []
    normalized = {
        _LEGACY_PROTOCOLS.get(name, name)
        for name in declared
        if isinstance(name, str) and len(name) <= 64
    }
    return [name for name in _PROTOCOL_ORDER if name in normalized]


def _project_model(item: Any, *, provider: str) -> dict[str, Any] | None:
    if not isinstance(item, dict):
        return None
    model_id = item.get("id")
    if not isinstance(model_id, str) or not model_id or len(model_id) > 256:
        return None
    # Retain only bounded fields described by the Console model-list contract.
    result: dict[str, Any] = {"id": model_id}
    for key in ("name", "type", "family"):
        value = item.get(key)
        if isinstance(value, str) and value and len(value) <= 128:
            result[key] = value
    raw_api = item.get("api")
    if isinstance(raw_api, str) and raw_api and len(raw_api) <= 128:
        result["api"] = raw_api
    protocols = _api_protocols(raw_api)
    if protocols:
        result["api_protocols"] = protocols
    model_type = result.get("type")
    result["locus_supported"] = bool(
        (model_type == "chat" and _CHAT_PROTOCOLS.intersection(protocols))
        or (model_type == "embedding" and "embeddings" in protocols)
    )
    limit = item.get("limit")
    if isinstance(limit, dict):
        projected_limit = {
            key: value for key in ("context", "input", "output")
            if (value := _nonnegative_int(limit.get(key))) is not None
        }
        if projected_limit:
            result["limit"] = projected_limit
    if provider == "opencode_go":
        go = item.get("go")
        if isinstance(go, dict):
            entitlement: dict[str, Any] = {}
            monthly = go.get("monthly_usage")
            if isinstance(monthly, dict):
                monthly_usage = {}
                for plan, value in list(monthly.items())[:16]:
                    if (isinstance(plan, str) and len(plan) <= 32
                            and (amount := _nonnegative_int(value)) is not None):
                        monthly_usage[plan] = amount
                if monthly_usage:
                    entitlement["monthly_usage"] = monthly_usage
            for key in ("training", "zdr"):
                if isinstance(go.get(key), bool):
                    entitlement[key] = go[key]
            regions = go.get("limited_regions")
            if isinstance(regions, list):
                clean_regions = [value for value in regions[:64]
                                 if isinstance(value, str) and len(value) <= 32]
                if clean_regions:
                    entitlement["limited_regions"] = clean_regions
            if entitlement:
                result["go"] = entitlement
    return result


def _project_catalog(body: bytes, *, provider: str) -> list[dict[str, Any]]:
    try:
        payload = json.loads(body.decode("utf-8", errors="strict"))
    except (UnicodeDecodeError, ValueError, TypeError):
        raise OpenCodeCatalogUnavailable("invalid_catalog_response") from None
    data = payload.get("data") if isinstance(payload, dict) else None
    if not isinstance(data, list) or len(data) > MAX_MODELS:
        raise OpenCodeCatalogUnavailable("invalid_catalog_response")
    projected = []
    seen = set()
    for item in data:
        model = _project_model(item, provider=provider)
        if model is None or model["id"] in seen:
            continue
        seen.add(model["id"])
        projected.append(model)
    return projected


def fetch_opencode_catalog(*, adapter: Any, manager: Any,
                           provider: str, account: str) -> dict:
    """Fetch one explicitly selected managed account's bounded catalog."""
    url = CATALOG_URLS.get(provider)
    if not url or not isinstance(account, str) or not account or len(account) > 128:
        raise OpenCodeCatalogUnavailable("invalid_catalog_selector")
    lease = None
    try:
        lease = manager.lease_for_target(provider, account)
        if lease is None:
            raise OpenCodeCatalogUnavailable("credential_unavailable")
        record = lease.record
        secret = lease.secret().reveal()
        credential = ProviderCredential(
            secret=secret, provider=provider, account=account,
            managed_route=True,
        )
        target = ProviderTarget(
            base_url=("https://opencode.ai/inference/go" if provider == "opencode_go"
                      else "https://opencode.ai/inference"),
            provider=provider, account=account,
        )
        headers = adapter._headers(target, credential, body=b"", client_headers={})
        headers["User-Agent"] = LOCUS_USER_AGENT
        request = ProviderRequest(
            method="GET", url=url, headers=headers, body=b"",
            connection_scope=(provider, account, record.credential_id),
        )
        execution = adapter.send(request, timeout=CATALOG_TIMEOUT_SECONDS)
        response = getattr(execution, "response", None)
        if response is None:
            raise OpenCodeCatalogUnavailable("upstream_unavailable")
        stream = getattr(response, "stream", None)
        try:
            length = (response.headers or {}).get("content-length", "")
            try:
                if length and int(length) > MAX_CATALOG_BYTES:
                    raise OpenCodeCatalogUnavailable("catalog_response_too_large")
            except ValueError:
                pass
            body = response.body
            if stream is not None:
                body = stream.read(MAX_CATALOG_BYTES + 1)
            if len(body) > MAX_CATALOG_BYTES:
                raise OpenCodeCatalogUnavailable("catalog_response_too_large")
        finally:
            close = getattr(stream, "close", None)
            if callable(close):
                close()
        if response.status != 200:
            code = "catalog_entitlement_unavailable" if response.status == 403 else "upstream_unavailable"
            raise OpenCodeCatalogUnavailable(code)
        models = _project_catalog(body, provider=provider)
        projected_size = len(json.dumps(
            models, ensure_ascii=True, separators=(",", ":")).encode("ascii"))
        if projected_size > MAX_PROJECTED_CATALOG_BYTES:
            raise OpenCodeCatalogUnavailable("catalog_response_too_large")
        return {
            "provider": provider,
            "account": account,
            "model_count": len(models),
            "models": models,
            "fetched_at": datetime.now(timezone.utc).isoformat(),
        }
    except OpenCodeCatalogUnavailable:
        raise
    except Exception:
        raise OpenCodeCatalogUnavailable("upstream_unavailable") from None
    finally:
        if lease is not None:
            lease.release()
