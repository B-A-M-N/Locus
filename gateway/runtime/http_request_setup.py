"""Translate incoming HTTP request shapes into provider-owned requests."""
from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any, Optional

from gateway.providers import CanonicalRequest
from gateway.providers.execution import intent_for
from gateway.providers.passthrough import PassthroughAdapter, passthrough_request
from gateway.routing import join_upstream_url


@dataclass(frozen=True)
class HTTPRequestShape:
    effective_path: str
    intent: Optional[str]
    target_provider: str
    upstream_root: str
    base_url: str
    model: str
    wants_stream: bool
    provider_headers: Any
    verbatim: bool
    adapter: Any
    payload: Any
    canonical: Any


def build_http_request_shape(
    *,
    handler: Any,
    generation: Any,
    route: Any,
    target: Any,
    method: str,
    body: bytes,
    route_model: str,
    route_model_resolved: str,
) -> HTTPRequestShape:
    """Select the adapter and build translated or byte-preserving input."""
    effective_path = (
        (getattr(target, "forwarded_path", "") or "")
        or getattr(route, "forwarded_path", "")
        or handler.path
    )
    intent = intent_for(method, effective_path)
    try:
        payload = json.loads(body.decode("utf-8")) if body else None
    except (ValueError, UnicodeDecodeError):
        payload = None
    # Catalog adapters own the upstream catalog path even though the gateway
    # GET /v1/models request has no JSON body.
    if intent == "models" and method == "GET" and not body:
        payload = {}
    if not isinstance(payload, dict):
        payload = None

    provider_adapters = getattr(generation, "provider_adapters", None) or {}
    environment_adapters = (
        getattr(generation, "environment_adapters", None) or {})
    target_provider = getattr(target, "provider", "") or ""
    env = getattr(route, "environment", "") or ""
    adapter = None
    if target_provider and target_provider in provider_adapters:
        adapter = provider_adapters[target_provider]
    elif env in environment_adapters:
        adapter = environment_adapters[env]
    if adapter is None:
        adapter = getattr(generation, "provider_adapter", None)

    upstream_root = (
        (getattr(target, "upstream_root", "") or "")
        or getattr(route, "upstream_root", ""))
    # Translating adapters append their own endpoint path to this root.
    base_url = upstream_root
    model = route_model_resolved or route_model
    wants_stream = (payload or {}).get("stream") is True
    # Preserve the selected adapter's provider headers for passthrough too.
    provider_headers = (
        adapter.outbound_extra_headers() if adapter is not None else {})
    verbatim = intent is None or adapter is None or payload is None
    if verbatim:
        adapter = PassthroughAdapter()
        canonical = passthrough_request(
            method=method,
            url=join_upstream_url(upstream_root, effective_path),
            client_headers=dict(handler.headers.items()),
            body=body,
            stream=wants_stream,
            provider_headers=provider_headers,
        )
    else:
        canonical = CanonicalRequest(
            endpoint=intent,
            model=model,
            stream=wants_stream,
            payload=payload,
            client_headers=dict(handler.headers.items()),
        )
    return HTTPRequestShape(
        effective_path=effective_path,
        intent=intent,
        target_provider=target_provider,
        upstream_root=upstream_root,
        base_url=base_url,
        model=model,
        wants_stream=wants_stream,
        provider_headers=provider_headers,
        verbatim=verbatim,
        adapter=adapter,
        payload=payload,
        canonical=canonical,
    )
