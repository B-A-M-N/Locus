"""Meta Model API provider identity for the OpenAI Responses-compatible API.

This is intentionally distinct from :mod:`gateway.providers.meta`, which
targets Meta's Llama API at ``api.llama.com``. It also does not represent the
Muse Code subscription backend used by the Muse ACP adapter.

Configure a route environment with upstream ``https://api.meta.ai`` and bind
it to ``meta_model_api``. Requests pass through unchanged; this adapter
provides the provider identity, Bearer auth scheme, and native Responses API
capabilities used by the gateway runtime.
"""
from __future__ import annotations

from gateway.providers.openai import OpenAIAdapter, OpenAINativeConfig


class MetaModelApiAdapter(OpenAIAdapter):
    """Meta Model API's native Responses surface with an independent identity."""

    name = "meta_model_api"

    def __init__(self) -> None:
        # The API has a Responses-compatible surface. Leave reasoning disabled
        # until Meta documents a stable request contract for it.
        super().__init__(
            OpenAINativeConfig(surface="responses", supports_reasoning=False)
        )
