"""Dashboard protocol adapter for bounded OpenCode model inventories."""
from __future__ import annotations

import json
from typing import Any, Callable
from urllib.parse import parse_qs, urlencode


class DashboardOpenCodeCatalogController:
    """Validate provider/account selectors before proxying a catalog read."""

    def __init__(self, *, proxy: Callable[..., Any]) -> None:
        self._proxy = proxy

    def get(self, query_string: str = "") -> tuple[int, bytes]:
        query = parse_qs(query_string, keep_blank_values=True)
        if (set(query) != {"provider", "account"}
                or len(query["provider"]) != 1
                or len(query["account"]) != 1
                or query["provider"][0] not in {"opencode_go", "opencode_zen"}
                or not query["account"][0]
                or len(query["account"][0]) > 128):
            body = json.dumps({
                "available": False,
                "error": {"code": "invalid_catalog_selector"},
            }, separators=(",", ":"), ensure_ascii=True).encode()
            return 400, body
        gateway_path = "/__locus_gateway_opencode_catalog?" + urlencode({
            "provider": query["provider"][0],
            "account": query["account"][0],
        })
        return self._proxy("GET", gateway_path)

    def post(self, data: dict[str, Any]) -> tuple[int, bytes]:
        allowed = {"provider", "account", "selected_model_ids",
                   "config_generation", "config_source_digest"}
        selected = data.get("selected_model_ids")
        if (set(data) != allowed
                or data.get("provider") not in {"opencode_go", "opencode_zen"}
                or not isinstance(data.get("account"), str)
                or not data["account"] or len(data["account"]) > 128
                or not isinstance(selected, list) or not selected
                or len(selected) > 256
                or any(not isinstance(item, str) or not item for item in selected)
                or len(set(selected)) != len(selected)
                or not isinstance(data.get("config_generation"), int)
                or isinstance(data["config_generation"], bool)
                or not isinstance(data.get("config_source_digest"), str)
                or len(data["config_source_digest"]) != 64):
            body = json.dumps({
                "error": {"code": "invalid_catalog_sync_request"},
            }, separators=(",", ":"), ensure_ascii=True).encode()
            return 400, body
        body = json.dumps(data, separators=(",", ":")).encode()
        query = urlencode({
            "provider": data["provider"],
            "account": data["account"],
        })
        return self._proxy(
            "POST", "/__locus_gateway_opencode_catalog/sync?" + query, body)


__all__ = ["DashboardOpenCodeCatalogController"]
