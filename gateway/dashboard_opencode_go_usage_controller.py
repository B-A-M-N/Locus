"""Dashboard protocol adapter for the OpenCode Go usage snapshot."""
from __future__ import annotations

import json
from typing import Any, Callable
from urllib.parse import parse_qs, urlencode


class DashboardOpenCodeGoUsageController:
    """Validate the account selector and proxy the gateway-owned snapshot."""

    def __init__(self, *, proxy: Callable[..., Any]) -> None:
        self._proxy = proxy

    def get(self, query_string: str = "") -> tuple[int, bytes]:
        query = parse_qs(query_string, keep_blank_values=True)
        if (set(query) - {"account"}
                or len(query.get("account", ())) > 1):
            body = json.dumps({
                "available": False,
                "error": {"code": "invalid_account_selector"},
            }, separators=(",", ":"), ensure_ascii=True).encode()
            return 400, body

        gateway_path = "/__locus_gateway_opencode_go_usage"
        if query.get("account"):
            gateway_path += "?" + urlencode({"account": query["account"][0]})
        return self._proxy("GET", gateway_path)


__all__ = ["DashboardOpenCodeGoUsageController"]
