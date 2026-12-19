"""Authenticated dashboard telemetry route dispatch and error mapping."""
from __future__ import annotations

from dataclasses import dataclass
import json
from typing import Any, Callable, Dict, Optional
from urllib.parse import parse_qs


@dataclass(frozen=True)
class DashboardTelemetryResponse:
    status: int
    payload: Any
    content_type: str = "application/json; charset=utf-8"


class DashboardTelemetryController:
    """Dispatch one already-authenticated telemetry route.

    The controller owns query validation, data-projection selection, and
    telemetry error mapping. It receives the handler's current telemetry
    source and gateway operations as callbacks; it owns no session, index, or
    HTTP response-writing state.
    """

    _QUERY_KEYS = frozenset({
        "window", "provider", "model", "outcome", "source_ip", "caller",
        "limit", "cursor",
    })

    def __init__(self, *, telemetry: Callable[[], Any],
                 select_source: Callable[[Any], Any],
                 gateway_snapshot: Callable[[], Any],
                 gateway_status_only: Callable[[], Any],
                 proxy: Callable[..., Any],
                 attach_credentials: Callable[[Any, Any], Any]) -> None:
        self._telemetry = telemetry
        self._select_source = select_source
        self._gateway_snapshot = gateway_snapshot
        self._gateway_status_only = gateway_status_only
        self._proxy = proxy
        self._attach_credentials = attach_credentials

    @staticmethod
    def _query(query_string: str) -> Dict[str, str]:
        values = ({} if not query_string else parse_qs(
            query_string, keep_blank_values=True, max_num_fields=16,
            strict_parsing=True))
        if (set(values) - DashboardTelemetryController._QUERY_KEYS
                or any(len(items) != 1 for items in values.values())):
            raise ValueError("unsupported or repeated query parameter")
        return {key: items[0] for key, items in values.items()}

    @staticmethod
    def _error(status: int, code: str, message: str) -> DashboardTelemetryResponse:
        return DashboardTelemetryResponse(status, {
            "error": {"code": code, "message": message, "status": status},
        })

    def get(self, path: str, query_string: str = "") -> DashboardTelemetryResponse:
        telemetry = self._telemetry()
        if telemetry is None:
            return self._error(
                503, "telemetry_unavailable",
                "Dashboard telemetry index is not configured.")
        try:
            query = self._query(query_string)
            window = query.get("window", "15m")
            provider = query.get("provider", "")
            model = query.get("model", "")
            if path in ("/api/overview", "/api/providers"):
                status, connected, live_code, live_body, ready_code, ready = (
                    self._gateway_snapshot())
            else:
                status, connected = self._gateway_status_only()
                live_code, live_body, ready_code, ready = 0, "", 0, {}
            self._select_source(status)
            telemetry = self._telemetry()
            if telemetry is None:
                raise OSError("dashboard telemetry source unavailable")

            if path == "/api/overview":
                result = telemetry.overview(
                    window=window, gateway_status=status,
                    liveness_status=live_code, liveness_body=live_body,
                    readiness_status=ready_code, readiness=ready,
                    status_connected=connected)
            elif path == "/api/timeseries":
                result = telemetry.timeseries(
                    window=window, provider=provider, model=model)
            elif path == "/api/requests":
                result = telemetry.requests(
                    window=window, provider=provider, model=model,
                    outcome=query.get("outcome", ""),
                    source_ip=query.get("source_ip", ""),
                    caller=query.get("caller", ""),
                    limit=query.get("limit", 50),
                    cursor=query.get("cursor", ""))
            elif path == "/api/muse-activity":
                result = telemetry.muse_activity(window=window)
            elif path.startswith("/api/requests/"):
                request_id = path[len("/api/requests/"):]
                result = telemetry.request_detail(request_id)
            elif path == "/api/providers":
                if ready_code not in (200, 503):
                    ready = {"status": "unknown"}
                result = telemetry.providers(
                    window=window, provider=provider, model=model,
                    readiness=ready, gateway_status=status)
                credential_status, credential_body = self._proxy(
                    "GET", "/__locus_gateway_credentials")
                if credential_status == 200:
                    try:
                        self._attach_credentials(
                            result.get("providers"), json.loads(credential_body))
                    except (TypeError, ValueError):
                        pass
            elif path == "/api/cache":
                result = telemetry.cache(
                    window=window, provider=provider, model=model)
            elif path == "/api/diagnostics":
                result = telemetry.diagnostics(
                    window=window, provider=provider, model=model)
            else:
                return DashboardTelemetryResponse(
                    404, b"Not found", "text/plain; charset=utf-8")
            return DashboardTelemetryResponse(200, result)
        except KeyError:
            return self._error(404, "request_not_found", "Request not found.")
        except (ValueError, OverflowError) as exc:
            return self._error(400, "invalid_query", str(exc))
        except (OSError, TimeoutError):
            return self._error(
                503, "telemetry_unavailable",
                "Dashboard telemetry is temporarily unavailable.")
