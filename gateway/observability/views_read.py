"""Read-only projections over the operational observability state."""
from __future__ import annotations

from typing import Any, Dict, Optional

from gateway.observability.redaction import scrub_structure, scrub_value


class OperationalViewsReadMixin:
    def provider_health_view(self) -> Dict[str, Any]:
        with self._lock:
            providers = [dict(v) for v in self._provider_health.values()]
        providers.sort(key=lambda p: p["provider"])
        return {
            "view": "provider_health",
            "providers": [
                {
                    "provider": p["provider"],
                    "state": p["state"],
                    # The upstream error string is scrubbed on the way
                    # out, exactly like errors_view() and snapshot()
                    # do.  A provider error can carry a credential
                    # that the provider echoed back, and this view is
                    # documented as independently queryable, so it
                    # must be safe to consume on its own.
                    "last_error": scrub_value(p["last_error"]),
                    "error_rate": p["error_rate"],
                    "degraded": p["degraded"],
                    # The recorded counters are already maintained by
                    # record_provider_result; the public view exposes them
                    # so a consumer can reconcile the request total, the
                    # error total and the error rate. ``requests`` counts
                    # physical attempts exactly once each.
                    "requests": int(p.get("requests", 0)),
                    "errors": int(p.get("errors", 0)),
                    # Attempts whose response headers were accepted but
                    # whose body was not (yet) fully consumed. Kept
                    # separate from ``requests`` so an accepted-but-
                    # truncated attempt is never mistaken for a completed
                    # healthy operation.
                    "accepted": int(p.get("accepted", 0)),
                }
                for p in providers
            ],
        }

    def credential_status_view(self) -> Dict[str, Any]:
        with self._lock:
            credentials = [dict(v) for v in self._credential_status.values()]
        credentials.sort(key=lambda c: (c["provider"], c["account"]))
        return {
            "view": "credential_status",
            "credentials": credentials,
        }

    def route_capacity_view(self) -> Dict[str, Any]:
        with self._lock:
            routes = [dict(v) for v in self._route_capacity.values()]
        routes.sort(key=lambda r: r["route"])
        return {"view": "route_capacity", "routes": routes}

    def client_usage_view(self, client: str) -> Dict[str, Any]:
        """Client-scoped usage: returns ONLY `client`'s own data."""
        with self._lock:
            own = self._client_usage.get(client)
        return {
            "view": "client_usage",
            "client": client,
            "requests": own["requests"] if own else 0,
            "tokens": own["tokens"] if own else 0,
            "cost": own["cost"] if own else 0.0,
        }

    def active_streams_view(self) -> Dict[str, Any]:
        with self._lock:
            streams = [dict(v) for v in self._active_streams.values()]
        streams.sort(key=lambda s: s["stream_id"])
        return {
            "view": "active_streams",
            "count": len(streams),
            "streams": streams,
        }

    def errors_view(self, category: Optional[str] = None) -> Dict[str, Any]:
        with self._lock:
            errors = list(self._recent_errors)
        if category is not None:
            errors = [e for e in errors if e.get("category") == category]
        return {"view": "errors", "errors": scrub_structure(errors)}

    def cost_view(self, period: str = "all") -> Dict[str, Any]:
        with self._lock:
            entries = list(self._cost_entries)
        by_provider: Dict[str, float] = {}
        by_account: Dict[str, float] = {}
        by_client: Dict[str, float] = {}
        total = 0.0
        for entry in entries:
            total += entry["cost"]
            by_provider[entry["provider"]] = (
                by_provider.get(entry["provider"], 0.0) + entry["cost"]
            )
            by_account[entry["account"]] = (
                by_account.get(entry["account"], 0.0) + entry["cost"]
            )
            by_client[entry["client"]] = (
                by_client.get(entry["client"], 0.0) + entry["cost"]
            )
        return {
            "view": "cost",
            "period": period,
            "total": round(total, 6),
            "by_provider": {k: round(v, 6) for k, v in sorted(by_provider.items())},
            "by_account": {k: round(v, 6) for k, v in sorted(by_account.items())},
            "by_client": {k: round(v, 6) for k, v in sorted(by_client.items())},
        }

    def snapshot(self) -> Dict[str, Any]:
        """Full read-only snapshot (scrubbed) for a status endpoint.

        Note: client usage is aggregate here by design; per-client data is
        only available through :meth:`client_usage_view` for ONE client.
        """
        return scrub_structure({
            "provider_health": self.provider_health_view(),
            "credential_status": self.credential_status_view(),
            "route_capacity": self.route_capacity_view(),
            "active_streams": self.active_streams_view(),
            "errors": self.errors_view(),
            "cost": self.cost_view(),
        })

