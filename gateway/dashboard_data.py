"""Versioned read-only projections for the local Locus dashboard.

HTTP authentication/validation lives in :mod:`gateway.dashboard`; this module
owns only bounded query semantics over the incremental request index.
"""
from __future__ import annotations

import base64
import ipaddress
import json
import re
import time
from datetime import datetime, timezone
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

from gateway.dashboard_index import SQLiteTelemetryIndex
from gateway.dashboard_cache_data import DashboardCacheData
from gateway.dashboard_provider_data import (
    _LATENCY_SAMPLE_LIMIT,
    DashboardProviderData,
)
from gateway.dashboard_attribution_data import DashboardAttributionData
from gateway.dashboard_muse_activity import DashboardMuseActivityData
from gateway.dashboard_diagnostics import DashboardDiagnosticsData
from gateway.dashboard_request_projection import (
    bounded_text as _summary_text,
    integer as _int,
    number as _num,
    project_request_summary,
)
from gateway.dashboard_settled_history import DashboardSettledHistoryData
from gateway.dashboard_timeseries_data import DashboardTimeseriesData
from gateway.dashboard_request_history_data import DashboardRequestHistoryData
from gateway.dashboard_overview_metrics import DashboardOverviewMetricsData

SCHEMA_VERSION = 1
_WINDOWS = {"5m": 300, "15m": 900, "1h": 3600, "24h": 86400}
_BUCKETS = {"5m": 15, "15m": 30, "1h": 120, "24h": 900}
_OUTCOMES = {
    "success", "upstream_error", "delivery_failed", "uncertain_outcome",
    "upstream_incomplete", "precommit_failed", "client_disconnected",
    "route_disabled", "denied", "unknown", "verified_success",
    "upstream_failure", "client_disconnect", "precommit_failure",
    "admission_denial", "other_failure",
}
_OUTCOME_CATEGORIES = {
    "verified_success", "upstream_failure", "client_disconnect",
    "uncertain_outcome", "precommit_failure", "delivery_failure",
    "admission_denial", "other_failure", "unknown",
}
_IDENTITY_SEP = "\x1f"
_IDENTITY_SAFE = re.compile(r"^[A-Za-z0-9_.:#-]{1,128}$")


def _utc(value: Optional[float]) -> Optional[str]:
    if value is None:
        return None
    return datetime.fromtimestamp(float(value), timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def identity_key(environment: str, provider: str, account: str,
                 model: Optional[str] = None, route: Optional[str] = None,
                 credential: Optional[str] = None) -> str:
    parts = [environment or "", provider or "", account or ""]
    if model is not None:
        parts.append(model or "")
    if route is not None:
        parts.append(route or "")
    if credential is not None:
        parts.append(credential or "")
    encoded = json.dumps(parts, ensure_ascii=True, separators=(",", ":")).encode()
    return base64.urlsafe_b64encode(encoded).decode().rstrip("=")


def _decode_identity(value: str, expected: Any) -> Tuple[str, ...]:
    if not isinstance(value, str) or len(value) > 1024:
        raise ValueError("invalid identity filter")
    try:
        raw = base64.urlsafe_b64decode(value + "=" * (-len(value) % 4))
        parts = json.loads(raw)
    except Exception as exc:
        raise ValueError("invalid identity filter") from exc
    expected_lengths = set(expected) if isinstance(expected, (tuple, list, set)) else {expected}
    if (not isinstance(parts, list) or len(parts) not in expected_lengths
            or any(not isinstance(part, str) or len(part) > 128 for part in parts)):
        raise ValueError("invalid identity filter")
    if any(part and not _IDENTITY_SAFE.fullmatch(part) for part in parts):
        raise ValueError("invalid identity filter")
    return tuple(parts)


def _window(window: str, now: Optional[float] = None) -> Tuple[float, float, int]:
    if window not in _WINDOWS:
        raise ValueError("window must be one of 5m, 15m, 1h, 24h")
    end = float(now if now is not None else time.time())
    seconds = _WINDOWS[window]
    return end - seconds, end, seconds


def _envelope(index: SQLiteTelemetryIndex, start: Optional[float],
              end: Optional[float], **values: Any) -> Dict[str, Any]:
    source = values.pop("source_identity", None)
    if source is None:
        latest = index.query("SELECT payload FROM requests ORDER BY completed DESC LIMIT 1")
        if latest:
            try:
                item = json.loads(latest[0]["payload"])
                parts = [str(item.get(key))[:20] for key in ("build_commit", "code_identity")
                         if isinstance(item.get(key), str) and item.get(key)]
                source = " · ".join(parts) if parts else None
            except (ValueError, TypeError):
                source = None
    return {
        "schema_version": SCHEMA_VERSION,
        "generated_at": _utc(time.time()),
        "measurement_window": {"start": _utc(start), "end": _utc(end)},
        "completeness": index.completeness(),
        **values,
        "source_identity": source,
    }


def _filters(provider: str = "", model: str = "", outcome: str = "",
             source_ip: str = "", caller: str = "") -> Tuple[str, List[Any]]:
    clauses: List[str] = []
    params: List[Any] = []
    if provider:
        identity = _decode_identity(provider, (3, 4, 5))
        env, name, account = identity[:3]
        clauses.extend(("environment=?", "provider=?", "account=?"))
        params.extend((env, name, account))
        if len(identity) == 4:
            clauses.append("route=?")
            params.append(identity[3])
        elif len(identity) == 5:
            clauses.extend(("route=?", "credential_ref=?"))
            params.extend((identity[3], identity[4]))
    if model:
        identity = _decode_identity(model, (4, 5, 6))
        env, name, account, model_name = identity[:4]
        clauses.extend(("environment=?", "provider=?", "account=?", "model=?"))
        params.extend((env, name, account, model_name))
        if len(identity) == 5:
            clauses.append("route=?")
            params.append(identity[4])
        elif len(identity) == 6:
            clauses.extend(("route=?", "credential_ref=?"))
            params.extend((identity[4], identity[5]))
    if outcome:
        if outcome not in _OUTCOMES:
            raise ValueError("unsupported outcome filter")
        clauses.append("outcome_category=?" if outcome in _OUTCOME_CATEGORIES
                       else "outcome=?")
        params.append(outcome)
    if source_ip:
        try:
            source_ip = ipaddress.ip_address(source_ip.strip()).compressed
        except (AttributeError, ValueError):
            raise ValueError("source_ip must be a valid IP address")
        clauses.append("json_extract(payload, '$.source_ip')=?")
        params.append(source_ip)
    if caller:
        if len(caller) > 96 or any(ord(char) < 32 for char in caller):
            raise ValueError("caller filter is invalid")
        clauses.append("json_extract(payload, '$.caller_identity')=?")
        params.append(caller)
    return (" AND ".join(clauses), params)


def _default_go_authority_snapshot() -> Tuple[Any, Any]:
    """Fetch the Go sidecar snapshot without ever raising.

    Returns ``(snapshot, error)``. No configured sidecar socket means no
    observation (``(None, None)`` → unknown). Any fetch failure returns
    the typed error so the section reads unknown with its code — never
    zero, never Python physical counters.
    """
    import os
    try:
        socket_path = (os.environ.get("LOCUS_CAPACITY_SOCKET", "") or "").strip()
    except Exception:
        return None, None
    if not socket_path:
        return None, None
    try:
        from gateway.runtime.capacity_registry import shared_go_authority
        return shared_go_authority(socket_path).snapshot(), None
    except Exception as exc:  # fail-closed faults stay typed via the error
        return None, exc


def _resolve_authority_section(snapshot: Any = None, error: Any = None,
                               provider: Any = None) -> Dict[str, Any]:
    """Build the separate Go authority section for a dashboard projection.

    An explicit ``snapshot``/``error`` wins (tests stub here); otherwise
    an explicit zero-argument ``provider`` callable is consulted; else the
    sidecar is consulted only when configured. Never raises: the worst
    case is an unknown section.
    """
    from gateway.observability.views_read import build_authority_section
    if snapshot is None and error is None:
        if provider is not None:
            try:
                snapshot = provider()
            except Exception as exc:
                error = exc
        else:
            snapshot, error = _default_go_authority_snapshot()
    return build_authority_section(snapshot, error)


class DashboardData:
    """Compose bounded dashboard response views over the canonical index."""

    def __init__(self, index: SQLiteTelemetryIndex) -> None:
        self.index = index
        self._cache_data = DashboardCacheData(
            index, identity_encoder=identity_key,
            identity_decoder=_decode_identity)
        self._provider_data = DashboardProviderData(
            index, identity_encoder=identity_key,
            sample_limit=_LATENCY_SAMPLE_LIMIT)
        self._attribution_data = DashboardAttributionData(index)
        self._muse_activity_data = DashboardMuseActivityData(index)
        self._diagnostics_data = DashboardDiagnosticsData(index)
        self._settled_history_data = DashboardSettledHistoryData(index)

    def live_snapshot(self, *, gateway_status: Optional[Mapping[str, Any]] = None,
                      liveness_status: int = 0, liveness_body: str = "",
                      readiness_status: int = 0,
                      readiness: Optional[Mapping[str, Any]] = None,
                      status_connected: bool = False,
                      batches: Optional[Mapping[str, Any]] = None,
                      authority_snapshot: Any = None,
                      authority_error: Any = None,
                      authority_provider: Any = None) -> Dict[str, Any]:
        """Join current gateway capacity to settled, provenance-aware history."""
        # Unlike the historical endpoints, this snapshot does not pass through
        # _range(); advance the incremental index before reading its 60-second
        # history so SSE and polling reflect newly settled records.
        # One ingest_once() batch (256 records) per 2s snapshot cannot drain
        # a large backlog (e.g. after dashboard start), so the index falls
        # arbitrarily behind while still reporting "current". Drain a bounded
        # number of batches per snapshot until caught up; the bound keeps the
        # live snapshot from blocking indefinitely on a huge log.
        for _ in range(10):
            result = self.index.ingest_once()
            if not result.get("backlog"):
                break
        now = time.time()
        overview = self.overview(
            window="15m", gateway_status=gateway_status,
            liveness_status=liveness_status, liveness_body=liveness_body,
            readiness_status=readiness_status, readiness=readiness,
            status_connected=status_connected,
            authority_snapshot=authority_snapshot,
            authority_error=authority_error,
            authority_provider=authority_provider)
        kpis = overview.get("kpis") or {}
        history = self._settled_history_data.project(
            start=now - 60.0, end=now,
            cache_reuse_rate=kpis.get("cache_reuse_rate"),
            cache_evidence_coverage=kpis.get("cache_evidence_coverage"))
        completeness = overview.get("completeness") or {}
        return {
            "schema_version": 1,
            "generated_at": now,
            "dashboard_connected": True,
            "gateway_connected": bool(status_connected),
            # Telemetry is "current" only when the settled index has actually
            # caught up to the request log. "available" (the file exists) is
            # true for a stale orphaned index and previously let a 30+ minute
            # lag read as current. Freshness is the backlog/partial state.
            # An explicit gateway-source mismatch (False) blocks current:
            # the index is reading the wrong log. Unknown (None) does not:
            # select_telemetry_source() reports None for older gateways and
            # for a disconnected gateway, and a gateway disconnect must not
            # flip readable local telemetry to "unavailable" (the dashboard
            # keeps gateway connectivity and telemetry freshness separate).
            "telemetry_current": bool(
                completeness.get("available")
                and not completeness.get("backlog")
                and not completeness.get("lost_rotated_sources")
                and completeness.get("verification_state") == "verified"
                and completeness.get("gateway_source_match") is not False),
            "gateway": overview.get("gateway") or {},
            "runtime": overview.get("runtime") or {},
            "live_capacity": {
                "active": kpis.get("active"), "queued": kpis.get("queued"),
                "capacity": kpis.get("capacity"),
                "runtime_capacity": (overview.get("runtime") or {}).get("runtime_capacity") or {},
                "providers": overview.get("providers") or [],
            },
            # Separate Go authority section: displayed alongside — never
            # summed into — the Python physical counters above.
            "authority": overview.get("authority") or {"go": {
                "authority": "go", "status": "unknown"}},
            "settled_history": history,
            "batches": dict(batches or {"available": False}),
            "telemetry": overview.get("completeness") or {},
        }

    def _range(self, window: str) -> Tuple[float, float, int]:
        self.index.ingest_once()
        return _window(window)

    @staticmethod
    def _where(start: float, end: float, provider: str = "", model: str = "",
               outcome: str = "", source_ip: str = "",
               caller: str = "") -> Tuple[str, List[Any]]:
        identity, params = _filters(provider, model, outcome, source_ip, caller)
        clauses = ["completed>=?", "completed<=?"]
        values: List[Any] = [start, end]
        if identity:
            clauses.append(identity)
            values.extend(params)
        return " AND ".join(clauses), values

    def overview(self, *, window: str = "15m",
                 gateway_status: Optional[Mapping[str, Any]] = None,
                 liveness_status: int = 0, liveness_body: str = "",
                 readiness_status: int = 0,
                 readiness: Optional[Mapping[str, Any]] = None,
                 status_connected: bool = False,
                 authority_snapshot: Any = None,
                 authority_error: Any = None,
                 authority_provider: Any = None) -> Dict[str, Any]:
        start, end, seconds = self._range(window)
        gateway_status = dict(gateway_status or {})
        readiness = dict(readiness or {})
        operational = gateway_status.get("operational_health")
        if (isinstance(operational, dict)
                and operational.get("schema_version") == 1
                and isinstance(operational.get("readiness"), dict)):
            readiness = dict(operational["readiness"])
        metrics = DashboardOverviewMetricsData.project(
            self.index, start, end, _OUTCOME_CATEGORIES)
        rows = metrics["rows"]
        outcome_counts = metrics["outcome_counts"]
        recent = metrics["recent_requests"]
        caller_attribution = self._attribution_data.caller_attribution(start, end)
        source_ip_attribution = self._attribution_data.source_ip_attribution(
            start, end)
        cache = self._cache_data.summary(start, end, "", "")
        runtime = {
            "source_identity": _source_identity(gateway_status.get("deployment")),
            "runtime_capacity": gateway_status.get("runtime_capacity") or {},
            "generation": gateway_status.get("generation"),
            "max_concurrent_global": gateway_status.get("max_concurrent_global"),
            "max_concurrent_per_client": (gateway_status.get("settings") or {}).get("max_concurrent_per_client"),
            "max_concurrent_per_model": (gateway_status.get("settings") or {}).get("max_concurrent_per_model"),
            "model_max_concurrent": (gateway_status.get("settings") or {}).get("model_max_concurrent"),
            "client_identity_mode": (
                (gateway_status.get("security") or {}).get(
                    "client_identity_mode")
                or (gateway_status.get("deployment") or {}).get(
                    "client_identity_mode")),
            "security_profile": (gateway_status.get("security") or {}).get("profile"),
            "client_key_mode": (gateway_status.get("security") or {}).get(
                "client_key_mode"),
            "legacy_credential_passthrough": (
                (gateway_status.get("security") or {}).get(
                    "legacy_credential_passthrough")),
            "telemetry_source": "sanitized request log + active gateway status",
            "settings": gateway_status.get("settings") or {},
            # The gateway owns the classification of how each setting can
            # be changed, so the interface cannot promise a hot reload
            # the gateway would reject.
            "setting_mutability": gateway_status.get("setting_mutability") or {},
            "restart_required_settings": gateway_status.get("restart_required_settings") or [],
        }
        shared = gateway_status.get("shared_budget") or {}
        readiness_configured = readiness_status in (200, 503) and readiness.get("status") != "unknown"
        if readiness.get("status") == "unknown":
            readiness_configured = False
        if not readiness:
            readiness_configured = False
        readiness_view = dict(readiness)
        readiness_view["configured"] = readiness_configured
        readiness_view["http_status"] = readiness_status or None
        liveness = {
            "http_status": liveness_status or None,
            "status": liveness_body.strip() if liveness_body else "unknown",
            "process_alive": (True if liveness_status == 200 else
                              False if liveness_status == 503 else None),
        }
        kpis = {
            "requests_per_minute": int(recent) if recent is not None else None,
            "rate_basis": "completed logical requests in the trailing 60 seconds",
            "active": _int(shared.get("gateway_active"), _int(gateway_status.get("gateway_wide_active"))),
            "queued": _int(gateway_status.get("queued")),
            "capacity": _int((shared.get("limits") or {}).get("gateway_wide"), _int(gateway_status.get("max_concurrent_global"))),
            "cache_reuse_rate": cache["summary"]["reuse_rate"],
            "cache_evidence_coverage": cache["summary"]["coverage"],
            "provider_errors": int(rows.get("provider_errors") or 0),
            "upstream_failure_requests": int(rows.get("upstream_failures") or 0),
            "downstream_disconnect_requests": int(rows.get("disconnects") or 0),
            "uncertain_outcome_requests": int(rows.get("uncertain") or 0),
            "closed_after_delivery_requests": int(rows.get("closed_after_delivery") or 0),
            "window_requests": int(rows.get("requests") or 0),
            "non_success_requests": int(rows.get("failures") or 0),
            "non_success_rate": (
                int(rows.get("failures") or 0) / int(rows.get("requests") or 1)
                if int(rows.get("requests") or 0) else None),
        }
        provider_rows = self._provider_data.rows(start, end, readiness_view, gateway_status)
        # Separate Go authority section: sourced from the sidecar snapshot,
        # displayed alongside — never summed into — the Python counters.
        authority = _resolve_authority_section(
            authority_snapshot, authority_error, authority_provider)
        outcome_health = "unknown"
        if int(rows.get("requests") or 0):
            outcome_health = "degraded" if int(rows.get("failures") or 0) else "healthy"
        gateway = {
            "operational_health": (operational if isinstance(operational, dict)
                                   and operational.get("schema_version") == 1
                                   else None),
            "data_source": {"connected": bool(status_connected),
                            "message": "Authenticated gateway status available" if status_connected else "Gateway status unavailable"},
            "liveness": liveness,
            "readiness": readiness_view,
            "outcome_health": {"status": outcome_health,
                                "requests": int(rows.get("requests") or 0),
                                "failures": int(rows.get("failures") or 0)},
        }
        return _envelope(
            self.index, start, end, window=window, gateway=gateway,
            runtime=runtime, kpis=kpis, providers=provider_rows[:8],
            authority=authority,
            outcome_breakdown={
                "counts": outcome_counts,
                "request_count": int(rows.get("requests") or 0),
                "non_success_count": int(rows.get("failures") or 0),
                "non_success_rate": kpis["non_success_rate"],
            },
            caller_attribution=caller_attribution,
            source_ip_attribution=source_ip_attribution,
            source_identity=runtime.get("source_identity"),
            measurement_seconds=seconds,
        )

    def timeseries(self, *, window: str = "15m", provider: str = "",
                   model: str = "") -> Dict[str, Any]:
        start, end, seconds = self._range(window)
        projection = DashboardTimeseriesData.project(
            self.index, end=end, seconds=seconds,
            interval=_BUCKETS[window], provider=provider, model=model,
            where_for=self._where, utc=_utc, number=_num)
        return _envelope(
            self.index, projection["start"], projection["end"], window=window,
            bucket_seconds=projection["interval"],
            buckets=projection["buckets"],
            measurement_window=projection["measurement_window"],
        )

    def requests(self, *, window: str = "15m", provider: str = "",
                 model: str = "", outcome: str = "", source_ip: str = "",
                 caller: str = "", limit: Any = 50, cursor: str = "") -> Dict[str, Any]:
        start, end, _seconds = self._range(window)
        return DashboardRequestHistoryData.page(
            self.index, window=window, start=start, end=end,
            limit=limit, cursor=cursor,
            where_for=lambda page_start, page_end: self._where(
                page_start, page_end, provider, model, outcome, source_ip, caller),
            windows=_WINDOWS, summary_for=project_request_summary,
            envelope_for=_envelope)

    def muse_activity(self, *, window: str = "15m") -> Dict[str, Any]:
        """Summarize bounded recent traffic by client-asserted Muse labels."""
        start, end, _seconds = self._range(window)
        projection = self._muse_activity_data.project(start, end)
        return _envelope(
            self.index, start, end, window=window,
            activity=projection["activity"],
            sampled_requests=projection["sampled_requests"],
            truncated=projection["truncated"],
            active_state_note=projection["active_state_note"],
        )

    def request_detail(self, logical_id: str) -> Dict[str, Any]:
        if not isinstance(logical_id, str) or not 1 <= len(logical_id) <= 128:
            raise ValueError("invalid request identifier")
        if not re.fullmatch(r"[A-Za-z0-9._:#-]+", logical_id):
            raise ValueError("invalid request identifier")
        self.index.ingest_once()
        request = self.index.get_request(logical_id)
        if request is None:
            raise KeyError("request not found")
        attempts = request.get("attempts") or []
        cache = _request_cache_detail(request, attempts)
        request["cache"] = cache
        request["settlement_state"] = "unavailable"
        request["settlement_reason"] = "Authoritative accounting ledger is not connected to the dashboard read model."
        return _envelope(
            self.index, request.get("timestamp_started"),
            request.get("timestamp_completed"), request=request,
        )

    def providers(self, *, window: str = "15m", provider: str = "",
                  model: str = "", readiness: Optional[Mapping[str, Any]] = None,
                  gateway_status: Optional[Mapping[str, Any]] = None) -> Dict[str, Any]:
        start, end, _seconds = self._range(window)
        readiness = dict(readiness or {})
        configured = (
            bool(readiness)
            and readiness.get("status") != "unknown"
            and readiness.get("configured", True) is not False
        )
        readiness["configured"] = configured
        availability = {
            str(item.get("provider")): item for item in readiness.get("providers", [])
            if isinstance(item, dict)
        }
        gateway_status = dict(gateway_status or {})
        all_rows = self._provider_data.rows(start, end, readiness, gateway_status)
        rows = list(all_rows)
        p_filter = _decode_identity(provider, (3, 4)) if provider else None
        m_filter = _decode_identity(model, (4, 5)) if model else None
        if p_filter:
            rows = [r for r in rows if (r.get("environment"), r.get("provider"), r.get("account")) == p_filter[:3]
                    and (len(p_filter) == 3 or r.get("route") == p_filter[3])]
        if m_filter:
            rows = [r for r in rows if (r.get("environment"), r.get("provider"), r.get("account"), r.get("model")) == m_filter[:4]
                    and (len(m_filter) == 4 or r.get("route") == m_filter[4])]
        provider_opts = {}
        model_opts = {}
        for row in all_rows:
            pkey = identity_key(row.get("environment", ""), row.get("provider", ""), row.get("account", ""), route=row.get("route", ""))
            mkey = identity_key(row.get("environment", ""), row.get("provider", ""), row.get("account", ""), row.get("model", ""), row.get("route", ""))
            provider_opts[pkey] = {"value": pkey, "label": _display_identity(row, include_model=False)}
            model_opts[mkey] = {"value": mkey, "label": _display_identity(row, include_model=True)}
        return _envelope(
            self.index, start, end, window=window,
            providers=rows[:200], truncated=len(rows) > 200,
            filters={"providers": list(provider_opts.values()), "models": list(model_opts.values())},
            source_identity=_source_identity(gateway_status.get("deployment")),
            coverage={
                "measured_requests": sum(int(r.get("requests") or 0) for r in rows),
                "availability_configured": configured,
                "message": ("Provider health monitoring is not configured; request outcomes remain separately available." if not configured else
                            "Availability is outcome-based; unverified routes have not produced a confirming live result."),
            },
        )

    def cache(self, *, window: str = "15m", provider: str = "",
              model: str = "") -> Dict[str, Any]:
        start, end, _seconds = self._range(window)
        summary = self._cache_data.summary(start, end, provider, model)
        groups = self._cache_data.groups(start, end, provider, model)
        public_groups = [{key: value for key, value in row.items()
                          if not key.startswith("_")} for row in groups]
        return _envelope(
            self.index, start, end, window=window,
            summary=summary["summary"], providers=public_groups[:200],
            truncated=len(public_groups) > 200,
            source_identity=None,
            locality_intelligence=self._cache_data.locality_intelligence(),
            savings_note="Estimated savings are unavailable unless trusted provider cache prices and ledger-priced usage are both available.",
        )

    def diagnostics(self, *, window: str = "15m", provider: str = "",
                    model: str = "") -> Dict[str, Any]:
        start, end, _seconds = self._range(window)
        where, values = self._where(start, end, provider, model)
        projection = self._diagnostics_data.project(where, values)
        return _envelope(self.index, start, end, window=window,
                         **projection)



def _source_identity(receipt: Any) -> Optional[str]:
    if not isinstance(receipt, dict):
        return None
    commit = receipt.get("commit") or receipt.get("source_commit")
    identity = receipt.get("code_identity") or receipt.get("source_identity")
    parts = [str(x)[:20] for x in (commit, identity) if isinstance(x, str) and x]
    return " · ".join(parts) if parts else None


def _display_identity(row: Mapping[str, Any], include_model: bool) -> str:
    parts = [row.get("environment"), row.get("provider"), row.get("account"), row.get("route")]
    if include_model:
        parts.append(row.get("model"))
    return " / ".join(str(x) for x in parts if x) or "Unknown identity"


def _request_cache_detail(request: Mapping[str, Any],
                          attempts: Sequence[Mapping[str, Any]]) -> Dict[str, Any]:
    cache = {
        "observation_state": request.get("cache_observation_state") or "UNKNOWN",
        "raw_provider_fields": request.get("raw_cache_fields") or {},
        "read_tokens": {"value": request.get("cache_read_tokens"),
                        "provenance": request.get("cache_read_provenance")},
        "raw_read_tokens": request.get("raw_cache_read_tokens"),
        "write_tokens": {"value": request.get("cache_write_tokens"),
                         "provenance": request.get("cache_write_provenance")},
        "raw_write_tokens": request.get("raw_cache_write_tokens"),
        "eligible_input_tokens": {"value": request.get("cache_eligible_input_tokens"),
                                  "provenance": request.get("cache_eligible_input_provenance")},
        "read_provenance": request.get("cache_read_provenance"),
        "write_provenance": request.get("cache_write_provenance"),
        "accounting_basis": request.get("cache_accounting_basis"),
        "anomaly": request.get("cache_anomaly"),
    }
    if cache["read_tokens"]["value"] is None and attempts:
        for attempt in reversed(attempts):
            if attempt.get("cache_read_tokens") is not None:
                cache["read_tokens"] = {"value": attempt.get("cache_read_tokens"),
                                         "provenance": attempt.get("cache_read_provenance")}
                cache["raw_read_tokens"] = attempt.get("raw_cache_read_tokens")
                cache["raw_write_tokens"] = attempt.get("raw_cache_write_tokens")
                cache["raw_provider_fields"] = attempt.get("raw_cache_fields") or {}
                cache["observation_state"] = attempt.get("cache_observation_state", "UNKNOWN")
                break
    return cache


__all__ = [
    "SCHEMA_VERSION", "DashboardData", "identity_key",
]
