"""Versioned read-only projections for the local Locus dashboard.

HTTP authentication/validation lives in :mod:`gateway.dashboard`; this module
owns only bounded query semantics over the incremental request index.
"""
from __future__ import annotations

import base64
import json
import math
import re
import time
from datetime import datetime, timezone
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

from gateway.dashboard_index import SQLiteTelemetryIndex

SCHEMA_VERSION = 1
_WINDOWS = {"5m": 300, "15m": 900, "1h": 3600, "24h": 86400}
_BUCKETS = {"5m": 15, "15m": 30, "1h": 120, "24h": 900}
_OUTCOMES = {
    "success", "upstream_error", "delivery_failed", "uncertain_outcome",
    "upstream_incomplete", "precommit_failed", "client_disconnected",
    "route_disabled", "denied", "unknown",
}
_IDENTITY_SEP = "\x1f"
_IDENTITY_SAFE = re.compile(r"^[A-Za-z0-9_.:#-]{1,128}$")


def _utc(value: Optional[float]) -> Optional[str]:
    if value is None:
        return None
    return datetime.fromtimestamp(float(value), timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _num(value: Any) -> Optional[float]:
    if isinstance(value, bool):
        return None
    try:
        result = float(value)
        return result if math.isfinite(result) else None
    except (TypeError, ValueError, OverflowError):
        return None


def _int(value: Any, default: Optional[int] = None) -> Optional[int]:
    if isinstance(value, bool):
        return default
    try:
        return int(value)
    except (TypeError, ValueError, OverflowError):
        return default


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


def _filters(provider: str = "", model: str = "", outcome: str = "") -> Tuple[str, List[Any]]:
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
        clauses.append("outcome=?")
        params.append(outcome)
    return (" AND ".join(clauses), params)


def _cursor_encode(completed: float, logical_id: str, start: float,
                   end: float, window: str) -> str:
    raw = json.dumps([float(completed), logical_id, float(start), float(end), window],
                     separators=(",", ":")).encode()
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def _cursor_decode(cursor: str, window: str) -> Tuple[float, str, float, float]:
    if not cursor or len(cursor) > 512:
        raise ValueError("invalid pagination cursor")
    try:
        parts = json.loads(base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4)))
        completed, logical_id, cursor_start, cursor_end, cursor_window = parts
        completed = float(completed)
        cursor_start, cursor_end = float(cursor_start), float(cursor_end)
        if (not isinstance(logical_id, str) or len(logical_id) > 128
                or cursor_window != window
                or not math.isfinite(cursor_start) or not math.isfinite(cursor_end)
                or cursor_end - cursor_start != _WINDOWS[window]
                or cursor_end > time.time() + 60):
            raise ValueError
        return completed, logical_id, cursor_start, cursor_end
    except Exception as exc:
        raise ValueError("invalid pagination cursor") from exc


class DashboardData:
    """Bounded summary, request, provider, cache, and diagnostic queries."""

    def __init__(self, index: SQLiteTelemetryIndex) -> None:
        self.index = index

    def _range(self, window: str) -> Tuple[float, float, int]:
        self.index.ingest_once()
        return _window(window)

    @staticmethod
    def _where(start: float, end: float, provider: str = "", model: str = "",
               outcome: str = "") -> Tuple[str, List[Any]]:
        identity, params = _filters(provider, model, outcome)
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
                 status_connected: bool = False) -> Dict[str, Any]:
        start, end, seconds = self._range(window)
        gateway_status = dict(gateway_status or {})
        readiness = dict(readiness or {})
        where, values = self._where(start, end)
        rows = self.index.query(
            "SELECT COUNT(*) AS requests, "
            "SUM(CASE WHEN outcome='success' THEN 1 ELSE 0 END) AS successes, "
            "SUM(CASE WHEN outcome='success' THEN 0 ELSE 1 END) AS failures, "
            "SUM(CASE WHEN failure_category<>'' THEN 1 ELSE 0 END) AS provider_errors "
            "FROM requests WHERE " + where, values,
        )[0]
        latest_start = end - 60
        recent = self.index.query(
            "SELECT COUNT(*) AS n FROM requests WHERE completed>=? AND completed<=?",
            (latest_start, end),
        )[0]["n"]
        cache = self._cache_summary(start, end, "", "")
        runtime = {
            "source_identity": _source_identity(gateway_status.get("deployment")),
            "generation": gateway_status.get("generation"),
            "max_concurrent_global": gateway_status.get("max_concurrent_global"),
            "max_concurrent_per_client": (gateway_status.get("settings") or {}).get("max_concurrent_per_client"),
            "max_concurrent_per_model": (gateway_status.get("settings") or {}).get("max_concurrent_per_model"),
            "model_max_concurrent": (gateway_status.get("settings") or {}).get("model_max_concurrent"),
            "client_identity_mode": (gateway_status.get("deployment") or {}).get("client_identity_mode"),
            "telemetry_source": "sanitized request log + active gateway status",
            "settings": gateway_status.get("settings") or {},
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
            "window_requests": int(rows.get("requests") or 0),
        }
        provider_rows = self._provider_rows(start, end, readiness_view, gateway_status)
        outcome_health = "unknown"
        if int(rows.get("requests") or 0):
            outcome_health = "degraded" if int(rows.get("failures") or 0) else "healthy"
        gateway = {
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
            source_identity=runtime.get("source_identity"),
            measurement_seconds=seconds,
        )

    def timeseries(self, *, window: str = "15m", provider: str = "",
                   model: str = "") -> Dict[str, Any]:
        start, end, seconds = self._range(window)
        interval = _BUCKETS[window]
        aligned_end = int(end // interval) * interval
        aligned_start = aligned_end - int(math.ceil(seconds / interval)) * interval
        where, values = self._where(aligned_start, aligned_end, provider, model)
        rows = self.index.query(
            "SELECT CAST(completed/? AS INTEGER)*? AS bucket, COUNT(*) AS requests, "
            "SUM(CASE WHEN outcome='success' THEN 1 ELSE 0 END) AS successes, "
            "SUM(CASE WHEN outcome='success' THEN 0 ELSE 1 END) AS failures, "
            "SUM(CASE WHEN admission_wait_ms>0 THEN 1 ELSE 0 END) AS queued_requests, "
            "AVG(admission_wait_ms) AS avg_queue_wait_ms, "
            "AVG(upstream_service_ms) AS avg_provider_ms "
            "FROM requests WHERE " + where + " GROUP BY bucket ORDER BY bucket",
            [interval, interval] + values,
        )
        indexed = {int(r["bucket"]): r for r in rows}
        bucket_count = int(math.ceil(seconds / interval))
        buckets = []
        for i in range(bucket_count):
            stamp = aligned_start + i * interval
            row = indexed.get(stamp, {})
            buckets.append({
                "timestamp": _utc(stamp), "requests": int(row.get("requests") or 0),
                "successes": int(row.get("successes") or 0),
                "failures": int(row.get("failures") or 0),
                "queued_requests": int(row.get("queued_requests") or 0),
                "avg_queue_wait_ms": _num(row.get("avg_queue_wait_ms")),
                "avg_provider_ms": _num(row.get("avg_provider_ms")),
            })
        return _envelope(
            self.index, aligned_start, aligned_end, window=window,
            bucket_seconds=interval, buckets=buckets,
            measurement_window={"start": _utc(aligned_start), "end": _utc(aligned_end), "interval_seconds": interval},
        )

    def requests(self, *, window: str = "15m", provider: str = "",
                 model: str = "", outcome: str = "", limit: Any = 50,
                 cursor: str = "") -> Dict[str, Any]:
        start, end, _seconds = self._range(window)
        try:
            page_size = int(limit)
        except (TypeError, ValueError):
            raise ValueError("limit must be an integer")
        if page_size < 1 or page_size > 100:
            raise ValueError("limit must be between 1 and 100")
        where, values = self._where(start, end, provider, model, outcome)
        cursor_clause = ""
        cursor_values: List[Any] = []
        if cursor:
            stamp, logical_id, start, end = _cursor_decode(cursor, window)
            where, values = self._where(start, end, provider, model, outcome)
            cursor_clause = " AND (completed<? OR (completed=? AND logical_id<?))"
            cursor_values = [stamp, stamp, logical_id]
        total = int(self.index.query(
            "SELECT COUNT(*) AS n FROM requests WHERE " + where, values)[0]["n"])
        rows = self.index.query(
            "SELECT payload FROM requests WHERE " + where + cursor_clause +
            " ORDER BY completed DESC,logical_id DESC LIMIT ?",
            values + cursor_values + [page_size + 1],
        )
        has_more = len(rows) > page_size
        payloads = [json.loads(row["payload"]) for row in rows[:page_size]]
        next_cursor = None
        if has_more and payloads:
            last = payloads[-1]
            next_cursor = _cursor_encode(
                float(last["timestamp_completed"]), last["logical_request_id"], start, end, window)
        return _envelope(
            self.index, start, end, window=window,
            requests=payloads, total_in_window=total,
            next_cursor=next_cursor,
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
        configured = readiness.get("status") != "unknown" and bool(readiness)
        availability = {
            str(item.get("provider")): item for item in readiness.get("providers", [])
            if isinstance(item, dict)
        }
        gateway_status = dict(gateway_status or {})
        rows = self._provider_rows(start, end, readiness, gateway_status)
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
        for row in self._provider_rows(start, end, readiness, gateway_status):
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
                "message": ("Availability is unconfigured; request outcomes remain separately available." if not configured else
                            "Availability is outcome-based; unverified routes have not produced a confirming live result."),
            },
        )

    def cache(self, *, window: str = "15m", provider: str = "",
              model: str = "") -> Dict[str, Any]:
        start, end, _seconds = self._range(window)
        summary = self._cache_summary(start, end, provider, model)
        groups = self._cache_rows(start, end, provider, model)
        public_groups = [{key: value for key, value in row.items()
                          if not key.startswith("_")} for row in groups]
        return _envelope(
            self.index, start, end, window=window,
            summary=summary["summary"], providers=public_groups[:200],
            truncated=len(public_groups) > 200,
            source_identity=None,
            savings_note="Estimated savings are unavailable unless trusted provider cache prices and ledger-priced usage are both available.",
        )

    def diagnostics(self, *, window: str = "15m", provider: str = "",
                    model: str = "") -> Dict[str, Any]:
        start, end, _seconds = self._range(window)
        where, values = self._where(start, end, provider, model)
        totals = self.index.query(
            "SELECT SUM(CASE WHEN outcome IN ('denied','admission_denied','route_disabled') THEN 1 ELSE 0 END) AS denied, "
            "SUM(retry_count) AS retried, "
            "SUM(CASE WHEN outcome='uncertain_outcome' THEN 1 ELSE 0 END) AS uncertain, "
            "SUM(CASE WHEN outcome='upstream_incomplete' OR gateway_error_code='UPSTREAM_RESPONSE_INCOMPLETE' THEN 1 ELSE 0 END) AS incomplete "
            "FROM requests WHERE " + where, values,
        )[0]
        diagnostics = self.index.query(
            "SELECT payload FROM requests WHERE " + where +
            " AND (outcome<>'success' OR retry_count>0 OR failure_category<>'') "
            "ORDER BY completed DESC,logical_id DESC LIMIT 100", values,
        )
        details = []
        for row in diagnostics:
            item = json.loads(row["payload"])
            details.append({
                "timestamp_completed": item.get("timestamp_completed"),
                "environment": item.get("environment"), "provider": item.get("provider"),
                "failure_category": item.get("failure_category"),
                "gateway_error_code": item.get("gateway_error_code"),
                "retry_decision": item.get("retry_decision"),
                "physical_attempt_count": item.get("physical_attempt_count"),
                "final_gateway_outcome": item.get("final_gateway_outcome"),
                "settlement_state": "unavailable",
            })
        counts = {key: int(totals.get(key) or 0)
                  for key in ("denied", "retried", "uncertain", "incomplete")}
        return _envelope(self.index, start, end, window=window,
                         counts=counts, diagnostics=details)

    def _provider_rows(self, start: float, end: float,
                       readiness: Mapping[str, Any],
                       gateway_status: Optional[Mapping[str, Any]] = None) -> List[Dict[str, Any]]:
        rows = self.index.query(
            "SELECT environment,provider,account,route,model,credential_ref,"
            "COUNT(*) AS requests,SUM(CASE WHEN outcome='success' THEN 0 ELSE 1 END) AS errors,"
            "AVG(upstream_service_ms) AS provider_time_avg_ms "
            "FROM requests WHERE completed>=? AND completed<=? "
            "GROUP BY environment,provider,account,route,model,credential_ref "
            "ORDER BY environment,provider,account,model LIMIT 201", (start, end),
        )
        readiness_items = {
            str(item.get("provider")): item for item in readiness.get("providers", [])
            if isinstance(item, dict)
        }
        result = []
        for row in rows:
            data = dict(row)
            item = (readiness_items.get(str(data.get("environment"))) or
                    readiness_items.get(str(data.get("provider"))))
            if not readiness.get("configured", readiness.get("status") != "unknown"):
                availability = {"configured": False, "usable": None, "verified": None, "state": "not configured"}
            elif item is None:
                availability = {"configured": True, "usable": None, "verified": None, "state": "unverified"}
            else:
                usable = bool(item.get("usable"))
                verified = bool(item.get("verified"))
                availability = {"configured": True, "usable": usable, "verified": verified,
                                "state": ("up" if usable else "down") if verified else "unverified"}
            data["availability"] = availability
            data["provider_key"] = identity_key(data.get("environment", ""), data.get("provider", ""), data.get("account", ""), route=data.get("route", ""))
            data["model_key"] = identity_key(data.get("environment", ""), data.get("provider", ""), data.get("account", ""), data.get("model", ""), data.get("route", ""))
            data["credential_reference"] = data.pop("credential_ref", "") or None
            data["requests"] = int(data["requests"] or 0)
            data["errors"] = int(data["errors"] or 0)
            data["provider_time_avg_ms"] = _num(data["provider_time_avg_ms"])
            result.append(data)
        # Preserve configured route identity even before it has produced a request.
        # A missing request outcome is not evidence that the route is unhealthy.
        runtime = dict(gateway_status or {})
        routes = runtime.get("routes") or runtime.get("provider_routes") or {}
        if isinstance(routes, dict):
            for route_key, route_info in routes.items():
                if not isinstance(route_info, dict):
                    continue
                models = route_info.get("model_capacity") or {}
                if not isinstance(models, dict):
                    models = {}
                provider_name = str(route_info.get("provider") or route_info.get("provider_id") or route_key)
                environment = str(route_info.get("environment") or provider_name)
                account = str(route_info.get("account") or "")
                for model_name in (models or {"": None}):
                    identity = (environment, provider_name, account, str(model_name))
                    if any((r.get("environment"), r.get("provider"), r.get("account"), r.get("model")) == identity for r in result):
                        continue
                    item = readiness_items.get(environment) or readiness_items.get(provider_name)
                    if not readiness.get("configured", readiness.get("status") != "unknown"):
                        availability = {"configured": False, "usable": None, "verified": None, "state": "not configured"}
                    elif item is None:
                        availability = {"configured": True, "usable": None, "verified": None, "state": "unverified"}
                    else:
                        usable, verified = bool(item.get("usable")), bool(item.get("verified"))
                        availability = {"configured": True, "usable": usable, "verified": verified,
                                        "state": ("up" if usable else "down") if verified else "unverified"}
                    result.append({
                        "environment": environment, "provider": provider_name,
                        "account": account, "route": str(route_key), "model": str(model_name),
                        "requests": 0, "errors": 0, "provider_time_avg_ms": None,
                        "availability": availability,
                        "provider_key": identity_key(environment, provider_name, account, route=str(route_key)),
                        "model_key": identity_key(environment, provider_name, account, str(model_name), str(route_key)),
                        "credential_reference": None,
                    })
        for env_name, env_status in (runtime.get("environments") or {}).items():
            if not isinstance(env_status, dict):
                continue
            names = env_status.get("provider_ids") or []
            if not names and env_status.get("provider_id"):
                names = [env_status["provider_id"]]
            for provider_name in names:
                provider_name = str(provider_name)
                models = env_status.get("model_capacity") or {}
                configured_models = list(models) if isinstance(models, dict) else []
                if not configured_models:
                    configured_models = [""]
                for model_name in configured_models:
                    model_name = str(model_name)
                    if any(r.get("environment") == str(env_name) and
                           r.get("provider") == provider_name and
                           not r.get("account") and r.get("model") == model_name
                           for r in result):
                        continue
                    item = readiness_items.get(provider_name) or readiness_items.get(str(env_name))
                    configured = bool(readiness.get("configured", readiness.get("status") != "unknown"))
                    verified = bool(item.get("verified")) if item else False
                    usable = bool(item.get("usable")) if item else False
                    availability = ({"configured": False, "usable": None, "verified": None,
                                     "state": "not configured"} if not configured else
                                    {"configured": True, "usable": usable if item else None,
                                     "verified": verified if item else None,
                                     "state": (("up" if usable else "down") if verified else "unverified")})
                    model_info = models.get(model_name, {}) if isinstance(models, dict) else {}
                    result.append({
                        "environment": str(env_name), "provider": provider_name,
                        "account": "", "route": str(env_status.get("endpoint_id") or provider_name),
                        "model": model_name, "requests": 0, "errors": 0,
                        "capacity": model_info.get("concurrency_limit") if isinstance(model_info, dict) else None,
                        "provider_time_avg_ms": None, "availability": availability,
                        "provider_key": identity_key(str(env_name), provider_name, "", route=str(env_status.get("endpoint_id") or provider_name)),
                        "model_key": identity_key(str(env_name), provider_name, "", model_name, str(env_status.get("endpoint_id") or provider_name)),
                        "credential_reference": None,
                    })
        return result

    def _cache_rows(self, start: float, end: float, provider: str,
                    model: str) -> List[Dict[str, Any]]:
        clauses = ["completed>=?", "completed<=?"]
        params: List[Any] = [start, end]
        if provider:
            identity = _decode_identity(provider, (3, 4))
            env, name, account = identity[:3]
            clauses.extend(("environment=?", "provider=?", "account=?"))
            params.extend((env, name, account))
            if len(identity) == 4:
                clauses.append("route=?")
                params.append(identity[3])
        if model:
            identity = _decode_identity(model, (4, 5))
            env, name, account, model_name = identity[:4]
            clauses.extend(("environment=?", "provider=?", "account=?", "model=?"))
            params.extend((env, name, account, model_name))
            if len(identity) == 5:
                clauses.append("route=?")
                params.append(identity[4])
        rows = self.index.query(
            "SELECT environment,provider,account,route,model,"
            "COUNT(*) AS requests,"
            "SUM(CASE WHEN cache_observation_state IN ('HIT','MISS') THEN 1 ELSE 0 END) AS measured_requests,"
            "SUM(CASE WHEN cache_observation_state='HIT' THEN 1 ELSE 0 END) AS hit_requests,"
            "SUM(CASE WHEN cache_observation_state='MISS' THEN 1 ELSE 0 END) AS miss_requests,"
            "SUM(CASE WHEN cache_observation_state='CONFLICT' THEN 1 ELSE 0 END) AS conflict_requests,"
            "SUM(CASE WHEN cache_observation_state='UNSUPPORTED' THEN 1 ELSE 0 END) AS unsupported_requests,"
            "SUM(CASE WHEN cache_observation_state<>'UNSUPPORTED' THEN 1 ELSE 0 END) AS eligible_requests,"
            "SUM(CASE WHEN cache_read_provenance='reported' THEN cache_read_tokens ELSE 0 END) AS read_tokens,"
            "SUM(CASE WHEN cache_read_provenance='reported' AND cache_eligible_input_provenance='reported' AND cache_observation_state IN ('HIT','MISS') THEN cache_read_tokens ELSE 0 END) AS valid_read_tokens,"
            "SUM(CASE WHEN cache_write_provenance='reported' THEN cache_write_tokens ELSE 0 END) AS write_tokens,"
            "SUM(CASE WHEN cache_read_provenance='reported' AND cache_eligible_input_provenance='reported' AND cache_observation_state IN ('HIT','MISS') THEN cache_eligible_input_tokens ELSE 0 END) AS denominator_tokens,"
            "SUM(CASE WHEN cache_write_provenance='reported' THEN 1 ELSE 0 END) AS write_measured_requests,"
            "MAX(cache_anomaly) AS anomaly "
            "FROM requests WHERE " + " AND ".join(clauses) +
            " GROUP BY environment,provider,account,route,model ORDER BY environment,provider,account,model LIMIT 201",
            params,
        )
        output = []
        for row in rows:
            data = dict(row)
            measured = int(data.get("measured_requests") or 0)
            eligible = int(data.get("eligible_requests") or 0)
            hits = int(data.get("hit_requests") or 0)
            misses = int(data.get("miss_requests") or 0)
            conflicts = int(data.get("conflict_requests") or 0)
            unsupported = int(data.get("unsupported_requests") or 0)
            if unsupported == int(data.get("requests") or 0):
                state = "UNSUPPORTED"
            elif conflicts:
                state = "CONFLICT"
            elif not measured:
                state = "UNKNOWN"
            elif hits and misses:
                state = "MIXED"
            elif hits:
                state = "HIT"
            else:
                state = "MISS"
            denominator = int(data.get("denominator_tokens") or 0)
            read_tokens = data.get("read_tokens") if measured else None
            write_tokens = data.get("write_tokens") if int(data.get("write_measured_requests") or 0) else None
            data.update({
                "provider_key": identity_key(data.get("environment", ""), data.get("provider", ""), data.get("account", ""), route=data.get("route", "")),
                "model_key": identity_key(data.get("environment", ""), data.get("provider", ""), data.get("account", ""), data.get("model", ""), data.get("route", "")),
                "requests": int(data.get("requests") or 0),
                "read_tokens": int(read_tokens) if read_tokens is not None else None,
                "write_tokens": int(write_tokens) if write_tokens is not None else None,
                "eligible_requests": eligible,
                "measured_requests": measured,
                "coverage": measured / eligible if eligible else None,
                "reuse_rate": (int(data.get("valid_read_tokens") or 0) / denominator) if denominator > 0 and measured > 0 else None,
                "_valid_read_tokens": int(data.get("valid_read_tokens") or 0),
                "_denominator_tokens": denominator,
                "evidence_state": state,
                "evidence_states": {"HIT": hits, "MISS": misses,
                                    "UNKNOWN": max(0, eligible - measured - conflicts),
                                    "CONFLICT": conflicts, "UNSUPPORTED": unsupported},
                "anomaly": data.get("anomaly") or None,
                "savings": None,
            })
            output.append(data)
        return output

    def _cache_summary(self, start: float, end: float,
                       provider: str, model: str) -> Dict[str, Any]:
        clauses = ["completed>=?", "completed<=?"]
        params: List[Any] = [start, end]
        if provider:
            identity = _decode_identity(provider, (3, 4))
            env, name, account = identity[:3]
            clauses.extend(("environment=?", "provider=?", "account=?"))
            params.extend((env, name, account))
            if len(identity) == 4:
                clauses.append("route=?")
                params.append(identity[3])
        if model:
            identity = _decode_identity(model, (4, 5))
            env, name, account, model_name = identity[:4]
            clauses.extend(("environment=?", "provider=?", "account=?", "model=?"))
            params.extend((env, name, account, model_name))
            if len(identity) == 5:
                clauses.append("route=?")
                params.append(identity[4])
        aggregate = self.index.query(
            "SELECT SUM(CASE WHEN cache_observation_state IN ('HIT','MISS') THEN 1 ELSE 0 END) AS measured, "
            "SUM(CASE WHEN cache_observation_state<>'UNSUPPORTED' THEN 1 ELSE 0 END) AS eligible, "
            "SUM(CASE WHEN cache_read_provenance='reported' THEN cache_read_tokens ELSE 0 END) AS reads, "
            "SUM(CASE WHEN cache_write_provenance='reported' THEN cache_write_tokens ELSE 0 END) AS writes, "
            "SUM(CASE WHEN cache_write_provenance='reported' THEN 1 ELSE 0 END) AS write_measured, "
            "SUM(CASE WHEN cache_read_provenance='reported' AND cache_eligible_input_provenance='reported' AND cache_observation_state IN ('HIT','MISS') THEN cache_read_tokens ELSE 0 END) AS valid_reads, "
            "SUM(CASE WHEN cache_read_provenance='reported' AND cache_eligible_input_provenance='reported' AND cache_observation_state IN ('HIT','MISS') THEN cache_eligible_input_tokens ELSE 0 END) AS denominator, "
            "SUM(CASE WHEN cache_observation_state='HIT' THEN 1 ELSE 0 END) AS hits, "
            "SUM(CASE WHEN cache_observation_state='MISS' THEN 1 ELSE 0 END) AS misses, "
            "SUM(CASE WHEN cache_observation_state='CONFLICT' THEN 1 ELSE 0 END) AS conflicts, "
            "SUM(CASE WHEN cache_observation_state='UNSUPPORTED' THEN 1 ELSE 0 END) AS unsupported "
            "FROM requests WHERE " + " AND ".join(clauses), params,
        )[0]
        eligible = int(aggregate.get("eligible") or 0)
        measured = int(aggregate.get("measured") or 0)
        denom = int(aggregate.get("denominator") or 0)
        conflicts = int(aggregate.get("conflicts") or 0)
        return {"summary": {
            "read_tokens": int(aggregate["reads"] or 0) if measured else None,
            "write_tokens": int(aggregate["writes"] or 0) if aggregate.get("write_measured") else None,
            "reuse_rate": int(aggregate.get("valid_reads") or 0) / denom if denom > 0 else None,
            "measured_requests": measured,
            "eligible_requests": eligible,
            "coverage": measured / eligible if eligible else None,
            "state_counts": {
                "HIT": int(aggregate.get("hits") or 0),
                "MISS": int(aggregate.get("misses") or 0),
                "UNKNOWN": max(0, eligible - measured - conflicts),
                "CONFLICT": conflicts,
                "UNSUPPORTED": int(aggregate.get("unsupported") or 0),
            },
            "savings": None,
        }}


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
