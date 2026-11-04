"""Versioned read-only projections for the local Locus dashboard.

HTTP authentication/validation lives in :mod:`gateway.dashboard`; this module
owns only bounded query semantics over the incremental request index.
"""
from __future__ import annotations

import base64
import ipaddress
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
_LATENCY_SAMPLE_LIMIT = 2_000
_REQUESTS_RESPONSE_BUDGET = 56 * 1024
_REQUEST_SUMMARY_TEXT_LIMITS = {
    "request_id": 128, "provider": 128, "model": 128,
    "outcome": 64, "delivery_outcome": 64,
    "latency_classification": 32,
}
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


def _summary_text(value: Any, limit: int) -> str:
    if isinstance(value, (dict, list, tuple)) or value is None:
        return ""
    return str(value)[:limit]


def _latency_percentiles(values: Sequence[float]) -> Dict[str, Any]:
    """Compute nearest-rank percentiles with one sort per bounded sample."""
    if not values:
        return {"sample_count": 0, "p50": None, "p95": None, "p99": None}
    ordered = sorted(values)
    count = len(ordered)

    def at(percentile: float) -> float:
        rank = max(1, int(math.ceil(count * percentile)))
        return float(ordered[rank - 1])
    return {
        "sample_count": count,
        "p50": at(0.50),
        "p95": at(0.95),
        "p99": at(0.99),
    }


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


_CALLER_ATTRIBUTION_LIMIT = 50


class DashboardData:
    """Bounded summary, request, provider, cache, and diagnostic queries."""

    def __init__(self, index: SQLiteTelemetryIndex) -> None:
        self.index = index

    def live_snapshot(self, *, gateway_status: Optional[Mapping[str, Any]] = None,
                      liveness_status: int = 0, liveness_body: str = "",
                      readiness_status: int = 0,
                      readiness: Optional[Mapping[str, Any]] = None,
                      status_connected: bool = False,
                      batches: Optional[Mapping[str, Any]] = None) -> Dict[str, Any]:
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
            status_connected=status_connected)
        summary = self.index.query(
            "SELECT COUNT(*) AS requests,COALESCE(SUM(retry_count),0) AS retries "
            "FROM requests WHERE completed>=? AND completed<=?",
            (now - 60.0, now))[0]
        outcome_rows = self.index.query(
            "SELECT outcome_category,COUNT(*) AS requests FROM requests "
            "WHERE completed>=? AND completed<=? GROUP BY outcome_category",
            (now - 60.0, now))
        rows = self.index.query(
            "SELECT payload,retry_count,completed FROM requests "
            "WHERE completed>=? AND completed<=? ORDER BY completed DESC LIMIT 5000",
            (now - 60.0, now))
        input_reported = input_estimated = output_reported = output_estimated = 0
        input_reported_count = input_estimated_count = 0
        output_reported_count = output_estimated_count = 0
        estimated_cost = 0.0
        estimated_cost_count = 0
        outcomes = {str(row["outcome_category"]): int(row["requests"] or 0)
                    for row in outcome_rows}
        for row in rows:
            payload = {}
            try:
                payload = json.loads(row.get("payload") or "{}")
            except (ValueError, TypeError):
                pass
            if not isinstance(payload, dict):
                payload = {}
            for field, total_name in (
                    ("input_tokens", "input_reported"),
                    ("estimated_input_tokens", "input_estimated"),
                    ("output_tokens", "output")):
                value = payload.get(field)
                if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
                    if total_name == "input_reported":
                        input_reported += value
                        input_reported_count += 1
                    elif total_name == "input_estimated":
                        input_estimated += value
                        input_estimated_count += 1
                    elif payload.get("output_tokens_provenance") == "reported":
                        output_reported += value
                        output_reported_count += 1
                    else:
                        if payload.get("output_tokens_provenance") == "estimated":
                            output_estimated += value
                            output_estimated_count += 1
            cost = payload.get("estimated_request_cost_usd")
            if isinstance(cost, (int, float)) and not isinstance(cost, bool) and cost >= 0:
                estimated_cost += float(cost)
                estimated_cost_count += 1
        kpis = overview.get("kpis") or {}
        completed = int(summary.get("requests") or 0)
        history = {
            "window_seconds": 60,
            "completed_requests": completed,
            "sampled_requests": len(rows),
            "sample_truncated": completed > len(rows),
            "requests_per_second": completed / 60.0,
            "reported_input_tokens_per_second": input_reported / 60.0,
            "reported_input_token_requests": input_reported_count,
            "estimated_input_tokens_per_second": input_estimated / 60.0,
            "estimated_input_token_requests": input_estimated_count,
            "reported_output_tokens_per_second": output_reported / 60.0,
            "reported_output_token_requests": output_reported_count,
            "estimated_output_tokens_per_second": output_estimated / 60.0,
            "estimated_output_token_requests": output_estimated_count,
            "retries": int(summary.get("retries") or 0),
            "outcomes": outcomes,
            "reported_cost_usd": None,
            "reported_cost_provenance": "unavailable",
            "estimated_cost_usd": estimated_cost if estimated_cost_count else None,
            "estimated_cost_requests": estimated_cost_count,
            "cost_unavailable_requests": max(0, completed - estimated_cost_count),
            "cache_reuse_rate": kpis.get("cache_reuse_rate"),
            "cache_evidence_coverage": kpis.get("cache_evidence_coverage"),
            "cache_window_seconds": 900,
        }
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
            "settled_history": history,
            "batches": dict(batches or {"available": False}),
            "telemetry": overview.get("completeness") or {},
        }

    def _caller_attribution(self, start: float, end: float) -> Dict[str, Any]:
        """Attribute exact window outcome splits to the calling client.

        Downstream disconnects belong to whoever hung up, not to the
        upstream provider: grouping the split by caller keeps one
        chatty client from reading as provider-wide failure. The
        caller label is client-asserted (or empty when unattributed)
        and is already exposed per request, so no new identity is
        published here.
        """
        rows = self.index.query(
            "SELECT COALESCE(json_extract(payload, '$.caller_identity'), '') AS caller, "
            "MAX(COALESCE(json_extract(payload, '$.caller_identity_mode'), '')) AS mode, "
            "COUNT(*) AS requests, "
            "SUM(CASE WHEN outcome_category='verified_success' THEN 1 ELSE 0 END) AS verified_success, "
            "SUM(CASE WHEN outcome_category='upstream_failure' THEN 1 ELSE 0 END) AS upstream_failures, "
            "SUM(CASE WHEN outcome_category='client_disconnect' THEN 1 ELSE 0 END) AS downstream_disconnects, "
            "SUM(CASE WHEN outcome_category='uncertain_outcome' THEN 1 ELSE 0 END) AS uncertain_outcomes, "
            "SUM(CASE WHEN downstream_outcome='closed_after_delivery' THEN 1 ELSE 0 END) AS closed_after_delivery "
            "FROM requests WHERE completed>=? AND completed<=? "
            "GROUP BY caller ORDER BY downstream_disconnects DESC, requests DESC "
            "LIMIT ?", (start, end, _CALLER_ATTRIBUTION_LIMIT + 1),
        )
        truncated = len(rows) > _CALLER_ATTRIBUTION_LIMIT
        callers = []
        for row in rows[:_CALLER_ATTRIBUTION_LIMIT]:
            caller = str(row.get("caller") or "")[:128] or "unattributed"
            callers.append({
                "caller_identity": caller,
                "caller_identity_mode": str(row.get("mode") or "")[:32] or "unknown",
                "requests": int(row.get("requests") or 0),
                "verified_success": int(row.get("verified_success") or 0),
                "upstream_failures": int(row.get("upstream_failures") or 0),
                "downstream_disconnects": int(row.get("downstream_disconnects") or 0),
                "uncertain_outcomes": int(row.get("uncertain_outcomes") or 0),
                "closed_after_delivery": int(row.get("closed_after_delivery") or 0),
            })
        return {"callers": callers, "truncated": truncated,
                "limit": _CALLER_ATTRIBUTION_LIMIT}

    def _source_ip_attribution(self, start: float, end: float) -> Dict[str, Any]:
        """Group traffic by validated source IP without inferring device identity."""
        limit = 50
        rows = self.index.query(
            "SELECT COALESCE(json_extract(payload, '$.source_ip'), '') AS source_ip, "
            "COALESCE(json_extract(payload, '$.source_ip_evidence'), 'unknown') AS evidence, "
            "COUNT(*) AS requests, "
            "COUNT(DISTINCT NULLIF(json_extract(payload, '$.caller_identity'), '')) AS callers, "
            "COUNT(DISTINCT CASE WHEN json_extract(payload, '$.caller_identity_mode')='authenticated' "
            "THEN json_extract(payload, '$.caller_identity') END) AS authenticated_callers, "
            "SUM(attempt_count) AS physical_attempts, SUM(retry_count) AS retries "
            "FROM requests WHERE completed>=? AND completed<=? "
            "GROUP BY source_ip,evidence ORDER BY requests DESC,source_ip LIMIT ?",
            (start, end, limit + 1),
        )
        groups = []
        for row in rows[:limit]:
            evidence = row.get("evidence")
            if evidence not in {"direct_peer", "trusted_proxy", "loopback", "unknown"}:
                evidence = "unknown"
            source_ip = str(row.get("source_ip") or "")[:128]
            groups.append({
                "source_ip": source_ip or "unknown",
                "source_ip_evidence": evidence,
                "requests": int(row.get("requests") or 0),
                "caller_identities": int(row.get("callers") or 0),
                "authenticated_callers": int(
                    row.get("authenticated_callers") or 0),
                "physical_attempts": int(row.get("physical_attempts") or 0),
                "retries": int(row.get("retries") or 0),
            })
        return {"sources": groups, "truncated": len(rows) > limit,
                "limit": limit}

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
                 status_connected: bool = False) -> Dict[str, Any]:
        start, end, seconds = self._range(window)
        gateway_status = dict(gateway_status or {})
        readiness = dict(readiness or {})
        operational = gateway_status.get("operational_health")
        if (isinstance(operational, dict)
                and operational.get("schema_version") == 1
                and isinstance(operational.get("readiness"), dict)):
            readiness = dict(operational["readiness"])
        where, values = self._where(start, end)
        rows = self.index.query(
            "SELECT COUNT(*) AS requests, "
            "SUM(CASE WHEN outcome_category='verified_success' THEN 1 ELSE 0 END) AS successes, "
            "SUM(CASE WHEN outcome_category='verified_success' THEN 0 ELSE 1 END) AS failures, "
            "SUM(CASE WHEN outcome IN ('upstream_error','upstream_incomplete') "
            "THEN 1 ELSE 0 END) AS provider_errors, "
            "SUM(CASE WHEN outcome_category='upstream_failure' THEN 1 ELSE 0 END) AS upstream_failures, "
            "SUM(CASE WHEN outcome_category='client_disconnect' THEN 1 ELSE 0 END) AS disconnects, "
            "SUM(CASE WHEN outcome_category='uncertain_outcome' THEN 1 ELSE 0 END) AS uncertain, "
            "SUM(CASE WHEN downstream_outcome='closed_after_delivery' THEN 1 ELSE 0 END) AS closed_after_delivery "
            "FROM requests WHERE " + where, values,
        )[0]
        outcome_rows = self.index.query(
            "SELECT outcome_category,COUNT(*) AS requests FROM requests WHERE "
            + where + " GROUP BY outcome_category", values)
        outcome_counts = {category: 0 for category in sorted(_OUTCOME_CATEGORIES)}
        for outcome_row in outcome_rows:
            category = outcome_row["outcome_category"]
            if category in outcome_counts:
                outcome_counts[category] = int(outcome_row["requests"] or 0)
        latest_start = end - 60
        recent = self.index.query(
            "SELECT COUNT(*) AS n FROM requests WHERE completed>=? AND completed<=?",
            (latest_start, end),
        )[0]["n"]
        caller_attribution = self._caller_attribution(start, end)
        source_ip_attribution = self._source_ip_attribution(start, end)
        cache = self._cache_summary(start, end, "", "")
        runtime = {
            "source_identity": _source_identity(gateway_status.get("deployment")),
            "runtime_capacity": gateway_status.get("runtime_capacity") or {},
            "generation": gateway_status.get("generation"),
            "max_concurrent_global": gateway_status.get("max_concurrent_global"),
            "max_concurrent_per_client": (gateway_status.get("settings") or {}).get("max_concurrent_per_client"),
            "max_concurrent_per_model": (gateway_status.get("settings") or {}).get("max_concurrent_per_model"),
            "model_max_concurrent": (gateway_status.get("settings") or {}).get("model_max_concurrent"),
            "client_identity_mode": (gateway_status.get("deployment") or {}).get("client_identity_mode"),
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
        provider_rows = self._provider_rows(start, end, readiness_view, gateway_status)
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
        interval = _BUCKETS[window]
        aligned_end = int(end // interval) * interval
        aligned_start = aligned_end - int(math.ceil(seconds / interval)) * interval
        where, values = self._where(aligned_start, aligned_end, provider, model)
        rows = self.index.query(
            "SELECT CAST(completed/? AS INTEGER)*? AS bucket, COUNT(*) AS requests, "
            "SUM(CASE WHEN outcome_category='verified_success' THEN 1 ELSE 0 END) AS successes, "
            "SUM(CASE WHEN outcome_category='verified_success' THEN 0 ELSE 1 END) AS failures, "
            "SUM(CASE WHEN entered_queue=1 THEN 1 ELSE 0 END) AS queued_requests, "
            "SUM(CASE WHEN entered_queue IS NULL THEN 1 ELSE 0 END) AS unknown_queue_requests, "
            "SUM(CASE WHEN outcome_category='admission_denial' THEN 1 ELSE 0 END) AS admission_denials, "
            "AVG(CASE WHEN entered_queue=1 THEN queue_wait_ms END) AS avg_queue_wait_ms, "
            "AVG(admission_wait_ms) AS avg_admission_wait_ms, "
            "SUM(CASE WHEN outcome_category='upstream_failure' THEN 1 ELSE 0 END) AS upstream_failures, "
            "SUM(CASE WHEN outcome_category='client_disconnect' THEN 1 ELSE 0 END) AS disconnects, "
            "SUM(CASE WHEN outcome_category='uncertain_outcome' THEN 1 ELSE 0 END) AS uncertain, "
            "SUM(CASE WHEN outcome_category='precommit_failure' THEN 1 ELSE 0 END) AS precommit_failures, "
            "SUM(CASE WHEN outcome_category='delivery_failure' THEN 1 ELSE 0 END) AS delivery_failures, "
            "SUM(CASE WHEN outcome_category='verified_success' THEN 1 ELSE 0 END) AS verified_successes, "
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
                "unknown_queue_requests": int(row.get("unknown_queue_requests") or 0),
                "admission_denials": int(row.get("admission_denials") or 0),
                "avg_queue_wait_ms": _num(row.get("avg_queue_wait_ms")),
                "avg_admission_wait_ms": _num(row.get("avg_admission_wait_ms")),
                "outcomes": {
                    "verified_success": int(row.get("verified_successes") or 0),
                    "upstream_failure": int(row.get("upstream_failures") or 0),
                    "client_disconnect": int(row.get("disconnects") or 0),
                    "uncertain": int(row.get("uncertain") or 0),
                    "precommit_failure": int(row.get("precommit_failures") or 0),
                    "delivery_failure": int(row.get("delivery_failures") or 0),
                    "admission_denial": int(row.get("admission_denials") or 0),
                },
                "avg_provider_ms": _num(row.get("avg_provider_ms")),
            })
        return _envelope(
            self.index, aligned_start, aligned_end, window=window,
            bucket_seconds=interval, buckets=buckets,
            measurement_window={"start": _utc(aligned_start), "end": _utc(aligned_end), "interval_seconds": interval},
        )

    def requests(self, *, window: str = "15m", provider: str = "",
                 model: str = "", outcome: str = "", source_ip: str = "",
                 caller: str = "", limit: Any = 50, cursor: str = "") -> Dict[str, Any]:
        start, end, _seconds = self._range(window)
        try:
            page_size = int(limit)
        except (TypeError, ValueError):
            raise ValueError("limit must be an integer")
        if page_size < 1 or page_size > 100:
            raise ValueError("limit must be between 1 and 100")
        where, values = self._where(
            start, end, provider, model, outcome, source_ip, caller)
        cursor_clause = ""
        cursor_values: List[Any] = []
        if cursor:
            stamp, logical_id, start, end = _cursor_decode(cursor, window)
            where, values = self._where(
                start, end, provider, model, outcome, source_ip, caller)
            cursor_clause = " AND (completed<? OR (completed=? AND logical_id<?))"
            cursor_values = [stamp, stamp, logical_id]
        total = int(self.index.query(
            "SELECT COUNT(*) AS n FROM requests WHERE " + where, values)[0]["n"])
        rows = self.index.query(
            "SELECT logical_id,completed,payload FROM requests WHERE " + where + cursor_clause +
            " ORDER BY completed DESC,logical_id DESC LIMIT ?",
            values + cursor_values + [page_size + 1],
        )
        base = _envelope(
            self.index, start, end, window=window,
            requests=[], total_in_window=total, next_cursor=None,
        )
        summaries = []
        next_cursor = None
        for position, row in enumerate(rows[:page_size]):
            item = json.loads(row["payload"])
            summary = {
                "request_id": _summary_text(
                    row["logical_id"], _REQUEST_SUMMARY_TEXT_LIMITS["request_id"]),
                "timestamp": _num(row["completed"]),
                "provider": _summary_text(
                    item.get("provider"), _REQUEST_SUMMARY_TEXT_LIMITS["provider"]),
                "model": _summary_text(
                    item.get("model"), _REQUEST_SUMMARY_TEXT_LIMITS["model"]),
                "outcome": _summary_text(
                    item.get("final_gateway_outcome"),
                    _REQUEST_SUMMARY_TEXT_LIMITS["outcome"]),
                "duration_ms": _num(item.get("duration_ms")),
                "admission_wait_ms": _num(item.get("admission_wait_ms")),
                "upstream_service_ms": _num(item.get("upstream_service_ms")),
                "delivery_outcome": _summary_text(
                    item.get("downstream_outcome"),
                    _REQUEST_SUMMARY_TEXT_LIMITS["delivery_outcome"]),
                "attempt_count": _int(item.get("physical_attempt_count"), 0),
                "input_tokens": item.get("input_tokens"),
                "estimated_input_tokens": item.get("estimated_input_tokens"),
                "admission_token_weight": item.get("admission_token_weight"),
                "cached_input_tokens": item.get("cache_read_tokens"),
                "cache_read_provenance": item.get("cache_read_provenance", "absent"),
                "output_tokens": item.get("output_tokens"),
                "output_tokens_provenance": item.get(
                    "output_tokens_provenance", "absent"),
                "cache_write_tokens": item.get("cache_write_tokens"),
                "cache_write_provenance": item.get(
                    "cache_write_provenance", "absent"),
                "cache_eligible_input_tokens": item.get(
                    "cache_eligible_input_tokens"),
                "cache_eligible_input_provenance": item.get(
                    "cache_eligible_input_provenance", "absent"),
                "cache_anomaly": item.get("cache_anomaly", ""),
                "context_prompt_estimate": item.get("context_prompt_estimate"),
                "context_prompt_upper_bound": item.get(
                    "context_prompt_upper_bound"),
                "context_reserved_output_tokens": item.get(
                    "context_reserved_output_tokens"),
                "context_estimation_basis": item.get(
                    "context_estimation_basis", "unknown"),
                "context_capacity": item.get("context_capacity", "unknown"),
                "input_policy_limit": item.get("input_policy_limit"),
                "input_policy_limit_source": item.get(
                    "input_policy_limit_source", "unset"),
                "uncached_input_tokens": (
                    max(0, item["input_tokens"] - item["cache_read_tokens"])
                    if isinstance(item.get("input_tokens"), int)
                    and isinstance(item.get("cache_read_tokens"), int)
                    and item.get("cache_read_provenance") == "reported"
                    else None),
                "caller_identity": item.get("caller_identity", ""),
                "caller_identity_mode": item.get("caller_identity_mode", "unknown"),
                "peer_address": item.get("peer_address", ""),
                "peer_port": item.get("peer_port", 0),
                "source_ip": item.get("source_ip", ""),
                "source_ip_evidence": item.get("source_ip_evidence", "unknown"),
                "client_machine_label": item.get("client_machine_label", ""),
                "client_machine_evidence": item.get(
                    "client_machine_evidence", "unknown"),
                "provider_destination_host": item.get(
                    "provider_destination_host", ""),
                "upstream_peer_address": item.get("upstream_peer_address", ""),
                "outbound_local_address": item.get("outbound_local_address", ""),
                "public_egress_address": item.get("public_egress_address", ""),
                "outbound_address_evidence": item.get(
                    "outbound_address_evidence", "unknown"),
                "muse_instance_id": item.get("muse_instance_id", ""),
                "muse_session_id": item.get("muse_session_id", ""),
                "resolved_model": item.get("resolved_model", ""),
                "request_fingerprint": item.get("request_fingerprint", ""),
                "input_policy_state": item.get("input_policy_state", "not_evaluated"),
                "estimated_request_cost_usd": item.get("estimated_request_cost_usd"),
                "request_cost_provenance": item.get("request_cost_provenance", "unavailable"),
                "request_cost_warning": item.get("request_cost_warning", False),
                "latency_classification": _summary_text(
                    item.get("latency_classification") or "UNKNOWN",
                    _REQUEST_SUMMARY_TEXT_LIMITS["latency_classification"]),
            }
            summaries.append(summary)
            has_more = position < len(rows) - 1 or len(rows) > page_size
            candidate_cursor = (
                _cursor_encode(float(row["completed"]), str(row["logical_id"]),
                               start, end, window)
                if has_more else None
            )
            candidate = dict(base, requests=list(summaries),
                             next_cursor=candidate_cursor)
            encoded_size = len(json.dumps(
                candidate, separators=(",", ":"),
                ensure_ascii=True).encode("utf-8"))
            if encoded_size > _REQUESTS_RESPONSE_BUDGET:
                summaries.pop()
                if not summaries:
                    raise ValueError("request summary exceeds response size limit")
                last = rows[position - 1]
                next_cursor = _cursor_encode(
                    float(last["completed"]), str(last["logical_id"]),
                    start, end, window)
                break
            next_cursor = candidate_cursor
        result = dict(base, requests=summaries, next_cursor=next_cursor)
        if len(json.dumps(result, separators=(",", ":"),
                          ensure_ascii=True).encode("utf-8")) > _REQUESTS_RESPONSE_BUDGET:
            raise ValueError("request summary exceeds response size limit")
        return result

    def muse_activity(self, *, window: str = "15m") -> Dict[str, Any]:
        """Summarize bounded recent traffic by client-asserted Muse labels.

        The request log is written at settlement, so this endpoint reports
        recent completed requests only. It never infers that a session is
        currently active or idle.
        """
        start, end, _seconds = self._range(window)
        sample_limit = 2_000
        rows = self.index.query(
            "SELECT payload FROM requests WHERE completed>=? AND completed<=? "
            "ORDER BY completed DESC,logical_id DESC LIMIT ?",
            (start, end, sample_limit + 1),
        )
        truncated = len(rows) > sample_limit
        groups: Dict[Tuple[str, str, str, str, str], Dict[str, Any]] = {}
        for row in rows[:sample_limit]:
            item = json.loads(row["payload"])
            instance = item.get("muse_instance_id") or ""
            session = item.get("muse_session_id") or ""
            thread = item.get("muse_thread_id") or ""
            # Keep uncorrelated traffic visible as one bucket; do not treat
            # the authenticated caller fingerprint as a Muse session ID.
            caller = item.get("caller_identity") or ""
            key = (instance or "unattributed", session, thread,
                   item.get("client_credential_reference") or "", caller)
            group = groups.get(key)
            if group is None:
                group = {
                    "instance_id": instance,
                    "session_id": session,
                    "thread_id": thread,
                    "client_credential_reference": key[3],
                    "caller_identity": caller,
                    "caller_identity_mode": item.get(
                        "caller_identity_mode", "unknown"),
                    "correlation_trust": item.get(
                        "muse_correlation_trust", "absent"),
                    "request_count": 0,
                    "reported_input_tokens": 0,
                    "reported_input_token_requests": 0,
                    "estimated_input_tokens": 0,
                    "estimated_input_token_requests": 0,
                    "reported_output_tokens": 0,
                    "reported_output_token_requests": 0,
                    "cache_read_tokens": 0,
                    "cache_read_token_requests": 0,
                    "last_seen": item.get("timestamp_completed"),
                    "last_outcome": item.get("final_gateway_outcome"),
                    "last_stream_requested": bool(
                        item.get("stream_requested")),
                    "last_delivery_evidence": item.get(
                        "delivery_evidence", "stream_delivery_unverified"),
                    "active_state": "unknown",
                    "correlated": bool(instance or session or thread),
                    "input_series": [],
                    "fingerprint_series": [],
                    "request_attempt_replays": 0,
                    "request_cost_warnings": 0,
                    "input_limit_exceedances": 0,
                    "physical_attempt_total": 0,
                    "max_input_tokens": 0,
                    "max_input_request_id": "",
                    "max_input_cache_tokens": None,
                    "max_input_cache_eligible_tokens": None,
                    "max_input_cache_provenance": "absent",
                    "max_input_output_tokens": None,
                    "max_input_attempts": 0,
                    "max_input_body_finished": None,
                    "max_input_terminal_event_present": None,
                    "latest_request_id": item.get("logical_request_id", ""),
                }
                groups[key] = group
            group["request_count"] += 1
            for source, total, coverage in (
                ("input_tokens", "reported_input_tokens",
                 "reported_input_token_requests"),
                ("estimated_input_tokens", "estimated_input_tokens",
                 "estimated_input_token_requests"),
                ("output_tokens", "reported_output_tokens",
                 "reported_output_token_requests"),
                ("cache_read_tokens", "cache_read_tokens",
                 "cache_read_token_requests"),
            ):
                value = item.get(source)
                if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
                    group[total] += value
                    group[coverage] += 1
            input_value = item.get("input_tokens")
            if not isinstance(input_value, int) or isinstance(input_value, bool):
                input_value = item.get("estimated_input_tokens")
            if isinstance(input_value, int) and not isinstance(input_value, bool) and input_value >= 0:
                group["input_series"].append((
                    item.get("timestamp_completed") or 0, input_value))
                if input_value > group["max_input_tokens"]:
                    group["max_input_tokens"] = input_value
                    group["max_input_request_id"] = item.get("logical_request_id", "")
                    group["max_input_cache_tokens"] = item.get("cache_read_tokens")
                    group["max_input_cache_eligible_tokens"] = item.get(
                        "cache_eligible_input_tokens")
                    group["max_input_cache_provenance"] = item.get(
                        "cache_read_provenance", "absent")
                    group["max_input_output_tokens"] = item.get("output_tokens")
                    group["max_input_attempts"] = item.get(
                        "physical_attempt_count", 0)
                    group["max_input_body_finished"] = item.get("body_finished")
                    group["max_input_terminal_event_present"] = item.get(
                        "terminal_event_present")
            fingerprint = item.get("request_fingerprint") or ""
            if fingerprint:
                group["fingerprint_series"].append((
                    item.get("timestamp_completed") or 0, fingerprint))
            attempts = item.get("physical_attempt_count")
            if isinstance(attempts, int) and not isinstance(attempts, bool):
                group["request_attempt_replays"] += max(0, attempts - 1)
                group["physical_attempt_total"] += max(0, attempts)
            if item.get("request_cost_warning") is True:
                group["request_cost_warnings"] += 1
            if item.get("input_policy_state") in {
                    "exceeded_observed", "exceeded_enforced"}:
                group["input_limit_exceedances"] += 1
        for group in groups.values():
            series = sorted(group.pop("input_series"))
            group["observed_input_min"] = min(
                (value for _stamp, value in series), default=None)
            group["observed_input_max"] = max(
                (value for _stamp, value in series), default=None)
            group["consecutive_growth_events"] = sum(
                1 for previous, current in zip(series, series[1:])
                if current[1] > previous[1])
            fingerprints = sorted(group.pop("fingerprint_series"))
            latest_by_fingerprint: Dict[str, Any] = {}
            repeated_in_five_minutes = 0
            for stamp, fingerprint in fingerprints:
                previous = latest_by_fingerprint.get(fingerprint)
                if previous is not None and 0 <= stamp - previous <= 300:
                    repeated_in_five_minutes += 1
                latest_by_fingerprint[fingerprint] = stamp
            group["repeated_fingerprint_requests"] = repeated_in_five_minutes
            if not group["correlated"]:
                group["consecutive_growth_events"] = None
                group["repeated_fingerprint_requests"] = None
            cached = group.get("max_input_cache_tokens")
            eligible = group.get("max_input_cache_eligible_tokens")
            group["max_input_cache_reuse"] = (
                round(cached / eligible, 4)
                if isinstance(cached, int) and isinstance(eligible, int)
                and eligible > 0
                and group.get("max_input_cache_provenance") == "reported" else None)
            output = group.get("max_input_output_tokens")
            group["large_input_small_output_signal"] = bool(
                group["max_input_tokens"] >= 32_000
                and isinstance(output, int) and output < 256)
        activity = sorted(
            groups.values(),
            key=lambda group: (group["request_count"], group["last_seen"] or 0),
            reverse=True,
        )[:100]
        return _envelope(
            self.index, start, end, window=window, activity=activity,
            sampled_requests=min(sample_limit, len(rows)), truncated=truncated,
            active_state_note=(
                "Current per-session activity is unavailable from settled request logs."),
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
        all_rows = self._provider_rows(start, end, readiness, gateway_status)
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
            " AND (outcome<>'success' OR retry_count>0) "
            "ORDER BY completed DESC,logical_id DESC LIMIT 100", values,
        )
        details = []
        for row in diagnostics:
            item = json.loads(row["payload"])
            outcome = item.get("final_gateway_outcome") or "unknown"
            retry_count = int(item.get("retry_count") or 0)
            if outcome == "client_disconnected":
                diagnostic_category = "downstream_disconnected"
            elif outcome == "uncertain_outcome":
                diagnostic_category = "uncertain_outcome"
            elif outcome == "delivery_failed":
                diagnostic_category = "delivery_failed"
            elif outcome == "success" and retry_count:
                diagnostic_category = "retried_success"
            else:
                diagnostic_category = (
                    item.get("failure_category") or outcome)
            details.append({
                "request_id": item.get("logical_request_id"),
                "timestamp_completed": item.get("timestamp_completed"),
                "environment": item.get("environment"), "provider": item.get("provider"),
                "diagnostic_category": diagnostic_category,
                "failure_category": item.get("failure_category"),
                "gateway_error_code": item.get("gateway_error_code"),
                "retry_decision": item.get("retry_decision"),
                "physical_attempt_count": item.get("physical_attempt_count"),
                "retry_count": retry_count,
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
            "COUNT(*) AS requests,"
            "SUM(CASE WHEN outcome='success' THEN 1 ELSE 0 END) AS successes,"
            "SUM(CASE WHEN outcome IN ('upstream_error','upstream_incomplete') THEN 1 ELSE 0 END) AS errors,"
            "SUM(CASE WHEN outcome='client_disconnected' THEN 1 ELSE 0 END) AS downstream_disconnects,"
            "SUM(CASE WHEN outcome='uncertain_outcome' THEN 1 ELSE 0 END) AS uncertain_outcomes,"
            "SUM(CASE WHEN outcome='delivery_failed' THEN 1 ELSE 0 END) AS delivery_failures,"
            "SUM(CASE WHEN downstream_outcome='closed_after_delivery' THEN 1 ELSE 0 END) AS closed_after_delivery,"
            "SUM(CASE WHEN outcome='upstream_incomplete' OR gateway_error_code='UPSTREAM_RESPONSE_INCOMPLETE' THEN 1 ELSE 0 END) AS incomplete_requests,"
            "MAX(CASE WHEN outcome<>'success' THEN completed ELSE NULL END) AS last_failure_at,"
            "AVG(upstream_service_ms) AS provider_time_avg_ms "
            "FROM requests WHERE completed>=? AND completed<=? "
            "GROUP BY environment,provider,account,route,model,credential_ref "
            "ORDER BY environment,provider,account,model LIMIT 201", (start, end),
        )
        # Percentiles use a fixed-size newest-first sample of scalar timing
        # columns. The exact request/error counts above remain unbounded SQL
        # aggregates; sample completeness is explicit when the cap is hit.
        latency_rows = self.index.query(
            "SELECT environment,provider,account,route,model,credential_ref,"
            "outcome,duration_ms,admission_wait_ms,upstream_service_ms,payload "
            "FROM requests WHERE completed>=? AND completed<=? "
            "ORDER BY completed DESC,logical_id DESC LIMIT ?",
            (start, end, _LATENCY_SAMPLE_LIMIT),
        )
        latency_samples: Dict[Tuple[str, ...], Dict[str, Any]] = {}
        credential_fingerprints: Dict[Tuple[str, ...], str] = {}
        for sample in latency_rows:
            identity = tuple(sample.get(name) or "" for name in (
                "environment", "provider", "account", "route", "model",
                "credential_ref"))
            bucket = latency_samples.setdefault(identity, {
                "rows": 0,
                "request_total_ms": [], "admission_wait_ms": [],
                "upstream_service_ms": [],
            })
            bucket["rows"] += 1
            if identity not in credential_fingerprints:
                try:
                    sample_payload = json.loads(sample.get("payload") or "{}")
                except (TypeError, ValueError):
                    sample_payload = {}
                fingerprint = (sample_payload.get("upstream_credential_fingerprint")
                               if isinstance(sample_payload, dict) else None)
                if isinstance(fingerprint, str) and fingerprint:
                    credential_fingerprints[identity] = fingerprint
            for field, column in (
                    ("request_total_ms", "duration_ms"),
                    ("admission_wait_ms", "admission_wait_ms"),
                    ("upstream_service_ms", "upstream_service_ms")):
                value = sample.get(column)
                if (not isinstance(value, bool)
                        and isinstance(value, (int, float))
                        and math.isfinite(value) and value >= 0):
                    bucket[field].append(float(value))
        latency_sample_complete = len(latency_rows) < _LATENCY_SAMPLE_LIMIT
        window_seconds = max(0.0, float(end) - float(start))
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
                availability = {"configured": False, "usable": None, "verified": None, "state": "not monitored", "verification_state": "unverified", "evidence_source": "none", "last_observed_at": None, "reason": "Independent provider monitoring is disabled."}
            elif item is None:
                availability = {"configured": True, "usable": None, "verified": None, "state": "unverified", "verification_state": "unverified", "evidence_source": "none", "last_observed_at": None, "reason": "No provider health evidence is available."}
            else:
                usable = bool(item.get("usable"))
                verified = bool(item.get("verified"))
                availability = {"configured": True, "usable": usable, "verified": verified,
                                "state": ("request_ok" if usable else "request_failed") if verified else "unverified",
                                "verification_state": item.get("verification_state", "verified" if verified else "unverified"),
                                "evidence_source": item.get("evidence_source", "unknown"),
                                "last_observed_at": _num(item.get("last_observed_at")),
                                "reason": _summary_text(item.get("reason"), 160)}
            if item and isinstance(item.get("availability_probe"), dict):
                probe = item["availability_probe"]
                availability["probe"] = {
                    "configured": bool(probe.get("configured", True)),
                    "status": _summary_text(probe.get("status"), 32),
                    "source": "provider_metadata_api",
                    "last_observed_at": _num(probe.get("last_observed_at")),
                    "status_code": _int(probe.get("status_code")),
                    "stale": probe.get("stale"),
                    "freshness_state": _summary_text(
                        probe.get("freshness_state"), 16) or "unknown",
                    "reason": _summary_text(probe.get("reason"), 160),
                }
            data["availability"] = availability
            data["provider_key"] = identity_key(data.get("environment", ""), data.get("provider", ""), data.get("account", ""), route=data.get("route", ""))
            data["model_key"] = identity_key(data.get("environment", ""), data.get("provider", ""), data.get("account", ""), data.get("model", ""), data.get("route", ""))
            data["credential_reference"] = data.pop("credential_ref", "") or None
            data["requests"] = int(data["requests"] or 0)
            data["successes"] = int(data["successes"] or 0)
            data["errors"] = int(data["errors"] or 0)
            data["downstream_disconnects"] = int(
                data["downstream_disconnects"] or 0)
            data["uncertain_outcomes"] = int(data["uncertain_outcomes"] or 0)
            data["delivery_failures"] = int(data["delivery_failures"] or 0)
            data["closed_after_delivery"] = int(data.get("closed_after_delivery") or 0)
            data["incomplete_requests"] = int(data.get("incomplete_requests") or 0)
            data["last_failure_at"] = _num(data.get("last_failure_at"))
            data["provider_time_avg_ms"] = _num(data["provider_time_avg_ms"])
            identity = tuple(str(data.get(name) or "") for name in (
                "environment", "provider", "account", "route", "model")) + (
                    str(data.get("credential_reference") or ""),)
            data["credential_fingerprint"] = credential_fingerprints.get(identity)
            sample = latency_samples.get(identity, {})
            data["completed_requests_per_second"] = (
                data["requests"] / window_seconds if window_seconds else None)
            data["successful_requests_per_second"] = (
                data["successes"] / window_seconds
                if window_seconds else None)
            data["latency_sample_count"] = int(sample.get("rows", 0))
            data["latency_sample_complete"] = latency_sample_complete
            data["latency_sample_limit"] = _LATENCY_SAMPLE_LIMIT
            data["latency_percentile_method"] = "nearest_rank"
            data["latency_percentiles_ms"] = {}
            for field in ("request_total_ms", "admission_wait_ms",
                          "upstream_service_ms"):
                data["latency_percentiles_ms"][field] = (
                    _latency_percentiles(sample.get(field, [])))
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
                        availability = {"configured": False, "usable": None, "verified": None, "state": "not monitored", "verification_state": "unverified", "evidence_source": "none", "last_observed_at": None, "reason": "Independent provider monitoring is disabled."}
                    elif item is None:
                        availability = {"configured": True, "usable": None, "verified": None, "state": "unverified", "verification_state": "unverified", "evidence_source": "none", "last_observed_at": None, "reason": "No provider health evidence is available."}
                    else:
                        usable, verified = bool(item.get("usable")), bool(item.get("verified"))
                        availability = {"configured": True, "usable": usable, "verified": verified,
                                        "state": ("request_ok" if usable else "request_failed") if verified else "unverified",
                                        "verification_state": item.get("verification_state", "verified" if verified else "unverified"),
                                        "evidence_source": item.get("evidence_source", "unknown"),
                                        "last_observed_at": _num(item.get("last_observed_at")),
                                        "reason": _summary_text(item.get("reason"), 160)}
                    if item and isinstance(item.get("availability_probe"), dict):
                        probe = item["availability_probe"]
                        availability["probe"] = {
                            "configured": bool(probe.get("configured", True)),
                            "status": _summary_text(probe.get("status"), 32),
                            "source": "provider_metadata_api",
                            "last_observed_at": _num(probe.get("last_observed_at")),
                            "status_code": _int(probe.get("status_code")),
                            "stale": probe.get("stale"),
                            "freshness_state": _summary_text(
                                probe.get("freshness_state"), 16) or "unknown",
                            "reason": _summary_text(probe.get("reason"), 160),
                        }
                    result.append({
                        "environment": environment, "provider": provider_name,
                        "account": account, "route": str(route_key), "model": str(model_name),
                        "credential_reference": None,
                        "credential_fingerprint": None,
                        "requests": 0, "successes": 0, "errors": 0,
                        "downstream_disconnects": 0, "uncertain_outcomes": 0,
                        "delivery_failures": 0, "closed_after_delivery": 0,
                        "incomplete_requests": 0,
                        "last_failure_at": None, "provider_time_avg_ms": None,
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
                                     "state": "not monitored"} if not configured else
                                    {"configured": True, "usable": usable if item else None,
                                     "verified": verified if item else None,
                                     "state": (("up" if usable else "down") if verified else "unverified")})
                    model_info = models.get(model_name, {}) if isinstance(models, dict) else {}
                    result.append({
                        "environment": str(env_name), "provider": provider_name,
                        "account": "", "route": str(env_status.get("endpoint_id") or provider_name),
                        "model": model_name, "requests": 0, "successes": 0,
                        "errors": 0, "downstream_disconnects": 0,
                        "uncertain_outcomes": 0, "delivery_failures": 0,
                        "closed_after_delivery": 0,
                        "capacity": model_info.get("concurrency_limit") if isinstance(model_info, dict) else None,
                        "provider_time_avg_ms": None, "availability": availability,
                        "provider_key": identity_key(str(env_name), provider_name, "", route=str(env_status.get("endpoint_id") or provider_name)),
                        "model_key": identity_key(str(env_name), provider_name, "", model_name, str(env_status.get("endpoint_id") or provider_name)),
                        "credential_reference": None,
                    })
        # Join live route/admission state from its owner. Keep each signal
        # distinct: configured routes may be disabled, cooling down,
        # throttled, degraded, or draining. Caller and model eligibility
        # remain request-specific and are labeled separately.
        configured_route_ids = runtime.get("route_environments")
        configured_routes = (set(map(str, configured_route_ids))
                             if isinstance(configured_route_ids, (list, tuple, set)) else None)
        disabled_routes = runtime.get("disabled_routes")
        disabled_routes = disabled_routes if isinstance(disabled_routes, dict) else {}
        route_policies = runtime.get("route_policies")
        route_policies = route_policies if isinstance(route_policies, dict) else {}
        controllers = runtime.get("environments")
        controllers = controllers if isinstance(controllers, dict) else {}
        for data in result:
            environment = str(data.get("environment") or "")
            controller = controllers.get(environment)
            controller = controller if isinstance(controller, dict) else None
            account_limit = controller.get("account_rate_limit") if controller else None
            account_limit = account_limit if isinstance(account_limit, dict) else {}
            model_limits = controller.get("model_rate_limits") if controller else None
            model_limits = model_limits if isinstance(model_limits, dict) else {}
            model_capacity = controller.get("model_capacity") if controller else None
            model_capacity = model_capacity if isinstance(model_capacity, dict) else {}
            model_name = str(data.get("model") or "")
            model_observed = model_name in model_capacity
            model_state = model_capacity.get(model_name, {})
            model_state = model_state if isinstance(model_state, dict) else {}
            queued_by_model = controller.get("queued_by_model") if controller else None
            queued_by_model = (queued_by_model
                               if isinstance(queued_by_model, dict) else {})
            data["model_admission"] = {
                "observed": model_observed,
                "active": _int(model_state.get("active")) if model_observed else None,
                "concurrency_limit": _int(model_state.get("concurrency_limit"))
                    if model_observed else None,
                "ceiling": _int(model_state.get("ceiling"))
                    if model_observed else None,
                "queued": _int(queued_by_model.get(model_name), 0),
                "paused": bool(model_state.get("paused")) if model_observed else None,
                "paused_remaining_seconds": _num(
                    model_state.get("paused_remaining_seconds"))
                    if model_observed else None,
                "pause_reason": _summary_text(
                    model_state.get("pause_reason"), 64) if model_observed else "",
                "latency_basis": _summary_text(
                    model_state.get("latency_basis"), 64) if model_observed else "",
                "latency_contractions": _int(
                    model_state.get("latency_contractions")) if model_observed else None,
                "latency_contraction_noops": _int(
                    model_state.get("latency_contraction_noops")) if model_observed else None,
            }
            policy = route_policies.get(environment)
            policy = policy if isinstance(policy, dict) else {}
            runtime_disabled = bool(policy.get("runtime_disabled")) or environment in disabled_routes
            static_disabled = bool(policy.get("static_disabled"))
            disabled = runtime_disabled or static_disabled
            cooling = bool(controller and (
                controller.get("cooldown") == "yes"
                or model_state.get("paused") is True))
            model_throttle_count = sum(
                1 for item in model_limits.values()
                if isinstance(item, dict) and item.get("active") is True)
            throttled = bool(account_limit.get("active")
                             or model_state.get("paused") is True)
            circuit = (str(controller.get("availability_state", "unknown")).lower()
                       if controller else "unknown")
            draining = bool(controller and controller.get("draining"))
            degraded = bool(controller and str(controller.get("health_state", "")).lower()
                            not in ("", "healthy", "unknown"))
            blocked = disabled or cooling or throttled or circuit == "open" or draining
            data["route_runtime"] = {
                "configured": (environment in configured_routes
                               if configured_routes is not None else
                               True if controller is not None else None),
                "disabled": disabled,
                "runtime_disabled": runtime_disabled,
                "static_disabled": static_disabled,
                "disabled_reason": ((disabled_routes.get(environment) or {}).get("reason", "")
                                    if isinstance(disabled_routes.get(environment), dict) else ""),
                "cooling_down": cooling,
                "throttled": throttled,
                "active_model_throttle_count": model_throttle_count,
                "degraded": degraded,
                "draining": draining,
                "circuit_state": circuit,
                "route_eligible": (not blocked) if controller is not None else None,
                "eligibility_scope": "route-level only; caller permissions and model binding are request-specific",
            }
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
        # Clean up duplicated/ambiguous rows: the same provider measurement
        # can appear once with an empty environment/route and once with
        # the explicit values. Merge those duplicates by exact summation
        # (no measurement is altered, only aggregated) under the
        # normalized identity, and recompute derived rates from the sums.
        merged: Dict[Tuple[str, str, str, str, str], Dict[str, Any]] = {}
        order: List[Tuple[str, str, str, str, str]] = []
        for row in output:
            env = row.get("environment") or row.get("provider") or ""
            key = (env, row.get("provider") or "", row.get("account") or "",
                   row.get("route") or "", row.get("model") or "")
            if key not in merged:
                merged[key] = dict(row)
                merged[key]["environment"] = env
                order.append(key)
                continue
            acc = merged[key]
            for field in ("requests", "measured_requests", "eligible_requests",
                          "hit_requests", "miss_requests", "conflict_requests",
                          "unsupported_requests", "write_measured_requests",
                          "_valid_read_tokens", "_denominator_tokens"):
                acc[field] = int(acc.get(field) or 0) + int(row.get(field) or 0)
            # Raw token sums only count when the row actually measured them.
            if row.get("read_tokens") is not None:
                acc["read_tokens"] = (acc.get("read_tokens") or 0) + int(row["read_tokens"])
            if row.get("write_tokens") is not None:
                acc["write_tokens"] = (acc.get("write_tokens") or 0) + int(row["write_tokens"])
            if row.get("anomaly") and not acc.get("anomaly"):
                acc["anomaly"] = row["anomaly"]
        deduped = []
        for key in order:
            acc = merged[key]
            measured = int(acc.get("measured_requests") or 0)
            eligible = int(acc.get("eligible_requests") or 0)
            hits = int(acc.get("hit_requests") or 0)
            misses = int(acc.get("miss_requests") or 0)
            conflicts = int(acc.get("conflict_requests") or 0)
            unsupported = int(acc.get("unsupported_requests") or 0)
            total = int(acc.get("requests") or 0)
            if unsupported == total and total:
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
            denominator = int(acc.get("_denominator_tokens") or 0)
            acc["coverage"] = measured / eligible if eligible else None
            acc["reuse_rate"] = (
                int(acc.get("_valid_read_tokens") or 0) / denominator
                if denominator > 0 and measured > 0 else None)
            if not measured:
                acc["read_tokens"] = None
            if not int(acc.get("write_measured_requests") or 0):
                acc["write_tokens"] = None
            acc["evidence_state"] = state
            acc["evidence_states"] = {"HIT": hits, "MISS": misses,
                                      "UNKNOWN": max(0, eligible - measured - conflicts),
                                      "CONFLICT": conflicts, "UNSUPPORTED": unsupported}
            deduped.append(acc)
        return deduped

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
