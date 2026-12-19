"""Bounded caller and source-IP attribution projections."""

from __future__ import annotations

from typing import Any, Dict

from gateway.dashboard_index import SQLiteTelemetryIndex

_CALLER_ATTRIBUTION_LIMIT = 50


class DashboardAttributionData:
    """Read privacy-scoped attribution groups from the canonical telemetry index."""

    def __init__(self, index: SQLiteTelemetryIndex) -> None:
        self.index = index

    def caller_attribution(self, start: float, end: float) -> Dict[str, Any]:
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
            "LIMIT ?",
            (start, end, _CALLER_ATTRIBUTION_LIMIT + 1),
        )
        truncated = len(rows) > _CALLER_ATTRIBUTION_LIMIT
        callers = []
        for row in rows[:_CALLER_ATTRIBUTION_LIMIT]:
            caller = str(row.get("caller") or "")[:128] or "unattributed"
            callers.append(
                {
                    "caller_identity": caller,
                    "caller_identity_mode": str(row.get("mode") or "")[:32]
                    or "unknown",
                    "requests": int(row.get("requests") or 0),
                    "verified_success": int(row.get("verified_success") or 0),
                    "upstream_failures": int(row.get("upstream_failures") or 0),
                    "downstream_disconnects": int(
                        row.get("downstream_disconnects") or 0
                    ),
                    "uncertain_outcomes": int(row.get("uncertain_outcomes") or 0),
                    "closed_after_delivery": int(row.get("closed_after_delivery") or 0),
                }
            )
        return {
            "callers": callers,
            "truncated": truncated,
            "limit": _CALLER_ATTRIBUTION_LIMIT,
        }

    def source_ip_attribution(self, start: float, end: float) -> Dict[str, Any]:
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
            groups.append(
                {
                    "source_ip": source_ip or "unknown",
                    "source_ip_evidence": evidence,
                    "requests": int(row.get("requests") or 0),
                    "caller_identities": int(row.get("callers") or 0),
                    "authenticated_callers": int(row.get("authenticated_callers") or 0),
                    "physical_attempts": int(row.get("physical_attempts") or 0),
                    "retries": int(row.get("retries") or 0),
                }
            )
        return {"sources": groups, "truncated": len(rows) > limit, "limit": limit}
