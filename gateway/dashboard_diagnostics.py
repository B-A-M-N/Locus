"""Bounded diagnostics projection over the canonical telemetry index."""

from __future__ import annotations

import json
from typing import Any, Dict, List, Sequence

from gateway.dashboard_index import SQLiteTelemetryIndex


class DashboardDiagnosticsData:
    """Project bounded diagnostic rows and exact aggregate counters."""

    def __init__(self, index: SQLiteTelemetryIndex) -> None:
        self.index = index

    def project(self, where: str, values: Sequence[Any]) -> Dict[str, Any]:
        totals = self.index.query(
            "SELECT SUM(CASE WHEN outcome IN "
            "('denied','admission_denied','route_disabled') THEN 1 ELSE 0 END) "
            "AS denied, SUM(retry_count) AS retried, "
            "SUM(CASE WHEN outcome='uncertain_outcome' THEN 1 ELSE 0 END) "
            "AS uncertain, SUM(CASE WHEN outcome='upstream_incomplete' OR "
            "gateway_error_code='UPSTREAM_RESPONSE_INCOMPLETE' "
            "THEN 1 ELSE 0 END) AS incomplete "
            "FROM requests WHERE " + where,
            values,
        )[0]
        rows = self.index.query(
            "SELECT payload FROM requests WHERE "
            + where
            + " AND (outcome<>'success' OR retry_count>0) "
            "ORDER BY completed DESC,logical_id DESC LIMIT 100",
            values,
        )
        details: List[Dict[str, Any]] = []
        for row in rows:
            item = json.loads(row["payload"])
            outcome = item.get("final_gateway_outcome") or "unknown"
            retry_count = int(item.get("retry_count") or 0)
            if outcome == "client_disconnected":
                category = "downstream_disconnected"
            elif outcome == "uncertain_outcome":
                category = "uncertain_outcome"
            elif outcome == "delivery_failed":
                category = "delivery_failed"
            elif outcome == "success" and retry_count:
                category = "retried_success"
            else:
                category = item.get("failure_category") or outcome
            details.append(
                {
                    "request_id": item.get("logical_request_id"),
                    "timestamp_completed": item.get("timestamp_completed"),
                    "environment": item.get("environment"),
                    "provider": item.get("provider"),
                    "diagnostic_category": category,
                    "failure_category": item.get("failure_category"),
                    "gateway_error_code": item.get("gateway_error_code"),
                    "retry_decision": item.get("retry_decision"),
                    "physical_attempt_count": item.get("physical_attempt_count"),
                    "retry_count": retry_count,
                    "final_gateway_outcome": item.get("final_gateway_outcome"),
                    "settlement_state": "unavailable",
                }
            )
        counts = {
            key: int(totals.get(key) or 0)
            for key in ("denied", "retried", "uncertain", "incomplete")
        }
        return {"counts": counts, "diagnostics": details}
