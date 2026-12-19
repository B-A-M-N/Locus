"""Telemetry-only rollups used by the dashboard overview response."""
from __future__ import annotations

from typing import Any, Dict, Iterable


class DashboardOverviewMetricsData:
    """Project request outcome totals and recent volume from the index."""

    @staticmethod
    def project(index: Any, start: float, end: float,
                outcome_categories: Iterable[str]) -> Dict[str, Any]:
        where = "completed>=? AND completed<=?"
        values = (start, end)
        rows = index.query(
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
        outcome_rows = index.query(
            "SELECT outcome_category,COUNT(*) AS requests FROM requests WHERE "
            + where + " GROUP BY outcome_category", values)
        outcome_counts = {category: 0 for category in sorted(outcome_categories)}
        for outcome_row in outcome_rows:
            category = outcome_row["outcome_category"]
            if category in outcome_counts:
                outcome_counts[category] = int(outcome_row["requests"] or 0)
        recent = index.query(
            "SELECT COUNT(*) AS n FROM requests WHERE completed>=? AND completed<=?",
            (end - 60, end),
        )[0]["n"]
        return {"rows": rows, "outcome_counts": outcome_counts,
                "recent_requests": recent}
