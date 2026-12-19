"""Bounded settled-request history projection for the dashboard live view."""
from __future__ import annotations

import json
from typing import Any, Dict

from gateway.dashboard_index import SQLiteTelemetryIndex

_WINDOW_SECONDS = 60.0
_SAMPLE_LIMIT = 5_000


class DashboardSettledHistoryData:
    """Project exact outcome counts and sampled usage from the canonical index."""

    def __init__(self, index: SQLiteTelemetryIndex) -> None:
        self.index = index

    def project(self, *, start: float, end: float,
                cache_reuse_rate: Any = None,
                cache_evidence_coverage: Any = None) -> Dict[str, Any]:
        """Return the existing 60-second history schema without index ownership."""
        summary = self.index.query(
            "SELECT COUNT(*) AS requests,COALESCE(SUM(retry_count),0) AS retries "
            "FROM requests WHERE completed>=? AND completed<=?",
            (start, end))[0]
        outcome_rows = self.index.query(
            "SELECT outcome_category,COUNT(*) AS requests FROM requests "
            "WHERE completed>=? AND completed<=? GROUP BY outcome_category",
            (start, end))
        rows = self.index.query(
            "SELECT payload,retry_count,completed FROM requests "
            "WHERE completed>=? AND completed<=? ORDER BY completed DESC "
            f"LIMIT {_SAMPLE_LIMIT}",
            (start, end))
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
                    elif payload.get("output_tokens_provenance") == "estimated":
                        output_estimated += value
                        output_estimated_count += 1
            cost = payload.get("estimated_request_cost_usd")
            if isinstance(cost, (int, float)) and not isinstance(cost, bool) and cost >= 0:
                estimated_cost += float(cost)
                estimated_cost_count += 1
        completed = int(summary.get("requests") or 0)
        return {
            "window_seconds": int(_WINDOW_SECONDS),
            "completed_requests": completed,
            "sampled_requests": len(rows),
            "sample_truncated": completed > len(rows),
            "requests_per_second": completed / _WINDOW_SECONDS,
            "reported_input_tokens_per_second": input_reported / _WINDOW_SECONDS,
            "reported_input_token_requests": input_reported_count,
            "estimated_input_tokens_per_second": input_estimated / _WINDOW_SECONDS,
            "estimated_input_token_requests": input_estimated_count,
            "reported_output_tokens_per_second": output_reported / _WINDOW_SECONDS,
            "reported_output_token_requests": output_reported_count,
            "estimated_output_tokens_per_second": output_estimated / _WINDOW_SECONDS,
            "estimated_output_token_requests": output_estimated_count,
            "retries": int(summary.get("retries") or 0),
            "outcomes": outcomes,
            "reported_cost_usd": None,
            "reported_cost_provenance": "unavailable",
            "estimated_cost_usd": estimated_cost if estimated_cost_count else None,
            "estimated_cost_requests": estimated_cost_count,
            "cost_unavailable_requests": max(0, completed - estimated_cost_count),
            "cache_reuse_rate": cache_reuse_rate,
            "cache_evidence_coverage": cache_evidence_coverage,
            "cache_window_seconds": 900,
        }
