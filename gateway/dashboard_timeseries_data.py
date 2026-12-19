"""Aligned telemetry timeseries query and per-bucket projection."""
from __future__ import annotations

import math
from typing import Any, Callable, Dict, Sequence, Tuple


class DashboardTimeseriesData:
    @staticmethod
    def project(index: Any, *, end: float, seconds: int, interval: int,
                provider: str, model: str,
                where_for: Callable[..., Tuple[str, Sequence[Any]]],
                utc: Callable[[float], str],
                number: Callable[[Any], Any]) -> Dict[str, Any]:
        """Query and shape aligned buckets for an already selected window.

        The caller owns ingestion/range validation and response-envelope
        framing. Shared filter, timestamp, and number helpers are injected so
        this owner adds no duplicate dashboard policy.
        """
        aligned_end = int(end // interval) * interval
        aligned_start = aligned_end - int(math.ceil(seconds / interval)) * interval
        where, values = where_for(aligned_start, aligned_end, provider, model)
        rows = index.query(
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
            [interval, interval] + list(values),
        )
        indexed = {int(row["bucket"]): row for row in rows}
        bucket_count = int(math.ceil(seconds / interval))
        buckets = []
        for index_in_window in range(bucket_count):
            stamp = aligned_start + index_in_window * interval
            row = indexed.get(stamp, {})
            buckets.append({
                "timestamp": utc(stamp),
                "requests": int(row.get("requests") or 0),
                "successes": int(row.get("successes") or 0),
                "failures": int(row.get("failures") or 0),
                "queued_requests": int(row.get("queued_requests") or 0),
                "unknown_queue_requests": int(row.get("unknown_queue_requests") or 0),
                "admission_denials": int(row.get("admission_denials") or 0),
                "avg_queue_wait_ms": number(row.get("avg_queue_wait_ms")),
                "avg_admission_wait_ms": number(row.get("avg_admission_wait_ms")),
                "outcomes": {
                    "verified_success": int(row.get("verified_successes") or 0),
                    "upstream_failure": int(row.get("upstream_failures") or 0),
                    "client_disconnect": int(row.get("disconnects") or 0),
                    "uncertain": int(row.get("uncertain") or 0),
                    "precommit_failure": int(row.get("precommit_failures") or 0),
                    "delivery_failure": int(row.get("delivery_failures") or 0),
                    "admission_denial": int(row.get("admission_denials") or 0),
                },
                "avg_provider_ms": number(row.get("avg_provider_ms")),
            })
        return {
            "start": aligned_start,
            "end": aligned_end,
            "interval": interval,
            "buckets": buckets,
            "measurement_window": {
                "start": utc(aligned_start), "end": utc(aligned_end),
                "interval_seconds": interval,
            },
        }
