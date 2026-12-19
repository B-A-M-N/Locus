"""Bounded settled-request activity projection for Muse client labels."""

from __future__ import annotations

import json
from typing import Any, Dict, Tuple

from gateway.dashboard_index import SQLiteTelemetryIndex


class DashboardMuseActivityData:
    """Project bounded Muse session and token diagnostics from the index."""

    def __init__(self, index: SQLiteTelemetryIndex) -> None:
        self.index = index

    def project(self, start: float, end: float) -> Dict[str, Any]:
        """Return grouped activity and sampling metadata for one time window."""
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
            key = (
                instance or "unattributed",
                session,
                thread,
                item.get("client_credential_reference") or "",
                caller,
            )
            group = groups.get(key)
            if group is None:
                group = {
                    "instance_id": instance,
                    "session_id": session,
                    "thread_id": thread,
                    "client_credential_reference": key[3],
                    "caller_identity": caller,
                    "caller_identity_mode": item.get("caller_identity_mode", "unknown"),
                    "correlation_trust": item.get("muse_correlation_trust", "absent"),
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
                    "last_stream_requested": bool(item.get("stream_requested")),
                    "last_delivery_evidence": item.get(
                        "delivery_evidence", "stream_delivery_unverified"
                    ),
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
                (
                    "input_tokens",
                    "reported_input_tokens",
                    "reported_input_token_requests",
                ),
                (
                    "estimated_input_tokens",
                    "estimated_input_tokens",
                    "estimated_input_token_requests",
                ),
                (
                    "output_tokens",
                    "reported_output_tokens",
                    "reported_output_token_requests",
                ),
                ("cache_read_tokens", "cache_read_tokens", "cache_read_token_requests"),
            ):
                value = item.get(source)
                if (
                    isinstance(value, int)
                    and not isinstance(value, bool)
                    and value >= 0
                ):
                    group[total] += value
                    group[coverage] += 1
            input_value = item.get("input_tokens")
            if not isinstance(input_value, int) or isinstance(input_value, bool):
                input_value = item.get("estimated_input_tokens")
            if (
                isinstance(input_value, int)
                and not isinstance(input_value, bool)
                and input_value >= 0
            ):
                group["input_series"].append(
                    (item.get("timestamp_completed") or 0, input_value)
                )
                if input_value > group["max_input_tokens"]:
                    group["max_input_tokens"] = input_value
                    group["max_input_request_id"] = item.get("logical_request_id", "")
                    group["max_input_cache_tokens"] = item.get("cache_read_tokens")
                    group["max_input_cache_eligible_tokens"] = item.get(
                        "cache_eligible_input_tokens"
                    )
                    group["max_input_cache_provenance"] = item.get(
                        "cache_read_provenance", "absent"
                    )
                    group["max_input_output_tokens"] = item.get("output_tokens")
                    group["max_input_attempts"] = item.get("physical_attempt_count", 0)
                    group["max_input_body_finished"] = item.get("body_finished")
                    group["max_input_terminal_event_present"] = item.get(
                        "terminal_event_present"
                    )
            fingerprint = item.get("request_fingerprint") or ""
            if fingerprint:
                group["fingerprint_series"].append(
                    (item.get("timestamp_completed") or 0, fingerprint)
                )
            attempts = item.get("physical_attempt_count")
            if isinstance(attempts, int) and not isinstance(attempts, bool):
                group["request_attempt_replays"] += max(0, attempts - 1)
                group["physical_attempt_total"] += max(0, attempts)
            if item.get("request_cost_warning") is True:
                group["request_cost_warnings"] += 1
            if item.get("input_policy_state") in {
                "exceeded_observed",
                "exceeded_enforced",
            }:
                group["input_limit_exceedances"] += 1
        for group in groups.values():
            series = sorted(group.pop("input_series"))
            group["observed_input_min"] = min(
                (value for _stamp, value in series), default=None
            )
            group["observed_input_max"] = max(
                (value for _stamp, value in series), default=None
            )
            group["consecutive_growth_events"] = sum(
                1
                for previous, current in zip(series, series[1:])
                if current[1] > previous[1]
            )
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
                if isinstance(cached, int)
                and isinstance(eligible, int)
                and eligible > 0
                and group.get("max_input_cache_provenance") == "reported"
                else None
            )
            output = group.get("max_input_output_tokens")
            group["large_input_small_output_signal"] = bool(
                group["max_input_tokens"] >= 32_000
                and isinstance(output, int)
                and output < 256
            )
        activity = sorted(
            groups.values(),
            key=lambda group: (group["request_count"], group["last_seen"] or 0),
            reverse=True,
        )[:100]
        return {
            "activity": activity,
            "sampled_requests": min(sample_limit, len(rows)),
            "truncated": truncated,
            "active_state_note": (
                "Current per-session activity is unavailable from settled request logs."
            ),
        }
