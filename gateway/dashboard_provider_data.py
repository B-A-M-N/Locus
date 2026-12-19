"""Provider observability projections over the canonical telemetry index."""
from __future__ import annotations

import json
import math
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from gateway.dashboard_index import SQLiteTelemetryIndex
from gateway.dashboard_request_projection import (
    bounded_text as _summary_text,
    integer as _int,
    number as _num,
)

_LATENCY_SAMPLE_LIMIT = 2_000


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

class DashboardProviderData:
    """Provider evidence projection over the canonical telemetry index."""

    def __init__(self, index: SQLiteTelemetryIndex, *, identity_encoder,
                 sample_limit: int = _LATENCY_SAMPLE_LIMIT) -> None:
        self.index = index
        self.identity_encoder = identity_encoder
        self.sample_limit = sample_limit

    def rows(self, start: float, end: float,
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
            (start, end, self.sample_limit),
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
                "gateway_elapsed_residual_ms": [],
                "gateway_overhead_ms": [],
                "first_event_latency_ms": [],
                "ttft_ms": [],
                "generation_ms": [],
                "generation_tokens_per_sec": [],
            })
            bucket["rows"] += 1
            try:
                sample_payload = json.loads(sample.get("payload") or "{}")
            except (TypeError, ValueError):
                sample_payload = {}
            if not isinstance(sample_payload, dict):
                sample_payload = {}
            if identity not in credential_fingerprints:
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

            dur = sample.get("duration_ms")
            up_ms = sample.get("upstream_service_ms")
            if (not isinstance(dur, bool) and not isinstance(up_ms, bool)
                    and isinstance(dur, (int, float)) and isinstance(up_ms, (int, float))
                    and math.isfinite(dur) and math.isfinite(up_ms)):
                overhead = max(0.0, float(dur) - float(up_ms))
                bucket["gateway_elapsed_residual_ms"].append(overhead)
                bucket["gateway_overhead_ms"].append(overhead)

            ttft = sample_payload.get("first_event_latency_ms")
            out_tok = sample_payload.get("actual_output_tokens")
            if out_tok is None or (isinstance(out_tok, (int, float)) and out_tok < 0):
                out_tok = sample_payload.get("output_tokens")

            if (not isinstance(ttft, bool) and isinstance(ttft, (int, float))
                    and math.isfinite(ttft) and ttft > 0):
                bucket["first_event_latency_ms"].append(float(ttft))
                bucket["ttft_ms"].append(float(ttft))
                if (not isinstance(up_ms, bool) and isinstance(up_ms, (int, float))
                        and math.isfinite(up_ms) and up_ms >= ttft):
                    gen_ms = max(0.0, float(up_ms) - float(ttft))
                    bucket["generation_ms"].append(gen_ms)
                    if (not isinstance(out_tok, bool) and isinstance(out_tok, (int, float))
                            and out_tok > 0 and gen_ms > 0):
                        tok_s = float(out_tok) / (gen_ms / 1000.0)
                        bucket["generation_tokens_per_sec"].append(tok_s)
        latency_sample_complete = len(latency_rows) < self.sample_limit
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
            data["provider_key"] = self.identity_encoder(data.get("environment", ""), data.get("provider", ""), data.get("account", ""), route=data.get("route", ""))
            data["model_key"] = self.identity_encoder(data.get("environment", ""), data.get("provider", ""), data.get("account", ""), data.get("model", ""), data.get("route", ""))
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
            data["latency_sample_limit"] = self.sample_limit
            data["latency_percentile_method"] = "nearest_rank"
            data["latency_percentiles_ms"] = {}
            for field in ("request_total_ms", "admission_wait_ms",
                          "upstream_service_ms", "gateway_elapsed_residual_ms",
                          "gateway_overhead_ms", "first_event_latency_ms",
                          "ttft_ms", "generation_ms", "generation_tokens_per_sec"):
                data["latency_percentiles_ms"][field] = (
                    _latency_percentiles(sample.get(field, [])))
            throughput_metric = {
                **_latency_percentiles(sample.get("generation_tokens_per_sec", [])),
                "unit": "tokens/sec",
            }
            data["throughput_metrics"] = {
                "generation_tokens_per_sec": throughput_metric,
            }
            data["throughput_percentiles"] = data["throughput_metrics"]
            data["derived_metrics"] = {
                "gateway_elapsed_residual_ms": {
                    **_latency_percentiles(sample.get("gateway_elapsed_residual_ms", [])),
                    "unit": "ms",
                },
                "first_event_latency_ms": {
                    **_latency_percentiles(sample.get("first_event_latency_ms", [])),
                    "unit": "ms",
                },
                "ttft_ms": {
                    **_latency_percentiles(sample.get("ttft_ms", [])),
                    "unit": "ms",
                },
                "generation_ms": {
                    **_latency_percentiles(sample.get("generation_ms", [])),
                    "unit": "ms",
                },
                "generation_tokens_per_sec": throughput_metric,
            }
            data["metric_units"] = {
                "request_total_ms": "ms",
                "admission_wait_ms": "ms",
                "upstream_service_ms": "ms",
                "gateway_elapsed_residual_ms": "ms",
                "gateway_overhead_ms": "ms",
                "first_event_latency_ms": "ms",
                "ttft_ms": "ms",
                "generation_ms": "ms",
                "generation_tokens_per_sec": "tokens/sec",
            }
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
                        "provider_key": self.identity_encoder(environment, provider_name, account, route=str(route_key)),
                        "model_key": self.identity_encoder(environment, provider_name, account, str(model_name), str(route_key)),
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
                        "provider_key": self.identity_encoder(str(env_name), provider_name, "", route=str(env_status.get("endpoint_id") or provider_name)),
                        "model_key": self.identity_encoder(str(env_name), provider_name, "", model_name, str(env_status.get("endpoint_id") or provider_name)),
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
            scoped_account_limits = controller.get("scoped_account_rate_limits") if controller else None
            scoped_account_limits = (
                scoped_account_limits if isinstance(scoped_account_limits, dict) else {}
            )
            model_limits = controller.get("model_rate_limits") if controller else None
            model_limits = model_limits if isinstance(model_limits, dict) else {}
            model_capacity = controller.get("model_capacity") if controller else None
            model_capacity = model_capacity if isinstance(model_capacity, dict) else {}
            model_name = str(data.get("model") or "")
            provider_name = str(data.get("provider") or "")
            account_name = str(data.get("account") or "")
            model_throttle = next((limit for limit in model_limits.values()
                if isinstance(limit, dict) and limit.get("active")
                and limit.get("provider") == provider_name
                and limit.get("account") == account_name
                and limit.get("model") == model_name), None)
            account_throttle = next((limit for limit in scoped_account_limits.values()
                if isinstance(limit, dict) and limit.get("active")
                and limit.get("provider") == provider_name
                and limit.get("account") == account_name), None)
            if account_throttle is None and account_limit.get("active"):
                account_throttle = account_limit
            model_observed = model_name in model_capacity
            model_state = model_capacity.get(model_name, {})
            model_state = model_state if isinstance(model_state, dict) else {}
            queued_by_model = controller.get("queued_by_model") if controller else None
            queued_by_model = (queued_by_model
                               if isinstance(queued_by_model, dict) else {})
            target_overrides = controller.get("target_capacity_overrides") if controller else None
            target_overrides = target_overrides if isinstance(target_overrides, list) else []
            matching_override = None
            try:
                from gateway.router.target_identity import TargetIdentity, serialize_target_identity
                pinned_key = serialize_target_identity(TargetIdentity(
                    provider=str(data.get("provider") or ""),
                    account=str(data.get("account") or ""),
                    environment=environment,
                    model=model_name,
                    endpoint=str(data.get("route") or ""),
                ))
                matching_override = next((override for override in target_overrides
                    if isinstance(override, dict) and override.get("target_key") == pinned_key), None)
            except Exception:
                matching_override = None
            data["model_admission"] = {
                "observed": model_observed,
                "active": _int(model_state.get("active")) if model_observed else None,
                "concurrency_limit": _int(model_state.get("concurrency_limit"))
                    if model_observed else None,
                "effective_admission_ceiling": _int(
                    model_state.get("effective_admission_ceiling")) if model_observed else None,
                "environment_health_ceiling": _int(
                    model_state.get("environment_health_ceiling")) if model_observed else None,
                "binding_constraint": _summary_text(
                    model_state.get("binding_constraint"), 64) if model_observed else "unknown",
                "floor_residency_alarm": bool(
                    model_state.get("floor_residency_alarm")) if model_observed else None,
                "ceiling": _int(model_state.get("ceiling"))
                    if model_observed else None,
                "queued": _int(queued_by_model.get(model_name), 0),
                "paused": bool(model_state.get("paused")) if model_observed else None,
                "paused_remaining_seconds": _num(
                    model_state.get("paused_remaining_seconds"))
                    if model_observed else None,
                "pause_reason": _summary_text(
                    model_state.get("pause_reason"), 64) if model_observed else "",
                "model_rate_limit": ({
                    "active": True,
                    "scope": "model",
                    "scope_source": _summary_text(model_throttle.get("scope_source"), 32),
                    "remaining_seconds": _num(model_throttle.get("remaining_seconds")),
                    "reason": _summary_text(model_throttle.get("reason"), 64),
                } if model_throttle else {"active": False, "scope": "model"}),
                "account_rate_limit": ({
                    "active": True,
                    "scope": _summary_text(account_throttle.get("scope", "account"), 24),
                    "scope_source": _summary_text(account_throttle.get("scope_source"), 32),
                    "remaining_seconds": _num(account_throttle.get("remaining_seconds")),
                    "reason": _summary_text(account_throttle.get("reason"), 64),
                } if account_throttle else {"active": False, "scope": "account"}),
                "latency_basis": _summary_text(
                    model_state.get("latency_basis"), 64) if model_observed else "",
                "latency_contractions": _int(
                    model_state.get("latency_contractions")) if model_observed else None,
                "latency_contraction_noops": _int(
                    model_state.get("latency_contraction_noops")) if model_observed else None,
                "recommended_limit": _int(
                    model_state.get("recommended_limit")) if model_observed else None,
                "last_capacity_decision": (
                    model_state.get("last_capacity_decision")
                    if model_observed and isinstance(model_state.get("last_capacity_decision"), dict)
                    else None
                ),
                "capacity_mutation_authority": _summary_text(
                    controller.get("capacity_mutation_authority"), 48) if controller else "unknown",
                "adaptive_frozen": bool(controller.get("adaptive_frozen")) if controller else False,
                "operator_override_limit": _int(matching_override.get("limit"))
                    if matching_override else None,
                "operator_override_remaining_seconds": _num(matching_override.get("remaining_seconds"))
                    if matching_override else None,
                "completed_requests_per_second_last_60s": _num(
                    model_state.get("completed_requests_per_second_last_60s")) if model_observed else None,
                "successful_output_tokens_per_second_last_60s": _num(
                    model_state.get("successful_output_tokens_per_second_last_60s")) if model_observed else None,
                "queue_timeouts_last_60s": _int(
                    model_state.get("queue_timeouts_last_60s")) if model_observed else None,
                "queue_timeout_rate_last_60s": _num(
                    model_state.get("queue_timeout_rate_last_60s")) if model_observed else None,
                "queue_timeout_causes_last_60s": (
                    model_state.get("queue_timeout_causes_last_60s")
                    if model_observed and isinstance(model_state.get("queue_timeout_causes_last_60s"), dict)
                    else None
                ),
                "output_token_evidence_coverage_last_60s": _num(
                    model_state.get("output_token_evidence_coverage_last_60s")) if model_observed else None,
                "queue_pressure_ratio": _num(
                    model_state.get("queue_pressure_ratio")) if model_observed else None,
                "seconds_at_minimum": _num(
                    model_state.get("seconds_at_minimum")) if model_observed else None,
                "recovery_block_reason": _summary_text(
                    model_state.get("recovery_block_reason"), 64) if model_observed else "",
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
