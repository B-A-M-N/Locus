"""Cache evidence projections over the canonical dashboard telemetry index."""
from __future__ import annotations

from typing import Any, Dict, List, Tuple

from gateway.dashboard_index import SQLiteTelemetryIndex


class DashboardCacheData:
    """Cache evidence read model over the canonical telemetry index."""

    def __init__(self, index: SQLiteTelemetryIndex, *, identity_encoder,
                 identity_decoder) -> None:
        self.index = index
        self.identity_encoder = identity_encoder
        self.identity_decoder = identity_decoder

    def groups(self, start: float, end: float, provider: str,
                    model: str) -> List[Dict[str, Any]]:
        clauses = ["completed>=?", "completed<=?"]
        params: List[Any] = [start, end]
        if provider:
            identity = self.identity_decoder(provider, (3, 4))
            env, name, account = identity[:3]
            clauses.extend(("environment=?", "provider=?", "account=?"))
            params.extend((env, name, account))
            if len(identity) == 4:
                clauses.append("route=?")
                params.append(identity[3])
        if model:
            identity = self.identity_decoder(model, (4, 5))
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
                "provider_key": self.identity_encoder(data.get("environment", ""), data.get("provider", ""), data.get("account", ""), route=data.get("route", "")),
                "model_key": self.identity_encoder(data.get("environment", ""), data.get("provider", ""), data.get("account", ""), data.get("model", ""), data.get("route", "")),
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

    def summary(self, start: float, end: float,
                       provider: str, model: str) -> Dict[str, Any]:
        clauses = ["completed>=?", "completed<=?"]
        params: List[Any] = [start, end]
        if provider:
            identity = self.identity_decoder(provider, (3, 4))
            env, name, account = identity[:3]
            clauses.extend(("environment=?", "provider=?", "account=?"))
            params.extend((env, name, account))
            if len(identity) == 4:
                clauses.append("route=?")
                params.append(identity[3])
        if model:
            identity = self.identity_decoder(model, (4, 5))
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

    @staticmethod
    def locality_intelligence() -> Dict[str, Any]:
        """Project content-free comparative cache-locality metrics (LOC-R29-H)."""
        try:
            from gateway.router.affinity import default_locality_store
            return default_locality_store().metrics_snapshot()
        except Exception:
            return {"available": False}
