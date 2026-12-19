"""Dashboard projection for bounded live batch status."""
from __future__ import annotations

import math
from collections.abc import Mapping
from typing import Any, Dict


def _positive_number(value: Any) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return 0.0
    try:
        result = float(value)
    except (OverflowError, ValueError):
        return 0.0
    return result if math.isfinite(result) and result > 0 else 0.0


def project_batch_live_status(batch_payload: Any,
                              gateway_status: Any) -> Dict[str, Any]:
    """Project batch activity and budget from gateway-owned status evidence.

    The dashboard process can have a different environment from the serving
    gateway. Effective configuration and accounting posture therefore come
    only from the gateway's authenticated status projection.
    """
    payload = batch_payload if isinstance(batch_payload, Mapping) else {}
    status = gateway_status if isinstance(gateway_status, Mapping) else {}
    jobs = payload.get("jobs")
    jobs = jobs if isinstance(jobs, list) else []
    states = {}
    for job in jobs:
        if isinstance(job, Mapping):
            state = job.get("state")
            if isinstance(state, str) and len(state) <= 32:
                states[state] = states.get(state, 0) + 1

    settings = status.get("settings")
    settings = settings if isinstance(settings, Mapping) else {}
    budget_usd = _positive_number(settings.get("batch_budget_usd"))
    accounting = status.get("accounting")
    accounting = accounting if isinstance(accounting, Mapping) else {}
    ledger = accounting.get("durable_ledger_health")
    ledger = ledger if isinstance(ledger, Mapping) else {}
    accounting_mode = accounting.get("accounting_mode")
    budget_mode = accounting.get("budget_mode")
    price_version = accounting.get("price_version")
    enforced = (
        budget_usd > 0
        and accounting.get("available") is True
        and isinstance(budget_mode, str)
        and budget_mode.strip().lower() == "enforce"
        and isinstance(accounting_mode, str)
        and accounting_mode.strip().lower() in {"durable", "sqlite"}
        and ledger.get("state") == "PASS"
        and isinstance(price_version, str)
        and bool(price_version.strip())
    )
    reported_count = payload.get("count")
    if (isinstance(reported_count, bool) or not isinstance(reported_count, int)
            or reported_count < 0):
        reported_count = None

    return {
        "available": True,
        "enabled": payload.get("enabled"),
        "reported_job_count": reported_count,
        "listed_jobs": len(jobs),
        "has_more": bool(payload.get("has_more")),
        "states": states,
        "budget": {
            "configured": budget_usd > 0,
            "budget_usd": budget_usd,
            "enforced": enforced,
            "degraded": bool(
                accounting.get("degraded", False)
                or status.get("accounting_degraded", False)),
            "unverified": payload.get("mode") == "native",
        },
    }
