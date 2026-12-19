"""Read-only projections over the operational observability state."""
from __future__ import annotations

from typing import Any, Dict, Mapping, Optional

from gateway.observability.redaction import scrub_structure, scrub_value

#: Sentinel for an unavailable authority reading. An authority the
#: projection cannot reach renders as ``"unknown"`` — never as zero and
#: never as a copy of the Python physical counters.
AUTHORITY_UNKNOWN = "unknown"

#: Bound on the echoed per-scope retry map. Observability-only display
#: state; the enforcing budget lives in the authority itself.
_MAX_AUTHORITY_SCOPE_ENTRIES = 64


def _authority_int(value: Any) -> Any:
    """Return a non-negative int, else :data:`AUTHORITY_UNKNOWN`.

    Missing authority counters must never read as zero: zero claims the
    authority is idle, while unknown admits the projection could not
    observe it.
    """
    if isinstance(value, bool):
        return AUTHORITY_UNKNOWN
    try:
        result = int(value)
    except (TypeError, ValueError, OverflowError):
        return AUTHORITY_UNKNOWN
    return result if result >= 0 else AUTHORITY_UNKNOWN


def _authority_bool(value: Any) -> Any:
    if isinstance(value, bool):
        return value
    return AUTHORITY_UNKNOWN


def _authority_text(value: Any, limit: int = 128) -> Any:
    if isinstance(value, str) and value:
        return value[:limit]
    return AUTHORITY_UNKNOWN


def _authority_counters(value: Any) -> Any:
    if not isinstance(value, Mapping):
        return AUTHORITY_UNKNOWN
    counters: Dict[str, Any] = {}
    for key, item in list(value.items())[:_MAX_AUTHORITY_SCOPE_ENTRIES]:
        if isinstance(key, str) and key:
            counters[key[:64]] = _authority_int(item)
    return counters or AUTHORITY_UNKNOWN


def _authority_error_code(error: Any) -> str:
    """Extract the typed failure code from an authority error.

    Fail-closed authority faults already carry typed codes (``socket_down``,
    ``transport_failure``, ``version_mismatch``, ...); surface the code so
    an unknown section still explains itself, without inventing one.
    """
    code: Any = None
    if error is not None:
        code = getattr(error, "code", None)
        if code is None and isinstance(error, Mapping):
            code = error.get("code")
        if code is None and isinstance(error, str):
            code = error
    if isinstance(code, str) and code.strip():
        return code.strip()[:96]
    return "authority_unavailable"


def _unknown_authority_entry(identity: str, code: str) -> Dict[str, Any]:
    return {
        "authority": identity,
        "authority_instance_id": AUTHORITY_UNKNOWN,
        "status": AUTHORITY_UNKNOWN,
        "active": AUTHORITY_UNKNOWN,
        "queued": AUTHORITY_UNKNOWN,
        "held": AUTHORITY_UNKNOWN,
        "retry_held": AUTHORITY_UNKNOWN,
        "effective_constraint": AUTHORITY_UNKNOWN,
        "policy_revision": AUTHORITY_UNKNOWN,
        "epoch": AUTHORITY_UNKNOWN,
        "recovery": AUTHORITY_UNKNOWN,
        "counters": AUTHORITY_UNKNOWN,
        "error": {"code": code},
    }


def build_authority_section(snapshot: Any = None,
                            error: Any = None) -> Dict[str, Any]:
    """Project one Go sidecar snapshot into an authority section.

    The section is keyed by authority identity (the snapshot's mode,
    ``"go"``) and kept structurally separate from the Python physical
    counters: callers display it alongside ``live_capacity`` /
    ``provider_health`` and never sum it into them.

    ``snapshot`` is an :class:`AuthoritySnapshot`-shaped object (``mode``,
    ``believed_epoch``, ``detail`` mapping) or a plain detail mapping.
    Any failure (``error`` set, or no snapshot) renders every reading as
    ``"unknown"`` with the typed error code — never zero, never a copy
    of Python-side values.
    """
    if error is not None or snapshot is None:
        return {"go": _unknown_authority_entry(
            "go", _authority_error_code(error))}
    if isinstance(snapshot, Mapping):
        detail: Dict[str, Any] = dict(snapshot)
        mode = str(detail.get("mode", "go") or "go")[:64]
        believed_epoch: Any = None
    else:
        raw_detail = getattr(snapshot, "detail", None)
        detail = dict(raw_detail) if isinstance(raw_detail, Mapping) else {}
        mode = str(getattr(snapshot, "mode", "go") or "go")[:64]
        believed_epoch = getattr(snapshot, "believed_epoch", None)
    identity = mode or "go"
    active = _authority_int(
        detail.get("active", detail.get("gateway_active")))
    queued = _authority_int(
        detail.get("queued", detail.get("queued_total")))
    held = _authority_int(
        detail.get("retry_held_gateway", detail.get("held")))
    retry_held = _authority_counters(detail.get("retry_held_provider"))
    capacity = _authority_int(detail.get("gateway_capacity"))
    reserve = _authority_int(detail.get("foreground_reserve"))
    if capacity is AUTHORITY_UNKNOWN and reserve is AUTHORITY_UNKNOWN:
        effective_constraint: Any = AUTHORITY_UNKNOWN
    else:
        effective_constraint = {
            "gateway_capacity": capacity,
            "foreground_reserve": reserve,
        }
    policy_revision = _authority_int(detail.get("policy_revision"))
    epoch = _authority_int(believed_epoch)
    if epoch is AUTHORITY_UNKNOWN:
        epoch = _authority_int(
            detail.get("authority_epoch", detail.get("epoch")))
    pending = _authority_bool(detail.get("recovery_pending"))
    draining = _authority_bool(detail.get("draining"))
    if pending is True:
        recovery_state: Any = "recovering"
    elif draining is True:
        recovery_state = "draining"
    elif pending is False and draining is False:
        recovery_state = "ready"
    else:
        recovery_state = AUTHORITY_UNKNOWN
    if pending is AUTHORITY_UNKNOWN and draining is AUTHORITY_UNKNOWN:
        recovery: Any = AUTHORITY_UNKNOWN
    else:
        recovery = {
            "recovery_pending": pending,
            "draining": draining,
            "state": recovery_state,
        }
    return {
        identity: {
            "authority": identity,
            "authority_instance_id": _authority_text(
                detail.get("authority_instance_id")),
            "status": "available",
            "active": active,
            "queued": queued,
            "held": held,
            "retry_held": retry_held,
            "effective_constraint": effective_constraint,
            "policy_revision": policy_revision,
            "epoch": epoch,
            "recovery": recovery,
            "counters": _authority_counters(detail.get("counters")),
            "error": None,
        },
    }


class OperationalViewsReadMixin:
    def provider_health_view(self) -> Dict[str, Any]:
        with self._lock:
            providers = [dict(v) for v in self._provider_health.values()]
        providers.sort(key=lambda p: p["provider"])
        return {
            "view": "provider_health",
            "providers": [
                {
                    "provider": p["provider"],
                    "state": p["state"],
                    # The upstream error string is scrubbed on the way
                    # out, exactly like errors_view() and snapshot()
                    # do.  A provider error can carry a credential
                    # that the provider echoed back, and this view is
                    # documented as independently queryable, so it
                    # must be safe to consume on its own.
                    "last_error": scrub_value(p["last_error"]),
                    "error_rate": p["error_rate"],
                    "degraded": p["degraded"],
                    # The recorded counters are already maintained by
                    # record_provider_result; the public view exposes them
                    # so a consumer can reconcile the request total, the
                    # error total and the error rate. ``requests`` counts
                    # physical attempts exactly once each.
                    "requests": int(p.get("requests", 0)),
                    "errors": int(p.get("errors", 0)),
                    # Attempts whose response headers were accepted but
                    # whose body was not (yet) fully consumed. Kept
                    # separate from ``requests`` so an accepted-but-
                    # truncated attempt is never mistaken for a completed
                    # healthy operation.
                    "accepted": int(p.get("accepted", 0)),
                }
                for p in providers
            ],
        }

    def credential_status_view(self) -> Dict[str, Any]:
        with self._lock:
            credentials = [dict(v) for v in self._credential_status.values()]
        credentials.sort(key=lambda c: (c["provider"], c["account"]))
        return {
            "view": "credential_status",
            "credentials": credentials,
        }

    def route_capacity_view(self) -> Dict[str, Any]:
        with self._lock:
            routes = [dict(v) for v in self._route_capacity.values()]
        routes.sort(key=lambda r: r["route"])
        return {"view": "route_capacity", "routes": routes}

    def client_usage_view(self, client: str) -> Dict[str, Any]:
        """Client-scoped usage: returns ONLY `client`'s own data."""
        with self._lock:
            own = self._client_usage.get(client)
        return {
            "view": "client_usage",
            "client": client,
            "requests": own["requests"] if own else 0,
            "tokens": own["tokens"] if own else 0,
            "cost": own["cost"] if own else 0.0,
        }

    def active_streams_view(self) -> Dict[str, Any]:
        with self._lock:
            streams = [dict(v) for v in self._active_streams.values()]
        streams.sort(key=lambda s: s["stream_id"])
        return {
            "view": "active_streams",
            "count": len(streams),
            "streams": streams,
        }

    def errors_view(self, category: Optional[str] = None) -> Dict[str, Any]:
        with self._lock:
            errors = list(self._recent_errors)
        if category is not None:
            errors = [e for e in errors if e.get("category") == category]
        return {"view": "errors", "errors": scrub_structure(errors)}

    def cost_view(self, period: str = "all") -> Dict[str, Any]:
        with self._lock:
            entries = list(self._cost_entries)
        by_provider: Dict[str, float] = {}
        by_account: Dict[str, float] = {}
        by_client: Dict[str, float] = {}
        total = 0.0
        for entry in entries:
            total += entry["cost"]
            by_provider[entry["provider"]] = (
                by_provider.get(entry["provider"], 0.0) + entry["cost"]
            )
            by_account[entry["account"]] = (
                by_account.get(entry["account"], 0.0) + entry["cost"]
            )
            by_client[entry["client"]] = (
                by_client.get(entry["client"], 0.0) + entry["cost"]
            )
        return {
            "view": "cost",
            "period": period,
            "total": round(total, 6),
            "by_provider": {k: round(v, 6) for k, v in sorted(by_provider.items())},
            "by_account": {k: round(v, 6) for k, v in sorted(by_account.items())},
            "by_client": {k: round(v, 6) for k, v in sorted(by_client.items())},
        }

    def authority_view(self) -> Dict[str, Any]:
        """Separate Go sidecar authority section (never merged).

        Projects the last reported Go snapshot — active/queued/held
        counts, effective constraint, policy revision, epoch, recovery
        state, typed errors — keyed by authority identity. It is
        displayed ALONGSIDE the Python physical counters
        (``provider_health`` request/error totals); the two are never
        summed. An unreachable authority renders every reading as
        ``"unknown"``, never zero.
        """
        snapshot = getattr(self, "_authority_snapshot", None)
        error = getattr(self, "_authority_error", None)
        return {
            "view": "authority",
            "authorities": build_authority_section(snapshot, error),
        }

    def snapshot(self) -> Dict[str, Any]:
        """Full read-only snapshot (scrubbed) for a status endpoint.

        Note: client usage is aggregate here by design; per-client data is
        only available through :meth:`client_usage_view` for ONE client.
        """
        return scrub_structure({
            "provider_health": self.provider_health_view(),
            "credential_status": self.credential_status_view(),
            "route_capacity": self.route_capacity_view(),
            "active_streams": self.active_streams_view(),
            "errors": self.errors_view(),
            "cost": self.cost_view(),
            "authority": self.authority_view(),
        })

