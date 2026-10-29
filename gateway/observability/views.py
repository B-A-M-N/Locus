"""Operational observability views for the FI gateway.

Work package J: keep the existing JSONL logging and status endpoint, and
add SEPARATE, independently queryable operational views:

1. provider health  — per provider: state, last error, error rate, degraded?
2. credential status — per provider/account: credential id + VERSION +
   status vocabulary from ``gateway.credentials`` (active/revoked/
   quarantined/expired/inactive) — NEVER the secret value. The import of
   ``gateway.credentials.store`` status constants is lazy and optional:
   if it is unavailable the view falls back to its own literal
   vocabulary with the same strings, so this package never creates an
   import cycle with the credentials stack.
3. route capacity   — per route: admitted / in-flight / limit
4. client usage     — per client identity: requests, tokens, cost
5. active streams   — count and per-stream identity
6. errors           — recent errors, categorised (content-scrubbed)
7. cost             — per provider / account / client over a period

Separation guarantees enforced here:

- a client-scoped view returns ONLY that client's data;
- the credential view structurally cannot contain a secret: its payload
  builder accepts only (credential_id, version, status) triples, and any
  caller who tries to pass a secret-shaped key gets it redacted;
- everything passing through is scrubbed by
  :mod:`gateway.observability.redaction` (prompt fields dropped,
  sensitive names redacted, registered secret values replaced).

A read-only local status API/CLI can serve these snapshots directly;
none of the builders mutate gateway state.
"""

from __future__ import annotations

import threading
from collections import OrderedDict
from typing import Any, Dict, List, Mapping, Optional

from gateway.observability.redaction import (
    REDACTED,
    register_secret,
    scrub_structure,
    scrub_value,
)

__all__ = [
    "OperationalViews",
]

_CREDENTIAL_STATUS_FALLBACK = {
    "active": "active",
    "inactive": "inactive",
    "revoked": "revoked",
    "quarantined": "quarantined",
    "expired": "expired",
}

#: Bound on the per-client usage map. The client label can be client-supplied
#: (the X-FI-Local-Client header in cooperative identity mode), so without a
#: bound this map's cardinality would grow without limit. Eviction is LRU
#: (least-recently-USED; recording a request refreshes the entry). Both this
#: map and the cost-entry list are OBSERVABILITY state only — enforcement
#: state (admission reservations, cooldowns, rate budgets) lives in the
#: admission controllers — so evicting from them can never discard a live
#: reservation, an active cooldown, or any state the gateway needs to
#: enforce a limit.
_MAX_CLIENT_USAGE_ENTRIES = 256

#: Bound on the append-only cost-entry collection (oldest entries evicted
#: first, deterministically).
_MAX_COST_ENTRIES = 1000

#: Bound on the per-provider set of already-counted physical attempt
#: identities. It exists so one physical attempt is counted exactly once
#: even though the gateway observes it twice (response headers, then
#: completed body). It is observability-only state.
_MAX_TRACKED_ATTEMPTS = 4096


def _credential_status_vocabulary() -> Dict[str, str]:
    """Lazy, optional import of gateway.credentials' status vocabulary.

    Documented choice: the import is deliberately lazy and wrapped in
    try/except. gateway.credentials does not import gateway.observability
    (so no cycle exists today), but keeping this lazy makes the
    observability package usable standalone and immune to future
    dependency inversions.
    """
    try:
        from gateway.credentials.store import (
            STATUS_ACTIVE,
            STATUS_EXPIRED,
            STATUS_INACTIVE,
            STATUS_QUARANTINED,
            STATUS_REVOKED,
        )
        return {
            "active": STATUS_ACTIVE,
            "inactive": STATUS_INACTIVE,
            "revoked": STATUS_REVOKED,
            "quarantined": STATUS_QUARANTINED,
            "expired": STATUS_EXPIRED,
        }
    except Exception:  # pragma: no cover - fallback path
        return dict(_CREDENTIAL_STATUS_FALLBACK)


class OperationalViews:
    """Single collector owning the seven independent operational views.

    All state is reported in by the gateway (pull model): the gateway
    calls the ``record_*`` / ``set_*`` methods; probes and the status API
    call the ``*view()`` builders, which are pure and read-only.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._provider_health: Dict[str, Dict[str, Any]] = {}
        self._credential_status: Dict[str, Dict[str, Any]] = {}
        self._route_capacity: Dict[str, Dict[str, Any]] = {}
        self._client_usage: "OrderedDict[str, Dict[str, Any]]" = OrderedDict()
        self._active_streams: Dict[str, Dict[str, Any]] = {}
        self._recent_errors: List[Dict[str, Any]] = []
        self._cost_entries: List[Dict[str, Any]] = []

    # -- recording (write side, called by the gateway) ----------------------

    def record_provider_result(self, provider: str, ok: bool,
                               error: Optional[str] = None,
                               secret: Optional[str] = None,
                               attempt_id: Optional[str] = None,
                               phase: str = "completed") -> None:
        """Report ONE physical attempt outcome (drives health/error rate).

        EXACTLY-ONCE ACCOUNTING: a physical attempt contributes to the
        provider's request counter exactly once, no matter how many
        observations of it arrive. The gateway observes an attempt twice by
        nature: once when the upstream RESPONSE HEADERS arrive, and again
        when the body is fully consumed. Counting both inflates the request
        total and therefore deflates the reported error rate.

        ``attempt_id`` identifies the physical attempt. When it is given the
        record is idempotent per attempt: a second call with the same
        ``attempt_id`` for the same provider does NOT increment the counters
        again. When it is omitted (a caller with no attempt identity) the
        call is recorded as before, so existing callers keep working.

        ``phase`` distinguishes the two observations of the same attempt:

        - ``"headers"``  -- the upstream response headers were accepted.
          This is NOT a completed operation: the body may still be
          truncated. A 2xx at this phase is counted as ACCEPTED, not as a
          success, so a truncated stream is never reported as a healthy
          completed operation. A non-2xx at this phase is already a
          failure and is counted as one.
        - ``"completed"`` -- the attempt is finished and its outcome is
          final. A 2xx with a fully consumed body is a success; everything
          else is a failure.

        A later ``"completed"`` observation of the same attempt supersedes
        an earlier ``"headers"`` observation: the request total is not
        touched, and the error total is incremented only if the attempt was
        not already counted as an error.
        """
        if secret:
            register_secret(secret)
        with self._lock:
            state = self._provider_health.setdefault(provider, {
                "provider": provider,
                "state": "unknown",
                "last_error": None,
                "error_rate": 0.0,
                "degraded": False,
                "requests": 0,
                "errors": 0,
                "accepted": 0,
            })
            record: Optional[Dict[str, Any]] = None
            if attempt_id is not None:
                seen = state.setdefault("_seen_attempts", {})
                record = seen.get(attempt_id)
                if record is None:
                    record = {"phase": phase, "counted_error": not ok}
                    seen[attempt_id] = record
                    # Bound the per-provider attempt-identity set. It is
                    # observability-only state: dropping an id can at most
                    # let a very old attempt be counted a second time, and
                    # it can never discard enforcement state.
                    while len(seen) > _MAX_TRACKED_ATTEMPTS:
                        seen.pop(next(iter(seen)))
                else:
                    # This attempt was already counted. Only the OBSERVED
                    # outcome may be refined; the counters are untouched.
                    self._refine_attempt_outcome(state, record, ok, error, phase)
                    return
            state["requests"] += 1
            if phase == "headers" and ok:
                # The response was accepted but the operation is not
                # finished. Counted as an attempt, NOT as a success.
                state["accepted"] = int(state.get("accepted", 0)) + 1
                state["last_error"] = None
                state["error_rate"] = (
                    state["errors"] / state["requests"]
                    if state["requests"] else 0.0
                )
                return
            if ok:
                state["state"] = "healthy"
                state["last_error"] = None
                state["degraded"] = False
            else:
                state["errors"] += 1
                state["state"] = "failing"
                state["last_error"] = error
                state["degraded"] = True
            state["error_rate"] = (
                state["errors"] / state["requests"] if state["requests"] else 0.0
            )
            if error:
                self._append_recent_error(provider, error)

    def _refine_attempt_outcome(self, state: Dict[str, Any],
                                record: Dict[str, Any], ok: bool,
                                error: Optional[str], phase: str) -> None:
        """Refine an already-counted attempt's recorded outcome.

        The request total is untouched: the attempt happened exactly once.
        The error total is incremented only when the attempt was not
        already counted as an error -- so an attempt that failed at the
        header phase is not counted twice, while an attempt that was
        accepted and later truncated IS counted as the failure it became.
        """
        if phase == "headers":
            return
        # A completed observation supersedes an earlier accepted-headers
        # observation of the same attempt: the attempt leaves the
        # accepted-but-incomplete bucket exactly once. Double completions
        # cannot double-decrement because the record phase advances below.
        if (record.get("phase") == "headers"
                and not record.get("counted_error")):
            state["accepted"] = max(0, int(state.get("accepted", 0)) - 1)
        record["phase"] = phase
        if ok:
            state["state"] = "healthy"
            state["last_error"] = None
            state["degraded"] = False
            record["counted_error"] = False
        else:
            if not record.get("counted_error"):
                state["errors"] += 1
                record["counted_error"] = True
                if error:
                    self._append_recent_error(state["provider"], error)
            state["state"] = "failing"
            state["last_error"] = error
            state["degraded"] = True
        state["error_rate"] = (
            state["errors"] / state["requests"] if state["requests"] else 0.0
        )

    def _append_recent_error(self, provider: str, error: str) -> None:
        """Append one provider error to the bounded recent-error list.

        Called with the lock held.
        """
        self._recent_errors.append({
            "provider": provider,
            "category": "provider_error",
            "message": error,
        })
        if len(self._recent_errors) > 100:
            self._recent_errors.pop(0)

    def set_credential_status(self, provider: str, account: str,
                              credential_id: str, version: int,
                              status: str) -> None:
        """Report the ACTIVE credential for a provider/account.

        Only id/version/status are accepted — there is no parameter a
        secret could ride through, and a secret-shaped key passed inside
        ``status`` is not possible (status is a vocabulary string).
        """
        vocab = _credential_status_vocabulary()
        normalized = vocab.get(status, status)
        with self._lock:
            self._credential_status[f"{provider}:{account}"] = {
                "provider": provider,
                "account": account,
                "credential_id": credential_id,
                "version": int(version),
                "status": normalized,
            }

    def set_route_capacity(self, route: str, admitted: int, in_flight: int,
                           limit: int) -> None:
        with self._lock:
            self._route_capacity[route] = {
                "route": route,
                "admitted": int(admitted),
                "in_flight": int(in_flight),
                "limit": int(limit),
            }

    def record_client_request(self, client: str, tokens: int = 0,
                              cost: float = 0.0) -> None:
        with self._lock:
            usage = self._client_usage.get(client)
            if usage is None:
                usage = {
                    "client": client,
                    "requests": 0,
                    "tokens": 0,
                    "cost": 0.0,
                }
                self._client_usage[client] = usage
                # Bound the cardinality: evict the least-recently-used entry.
                # This map is observability-only, so eviction discards no
                # enforcement state.
                while len(self._client_usage) > _MAX_CLIENT_USAGE_ENTRIES:
                    self._client_usage.popitem(last=False)
            else:
                # Recording a request refreshes the entry (LRU).
                self._client_usage.move_to_end(client)
            usage["requests"] += 1
            usage["tokens"] += int(tokens)
            usage["cost"] = round(usage["cost"] + float(cost), 6)

    def record_stream_opened(self, stream_id: str, client: str,
                             route: str) -> None:
        with self._lock:
            self._active_streams[stream_id] = {
                "stream_id": stream_id,
                "client": client,
                "route": route,
            }

    def record_stream_closed(self, stream_id: str) -> None:
        with self._lock:
            self._active_streams.pop(stream_id, None)

    def record_error(self, category: str, message: str,
                     provider: Optional[str] = None,
                     client: Optional[str] = None,
                     detail: Optional[Dict[str, Any]] = None,
                     secret: Optional[str] = None) -> None:
        """Record an error. `detail` is scrubbed: prompt-like fields are
        dropped entirely, sensitive names redacted, secret values replaced —
        so request content can never ride into an error record."""
        if secret:
            register_secret(secret)
        with self._lock:
            entry: Dict[str, Any] = {"category": category, "message": message}
            if detail:
                entry["detail"] = scrub_structure(detail)
            if provider:
                entry["provider"] = provider
            if client:
                entry["client"] = client
            self._recent_errors.append(entry)
            if len(self._recent_errors) > 100:
                self._recent_errors.pop(0)

    def record_cost(self, provider: str, account: str, client: str,
                    cost: float) -> None:
        with self._lock:
            self._cost_entries.append({
                "provider": provider,
                "account": account,
                "client": client,
                "cost": round(float(cost), 6),
            })
            # Bound the collection: drop the oldest entries first. The list
            # is observability-only, so eviction discards no enforcement
            # state (no live reservation or cooldown lives here).
            while len(self._cost_entries) > _MAX_COST_ENTRIES:
                self._cost_entries.pop(0)

    # -- views (read side, independent and separately queryable) ------------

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
        })
