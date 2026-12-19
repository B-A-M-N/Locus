"""Process liveness vs serving readiness for Locus.

The two questions are deliberately distinct:

LIVENESS — "is the process alive?" It must not depend on ANY provider:
a dead upstream says nothing about whether the gateway process itself is
running. Liveness failing triggers a restart; it must therefore be as
close to a pure process check as possible.

READINESS — "can this gateway serve traffic right now?" It reflects
whether at least one usable route exists. Readiness is
PER-PROVIDER-DEGRADABLE: one optional provider failing degrades that
provider's route only. The whole gateway becomes UNREADY only when the
CORE routes are all unusable — i.e. no core provider can serve.

Boundary (the contract):

- all core providers usable, some optional down  -> READY (degraded)
- at least one core provider usable              -> READY (not degraded)
- NO core provider usable                        -> UNREADY
- admission draining/unavailable                -> UNREADY
- any provider state                             -> LIVENESS HEALTHY
  (unless the caller explicitly reports the process itself as stopping)

Both checks are cheap (no I/O) and thread-safe (single lock over the
reported state).
"""

from __future__ import annotations

import threading
import time
from typing import Any, Callable, Dict, List, Mapping, Optional, TypedDict

__all__ = [
    "HEALTHY",
    "ProviderHealthReporter",
    "credential_health_readiness",
    "go_authority_readiness",
    "seed_provider_health",
    "UNREADY",
    "DEGRADED",
    "ROLE_CORE",
    "ROLE_OPTIONAL",
    "ProviderHealthInput",
    "HealthService",
    "OperationalHealthSnapshot",
    "unmonitored_health_snapshot",
    "operational_health_snapshot",
]


class OperationalHealthSnapshot(TypedDict):
    schema_version: int
    liveness: Dict[str, Any]
    readiness: Dict[str, Any]


def unmonitored_health_snapshot() -> OperationalHealthSnapshot:
    """Stable unknown snapshot when optional health monitoring is disabled."""
    return {
        "schema_version": 1,
        "liveness": {"status": "healthy", "process_alive": True},
        "readiness": {
            "status": "unknown", "ready": False, "configured": False,
            "core_usable": [], "degraded_providers": [], "providers": [],
            "unverified_providers": [],
            "reason": "Operational health monitoring is disabled.",
        },
    }


def operational_health_snapshot(
        health: Any = None, admission_controllers: Any = None
        ) -> OperationalHealthSnapshot:
    """Adapt provider health and admission state to one serving snapshot.

    Admission controllers own drain state. This function only projects that
    state into readiness so both the readiness endpoint and authenticated
    status API report an instance as unready while it refuses new work.
    """
    if health is None:
        base = unmonitored_health_snapshot()
    else:
        snapshot = getattr(health, "snapshot", None)
        if callable(snapshot):
            base = snapshot()
        else:
            # Keep small test/embedding reporters compatible while the
            # production HealthService supplies one atomic snapshot method.
            readiness = getattr(health, "readiness", None)
            liveness = getattr(health, "liveness", None)
            base = {
                "schema_version": 1,
                "liveness": liveness() if callable(liveness) else
                    {"status": "healthy", "process_alive": True},
                "readiness": readiness() if callable(readiness) else
                    unmonitored_health_snapshot()["readiness"],
            }

    result = dict(base)
    result["liveness"] = dict(base.get("liveness") or {})
    result["readiness"] = dict(base.get("readiness") or {})
    if isinstance(admission_controllers, Mapping):
        # Any name-keyed mapping -- a plain dict, or the MappingProxyType the
        # runtime publishes (RuntimeGeneration wraps its binding maps in
        # MappingProxyType; publication assigns it to the handler, and a
        # MappingProxyType is a Mapping but NOT a dict). Treat every Mapping as
        # name-keyed so route names are the configured environment identities,
        # never integer indices. A too-narrow `isinstance(..., dict)` check put
        # MappingProxyType into the enumerate() branch below, which iterated
        # the environment-name KEYS as controllers and recorded every route
        # unavailable under its integer index (the live 503 with routes
        # "0".."6").
        entries = admission_controllers.items()
    else:
        # A bare sequence of controllers (test/embedding fixtures): the
        # controller object carries no name, so index it by position.
        entries = enumerate(admission_controllers or ())
    draining_routes = []
    shutting_down_routes = []
    unavailable_routes = []
    for name, controller in entries:
        try:
            status = controller.get_status()
        except Exception:
            # A controller we cannot ask about cannot be confirmed dispatchable:
            # fail closed on this genuine serving gate.
            unavailable_routes.append(str(name))
            continue
        if not isinstance(status, Mapping):
            # Non-Mapping status is unassessable. We cannot confirm the route is
            # dispatchable, so fail closed rather than declare it ready.
            unavailable_routes.append(str(name))
            continue
        if "draining" not in status:
            # An INCOMPLETE admission snapshot is not evidence that the route is
            # dispatchable: the contract says an unavailable admission snapshot
            # makes serving readiness false. A status Mapping that omits the
            # drain keys cannot be assessed, so fail closed on it. This does NOT
            # reintroduce the live false-503: AdmissionController.get_status()
            # always returns "draining", and the live defect was the
            # enumerate() branch above, not this rule.
            unavailable_routes.append(str(name))
            continue
        if bool(status.get("shutting_down", False)):
            shutting_down_routes.append(str(name))
        if bool(status.get("draining", False)):
            draining_routes.append(str(name))

    if not draining_routes and not shutting_down_routes and not unavailable_routes:
        # An empty or absent controller snapshot is not evidence that the
        # gateway can dispatch. Fail closed instead of presenting provider
        # health as serving readiness when admission ownership is missing.
        if not admission_controllers:
            unavailable_routes.append("*")

    if unavailable_routes or draining_routes or shutting_down_routes:
        admission_state = (
            "unavailable" if unavailable_routes else
            "shutting_down" if shutting_down_routes else "draining")
        readiness = result["readiness"]
        readiness["admission"] = {
            "state": admission_state,
            "draining_routes": sorted(draining_routes),
            "shutting_down_routes": sorted(shutting_down_routes),
            "unavailable_routes": sorted(unavailable_routes),
        }
        readiness["ready"] = False
        readiness["status"] = "unready"
        reason = ("admission_state_unavailable" if unavailable_routes
                  else "controller_shutdown" if shutting_down_routes
                  else "gateway_draining")
        reasons = list(readiness.get("degraded_reasons") or ())
        if reason not in reasons:
            reasons.append(reason)
        readiness["degraded_reasons"] = reasons
    else:
        result["readiness"]["admission"] = {
            "state": "ready",
            "draining_routes": [],
            "shutting_down_routes": [],
            "unavailable_routes": [],
        }
    return result


def credential_health_readiness() -> Dict[str, Any]:
    """Durable credential-health state as a readiness input.

    Returns ``{"section": {...}, "blocks_ready": bool}``. The section
    carries only non-secret durability evidence (configuration,
    degradation, load category, sanitized error classes, revisions).
    ``blocks_ready`` is true only when durability is opted in AND
    degraded: required exclusions may then be unknown, so the gateway
    must not report ready. Never raises; an unreadable registry
    degrades to an unconfigured section that blocks nothing.
    """
    try:
        from gateway.credentials.health import default_registry
        status = default_registry().persistence_status()
    except Exception:
        return {"section": {"configured": False, "degraded": False,
                            "unknown": True},
                "blocks_ready": False}
    section = {
        "configured": bool(status.get("configured")),
        "degraded": bool(status.get("degraded")),
        "last_load_category": status.get("last_load_category"),
        "last_error": status.get("last_error"),
        "last_load_error": status.get("last_load_error"),
        "written_rev": status.get("written_rev"),
        "applied_rev": status.get("applied_rev"),
    }
    blocks = bool(status.get("configured") and status.get("degraded"))
    return {"section": section, "blocks_ready": blocks}


def go_authority_readiness(
    runtime: Any,
    *,
    capacity_mode_fn: Optional[Callable[[], str]] = None,
    authority_snapshot_fn: Optional[Callable[[Any], Dict[str, Any]]] = None,
    authority_recovery_fn: Optional[
        Callable[[Any], Optional[Dict[str, Any]]]] = None,
) -> Dict[str, Any]:
    """Go-authoritative serving readiness as a readiness input.

    In Go mode the sidecar is the physical admission authority, so
    serving readiness must verify the SELECTED sidecar: that it is
    reachable, that its installed policy (revision/fingerprint)
    corresponds to the active runtime generation's installed receipt,
    and that it is not draining or holding unreconciled recovery.
    An unreachable authority blocks with ``go_authority_unavailable``
    — structurally distinct from a temporarily unhealthy provider, so
    operators never confuse the two.

    The authority's own state is read through the readers the caller
    injects. The observability package does not import the runtime: the
    runtime owns the authority client and passes the readers in, so the
    dependency points downwards. Without a reader the answer is an
    unknown, blocking section — fail closed, never assumed.

    Returns a section with ``serving`` (Go required), ``available``,
    ``blocking`` (readiness must be withdrawn), ``reasons`` (degraded
    reason codes), and identity/policy/recovery evidence. Never
    raises: unreadable state degrades to a blocking unknown section in
    Go mode (fail closed) and a non-serving section otherwise. Live
    sidecar reads are best-effort and bounded by the client's own
    timeout; no state is changed.
    """
    section: Dict[str, Any] = {
        "serving": False, "mode": "unknown", "available": False,
        "blocking": False, "reasons": [], "generation": None,
        "policy_revision": None, "policy_fingerprint": None,
        "authority_instance_id": None, "authority_epoch": None,
        "receipt_epoch": None, "recovery_pending": None,
        "retained": None, "uncertain": None, "draining": None,
        "liability_recovery": None,
    }
    try:
        mode = capacity_mode_fn() if capacity_mode_fn is not None else ""
    except Exception:
        mode = ""
    if not mode:
        section["reasons"] = ["go_authority_mode_unknown"]
        section["blocking"] = True
        return section
    section["mode"] = mode
    if mode != "go":
        return section
    section["serving"] = True
    try:
        generation = int(getattr(getattr(runtime, "generation", None),
                                 "generation", 0) or 0)
    except (TypeError, ValueError):
        generation = 0
    section["generation"] = generation
    receipt = getattr(runtime, "_go_policy_receipt", None)
    if not isinstance(receipt, dict):
        section["reasons"] = ["go_policy_unpublished"]
        section["blocking"] = True
        return section
    try:
        receipt_revision = int(receipt.get("policy_revision", 0) or 0)
    except (TypeError, ValueError):
        receipt_revision = 0
    receipt_fingerprint = receipt.get("fingerprint", "")
    receipt_epoch = receipt.get("authority_epoch")
    section["policy_revision"] = receipt_revision
    section["policy_fingerprint"] = receipt_fingerprint
    section["receipt_epoch"] = receipt_epoch
    if not receipt_revision or not receipt_fingerprint:
        section["reasons"] = ["go_policy_unpublished"]
        section["blocking"] = True
        return section
    try:
        detail = dict(
            (authority_snapshot_fn(runtime)
             if authority_snapshot_fn is not None
             else {}) or {})
    except Exception as exc:
        section["reasons"] = ["go_authority_unavailable"]
        section["unavailable_code"] = getattr(exc, "code",
                                              type(exc).__name__)
        section["blocking"] = True
        return section
    section["available"] = True
    section["authority_instance_id"] = detail.get("authority_instance_id")
    section["authority_epoch"] = detail.get("authority_epoch")
    section["draining"] = detail.get("draining")
    section["recovery_pending"] = detail.get("recovery_pending")
    section["retained"] = detail.get("retained")
    section["uncertain"] = detail.get("uncertain")
    # The PYTHON liability recovery report from startup. A retained
    # liability is one the new process could not prove is gone: it is
    # restored into live ownership, but an operator must be able to see
    # that the journal still holds unresolved liability.
    try:
        _report = (authority_recovery_fn(runtime)
                   if authority_recovery_fn is not None else None)
        if isinstance(_report, dict):
            durable_only = int(_report.get("durable_only", 0) or 0)
            truncated = int(_report.get("truncated", 0) or 0)
            errors = int(_report.get("errors", 0) or 0)
            section["liability_recovery"] = {
                "read": int(_report.get("read", 0) or 0),
                "discharged": int(_report.get("discharged", 0) or 0),
                "retained": int(_report.get("retained", 0) or 0),
                "skipped": int(_report.get("skipped", 0) or 0),
                "errors": errors,
                "durable_only": durable_only,
                "truncated": truncated,
            }
            if durable_only > 0:
                # A liability that is durable but has NO live recovery
                # owner is an incomplete recovery: nothing can settle
                # or reconcile it, so readiness must be withdrawn until
                # an authorized recovery path accounts for it.
                section["reasons"].append("liability_recovery_unowned")
                section["blocking"] = True
            if truncated > 0:
                # The recovery pass did NOT examine the whole journal.
                # Records remain unexamined, so the recovery is
                # INCOMPLETE: the gateway must not declare its recovery
                # complete while records remain unexamined. The pass is
                # resumable from a durable checkpoint, so an operator
                # can drive it to completion.
                section["reasons"].append("liability_recovery_truncated")
                section["blocking"] = True
            if errors > 0:
                # A record could not be read or reconciled (a corrupt
                # record, a failed observation). That liability's
                # disposition is UNKNOWN, so readiness must be
                # withdrawn rather than assumed.
                section["reasons"].append("liability_recovery_errors")
                section["blocking"] = True
    except Exception:
        pass
    try:
        live_revision = int(detail.get("policy_revision", -1))
    except (TypeError, ValueError):
        live_revision = -1
    live_fingerprint = detail.get("policy_fingerprint", "")
    section["live_policy_revision"] = live_revision
    section["live_policy_fingerprint"] = live_fingerprint
    if (live_revision != receipt_revision
            or live_fingerprint != receipt_fingerprint):
        # The sidecar does not enforce the installed generation's
        # policy: correspondence is broken; do not serve.
        section["reasons"].append("go_policy_mismatch")
        section["blocking"] = True
        return section
    if detail.get("authority_epoch") != receipt_epoch:
        # Same enforced policy, different authority identity (e.g. a
        # restarted sidecar that replayed the policy): visible and
        # degraded, but the enforced limits are the installed ones, so
        # a restart alone is not an outage. A mismatch here still
        # demands operator attention on the identity change.
        section["reasons"].append("go_authority_epoch_changed")
    def _outstanding(value: Any) -> bool:
        return (isinstance(value, int) and not isinstance(value, bool)
                and value != 0)

    if detail.get("recovery_pending") is True or _outstanding(
            detail.get("retained")) or _outstanding(detail.get("uncertain")):
        # Partial recovery holds capacity the gateway cannot account
        # for: explicit policy — no serving until reconciled. This is
        # separate from provider health; the providers may be fine
        # while the authority itself is not servable.
        section["reasons"].append("go_authority_recovery_pending")
        section["blocking"] = True
        return section
    if detail.get("draining") is True:
        section["reasons"].append("go_authority_draining")
        section["blocking"] = True
        return section
    return section

HEALTHY = "healthy"
UNREADY = "unready"
DEGRADED = "degraded"

ROLE_CORE = "core"
ROLE_OPTIONAL = "optional"


class ProviderHealthInput:
    """What an observer tells the health service about one provider."""

    __slots__ = ("name", "role", "usable")

    def __init__(self, name: str, role: str, usable: bool) -> None:
        self.name = name
        self.role = role
        self.usable = usable


class HealthService:
    """Thread-safe liveness/readiness evaluator over reported provider state.

    Providers are reported via :meth:`report_provider` (upsert). Nothing
    here performs I/O, so both checks are cheap enough for a probe loop.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._providers: Dict[str, Dict[str, Any]] = {}
        self._provider_probes: Dict[str, Dict[str, Any]] = {}
        self._process_stopping = False

    # -- reporting ---------------------------------------------------------

    def report_provider(self, name: str, role: str, usable: bool,
                        *, verified: bool = True, evidence_source: str = "runtime_report",
                        reason: Optional[str] = None,
                        last_observed_at: Optional[float] = None) -> None:
        """Upsert the observed usability of provider `name` (role core/optional).

        `verified` marks whether any live upstream outcome has confirmed
        this report. Startup seeding passes ``verified=False``: a configured
        provider is assumed usable until proven otherwise, but the payload
        says so explicitly instead of presenting an unverified route as
        confirmed healthy.
        """
        if role not in (ROLE_CORE, ROLE_OPTIONAL):
            raise ValueError("role must be 'core' or 'optional'")
        with self._lock:
            self._providers[name] = {
                "role": role,
                "usable": bool(usable),
                "verified": bool(verified),
                "evidence_source": str(evidence_source)[:48],
                "last_observed_at": (float(last_observed_at)
                                     if last_observed_at is not None else
                                     (time.time() if verified else None)),
                "reason": str(reason or ("Provider result observed." if verified
                                           else "Provider has not been independently verified."))[:160],
            }

    def report_process_stopping(self, stopping: bool = True) -> None:
        """Explicitly mark the process as shutting down (liveness only)."""
        with self._lock:
            self._process_stopping = bool(stopping)

    def report_provider_probe(self, name: str, status: str, *, reason: str,
                              last_observed_at: Optional[float],
                              configured: bool = True,
                              status_code: Optional[int] = None,
                              stale_after_seconds: Optional[float] = None) -> None:
        """Record metadata endpoint evidence without changing request health.

        Probe statuses describe the provider API metadata endpoint only. They
        must never update ``usable`` or ``verified`` request-outcome fields.
        Reasons are bounded and supplied by the probe owner; response bodies,
        URLs, and credentials are not retained.
        """
        allowed = {
            "reachable", "credential_rejected", "rate_limited",
            "provider_error", "endpoint_error", "transport_error",
            "credential_unavailable", "route_disabled", "unsupported",
            "capacity_limited", "probe_error",
        }
        if status not in allowed:
            raise ValueError("unsupported provider probe status")
        with self._lock:
            if not configured:
                self._provider_probes.pop(name, None)
                return
            self._provider_probes[name] = {
                "configured": True,
                "status": status,
                "source": "provider_metadata_api",
                "last_observed_at": (float(last_observed_at)
                                      if last_observed_at is not None else None),
                "status_code": (int(status_code) if status_code is not None else None),
                "reason": str(reason or "Provider metadata evidence unavailable.")[:160],
                "stale_after_seconds": (
                    max(1.0, float(stale_after_seconds))
                    if stale_after_seconds is not None else None),
            }

    def reset(self) -> None:
        with self._lock:
            self._providers.clear()
            self._provider_probes.clear()
            self._process_stopping = False

    # -- checks ------------------------------------------------------------

    def liveness(self) -> Dict[str, Any]:
        """Is the process alive? Independent of any provider's health."""
        with self._lock:
            stopping = self._process_stopping
        return {
            "status": UNREADY if stopping else HEALTHY,
            "process_alive": not stopping,
        }

    def readiness(self) -> Dict[str, Any]:
        """Can the gateway serve traffic right now?

        Per-provider-degradable: optional-provider failure degrades only
        that route; the gateway is UNREADY only when no CORE provider is
        usable (or when no core provider is configured at all — with zero
        usable routes there is nothing the gateway can serve).
        """
        with self._lock:
            providers = {
                name: dict(state) for name, state in self._providers.items()
            }
            probes = {name: dict(state) for name, state in self._provider_probes.items()}
        now = time.time()
        for probe in probes.values():
            observed_at = probe.get("last_observed_at")
            stale_after = probe.get("stale_after_seconds")
            if observed_at is None or stale_after is None:
                probe["stale"] = None
                probe["freshness_state"] = "unknown"
            else:
                probe["stale"] = now - float(observed_at) > float(stale_after)
                probe["freshness_state"] = "stale" if probe["stale"] else "fresh"
        core_usable: List[str] = []
        degraded: List[str] = []
        for name, state in sorted(providers.items()):
            if state["usable"]:
                if state["role"] == ROLE_CORE:
                    core_usable.append(name)
            else:
                degraded.append(name)
        if core_usable:
            status = HEALTHY if not degraded else DEGRADED
            ready = True
        else:
            status = UNREADY
            ready = False
        unverified = sorted(
            name for name, state in providers.items()
            if not state.get("verified", False)
        )
        return {
            "status": status,
            "ready": ready,
            "core_usable": core_usable,
            "degraded_providers": degraded,
            # Bounded configured-provider inventory for operator surfaces.
            # This reflects request outcomes, not active probes.
            "providers": [
                {"provider": name, "role": state["role"],
                 "usable": bool(state["usable"]),
                 "verified": bool(state.get("verified", False)),
                 "verification_state": "verified" if state.get("verified") else "unverified",
                 "evidence_source": state.get("evidence_source", "unknown"),
                 "last_observed_at": state.get("last_observed_at"),
                 "reason": state.get("reason", "Provider evidence unavailable."),
                 **({"availability_probe": probes[name]}
                    if name in probes else {})}
                for name, state in sorted(providers.items())
            ],
            # Explicit readiness policy: configured-but-unverified
            # providers are assumed usable until a live outcome proves
            # otherwise (so the gateway is ready before first traffic),
            # but they are listed here rather than presented as confirmed
            # healthy. A live report flips its provider to verified.
            "unverified_providers": unverified,
            "reason": ("One or more configured routes are unverified."
                       if unverified else "Readiness is based on observed provider outcomes."),
        }

    def snapshot(self) -> OperationalHealthSnapshot:
        """Return one bounded typed view shared by status and readiness APIs."""
        return {"schema_version": 1, "liveness": self.liveness(),
                "readiness": self.readiness()}

# ---------------------------------------------------------------------------
# Seeding readiness from the environment table
# ---------------------------------------------------------------------------

def seed_provider_health(health_service, environments, core_name) -> None:
    """Seed reported provider health from the configured environment table.

    Called once at startup (main()) so readiness is meaningful BEFORE any
    traffic has flowed: the primary environment (``core_name``) is the CORE
    provider, every other configured environment is OPTIONAL, and all start
    usable. Identities are the CONFIGURED environment names — bounded by the
    environment table — never client-supplied strings, so the health map's
    cardinality stays bounded.
    """
    for name in environments:
        role = ROLE_CORE if name == core_name else ROLE_OPTIONAL
        health_service.report_provider(
            name, role, True, verified=False, evidence_source="configuration",
            reason="Configured route; no provider outcome or active probe observed.")

class ProviderHealthReporter:
    """Mirrors one upstream attempt outcome into the health service.

    Owner: ``gateway.observability``. The ``HealthService`` owns the
    liveness/readiness evaluation; what was still in the HTTP layer is the
    part that decides which upstream outcomes are a PROVIDER-health signal
    at all, and which provider identity the outcome is attributed to.

    It is a MIXIN: the host supplies a pinned request generation and
    ``config``; generationless legacy callers may supply ``health_service``.

    Behaviour is preserved byte-for-byte from the previous in-handler
    implementation; this is a move, not a rewrite.
    """

    def _report_provider_health(self, provider: str, resp_status: int) -> None:
        """Mirror one upstream attempt outcome into the health service.

        Feeds the readiness endpoint from the LIVE path: a hard upstream
        failure flips the provider to unusable and a later success flips it
        back. HARD failures are a transport error (``resp_status <= 0``:
        connection error, timeout, invalid upstream protocol) or an upstream
        5xx. A 429 is a THROTTLE, not an outage — FreeInference staging returning 429
        must never make the gateway unready — so it is NOT reported; other
        4xx are client/credential signals, not provider health. The identity
        is the CONFIGURED environment name (``route.environment``), so a
        failure degrades exactly the route that failed and the health map
        cardinality stays bounded by the environment table.
        """
        generation = getattr(self, "_request_generation", None)
        health = (getattr(generation, "health_service", None)
                  if generation is not None else
                  getattr(self, "health_service", None))
        if health is None:
            return
        if 200 <= resp_status < 300:
            usable = True
            reason = f"Successful upstream response observed (HTTP {resp_status})."
        elif resp_status <= 0 or resp_status >= 500:
            usable = False
            reason = ("Transport failure observed." if resp_status <= 0 else
                      f"Upstream server failure observed (HTTP {resp_status}).")
        else:
            return  # 429 throttle or other 4xx: not a provider-health signal
        role = (ROLE_CORE if provider == self.config.provider_id
                else ROLE_OPTIONAL)
        try:
            health.report_provider(
                provider, role, usable, evidence_source="request_outcome",
                reason=reason, last_observed_at=time.time())
        except Exception:
            pass  # health reporting must never disturb the data path
