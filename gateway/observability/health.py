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
- any provider state                             -> LIVENESS HEALTHY
  (unless the caller explicitly reports the process itself as stopping)

Both checks are cheap (no I/O) and thread-safe (single lock over the
reported state).
"""

from __future__ import annotations

import threading
from typing import Any, Dict, List, Mapping, Optional

__all__ = [
    "HEALTHY",
    "ProviderHealthReporter",
    "credential_health_readiness",
    "seed_provider_health",
    "UNREADY",
    "DEGRADED",
    "ROLE_CORE",
    "ROLE_OPTIONAL",
    "ProviderHealthInput",
    "HealthService",
]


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
        self._process_stopping = False

    # -- reporting ---------------------------------------------------------

    def report_provider(self, name: str, role: str, usable: bool,
                        *, verified: bool = True) -> None:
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
            }

    def report_process_stopping(self, stopping: bool = True) -> None:
        """Explicitly mark the process as shutting down (liveness only)."""
        with self._lock:
            self._process_stopping = bool(stopping)

    def reset(self) -> None:
        with self._lock:
            self._providers.clear()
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
                 "verified": bool(state.get("verified", False))}
                for name, state in sorted(providers.items())
            ],
            # Explicit readiness policy: configured-but-unverified
            # providers are assumed usable until a live outcome proves
            # otherwise (so the gateway is ready before first traffic),
            # but they are listed here rather than presented as confirmed
            # healthy. A live report flips its provider to verified.
            "unverified_providers": unverified,
        }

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
        health_service.report_provider(name, role, True, verified=False)

class ProviderHealthReporter:
    """Mirrors one upstream attempt outcome into the health service.

    Owner: ``gateway.observability``. The ``HealthService`` owns the
    liveness/readiness evaluation; what was still in the HTTP layer is the
    part that decides which upstream outcomes are a PROVIDER-health signal
    at all, and which provider identity the outcome is attributed to.

    It is a MIXIN: the host supplies ``health_service`` and ``config``.

    Behaviour is preserved byte-for-byte from the previous in-handler
    implementation; this is a move, not a rewrite.
    """

    def _report_provider_health(self, provider: str, resp_status: int) -> None:
        """Mirror one upstream attempt outcome into the health service.

        Feeds the readiness endpoint from the LIVE path: a hard upstream
        failure flips the provider to unusable and a later success flips it
        back. HARD failures are a transport error (``resp_status <= 0``:
        connection error, timeout, invalid upstream protocol) or an upstream
        5xx. A 429 is a THROTTLE, not an outage — FI staging returning 429
        must never make the gateway unready — so it is NOT reported; other
        4xx are client/credential signals, not provider health. The identity
        is the CONFIGURED environment name (``route.environment``), so a
        failure degrades exactly the route that failed and the health map
        cardinality stays bounded by the environment table.
        """
        health = getattr(self, "health_service", None)
        if health is None:
            return
        if 200 <= resp_status < 300:
            usable = True
        elif resp_status <= 0 or resp_status >= 500:
            usable = False
        else:
            return  # 429 throttle or other 4xx: not a provider-health signal
        role = (ROLE_CORE if provider == self.config.provider_id
                else ROLE_OPTIONAL)
        try:
            health.report_provider(provider, role, usable)
        except Exception:
            pass  # health reporting must never disturb the data path
