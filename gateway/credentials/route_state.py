"""Runtime per-route administrative state (operator control plane).

Tracks operator-issued route disable/enable decisions for the life of
the process. A disabled route fails BEFORE credential resolution AND
at the final dispatch boundary before a physical upstream attempt --
:func:`gateway.credentials.resolution.assert_route_enabled` consults
this registry alongside the canonical-first ``LOCUS_<ENV>_ENABLED`` flag
(with the ``FI_GW_<ENV>_ENABLED`` compatibility alias), and
the coordinator re-checks it immediately before dispatch, so a
disable issued after credential acquisition still denies new
dispatches. No fallback or passthrough path may bypass either check.

Ordering guarantee: ``disable_route`` and ``enable_route`` each
execute validation plus mutation plus the ``changed`` verdict in one
lock-protected transaction and return the transition result, so
callers never derive ``changed`` from a separately read pre-state.
Any dispatch authorization evaluated after that return observes the
transition (program order on the lock). Attempts that already passed
dispatch authorization settle normally -- denial is for NEW
dispatches; cancelling in-flight executions is a separate explicit
operation.

Disables are versioned: every disable bumps a per-route monotonic
generation, and dispatch records the generation it authorized
against, so a disable-then-enable sequence cannot be confused with
continuous enablement. Every administrative transition (disable,
enable, route-set sync) also carries a registry-wide
``policy_version``, so even enable transitions -- which lift a
disable without bumping the per-route generation -- are ordered.

State is deliberately in-process only: a restart returns to the
deployment's configured policy (environment flags), so a stale
advisory disable can never silently persist past a controlled
restart. The durable control is the canonical ``LOCUS_<ENV>_ENABLED``
environment flag (with FI-prefixed aliases); this registry is the immediate (no-restart)
control. Neither channel carries secrets -- only environment names,
reasons, versions, and wall-clock timestamps.

Route identity is closed: disabling an unknown environment raises
instead of silently accepting a typo. The administrable set is
published from the composed configuration at startup AND on every
hot-reload generation install (see ``sync_known_environments``), so
a reload-added route becomes administrable and a reload-removed one
is retired; before any publication (unit tests, pre-startup) any
non-empty name is accepted so the registry never blocks
construction.
"""

from __future__ import annotations

import threading
import time
from typing import Dict, FrozenSet, Tuple

_lock = threading.Lock()
_disabled: Dict[str, Dict[str, object]] = {}
_versions: Dict[str, int] = {}
_known: FrozenSet[str] = frozenset()
#: Registry-wide administrative transition counter. Every successful
#: disable, enable, or route-set sync bumps it under the registry lock,
#: so each administrative transition carries a policy version even when
#: the per-route disable generation is unchanged (notably enable
#: transitions, which lift a disable without creating a new one).
_transitions: int = 0


class UnknownRouteError(ValueError):
    """Refusal to administer an environment this process never defined."""


def _normalize(environment: str) -> str:
    return str(environment or "").strip()


def _static_route_disabled(environment: str) -> bool:
    from gateway.credentials.resolution import route_enabled_flag
    from gateway.environment import gateway_env

    legacy_name = route_enabled_flag(environment)
    canonical_name = legacy_name.replace("FI_GW_", "LOCUS_", 1)
    value = gateway_env(canonical_name, "") or ""
    return value.strip().lower() in (
        "0", "false", "no", "off", "disabled")


def register_known_environments(names) -> FrozenSet[str]:
    """Publish the closed set of administrable environment identities.

    Called once at startup from the composed configuration. Until
    called, any non-empty name is accepted (construction and unit
    tests); afterwards, unknown names are refused.
    """
    global _known
    try:
        known = frozenset(_normalize(name) for name in (names or ()))
        known = frozenset(name for name in known if name)
    except Exception:
        known = frozenset()
    with _lock:
        _known = known
        return _known


def known_environments() -> FrozenSet[str]:
    """Copy of the registered environment identities (may be empty)."""
    try:
        with _lock:
            return frozenset(_known)
    except Exception:
        return frozenset()


def sync_known_environments(names) -> dict:
    """Publish the administrable set for a runtime-generation transition.

    Called with the freshly installed generation's route identities
    (startup and every hot reload). Retained routes keep their disable
    records and versions; added routes start enabled at version 0;
    removed routes are dropped from the known set and their disable
    records are discarded, while their version history is retained so
    a later re-add resumes monotonic versioning instead of restarting
    it. A re-added route therefore starts administratively enabled --
    removal clears an operator disable by definition, and the sync
    result reports exactly that.

    The whole transition is one lock-protected transaction. Returns
    ``added``, ``removed``, ``retained_disabled``, ``known``, and
    ``policy_version``.
    """
    global _known, _transitions
    try:
        wanted = frozenset(_normalize(name) for name in (names or ()))
        wanted = frozenset(name for name in wanted if name)
    except Exception:
        wanted = frozenset()
    with _lock:
        previous = _known
        added = sorted(wanted - previous)
        removed = sorted(previous - wanted)
        for env in removed:
            _disabled.pop(env, None)
        retained_disabled = sorted(
            env for env in _disabled if env in wanted)
        _known = wanted
        _transitions += 1
        policy_version = _transitions
    return {
        "added": added,
        "removed": removed,
        "retained_disabled": retained_disabled,
        "known": sorted(wanted),
        "policy_version": policy_version,
    }


def _check_known_locked(env: str, known: FrozenSet[str]) -> None:
    """Membership check against a caller-held registry snapshot.

    Takes the known set as a parameter so validation and the
    administrative mutation that follows it share one lock-protected
    transaction with a single linearization point: no registration can
    slip between the check and the mutation.
    """
    if not env:
        raise ValueError("environment is required")
    if known and env not in known:
        raise UnknownRouteError(
            "unknown route %r (known: %s)" % (env, sorted(known)))


def _check_known(env: str) -> None:
    if not env:
        raise ValueError("environment is required")
    with _lock:
        known = _known
    _check_known_locked(env, known)


def disable_route(environment: str, reason: str = "") -> dict:
    """Disable one route immediately.

    Validation, mutation, and the ``changed`` verdict share one
    lock-protected transaction: callers must never derive ``changed`` by
    reading registry state separately before this call. Returns
    ``environment``, ``disabled`` (always True), ``changed`` (a live
    disable was newly imposed, as opposed to re-asserting an existing
    one), ``version`` (the per-route disable generation), and
    ``policy_version`` (the registry-wide administrative transition).

    Raises :class:`UnknownRouteError` for an unregistered environment,
    :class:`ValueError` for an empty one.
    """
    global _transitions
    env = _normalize(environment)
    with _lock:
        # Validation and mutation share one lock-protected transaction:
        # an unknown route is never accepted merely because registration
        # raced with this control command.
        _check_known_locked(env, _known)
        changed = env not in _disabled
        version = int(_versions.get(env, 0) or 0) + 1
        _versions[env] = version
        _disabled[env] = {
            "reason": str(reason or "")[:280],
            "disabled_at_wall": time.time(),
            "version": version,
        }
        _transitions += 1
        policy_version = _transitions
    return {
        "environment": env,
        "disabled": True,
        "changed": changed,
        "version": version,
        "policy_version": policy_version,
    }


def enable_route(environment: str) -> dict:
    """Re-enable one route. Reports the effective route status.

    Removing a runtime disable does NOT imply the route is usable: a
    static ``FI_GW_<ENV>_ENABLED`` denial still applies. The returned
    mapping carries ``changed`` (a runtime disable was lifted),
    ``runtime_disabled``, ``static_disabled``, and
    ``effective_enabled`` so callers never infer enablement from one
    channel alone.
    """
    env = _normalize(environment)
    if not env:
        raise ValueError("environment is required")
    static_disabled = False
    try:
        static_disabled = _static_route_disabled(env)
    except Exception:
        static_disabled = False
    global _transitions
    with _lock:
        # One lock-protected transaction: membership validation and the
        # disable-lift share a single linearization point, so a
        # concurrent route-set sync cannot slip between the check and
        # the mutation. The ``changed`` verdict is the transition
        # result itself, never a separately read pre-state.
        _check_known_locked(env, _known)
        changed = _disabled.pop(env, None) is not None
        runtime_disabled = env in _disabled
        version = int(_versions.get(env, 0) or 0)
        _transitions += 1
        policy_version = _transitions
    return {
        "environment": env,
        "changed": changed,
        "version": version,
        "policy_version": policy_version,
        "runtime_disabled": runtime_disabled,
        "static_disabled": static_disabled,
        "effective_enabled": not runtime_disabled and not static_disabled,
    }


def route_disabled(environment: str) -> Tuple[bool, str, int]:
    """(is_disabled, reason, version) for display paths. Never raises.

    Display only: authorization paths must use
    :func:`require_route_enabled`, which fails closed on registry
    errors instead of interpreting them as "not disabled".
    """
    env = _normalize(environment)
    if not env:
        return False, "", 0


    try:
        with _lock:
            record = _disabled.get(env)
        if record is None:
            return False, "", int(_versions.get(env, 0) or 0)
        return (True, str(record.get("reason", "") or ""),
                int(record.get("version", 0) or 0))
    except Exception:
        return False, "", 0


def route_status(environment: str) -> dict:
    """Read-only combined startup and runtime enablement for operator views."""
    env = _normalize(environment)
    if not env:
        return {"environment": "", "runtime_disabled": False,
                "static_disabled": False, "effective_enabled": False,
                "reason": "empty route identity"}
    runtime_disabled, reason, version = route_disabled(env)
    try:
        static_disabled = _static_route_disabled(env)
    except Exception:
        static_disabled = False
    return {
        "environment": env,
        "runtime_disabled": runtime_disabled,
        "static_disabled": static_disabled,
        "effective_enabled": not runtime_disabled and not static_disabled,
        "reason": reason,
        "version": version,
    }


def require_route_enabled(environment: str) -> int:
    """Return the authorizing disable-generation, or raise.

    Fails closed: an unknown registry state, a read error, or an
    active disable all raise :class:`RouteDisabledError`. The
    returned generation lets dispatch record which policy version
    authorized it.
    """
    env = _normalize(environment)
    if not env:
        raise RouteDisabledError("empty route identity")
    try:
        with _lock:
            # Dispatch authorization shares the registry's linearization
            # point: once the deployment publishes its closed route set,
            # an unknown identity is refused here -- never dispatched
            # merely because no disable record exists for a typo.
            # Before publication (empty set) any name stays admissible.
            if _known and env not in _known:
                raise RouteDisabledError(
                    "unknown route %r (known: %s)" % (env, sorted(_known)))
            record = _disabled.get(env)
            if record is not None:
                raise RouteDisabledError(
                    "route %r is administratively disabled%s "
                    "(generation %s)" % (
                        env,
                        (": %s" % record.get("reason", ""))
                        if record.get("reason", "") else "",
                        record.get("version", 0)))
            return int(_versions.get(env, 0) or 0)
    except RouteDisabledError:
        raise
    except Exception as exc:
        raise RouteDisabledError(
            "route %r authorization uncertain, failing closed (%s)" % (
                env, type(exc).__name__))


class RouteDisabledError(Exception):
    """A route is not authorized for new dispatches right now."""


def disable_version(environment: str) -> int:
    """Current disable generation for one environment. Never raises.

    Monotonic per route across disable/enable cycles (0 when never
    disabled). Dispatch records pin this so a disable-then-enable
    sequence is distinguishable from continuous enablement.
    """
    env = _normalize(environment)
    if not env:
        return 0
    try:
        with _lock:
            return int(_versions.get(env, 0) or 0)
    except Exception:
        return 0


def disabled_snapshot() -> Dict[str, Dict[str, object]]:
    """Copy of current disables for status output. No secrets."""
    try:
        with _lock:
            return {
                env: {
                    "reason": str(record.get("reason", "") or ""),
                    "disabled_at_wall": record.get(
                        "disabled_at_wall", 0.0),
                    "version": int(record.get("version", 0) or 0),
                }
                for env, record in _disabled.items()
            }
    except Exception:
        return {}


def versions_snapshot() -> Dict[str, int]:
    """Current per-route policy versions for authenticated readback."""
    try:
        with _lock:
            return {env: int(_versions.get(env, 0) or 0) for env in _known}
    except Exception:
        return {}
