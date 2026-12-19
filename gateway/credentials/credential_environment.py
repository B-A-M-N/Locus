"""Environment-bound credential identities and route authorization."""
from __future__ import annotations

import os
from gateway.environment import gateway_env

from gateway.credentials.resolution_types import ManagedCredentialUnavailable


MANAGED_ONLY_ENVIRONMENTS = frozenset({"jev"})


def resolve_upstream_credential(environment: str, provider_id: str) -> str:
    """Resolve the upstream API key bound to ONE environment identity.

    Credentials are bound to the exact immutable environment name so two
    environments can never share a credential. A configured secondary
    environment (``dev``, ``test``, ``qa`` ...) receives only its own
    ``FI_GW_<NAME>_API_KEY`` and never silently inherits the production key.
    This is the core isolation guarantee: the previous staging-versus-everything
    conditional handed ``FI_GW_API_KEY`` to every non-staging environment, so a
    mistyped or unconfigured ``dev``/``test`` route was forwarded to the upstream
    with the production credential.

    Resolution order:

    1. ``FI_GW_<NAME>_API_KEY`` for the exact environment (``<NAME>`` is the
       environment upper-cased with hyphens replaced by underscores, matching
       ``environment_overrides``).
    2. ``FI_GW_API_KEY`` as a compatibility alias, but ONLY for the primary
       environment (``provider_id``). It is never a cross-environment fallback.

    Returns ``""`` when no credential is configured for that identity. The
    caller then forwards the client's own credential (pass-through mode) rather
    than substituting another environment's key, so a missing managed credential
    fails closed against substitution instead of leaking a different identity.
    ``FI_GW_STAGING_API_KEY`` already follows the ``FI_GW_<NAME>_API_KEY``
    pattern for the ``staging`` name, so it needs no separate alias.
    """
    name = (environment or "").upper().replace("-", "_")
    if name:
        direct = gateway_env(f"LOCUS_{name}_API_KEY", "") or ""
        if direct:
            return direct
    if environment == provider_id:
        return gateway_env("API_KEY", "") or ""
    return ""


def credential_identity_for(environment: str, provider_id: str) -> str:
    """Opaque dispatch identity for an environment's env-var credential.

    Names the credential WITHOUT reading it (``"env:FI_GW_JEV_API_KEY"``),
    so health/exhaustion records and the same-key invariant can key on
    the identity while values never enter logs, snapshots, or errors.
    """
    name = (environment or "").upper().replace("-", "_")
    if name:
        return "env:FI_GW_%s_API_KEY" % name
    return "env:FI_GW_API_KEY" if environment == provider_id else ""


def route_enabled_flag(environment: str) -> str:
    """Legacy spelling of the operator flag for one environment identity.

    The canonical ``LOCUS_<NAME>_ENABLED`` (or its ``FI_GW_*`` /
    ``FI_GATEWAY_*`` compatibility alias) set to ``0``/``false``/``no``/
    ``off``/``disabled`` administratively disables the route: resolution raises
    :class:`ManagedCredentialUnavailable` before any upstream dispatch,
    with no upstream contact and no credential substitution. Any other
    value (including unset) leaves the route enabled.

    The returned ``FI_GW_*`` name is an identity helper; direct environment
    reads must use ``gateway_env()`` with its derived ``LOCUS_*`` spelling so
    canonical-first precedence and both legacy prefixes are preserved.
    """
    name = (environment or "").upper().replace("-", "_")
    return "FI_GW_%s_ENABLED" % name if name else ""


def assert_route_enabled(environment: str) -> None:
    """Raise :class:`ManagedCredentialUnavailable` if the route is off.

    Two independent channels, either one sufficient: the canonical-first
    ``LOCUS_<ENV>_ENABLED`` deployment flag (with FI aliases), and the runtime
    operator registry (immediate disable/enable with no restart).
    Checked at the top of every resolution path, before credential
    selection, fallback, or passthrough -- a disabled route has no
    bypass.
    """
    flag = route_enabled_flag(environment)
    canonical_flag = flag.replace("FI_GW_", "LOCUS_", 1)
    if flag and (gateway_env(canonical_flag, "") or "").strip().lower() in (
            "0", "false", "no", "off", "disabled"):
        raise ManagedCredentialUnavailable(
            "route %r is administratively disabled via %s" % (
                environment, flag)
        )
    # Fail closed: a registry read error denies the route rather
    # than being interpreted as "not disabled". Display paths use
    # route_disabled(); authorization always goes through require.
    # An empty environment identity predates route administration
    # and keeps its historical semantics (no registry entry can
    # exist for it).
    if (environment or "").strip():
        try:
            from gateway.credentials.route_state import (
                RouteDisabledError, require_route_enabled)
            require_route_enabled(environment)
        except RouteDisabledError as exc:
            raise ManagedCredentialUnavailable(str(exc))
        except Exception as exc:
            raise ManagedCredentialUnavailable(
                "route %r authorization uncertain, failing closed: %s" % (
                    environment, type(exc).__name__))


def resolve_strict_environment_credential(environment: str,
                                          provider_id: str) -> str:
    """Resolve one environment's own credential or fail closed.

    No fallback to another environment's key, no passthrough: a missing
    credential raises :class:`ManagedCredentialUnavailable` before any
    upstream dispatch is attempted. Managed-only environments (Jev)
    must resolve through this path.
    """
    assert_route_enabled(environment)
    secret = resolve_upstream_credential(environment, provider_id)
    if not secret:
        raise ManagedCredentialUnavailable(
            "no credential configured for environment %r and "
            "passthrough is not permitted" % (environment,)
        )
    return secret


def route_account_identity(environment: str) -> str:
    """The credential account identity a route environment selects.

    In this gateway the environment IS the account family — the environment
    owns the upstream credential and the rate-limit budget (see
    ``_authorize_destination``). Operators name environments for the account
    they serve ("production", "staging", ...), so the exact credential
    account is the environment name itself. Kept as a named function so a
    later wave can switch the source to the router's
    ``RouteTarget.account``/``ModelSpec.account`` in one place.
    """
    return environment

