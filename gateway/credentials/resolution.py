"""Resolution of the upstream credential for one request.

Owner: ``gateway.credentials``. The manager owns credential STORAGE,
selection and rotation; this module owns the DECISION of which credential
identity a request may use, and the two resolution modes:

* the environment-variable path (``resolve_upstream_credential``), which is
  how a deployment with no credential store configures its upstreams; and
* the managed path (``resolve_managed_credential``), which selects the
  ACTIVE record for the EXACT ``(provider, account)`` identity and returns
  the record so the caller can hold a lease on it.

The account family names the upstream account, the provider names the
upstream service implementation, and the environment names the deployment.
A credential is NEVER resolved across those identities.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import TYPE_CHECKING, Optional, Tuple

if TYPE_CHECKING:  # pragma: no cover - import only needed for type checkers
    from gateway.credentials.manager import CredentialLease, CredentialManager
    from gateway.credentials.store import CredentialRecord

__all__ = [
    "CredentialBinding",
    "MANAGED_ONLY_ENVIRONMENTS",
    "ManagedCredentialUnavailable",
    "SHARED_CREDENTIAL_POLICY_ENV",
    "credential_identity_for",
    "effective_env_credentials",
    "parse_shared_credential_policy",
    "resolve_credential_binding",
    "resolve_managed_credential",
    "resolve_strict_environment_credential",
    "resolve_upstream_credential",
    "route_account_identity",
    "validate_candidate_credential_isolation",
    "validate_credential_isolation",
]

#: Environments that must resolve an explicitly configured credential
#: and fail closed (never passthrough, never fallback) without one.
#: Jev decisions are security judgments: an absent or exhausted Jev key
#: must block the request, never borrow another identity's key and
#: never forward the caller's gateway credential upstream.
MANAGED_ONLY_ENVIRONMENTS = frozenset({"jev"})


@dataclass(frozen=True)
class CredentialBinding:
    """Resolved upstream credential for one logical request.

    ``mode`` is ``"managed"`` (a leased store credential — the normal
    managed path, released exactly once by scope cleanup), ``"env"``
    (the environment's own configured credential, explicitly bound —
    never another identity's key), or ``"passthrough"`` (the client's
    own credential is forwarded upstream; no lease exists). ``secret``
    is the value to send upstream; ``lease`` is None outside managed
    mode. ``credential_health_identity`` is the exact identity under
    which health pre-dispatch checks ran and provider-result updates
    must be recorded: the managed record's credential ID for managed
    mode, the selected environment-variable identity for env mode,
    and "" when no upstream identity exists (passthrough). It travels
    with the binding so the attempt loop never re-derives (or guesses)
    a different identity.
    """

    mode: str
    lease: "CredentialLease | None"
    secret: str
    credential_health_identity: str = ""


class ManagedCredentialUnavailable(Exception):
    """No managed credential for an environment that forbids passthrough.

    A managed-only environment must fail closed (never substitute another
    identity's key, never silently downgrade to client passthrough).
    """

    status = 500
    code = "credential_unavailable"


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
        direct = os.environ.get(f"FI_GW_{name}_API_KEY", "")
        if direct:
            return direct
    if environment == provider_id:
        return os.environ.get("FI_GW_API_KEY", "")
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
    """Name of the operator kill-switch for one environment identity.

    ``FI_GW_<NAME>_ENABLED`` set to ``0``/``false``/``no``/``off``/
    ``disabled`` administratively disables the route: resolution raises
    :class:`ManagedCredentialUnavailable` before any upstream dispatch,
    with no upstream contact and no credential substitution. Any other
    value (including unset) leaves the route enabled.
    """
    name = (environment or "").upper().replace("-", "_")
    return "FI_GW_%s_ENABLED" % name if name else ""


def assert_route_enabled(environment: str) -> None:
    """Raise :class:`ManagedCredentialUnavailable` if the route is off.

    Two independent channels, either one sufficient: the static
    ``FI_GW_<ENV>_ENABLED`` deployment flag, and the runtime
    operator registry (immediate disable/enable with no restart).
    Checked at the top of every resolution path, before credential
    selection, fallback, or passthrough -- a disabled route has no
    bypass.
    """
    flag = route_enabled_flag(environment)
    if flag and os.environ.get(flag, "").strip().lower() in (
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


def validate_credential_isolation(credentials: dict,
                                  *,
                                  allow_shared: frozenset = frozenset()
                                  ) -> None:
    """Reject accidental credential aliasing across identities.

    ``credentials`` maps opaque identity (``"env:FI_GW_JEV_API_KEY"``)
    to secret VALUE; comparison uses SHA-256 fingerprints, and only the
    identity names ever appear in the failure. Two identities resolving
    to the same key share one upstream spending pool behind separate
    circuit breakers -- reject unless the pair is explicitly allowed
    (``allow_shared`` holds ``(identity_a, identity_b)`` tuples).
    Raises :class:`ManagedCredentialUnavailable` on violation.
    """
    import hashlib

    seen: dict = {}
    for identity in sorted(credentials):
        secret = credentials.get(identity) or ""
        if not secret:
            continue
        fingerprint = hashlib.sha256(
            secret.encode("utf-8")).hexdigest()[:16]
        if fingerprint in seen:
            other = seen[fingerprint]
            pair = (other, identity)
            if pair not in allow_shared and (identity, other) not in allow_shared:
                raise ManagedCredentialUnavailable(
                    "credential aliasing: %r and %r resolve to the same "
                    "upstream key; bind distinct keys or explicitly allow "
                    "the shared policy" % (other, identity)
                )
        else:
            seen[fingerprint] = identity


#: Environment variable naming explicitly allowed credential-sharing
#: pairs. Comma-separated ``identityA+identityB`` entries using the
#: same opaque identities as health records (``env:FI_GW_X_API_KEY``),
#: e.g. ``FI_GW_SHARED_CREDENTIAL_POLICY=
#: "env:FI_GW_A_API_KEY+env:FI_GW_B_API_KEY"``. Empty means no sharing
#: is allowed: two identities resolving to the same upstream secret
#: fail candidate validation unless listed here.
SHARED_CREDENTIAL_POLICY_ENV = "FI_GW_SHARED_CREDENTIAL_POLICY"


def parse_shared_credential_policy(value: str) -> frozenset:
    """Parse explicit credential-sharing allowances.

    Raises :class:`ManagedCredentialUnavailable` on any malformed
    entry: a sharing policy must be explicit and exact, never
    silently widened by ignoring what it cannot parse.
    """
    pairs = set()
    for item in (value or "").split(","):
        item = item.strip()
        if not item:
            continue
        parts = [part.strip() for part in item.split("+")]
        if len(parts) != 2 or not all(parts):
            raise ManagedCredentialUnavailable(
                "malformed %s entry %r; expected "
                "'identityA+identityB'" % (
                    SHARED_CREDENTIAL_POLICY_ENV, item)
            )
        pairs.add((parts[0], parts[1]))
    return frozenset(pairs)


def effective_env_credentials(environments, provider_id: str) -> dict:
    """Map opaque env-var identity to secret for candidate validation.

    Names the credential WITHOUT exposing values (callers only pass
    the values to the fingerprinting validator, which never logs
    them). Environments with no configured credential are absent:
    nothing to alias, nothing to leak.
    """
    identities: dict = {}
    for env in sorted(environments or ()):
        identity = credential_identity_for(env, provider_id)
        if not identity:
            continue
        secret = resolve_upstream_credential(env, provider_id)
        if secret:
            identities[identity] = secret
    return identities


def validate_candidate_credential_isolation(
        environments,
        provider_id: str,
        *,
        manager: "CredentialManager | None" = None,
        allow_shared: "frozenset | None" = None,
) -> None:
    """Fail a generation candidate on credential-isolation violations.

    Called during generation construction (startup and reload alike),
    so a misconfigured deployment is rejected before it serves --
    not at the first Jev request. Two checks:

    1. No two environment identities may resolve to the same upstream
       secret (e.g. a launcher copying ``FI_GW_OPENROUTER_API_KEY``
       into ``FI_GW_JEV_API_KEY``) unless the pair is explicitly
       allowed by ``FI_GW_SHARED_CREDENTIAL_POLICY``.
    2. A declared managed-only environment (Jev) with no usable
       credential and no credential manager fails here instead of
       failing every future dispatch at request time. When a manager
       is present, records may be added at runtime, so the strict
       request-time check remains the authority.

    Raises :class:`ManagedCredentialUnavailable` on violation.
    """
    if allow_shared is None:
        allow_shared = parse_shared_credential_policy(
            os.environ.get(SHARED_CREDENTIAL_POLICY_ENV, ""))
    identities = effective_env_credentials(environments, provider_id)
    validate_credential_isolation(identities,
                                  allow_shared=allow_shared)
    for env in MANAGED_ONLY_ENVIRONMENTS:
        if env not in (environments or ()):
            continue
        if manager is None and not identities.get(
                credential_identity_for(env, provider_id)):
            raise ManagedCredentialUnavailable(
                "managed-only environment %r is configured but has no "
                "usable credential and no credential manager; it can "
                "never dispatch, so the candidate is rejected rather "
                "than failing every request at runtime" % (env,)
            )


def resolve_managed_credential(
    manager: "CredentialManager | None",
    provider: str,
    account: str,
    environment: str,
    provider_id: str,
) -> "tuple[CredentialRecord | None, str]":
    """Resolve the upstream credential for one logical request.

    With a ``CredentialManager`` configured, the ACTIVE credential for the
    EXACT ``(provider, account)`` of the resolved route is selected. The
    manager never crosses providers or accounts and never returns a revoked,
    quarantined or expired version; when it has no record for that exact
    identity the managed secret is empty, so the request falls back to the
    client's own credential (pass-through) instead of silently using another
    identity's key. The record is returned so the caller can bracket the
    request with ``acquire()``/``release()``: an in-flight request keeps its
    assigned version even across a rotation.

    With ``manager`` None (the default deployment) this returns
    ``(None, resolve_upstream_credential(...))``: the environment-variable
    path keeps its exact current semantics and per-environment isolation.
    """
    if manager is None:
        return None, resolve_upstream_credential(environment, provider_id)
    record = manager.select(provider, account)
    if record is None:
        return None, ""
    return record, manager.secret_for(record).reveal()


def resolve_credential_binding(
    manager: "CredentialManager | None",
    provider: str,
    account: str,
    environment: str,
    provider_id: str,
    *,
    allow_passthrough: bool = True,
) -> CredentialBinding:
    """Resolve one request's upstream credential as an explicit binding.

    Managed mode (``manager`` set) opens an atomic
    :meth:`lease_for_target` — selection, in-flight pin and secret read
    under one lock — and returns ``mode="managed"`` with the live lease.
    The caller registers the lease with its resource scope immediately;
    its lifetime ends in scope cleanup, never in a retry or error branch.

    ``allow_passthrough=False`` marks a managed-only environment: an
    absent managed credential raises :class:`ManagedCredentialUnavailable`
    instead of downgrading to client passthrough. The default (True)
    preserves the historical fallback for environments without a store.
    """
    assert_route_enabled(environment)
    from gateway.credentials.health import default_registry
    health = default_registry()
    strict_env = environment in MANAGED_ONLY_ENVIRONMENTS
    if strict_env:
        # Managed-only environments never downgrade, regardless of
        # what the caller passed: Jev without its own key fails here,
        # before any dispatch, instead of borrowing another
        # identity's key or the caller's. The managed-only policy is
        # authoritative, not advisory.
        allow_passthrough = False
    if manager is None:
        if not allow_passthrough:
            secret = resolve_upstream_credential(environment, provider_id)
            if not secret:
                raise ManagedCredentialUnavailable(
                    f"no managed credential configured for environment "
                    f"{environment!r} and passthrough is not permitted"
                )
            identity = credential_identity_for(environment, provider_id)
            ok, state, detail = health.dispatchable(identity)
            if not ok:
                raise ManagedCredentialUnavailable(
                    f"credential {identity} is {state}: {detail}"
                )
            return CredentialBinding(mode="env", lease=None, secret=secret,
                                       credential_health_identity=identity)
        return CredentialBinding(
            mode="passthrough", lease=None,
            secret=resolve_upstream_credential(environment, provider_id),
            credential_health_identity="",
        )
    lease = manager.lease_for_target(provider, account)
    if lease is None:
        if not allow_passthrough:
            raise ManagedCredentialUnavailable(
                f"no assignable credential for ({provider}, {account}) in "
                f"environment {environment!r} and passthrough is not permitted"
            )
        return CredentialBinding(mode="passthrough", lease=None, secret="",
                                     credential_health_identity="")
    try:
        record = lease.record
        identity = getattr(record, "credential_id", "") or (
            "managed:%s/%s" % (provider, account))
        ok, state, detail = health.dispatchable(
            identity, credential_version=getattr(record, "version", None))
    except Exception as exc:
        # Health-lookup FAILURE (not an unobserved identity, which
        # returns (True, UNKNOWN) above): the lease was acquired but
        # ownership never transferred, so release exactly once here.
        # For managed-only routes unknown health is not healthy --
        # refuse before dispatch. Other environments follow the
        # explicit degraded-operation policy: proceed without health
        # evidence (the outage is in local telemetry, not proof of
        # credential failure).
        try:
            lease.release()
        except Exception:
            pass
        if strict_env:
            raise ManagedCredentialUnavailable(
                "credential health unknown for (%s, %s) in "
                "environment %r, failing closed: %s" % (
                    provider, account, environment,
                    type(exc).__name__))
        ok, identity, state, detail = True, "", "", ""
    if not ok:
        try:
            lease.release()
        except Exception:
            pass
        raise ManagedCredentialUnavailable(
            f"credential {identity} is {state}: {detail}"
        )
    try:
        secret = lease.secret().reveal()
    except Exception:
        # An unreadable managed secret is never downgraded to an empty
        # or borrowed credential: release and propagate.
        try:
            lease.release()
        except Exception:
            pass
        raise
    return CredentialBinding(
        mode="managed", lease=lease, secret=secret,
        credential_health_identity=identity)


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
