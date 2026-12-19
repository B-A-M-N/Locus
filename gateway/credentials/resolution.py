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

from typing import TYPE_CHECKING, Optional, Tuple

from gateway.credentials.resolution_types import (
    CredentialBinding, ManagedCredentialUnavailable,
)
from gateway.credentials.credential_environment import (
    MANAGED_ONLY_ENVIRONMENTS, assert_route_enabled, credential_identity_for,
    resolve_strict_environment_credential, resolve_upstream_credential,
    route_account_identity, route_enabled_flag,
)
from gateway.credentials.credential_isolation import (
    SHARED_CREDENTIAL_POLICY_ENV, effective_env_credentials,
    parse_shared_credential_policy, validate_candidate_credential_isolation,
    validate_credential_isolation,
)

if TYPE_CHECKING:  # pragma: no cover - import only needed for type checkers
    from gateway.credentials.manager import CredentialLease, CredentialManager
    from gateway.credentials.store import CredentialRecord

__all__ = [
    "CredentialBinding",
    "MANAGED_ONLY_ENVIRONMENTS",
    "ManagedCredentialUnavailable",
    "SHARED_CREDENTIAL_POLICY_ENV",
    "credential_identity_for",
    "default_credential_passthrough_policy",
    "describe_credential_policy",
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


def default_credential_passthrough_policy(
        *, manager_configured: bool, legacy_allowed: bool) -> bool:
    """Default to gateway-owned credentials; caller-key forwarding is opt-in.

    With or without a credential manager, a missing exact route credential
    fails closed unless the operator explicitly enables compatibility
    passthrough. Environment-owned keys remain usable without a manager.
    Managed-only environments stay refused regardless; see
    ``MANAGED_ONLY_ENVIRONMENTS``.
    """
    del manager_configured  # retained in the signature for callers/evidence
    return bool(legacy_allowed)


def describe_credential_policy(
        *, manager_configured: bool, legacy_allowed: bool,
        managed_only_environments: tuple = ()) -> dict:
    """Render the resolved credential policy for startup evidence."""
    return {
        "managed_only_environments": sorted(managed_only_environments),
        "legacy_passthrough_allowed": bool(legacy_allowed),
        "default_without_manager": (
            "passthrough-allowed" if legacy_allowed else
            "environment-key-required"),
        "default_with_manager": (
            "passthrough-allowed" if legacy_allowed else "managed-required"),
        "manager_configured": bool(manager_configured),
    }

#: Environments that must resolve an explicitly configured credential
#: and fail closed (never passthrough, never fallback) without one.
#: Jev decisions are security judgments: an absent or exhausted Jev key
#: must block the request, never borrow another identity's key and
#: never forward the caller's gateway credential upstream.


















#: Environment variable naming explicitly allowed credential-sharing
#: pairs. Comma-separated ``identityA+identityB`` entries using the
#: same opaque identities as health records (``env:FI_GW_X_API_KEY``),
#: e.g. ``LOCUS_SHARED_CREDENTIAL_POLICY=
#: "env:FI_GW_A_API_KEY+env:FI_GW_B_API_KEY"``. Empty means no sharing
#: is allowed: two identities resolving to the same upstream secret
#: fail candidate validation unless listed here.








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
    identity the managed secret is empty. The binding layer then refuses the
    request unless explicit legacy passthrough is enabled. The record is
    returned so the caller can bracket the
    request with ``acquire()``/``release()``: an in-flight request keeps its
    assigned version even across a rotation.

    With ``manager`` None this returns
    ``(None, resolve_upstream_credential(...))``: the environment-variable
    path keeps its exact per-environment isolation.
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
    allow_passthrough: bool = False,
    credential_id: str = "",
) -> CredentialBinding:
    """Resolve one request's upstream credential as an explicit binding.

    Managed mode (``manager`` set) opens an atomic
    :meth:`lease_for_target` — selection, in-flight pin and secret read
    under one lock — and returns ``mode="managed"`` with the live lease.

    When ``credential_id`` is declared, it is forwarded to the manager as
    an executable binding: only that logical credential is assignable for
    this request. A declared reference that no longer resolves to an
    ACTIVE record makes managed resolution fail closed; it never
    substitutes another credential for the same provider/account, and it
    never falls back to passthrough. A declared reference WITHOUT a
    configured manager fails closed as well: the binding cannot be
    enforced, so neither the environment key nor the caller's key may
    stand in for it.
    The caller registers the lease with its resource scope immediately;
    its lifetime ends in scope cleanup, never in a retry or error branch.

    ``allow_passthrough=False`` marks a managed-only environment: an
    absent managed credential raises :class:`ManagedCredentialUnavailable`
    instead of downgrading to client passthrough. The default is fail-closed;
    a deployment must explicitly enable legacy passthrough.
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
        if credential_id:
            # A declared reference is an EXECUTABLE binding to a managed
            # credential. Without a manager the reference cannot be
            # enforced or resolved, so dispatch must not silently execute
            # with a different credential source: no environment key and
            # no passthrough may substitute for the declared lineage.
            raise ManagedCredentialUnavailable(
                f"environment {environment!r} declares credential reference "
                f"{credential_id!r} but no credential manager is configured; "
                f"the declared reference cannot be enforced and never "
                f"falls back to another credential source"
            )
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
        # Environment-owned keys are an explicit per-route credential source,
        # even when no rotation manager is configured. Labeling them as client
        # passthrough made request evidence indistinguishable from forwarding a
        # caller's Authorization header.
        secret = resolve_upstream_credential(environment, provider_id)
        if secret:
            return CredentialBinding(
                mode="env", lease=None, secret=secret,
                credential_health_identity=credential_identity_for(
                    environment, provider_id),
            )
        return CredentialBinding(mode="passthrough", lease=None, secret="",
                                 credential_health_identity="")
    if credential_id:
        try:
            lease = manager.lease_for_target(
                provider, account, credential_id=credential_id)
        except TypeError:
            # A manager implementing only the ESTABLISHED two-argument
            # lease_for_target predates executable credential references
            # and cannot enforce the declared binding. It must not
            # silently lease a different credential for the same
            # provider/account: fail closed instead.
            raise ManagedCredentialUnavailable(
                "the credential manager does not support executable "
                "credential references; the declared reference %r cannot "
                "be enforced" % credential_id)
    else:
        lease = manager.lease_for_target(provider, account)
    if lease is None:
        if credential_id:
            # The declared reference has no assignable version. Legacy
            # passthrough may be enabled for UNBOUND targets, but an
            # explicitly declared credential is a mandatory executable
            # binding: forwarding the caller's key (or any other secret)
            # instead would substitute a different credential for the one
            # the model declares. Fail closed.
            raise ManagedCredentialUnavailable(
                f"declared credential {credential_id!r} has no assignable "
                f"version for ({provider}, {account}) in environment "
                f"{environment!r}; a declared reference never falls back "
                f"to passthrough"
            )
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
