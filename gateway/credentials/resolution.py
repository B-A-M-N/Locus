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
    "ManagedCredentialUnavailable",
    "resolve_credential_binding",
    "resolve_managed_credential",
    "resolve_upstream_credential",
    "route_account_identity",
]


@dataclass(frozen=True)
class CredentialBinding:
    """Resolved upstream credential for one logical request.

    ``mode`` is ``"managed"`` (a leased store credential — the normal
    managed path, released exactly once by scope cleanup) or
    ``"passthrough"`` (the client's own credential is forwarded upstream;
    no lease exists). ``secret`` is the value to send upstream; ``lease``
    is None in passthrough mode.
    """

    mode: str
    lease: "CredentialLease | None"
    secret: str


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
    if manager is None:
        if not allow_passthrough:
            raise ManagedCredentialUnavailable(
                f"no managed credential configured for environment "
                f"{environment!r} and passthrough is not permitted"
            )
        return CredentialBinding(
            mode="passthrough", lease=None,
            secret=resolve_upstream_credential(environment, provider_id),
        )
    lease = manager.lease_for_target(provider, account)
    if lease is None:
        if not allow_passthrough:
            raise ManagedCredentialUnavailable(
                f"no assignable credential for ({provider}, {account}) in "
                f"environment {environment!r} and passthrough is not permitted"
            )
        return CredentialBinding(mode="passthrough", lease=None, secret="")
    return CredentialBinding(
        mode="managed", lease=lease, secret=lease.secret().reveal())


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
