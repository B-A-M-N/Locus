"""Credential alias detection and startup/reload isolation validation."""
from __future__ import annotations

import os
from urllib.parse import quote

from gateway.credentials.credential_environment import (
    MANAGED_ONLY_ENVIRONMENTS, credential_identity_for,
    resolve_upstream_credential,
)
from gateway.credentials.resolution_types import ManagedCredentialUnavailable
from gateway.environment import gateway_env


SHARED_CREDENTIAL_POLICY_ENV = "LOCUS_SHARED_CREDENTIAL_POLICY"


def managed_credential_identity(provider: str, account: str) -> str:
    """Opaque, delimiter-safe name for one managed key identity."""
    return "managed:%s/%s" % (
        quote(str(provider), safe=""), quote(str(account), safe=""))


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
       allowed by ``LOCUS_SHARED_CREDENTIAL_POLICY`` (legacy prefixes are
       still accepted by the environment alias resolver).
    2. A declared managed-only environment (Jev) with no usable
       credential and no credential manager fails here instead of
       failing every future dispatch at request time. When a manager
       is present, records may be added at runtime, so the strict
       request-time check remains the authority.

    Raises :class:`ManagedCredentialUnavailable` on violation.
    """
    if allow_shared is None:
        allow_shared = parse_shared_credential_policy(
            gateway_env(SHARED_CREDENTIAL_POLICY_ENV, "") or "")
    identities = effective_env_credentials(environments, provider_id)
    validate_credential_isolation(identities,
                                  allow_shared=allow_shared)
    validate_managed = getattr(manager, "_validate_identity_isolation", None)
    if manager is not None and callable(validate_managed):
        try:
            validate_managed(identities)
        except Exception as exc:
            # The manager's store-level collision error is intentionally
            # independent of runtime resolution. Present it through this
            # module's candidate-validation contract.
            from gateway.credentials.store import CredentialIdentityCollision
            if not isinstance(exc, CredentialIdentityCollision):
                raise
            raise ManagedCredentialUnavailable(str(exc)) from exc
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

