#!/usr/bin/env python3
"""check_principal — the Principal contract.

Asserts, on the real module (no network):
- gateway.security.principal.Principal exists and is a frozen dataclass;
- it carries a stable identity, credential id, permissions set, quotas and
  audit metadata, populated for a constructed instance;
- PrincipalQuota.from_mapping rejects a negative value with ValueError;
- PrincipalQuota.unlimited() is True for the zero/default quota;
- the identity is stable and hashable (two principals resolved for the same
  identity compare equal and hash equal; setting an attribute raises);
- PrincipalResolver.resolve_authenticated for a configured credential yields
  authenticated=True and the expected identity/permissions/quotas/fingerprint.
"""

import dataclasses
import os
import sys

_REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _REPO not in sys.path:
    sys.path.insert(0, _REPO)

from verify._harness import check, run_check  # noqa: E402

from gateway.config import ClientCredential  # noqa: E402
from gateway.security import (  # noqa: E402
    Principal,
    PrincipalResolver,
    credential_fingerprint,
)
from gateway.security.principal import PrincipalAudit, PrincipalQuota  # noqa: E402
from gateway.security.authorization import parse_permission_tokens  # noqa: E402

CLIENT_SECRET = "principal-check-secret-01"


def _build_principal():
    permissions = parse_permission_tokens("traffic:use,model:code-fast")
    quotas = PrincipalQuota(max_concurrent_requests=2, max_requests_per_minute=5)
    audit = PrincipalAudit(
        credential_id="fp-abc123",
        identity_mode="authenticated",
        authenticated=True,
    )
    return Principal(
        identity="ci",
        credential_id="fp-abc123",
        identity_mode="authenticated",
        authenticated=True,
        permissions=permissions,
        quotas=quotas,
        audit=audit,
    )


def scenario():
    check(
        dataclasses.is_dataclass(Principal),
        "gateway.security.principal.Principal must be a dataclass",
    )
    params = getattr(Principal, "__dataclass_params__", None)
    check(
        params is not None and params.frozen,
        "Principal must be a FROZEN dataclass",
    )

    principal = _build_principal()
    check(
        principal.identity == "ci",
        f"identity attribute must carry the stable identity, got {principal.identity!r}",
    )
    check(
        principal.name == "ci",
        f"name property must return the stable identity, got {principal.name!r}",
    )
    check(
        principal.credential_id == "fp-abc123",
        f"credential_id must be populated, got {principal.credential_id!r}",
    )
    check(
        principal.authenticated is True,
        f"authenticated flag must be populated, got {principal.authenticated!r}",
    )
    check(
        len(principal.permissions) == 2
        and "traffic:use" in principal.permissions
        and "model:code-fast" in principal.permissions,
        f"permissions set must carry the configured grants, got "
        f"{sorted(principal.permissions)!r}",
    )
    check(
        principal.quotas.max_concurrent_requests == 2,
        f"quotas must be populated (max_concurrent_requests), got "
        f"{principal.quotas.max_concurrent_requests!r}",
    )
    check(
        principal.quotas.max_requests_per_minute == 5,
        f"quotas must be populated (max_requests_per_minute), got "
        f"{principal.quotas.max_requests_per_minute!r}",
    )
    check(
        principal.audit.credential_id == "fp-abc123"
        and principal.audit.identity_mode == "authenticated"
        and principal.audit.authenticated is True,
        f"audit metadata must be populated, got {principal.audit!r}",
    )

    try:
        PrincipalQuota.from_mapping({"max_requests_per_minute": -1})
        raised = None
    except ValueError:
        raised = True
    check(
        raised is not None,
        "PrincipalQuota.from_mapping must reject a negative value with ValueError",
    )

    check(
        PrincipalQuota().unlimited() is True,
        "PrincipalQuota.unlimited() must be True for the zero/default quota",
    )
    check(
        PrincipalQuota(max_daily_spend_usd=0.0).unlimited() is True,
        "PrincipalQuota.unlimited() must be True when every key is zero",
    )
    check(
        PrincipalQuota(max_requests_per_minute=3).unlimited() is False,
        "PrincipalQuota.unlimited() must be False when a limit is set",
    )

    try:
        principal.identity = "spoofed"
        mutated = False
    except dataclasses.FrozenInstanceError:
        mutated = True
    check(
        mutated,
        "setting an attribute on a Principal must raise FrozenInstanceError "
        "(the identity must not be mutable after construction)",
    )
    check(
        principal.identity == "ci",
        "a failed mutation must leave the identity unchanged",
    )

    credential = ClientCredential("ci", CLIENT_SECRET)
    resolver = PrincipalResolver(
        permissions_by_client={"ci": ("traffic:use", "model:code-fast")},
        quotas_by_client={"ci": {"max_requests_per_minute": 5}},
    )
    fingerprint = credential_fingerprint(credential.secret)
    first = resolver.resolve_authenticated(credential.name, fingerprint)
    second = resolver.resolve_authenticated(credential.name, fingerprint)
    check(
        first.authenticated is True,
        "resolve_authenticated must yield authenticated=True for a configured "
        "credential",
    )
    check(
        first.identity == "ci",
        f"resolve_authenticated must yield the expected identity 'ci', got "
        f"{first.identity!r}",
    )
    check(
        first.identity_mode == "authenticated",
        f"identity_mode must be 'authenticated', got {first.identity_mode!r}",
    )
    check(
        first == second,
        "two principals resolved for the same identity must compare equal",
    )
    check(
        hash(first) == hash(second),
        "two principals resolved for the same identity must hash equal",
    )
    check(
        hash(first) == hash(first),
        "a principal's hash must be stable across calls",
    )
    check(
        "model:code-fast" in first.permissions,
        "the resolved principal must carry the credential's own permissions",
    )
    check(
        first.quotas.max_requests_per_minute == 5,
        "the resolved principal must carry the credential's own quotas",
    )
    check(
        first.credential_id == fingerprint,
        f"the resolved principal must carry the credential fingerprint as "
        f"credential_id, got {first.credential_id!r}",
    )


if __name__ == "__main__":
    run_check("principal", scenario)
