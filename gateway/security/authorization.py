"""Permission tokens and scope-aware authorization primitives.

Why this module exists: the gateway historically conflated "which HTTP
connection is this" with "what is this caller allowed to do".  A
`PermissionSet` is the immutable, hashable answer to the second question.
Permission tokens are plain strings so configuration files stay readable,
but scope-aware lookups (`provider:`, `account:`, `model:`) are explicit:
a bare wildcard `*` grants everything, while a scoped wildcard such as
`provider:*` grants every provider but nothing else.  An EMPTY scope value
is never authorized by any wildcard, because an empty provider/account/model
identifier is a caller bug, not a grant.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Iterable, Tuple

__all__ = [
    "KNOWN_PERMISSIONS",
    "KNOWN_PERMISSION_SCOPES",
    "PERMISSION_ACCOUNT_PREFIX",
    "PERMISSION_ADMIN",
    "PERMISSION_ALL",
    "PERMISSION_CREDENTIALS",
    "PERMISSION_DIAGNOSTICS",
    "PERMISSION_MODEL_PREFIX",
    "PERMISSION_PROVIDER_PREFIX",
    "PERMISSION_TRAFFIC",
    "EffectiveAccessDecision",
    "EffectiveAccessPolicy",
    "PermissionSet",
    "allows_account_scope",
    "allows_model_scope",
    "allows_provider_scope",
    "authorize_scope",
    "decide_effective_access",
    "is_known_permission",
    "parse_permission_tokens",
    "scope_family_present",
]

PERMISSION_ALL = "*"
PERMISSION_TRAFFIC = "traffic:use"
PERMISSION_DIAGNOSTICS = "diagnostics:read"
PERMISSION_CREDENTIALS = "credentials:manage"
PERMISSION_ADMIN = "admin:reload"

PERMISSION_PROVIDER_PREFIX = "provider:"
PERMISSION_ACCOUNT_PREFIX = "account:"
PERMISSION_MODEL_PREFIX = "model:"

KNOWN_PERMISSIONS = frozenset({
    PERMISSION_ALL,
    PERMISSION_TRAFFIC,
    PERMISSION_DIAGNOSTICS,
    PERMISSION_CREDENTIALS,
    PERMISSION_ADMIN,
})

KNOWN_PERMISSION_SCOPES = (
    PERMISSION_PROVIDER_PREFIX,
    PERMISSION_ACCOUNT_PREFIX,
    PERMISSION_MODEL_PREFIX,
)


class PermissionSet(frozenset):
    """An immutable set of permission tokens with scope-aware lookups.

    Subclassing `frozenset` keeps instances hashable and immutable, so a
    `Principal` carrying one stays hashable too.
    """

    def has(self, permission: str) -> bool:
        """True when the exact permission, or the universal wildcard, is held."""
        return permission in self or PERMISSION_ALL in self

    def scoped(self, prefix: str, value: str) -> bool:
        """True when a specific or wildcard grant covers `prefix + value`.

        An empty `value` never matches: a wildcard scope authorizes every
        non-empty identifier, but must not authorize a missing one.
        """
        if not value:
            return False
        return (
            prefix + value in self
            or prefix + "*" in self
            or PERMISSION_ALL in self
        )

    def allows_provider(self, provider_id: str) -> bool:
        return self.scoped(PERMISSION_PROVIDER_PREFIX, provider_id)

    def allows_account(self, account_id: str) -> bool:
        return self.scoped(PERMISSION_ACCOUNT_PREFIX, account_id)

    def allows_model(self, model_alias: str) -> bool:
        return self.scoped(PERMISSION_MODEL_PREFIX, model_alias)

    def as_sorted_tuple(self) -> Tuple[str, ...]:
        """Deterministic ordering for logs, audit lines and error messages."""
        return tuple(sorted(self))


@dataclass(frozen=True)
class EffectiveAccessDecision:
    """One auditable result for the effective destination access check."""

    allowed: bool
    provider: str
    account: str
    model: str
    principal_allowed: bool
    key_allowed: bool
    reason: str = ""


@dataclass(frozen=True)
class EffectiveAccessPolicy:
    """Request-pinned intersection of principal grants and an application key.

    Empty principal grant families retain compatibility semantics for ordinary
    credentials. Application keys are separately deny-by-default: their
    current grants are revalidated at authentication and an absent scope family
    never grants access. Empty key restrictions inherit the principal's grants;
    non-empty key restrictions narrow them further.
    """

    principal_permissions: "PermissionSet"
    key_providers: Tuple[str, ...] = ()
    key_accounts: Tuple[str, ...] = ()
    # Key-issued route environments are checked against the bound route
    # environment as a distinct identity from the upstream account ID.
    key_environments: Tuple[str, ...] = ()
    key_models: Tuple[str, ...] = ()
    application_key: bool = False
    requested_models: Tuple[str, ...] = ()
    # Route-environment aliases are accepted as provider names only when the
    # pinned configuration binds that environment to the candidate provider.
    provider_environment_aliases: Tuple[Tuple[str, str], ...] = ()


def decide_effective_access(
    permissions: Any,
    *,
    provider: str = "",
    account: str = "",
    environment: str = "",
    model: str = "",
    provider_aliases: Iterable[str] = (),
    account_aliases: Iterable[str] = (),
    model_aliases: Iterable[str] = (),
    check_provider: bool = True,
    check_account: bool = True,
    check_environment: bool = True,
    check_model: bool = True,
) -> EffectiveAccessDecision:
    """Intersect principal, key, and concrete destination policy once."""
    policy = (permissions if isinstance(permissions, EffectiveAccessPolicy)
              else EffectiveAccessPolicy(
                  principal_permissions=permissions or PermissionSet()))
    grants = policy.principal_permissions
    bound_environment_aliases = tuple(
        environment for environment, bound_provider
        in policy.provider_environment_aliases
        if provider and bound_provider == provider
    )
    providers = tuple(value for value in (
        provider, *provider_aliases, *bound_environment_aliases) if value)
    accounts = tuple(value for value in (account, *account_aliases) if value)
    environments = (environment,) if environment else ()
    models = tuple(value for value in (
        model, *model_aliases, *policy.requested_models) if value)

    def principal_family(prefix: str, candidates: Tuple[str, ...]) -> bool:
        if not scope_family_present(grants, prefix):
            return not policy.application_key
        return any(grants.scoped(prefix, value) for value in candidates)

    principal_allowed = (
        (not check_provider or principal_family(
            PERMISSION_PROVIDER_PREFIX, providers))
        and (not check_account or principal_family(
            PERMISSION_ACCOUNT_PREFIX, accounts))
        and (not check_model or principal_family(
            PERMISSION_MODEL_PREFIX, models))
    )

    def key_family(restriction: Tuple[str, ...], candidates: Tuple[str, ...]) -> bool:
        return not restriction or any(candidate in restriction for candidate in candidates)

    key_allowed = (
        (not check_provider or key_family(policy.key_providers, providers))
        and (not check_account or key_family(policy.key_accounts, accounts))
        and (not check_environment or not policy.key_environments
             or any(candidate in policy.key_environments
                    for candidate in environments))
        and (not check_model or key_family(policy.key_models, models))
    )
    allowed = principal_allowed and key_allowed
    return EffectiveAccessDecision(
        allowed=allowed,
        provider=provider,
        account=account,
        model=model,
        principal_allowed=principal_allowed,
        key_allowed=key_allowed,
        reason="" if allowed else (
            "principal_grants" if not principal_allowed else "key_restrictions"),
    )


def parse_permission_tokens(raw: Any) -> PermissionSet:
    """Parse operator-supplied permission configuration into a PermissionSet.

    Accepts a single comma/whitespace separated string or an iterable of
    strings; tokens are stripped, empties dropped and duplicates collapsed.
    Anything else is a configuration error and raises TypeError.
    """
    tokens: Iterable[str]
    if isinstance(raw, str):
        tokens = raw.replace(",", " ").split()
    elif isinstance(raw, Iterable):
        expanded: list[str] = []
        for item in raw:
            if not isinstance(item, str):
                raise TypeError(
                    f"permission tokens must be strings, got {type(item).__name__}"
                )
            expanded.extend(item.replace(",", " ").split())
        tokens = expanded
    else:
        raise TypeError(
            f"permissions must be a string or iterable of strings, "
            f"got {type(raw).__name__}"
        )
    return PermissionSet(token.strip() for token in tokens if token.strip())


def is_known_permission(token: str) -> bool:
    """True when `token` is a built-in permission or a well-formed scoped grant."""
    if token in KNOWN_PERMISSIONS:
        return True
    for prefix in KNOWN_PERMISSION_SCOPES:
        if token.startswith(prefix) and len(token) > len(prefix):
            return True
    return False


# ---------------------------------------------------------------------------
# The ONE shared scope policy
# ---------------------------------------------------------------------------
#
# The gateway's authorization semantics are: a scope family with NO grants is
# UNRESTRICTED, and a family IS enforced only when the principal holds at
# least one grant in it. A grant list describes RESTRICTIONS, not an allowlist
# of everything that must be listed. This is the policy the live request path
# already applies in ``GatewayHandler._authorize_destination`` and
# ``_authorize_model``.
#
# It used to live ONLY in the request path, so the model router implemented a
# DIFFERENT rule: it required provider, account AND model to match
# simultaneously. That disagreement rejected otherwise-valid principals -- a
# client granted ``traffic:use,model:allowed-model`` was refused by the router
# for lacking a provider or account token it was never required to hold.
#
# The policy now lives HERE, in the leaf authorization module, so the request
# path and the router consume the SAME implementation.


def scope_family_present(permissions: "PermissionSet", prefix: str) -> bool:
    """True when the principal holds at least one grant in this scope family.

    An absent family means UNRESTRICTED for that family; a present family is
    enforced.
    """
    return any(token.startswith(prefix) for token in permissions)


def allows_provider_scope(permissions: "PermissionSet", *candidates: str) -> bool:
    """Whether the provider family permits this destination.

    Unrestricted when the principal holds no ``provider:`` grant at all.
    Otherwise the destination is permitted when ANY candidate identifier
    matches: the provider names the upstream service implementation, while
    the selected environment names the deployment of it, and an operator may
    think of either as "the provider".
    """
    if not scope_family_present(permissions, PERMISSION_PROVIDER_PREFIX):
        return True
    return any(permissions.allows_provider(candidate) for candidate in candidates if candidate)


def allows_account_scope(permissions: "PermissionSet", *candidates: str) -> bool:
    """Whether the account family permits this destination.

    Unrestricted when the principal holds no ``account:`` grant at all.
    """
    if not scope_family_present(permissions, PERMISSION_ACCOUNT_PREFIX):
        return True
    return any(permissions.allows_account(candidate) for candidate in candidates if candidate)


def allows_model_scope(permissions: "PermissionSet", *candidates: str) -> bool:
    """Whether the model family permits this model.

    Unrestricted when the principal holds no ``model:`` grant at all.
    """
    if not scope_family_present(permissions, PERMISSION_MODEL_PREFIX):
        return True
    return any(permissions.allows_model(candidate) for candidate in candidates if candidate)


def authorize_scope(
    permissions: "PermissionSet",
    *,
    provider: str = "",
    account: str = "",
    environment: str = "",
    model: str = "",
    provider_aliases: Iterable[str] = (),
    account_aliases: Iterable[str] = (),
    model_aliases: Iterable[str] = (),
) -> bool:
    """The ONE scope decision shared by the request path and the model router.

    Each family is decided independently and each family is UNRESTRICTED when
    the principal holds no grant in it. Explicit grants are always enforced:
    a principal that holds a ``provider:`` grant can never reach a provider
    it was not granted, and the same holds for the account and model
    families.

    ``*_aliases`` are additional spellings of the same identity that an
    operator may have granted (for example the environment name as an
    alternative provider spelling, or the raw model id as an alternative to
    the canonical one). They can only ever WIDEN the accepted spellings of an
    identity the principal was already granted; they never bypass a family
    that the principal restricted.
    """
    if isinstance(permissions, EffectiveAccessPolicy):
        return decide_effective_access(
            permissions,
            provider=provider,
            account=account,
            environment=environment,
            model=model,
            provider_aliases=provider_aliases,
            account_aliases=account_aliases,
            model_aliases=model_aliases,
        ).allowed

    provider_candidates = [provider, *provider_aliases]
    account_candidates = [account, *account_aliases]
    model_candidates = [model, *model_aliases]
    return (
        allows_provider_scope(permissions, *provider_candidates)
        and allows_account_scope(permissions, *account_candidates)
        and allows_model_scope(permissions, *model_candidates)
    )
