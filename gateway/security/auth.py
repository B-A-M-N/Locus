"""Principal resolution, authorization decisions and rate limiting.

Why this module exists: the gateway needs one place that turns a client
label into a `Principal` (with configured permissions, quotas and a shared
audit entry) and one place that answers "is this principal allowed to do
this?".  Exceptions carry HTTP status and machine-readable codes so the
HTTP layer can map them without string matching.

`PrincipalResolver` is deliberately permissive about unknown clients: an
unconfigured identity gets the default permission/quota profile.  Locking
down every identity is an operator decision (configure explicit grants), not
a code decision.

The rate limiter guards its sliding-window bookkeeping with a
`threading.Lock` because the gateway serves concurrent requests and the
window dict is shared mutable state.
"""

from __future__ import annotations

import time
from collections import OrderedDict, deque
from threading import Lock
from typing import Any, Callable, Deque, Dict, Mapping, Optional, Tuple

from gateway.security.authorization import (
    PERMISSION_ACCOUNT_PREFIX,
    PERMISSION_ADMIN,
    PERMISSION_CREDENTIALS,
    PERMISSION_DIAGNOSTICS,
    PERMISSION_MODEL_PREFIX,
    PERMISSION_PROVIDER_PREFIX,
    PERMISSION_TRAFFIC,
    PermissionSet,
    parse_permission_tokens,
)
from gateway.security.principal import (
    Principal,
    PrincipalAudit,
    PrincipalQuota,
)
from gateway.security.client_labels import ClientIdentityError

_RATE_WINDOW_SECONDS = 60.0

#: Maximum number of distinct client identities tracked per resolver. In
#: cooperative identity mode the label is caller-supplied, so an unbounded
#: map lets a caller grow the gateway's memory without limit.
MAX_TRACKED_IDENTITIES = 1024


class PrincipalError(Exception):
    """Base error for principal resolution/authorization failures.

    Carrying `status` and `code` lets the HTTP layer map failures to
    responses without parsing exception messages.
    """

    status = 400
    code = "invalid_client_identity"

    def __init__(self, message: str) -> None:
        super().__init__(message)
        self.message = message


class PrincipalResolverUnavailable(PrincipalError):
    """A serving generation was published without its identity owner."""

    status = 503
    code = "principal_resolver_unavailable"

class RouteProviderUnconfigured(PrincipalError):
    """A route environment names a provider that is not configured.

    The configuration layer raises its own ``RouteProviderConfigError``
    (a ``ValueError`` owned by ``gateway.config``, which must not import
    the security package). The security layer translates that into THIS
    error, so the request path's existing ``except PrincipalError``
    handler reports it as a 500 that names the environment and the mapping
    instead of serving the request from the wrong provider's identity.
    """

    status = 500
    code = "gateway_configuration_error"



class AuthenticationFailed(PrincipalError):
    status = 401
    code = "gateway_authentication_required"


class MalformedAuthenticationHeaders(PrincipalError):
    status = 400
    code = "invalid_authentication_headers"


class ClientKeyStoreUnavailable(PrincipalError):
    status = 503
    code = "client_api_key_store_unavailable"

    def __init__(self) -> None:
        super().__init__("Locus application key verification is unavailable")


class AuthenticationThrottled(AuthenticationFailed):
    """Too many failed authentications from one identity in a short window.

    Subclasses `AuthenticationFailed` so existing `except
    AuthenticationFailed` handlers keep working; the 429 status and distinct
    code let the HTTP layer report throttling instead of a plain 401.
    """

    status = 429
    code = "gateway_authentication_throttled"


#: Failed-authentication throttle: at most this many failures per identity
#: inside the sliding window before further attempts are refused. Small on
#: purpose: the gateway binds loopback, so the threat model is a local
#: process guessing client credentials, not a distributed botnet.
AUTH_FAILURE_LIMIT = 5

#: Sliding window (seconds) for failed-authentication counting. Failures
#: older than this decay away, so a throttle can never lock an identity out
#: forever.
AUTH_FAILURE_WINDOW_SECONDS = 60.0

#: Hard bound on distinct identities tracked for failed authentication. The
#: presented identity is caller-controlled, so this map must not grow with
#: attacker-chosen labels; the least-recently-seen identity is evicted.
MAX_TRACKED_AUTH_FAILURES = 1024


class AuthorizationDenied(PrincipalError):
    status = 403
    code = "gateway_forbidden"


class QuotaExceeded(PrincipalError):
    status = 429
    code = "gateway_client_quota_exceeded"


class PrincipalResolver:
    """Builds `Principal` objects and enforces permission/quota policy."""

    def __init__(
        self,
        permissions_by_client: Optional[Mapping[str, Tuple[str, ...]]] = None,
        quotas_by_client: Optional[Mapping[str, Mapping[str, Any]]] = None,
        default_permissions: Optional[Tuple[str, ...]] = None,
        default_quotas: Optional[Mapping[str, Any]] = None,
        now: Optional[Callable[[], float]] = None,
    ) -> None:
        self._now: Callable[[], float] = now if now is not None else time.monotonic
        self._default_permissions: PermissionSet = (
            parse_permission_tokens(default_permissions)
            if default_permissions is not None
            else PermissionSet((PERMISSION_TRAFFIC,))
        )
        self._default_quotas: PrincipalQuota = (
            PrincipalQuota.from_mapping(default_quotas)
            if default_quotas is not None
            else PrincipalQuota()
        )
        self._permission_sets: Dict[str, PermissionSet] = {
            client: parse_permission_tokens(tokens)
            for client, tokens in (permissions_by_client or {}).items()
        }
        self._quotas: Dict[str, PrincipalQuota] = {
            client: PrincipalQuota.from_mapping(raw)
            for client, raw in (quotas_by_client or {}).items()
        }
        self._audit: OrderedDict[str, PrincipalAudit] = OrderedDict()
        self._rate_windows: OrderedDict[str, Deque[float]] = OrderedDict()
        self._auth_failures: OrderedDict[str, Deque[float]] = OrderedDict()
        self._rate_lock = Lock()

    # -- resolution ----------------------------------------------------

    def resolve_authenticated(self, identity: str, credential_id: str) -> Principal:
        """Resolve a credential-verified identity to its Principal.

        Uses the client's configured permissions/quotas, falling back to the
        defaults, and registers the request in the shared audit entry and
        rate window.
        """
        permissions = self._permission_sets.get(identity, self._default_permissions)
        quotas = self._quotas.get(identity, self._default_quotas)
        audit = self._touch(identity, credential_id=credential_id)
        audit.identity_mode = "authenticated"
        audit.authenticated = True
        return Principal(
            identity=identity,
            credential_id=credential_id,
            identity_mode="authenticated",
            authenticated=True,
            permissions=permissions,
            quotas=quotas,
            audit=audit,
        )

    def resolve_cooperative(
        self, identity: str, source: str = "cooperative_label"
    ) -> Principal:
        """Resolve a self-declared (unauthenticated) cooperative label.

        A cooperative label has no per-client grant: it always receives the
        default permissions/quotas and `authenticated=False`.
        """
        audit = self._touch(identity, source=source)
        audit.identity_mode = "cooperative"
        audit.authenticated = False
        audit.credential_id = ""
        return Principal(
            identity=identity,
            credential_id="",
            identity_mode="cooperative",
            authenticated=False,
            permissions=self._default_permissions,
            quotas=self._default_quotas,
            audit=audit,
        )

    def _touch(self, identity: str, **extra: Any) -> PrincipalAudit:
        """Create-or-update the shared audit entry and register the request.

        Both identity-keyed maps are LRU-bounded at `MAX_TRACKED_IDENTITIES`
        (matching `MAX_TRACKED_CLIENTS` in `gateway/admission.py`): in
        cooperative identity mode the label is caller-controlled, so the maps
        must not grow with attacker-chosen labels. Recency is refreshed by
        pop-and-reinsert (the house pattern), and eviction removes the
        identity from BOTH maps so a stale rate window cannot outlive its
        audit entry. Eviction prefers identities whose window is entirely
        stale — such a window would enforce nothing anyway — and, like
        `_bounded_model_rate_state` in `gateway/admission.py`, does nothing
        (never raises) when every tracked identity is protected.
        """
        now = self._now()
        with self._rate_lock:
            audit = self._audit.pop(identity, None)
            if audit is None:
                audit = PrincipalAudit(first_seen=now, **extra)
            audit.last_seen = now
            audit.request_count += 1
            for key, value in extra.items():
                setattr(audit, key, value)
            self._audit[identity] = audit
            # Re-insert to refresh recency so the SAME audit object and the
            # SAME window keep accumulating for a live identity.
            window = self._rate_windows.pop(identity, None)
            if window is None:
                window = deque()
            window.append(now)
            self._rate_windows[identity] = window
            if len(self._audit) > MAX_TRACKED_IDENTITIES:
                self._evict_coldest_identity(now)
        return audit

    def _evict_coldest_identity(self, now: float) -> None:
        """Evict the least-recently-used identity from BOTH state maps.

        Invariant: `_audit` and `_rate_windows` always hold the same key
        set, so evicting one entry removes both halves. An identity is
        PINNED only when evicting it would silently hand back an enforced
        rate budget: a live window (timestamps inside the 60-second rate
        window) belonging to an operator-configured quota. Cooperative
        labels get the default quota — unlimited in the shipped
        configuration — so their windows enforce nothing and are always
        evictable; that is what keeps a caller-chosen label flood bounded.
        Preference among evictable candidates: first one whose window is
        entirely stale (it would enforce nothing anyway), then the plain
        LRU head. If every tracked identity is pinned — possible only with
        operator-configured credentials, whose count is bounded by
        configuration — stop without evicting and never raise, exactly like
        `gateway/admission.py` does when every model is protected.
        """
        for candidate in list(self._audit):
            if self._eviction_protected(candidate, now):
                continue
            self._audit.pop(candidate, None)
            self._rate_windows.pop(candidate, None)
            return
        # Every identity is pinned: a legitimate steady state (bounded by
        # the operator's credential configuration). Keep correct rate-limit
        # state over the cap rather than discarding protected state.

    def _eviction_protected(self, identity: str, now: float) -> bool:
        """Whether evicting ``identity`` would drop an enforced rate budget."""
        window = self._rate_windows.get(identity)
        if window is None or not window:
            return False
        if window[-1] <= now - _RATE_WINDOW_SECONDS:
            return False  # entirely stale: it would enforce nothing anyway
        quota = self._quotas.get(identity)
        return quota is not None and quota.max_requests_per_minute > 0

    # -- failed-authentication throttling ----------------------------------

    def check_auth_throttle(self, identity: str) -> None:
        """Raise `AuthenticationThrottled` when `identity` is throttled.

        Refuses authentication past `AUTH_FAILURE_LIMIT` failures inside
        `AUTH_FAILURE_WINDOW_SECONDS`. Failures decay with time, so a
        throttle expires on its own and never locks an identity out
        forever. Unknown identities (or fully decayed ones) pass.
        """
        now = self._now()
        with self._rate_lock:
            failures = self._auth_failures.get(identity)
            if not failures:
                return
            cutoff = now - AUTH_FAILURE_WINDOW_SECONDS
            while failures and failures[0] <= cutoff:
                failures.popleft()
            if not failures:
                self._auth_failures.pop(identity, None)
                return
            if len(failures) >= AUTH_FAILURE_LIMIT:
                raise AuthenticationThrottled(
                    f"too many failed authentications for {identity!r}; "
                    "retry after the throttle window expires"
                )

    def record_auth_failure(self, identity: str) -> None:
        """Record one failed authentication for `identity`.

        Prunes decayed failures first so the per-identity window reflects
        only the live window. The map is hard-bounded at
        `MAX_TRACKED_AUTH_FAILURES`: when a new identity would exceed it,
        the least-recently-seen identity is evicted (oldest first), so
        caller-controlled labels cannot grow gateway memory without limit.
        """
        now = self._now()
        with self._rate_lock:
            failures = self._auth_failures.pop(identity, None)
            if failures is None:
                failures = deque()
            else:
                cutoff = now - AUTH_FAILURE_WINDOW_SECONDS
                while failures and failures[0] <= cutoff:
                    failures.popleft()
            failures.append(now)
            self._auth_failures[identity] = failures
            while len(self._auth_failures) > MAX_TRACKED_AUTH_FAILURES:
                self._auth_failures.popitem(last=False)

    def reset_auth_failures(self, identity: str) -> None:
        """Clear the failure count after a successful authentication.

        A success proves possession of the credential, so past failures
        must not keep counting toward a throttle.
        """
        with self._rate_lock:
            self._auth_failures.pop(identity, None)

    # -- policy --------------------------------------------------------

    def authorize(
        self,
        principal: Principal,
        *,
        provider_id: str = "",
        account_id: str = "",
        model_alias: str = "",
    ) -> None:
        """Raise `AuthorizationDenied` unless the principal may use traffic.

        A grant list describes RESTRICTIONS: a scope family with NO grants is
        unrestricted, not denied.  Each family (provider/account/model) is
        enforced only when the principal holds at least one grant in that
        family; without any such grant the family is skipped entirely — so a
        client granted only `traffic:use` may use every provider.  When a
        family IS enforced, a non-empty value that is not allowed denies.
        Empty values are skipped: an empty identifier is a caller bug, never
        a grant and never a denial.
        """
        if not principal.permissions.has(PERMISSION_TRAFFIC):
            raise AuthorizationDenied("traffic access is not permitted for this client")
        values = {
            "provider": (PERMISSION_PROVIDER_PREFIX, provider_id,
                         principal.permissions.allows_provider),
            "account": (PERMISSION_ACCOUNT_PREFIX, account_id,
                        principal.permissions.allows_account),
            "model": (PERMISSION_MODEL_PREFIX, model_alias,
                      principal.permissions.allows_model),
        }
        for scope_name, (prefix, value, allows) in values.items():
            if not any(token.startswith(prefix) for token in principal.permissions):
                continue  # no grant in this family: unrestricted
            if not value:
                continue
            if not allows(value):
                raise AuthorizationDenied(
                    f"{scope_name} '{value}' is not permitted for this client"
                )

    def check_rate_limit(self, principal: Principal) -> None:
        """Raise `QuotaExceeded` when the per-minute limit is exhausted.

        Only enforced when `max_requests_per_minute > 0`.  Uses a 60-second
        sliding window of request timestamps per identity; the bookkeeping is
        guarded by a lock for the gateway's threading model.

        Because `resolve_*` registers the current request in the window
        before this check runs, the limit permits exactly N requests per
        window: we raise only when the window size would EXCEED the limit.
        """
        limit = principal.quotas.max_requests_per_minute
        if limit <= 0:
            return
        now = self._now()
        with self._rate_lock:
            window = self._rate_windows.setdefault(principal.identity, deque())
            cutoff = now - _RATE_WINDOW_SECONDS
            while window and window[0] <= cutoff:
                window.popleft()
            # NOTE: do NOT append here. `resolve_*`/`_touch` already
            # registered the current request's timestamp; appending again
            # would double-count every request (effective limit ~half).
            if len(window) > limit:
                raise QuotaExceeded(
                    f"rate limit exceeded: at most {limit} requests per minute "
                    f"for this client"
                )
