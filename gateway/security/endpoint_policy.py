"""Typed endpoint policy for provider dispatch (Vector parity).

This module defines the three independent policy axes that determine how
an endpoint is handled. It replaces the single CredentialPolicy enum
that conflated metadata vs inference semantics.

All enums are frozen values suitable for immutable RequestPlan storage.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
import re
from typing import Final, Protocol
from urllib.parse import unquote


class DispatchPolicy(Enum):
    """Where the request is executed."""
    LOCAL = "local"        # Answered by gateway (health, status, control)
    UPSTREAM = "upstream"  # Forwarded to provider


class CredentialPolicy(Enum):
    """Whether a provider credential is attached to the upstream request."""
    NONE = "none"        # Never attach provider credential
    PROVIDER = "provider"  # Attach managed provider credential


class AccountingPolicy(Enum):
    """How the request is accounted for billing/usage."""
    NON_BILLABLE = "non_billable"  # No generation permit, no cost
    GENERATION = "generation"      # Consumes generation permit, metered


@dataclass(frozen=True)
class EndpointPolicy:
    """Complete endpoint policy, resolved once per request.

    Carried on the immutable RequestPlan so provider dispatch consumes
    a single typed object instead of reconstructing from strings.
    """
    dispatch: DispatchPolicy
    credential: CredentialPolicy
    accounting: AccountingPolicy
    requires_model: bool
    allows_query: bool = False


class ResolvedRoute(Protocol):
    """The router's already validated destination and normalized path."""

    environment: str
    forwarded_path: str


class UnsupportedEndpointMethod(ValueError):
    """A registered endpoint path was requested with an unsupported method."""

    def __init__(self, message: str, allowed_methods: set[str]):
        super().__init__(message)
        self.allowed_methods = tuple(sorted(allowed_methods))


_GEMINI_ENDPOINT_PATH = re.compile(
    r"^/v1beta/models/([A-Za-z0-9][A-Za-z0-9._~%:/-]{0,255}):"
    r"(generateContent|streamGenerateContent)$")


def gemini_endpoint_from_path(raw_path: str) -> tuple[str, str] | None:
    """Return the validated ``(model, method)`` from a Gemini endpoint path."""
    pathname = str(raw_path or "").split("?", 1)[0]
    match = _GEMINI_ENDPOINT_PATH.fullmatch(pathname)
    if match is None:
        return None
    try:
        model = unquote(match.group(1), errors="strict")
    except (UnicodeDecodeError, ValueError):
        return None
    if (not model or len(model) > 256
            or re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._:/-]{0,255}", model) is None):
        return None
    return model, match.group(2)


# Pre-computed policies for common endpoints.
# DispatchPolicy.LOCAL endpoints are handled before _proxy() and never
# reach the endpoint registry. They are documented here for completeness.
_LOCAL_ONLY_POLICIES: Final = {
    "/__locus_gateway_health",
    "/__locus_gateway_liveness",
    "/__locus_gateway_readiness",
    "/__locus_gateway_status",
    "/__locus_gateway_capacity",
    "/__locus_gateway_credentials",
    "/__locus_gateway_opencode_go_usage",
    "/__locus_gateway_client_keys",
    "/__locus_gateway_batches",
}

# Provider-facing endpoint policies. Only canonical forwarded paths appear
# here; route/environment prefixes belong to the router and are removed
# before policy resolution.
_ENDPOINT_POLICIES: Final[dict[tuple[str, str], EndpointPolicy]] = {
    ("POST", "/v1/chat/completions"): EndpointPolicy(
        DispatchPolicy.UPSTREAM, CredentialPolicy.PROVIDER,
        AccountingPolicy.GENERATION, requires_model=True),
    ("POST", "/v1/responses"): EndpointPolicy(
        DispatchPolicy.UPSTREAM, CredentialPolicy.PROVIDER,
        AccountingPolicy.GENERATION, requires_model=True),
    ("POST", "/v1/messages"): EndpointPolicy(
        DispatchPolicy.UPSTREAM, CredentialPolicy.PROVIDER,
        AccountingPolicy.GENERATION, requires_model=True),
    ("POST", "/anthropic/v1/messages"): EndpointPolicy(
        DispatchPolicy.UPSTREAM, CredentialPolicy.PROVIDER,
        AccountingPolicy.GENERATION, requires_model=True),
    ("POST", "/api/alpha/decisions"): EndpointPolicy(
        DispatchPolicy.UPSTREAM, CredentialPolicy.PROVIDER,
        AccountingPolicy.GENERATION, requires_model=True),
    ("GET", "/v1/models"): EndpointPolicy(
        DispatchPolicy.UPSTREAM, CredentialPolicy.PROVIDER,
        AccountingPolicy.NON_BILLABLE, requires_model=False),
    ("GET", "/anthropic/v1/models"): EndpointPolicy(
        DispatchPolicy.UPSTREAM, CredentialPolicy.PROVIDER,
        AccountingPolicy.NON_BILLABLE, requires_model=False),
    # Submission creates a local durable job. Individual gateway-managed
    # attempts and native provider submissions acquire admission and budget
    # through their existing executors after registration.
    ("POST", "/v1/batches"): EndpointPolicy(
        DispatchPolicy.LOCAL, CredentialPolicy.NONE,
        AccountingPolicy.NON_BILLABLE, requires_model=False),
}


def is_local_only(path: str) -> bool:
    """Check if path is handled entirely by gateway (never reaches provider)."""
    return path in _LOCAL_ONLY_POLICIES


def resolve_endpoint_policy(method: str, route: ResolvedRoute, *,
                            provider: str = "") -> EndpointPolicy | None:
    """Resolve policy from the router's validated environment, provider, and path.

    The router has already rejected unknown environments and removed the
    environment prefix from ``forwarded_path``. This function owns canonical
    endpoint policy only; it does not parse or duplicate route names.
    """
    environment = str(getattr(route, "environment", "") or "")
    provider = str(provider or getattr(route, "provider", "") or "")
    base_path = str(getattr(route, "forwarded_path", "") or "").split("?", 1)[0]
    if not environment or not base_path:
        return None
    method = str(method or "").upper()

    # Local-only endpoints are handled before provider dispatch.
    if is_local_only(base_path):
        return None

    key = (method, base_path)
    policy = _ENDPOINT_POLICIES.get(key)
    if policy is not None:
        return policy

    # OpenCode Console owns the current Go/Zen embeddings path. Other provider
    # adapters keep their previous unmapped-endpoint behavior until they own
    # equivalent request and usage semantics.
    if base_path == "/v1/embeddings":
        if provider not in {"opencode_zen", "opencode_go"}:
            return None
        if method != "POST":
            raise UnsupportedEndpointMethod(
                "method %s is not supported for embeddings" % method,
                {"POST"})
        return EndpointPolicy(
            DispatchPolicy.UPSTREAM, CredentialPolicy.PROVIDER,
            AccountingPolicy.GENERATION, requires_model=True)

    if base_path in {"/v1/systemone", "/v1/decisions"}:
        if provider not in {"opencode_zen", "opencode_go"}:
            return None
        if method != "POST":
            raise UnsupportedEndpointMethod(
                "method %s is not supported for OpenCode decisions" % method,
                {"POST"})
        return EndpointPolicy(
            DispatchPolicy.UPSTREAM, CredentialPolicy.PROVIDER,
            AccountingPolicy.GENERATION, requires_model=True)

    if (gemini_endpoint_from_path(base_path) is not None
            and provider in {"opencode_zen", "opencode_go"}):
        if method != "POST":
            raise UnsupportedEndpointMethod(
                "method %s is not supported for Gemini generation" % method,
                {"POST"})
        return EndpointPolicy(
            DispatchPolicy.UPSTREAM, CredentialPolicy.PROVIDER,
            AccountingPolicy.GENERATION, requires_model=True)

    # Only the client batch detail and cancel operations are implemented.
    dynamic_local = False
    allowed_methods: set[str] = set()
    if base_path.startswith("/v1/batches/"):
        parts = base_path.split("/")
        if len(parts) == 4 and parts[3]:
            dynamic_local = True
            allowed_methods = {"GET"}
        elif (len(parts) == 5 and parts[3]
              and parts[4] == "cancel"):
            dynamic_local = True
            allowed_methods = {"POST"}
    if dynamic_local:
        if method not in allowed_methods:
            raise UnsupportedEndpointMethod(
                "method %s is not supported for this batch endpoint" % method,
                allowed_methods)
        return EndpointPolicy(
            DispatchPolicy.LOCAL, CredentialPolicy.NONE,
            AccountingPolicy.NON_BILLABLE, requires_model=False)

    if base_path in {path for _registered_method, path in _ENDPOINT_POLICIES}:
        allowed_methods = {
            registered_method for registered_method, path
            in _ENDPOINT_POLICIES if path == base_path
        }
        raise UnsupportedEndpointMethod(
            "method %s is not supported for endpoint %s" % (method, base_path),
            allowed_methods)
    return None
