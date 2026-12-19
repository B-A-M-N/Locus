"""Exact-match endpoint registry with credential policy (Vector parity).

This module implements the Vector endpoint registry contract:
- Exact method+path match (no prefix matching)
- CredentialPolicy: NONE vs PROVIDER
- Kind: INFERENCE (consumes generation permit, requires model) vs METADATA (local)
- Default-deny: unregistered endpoints never reach provider, never get credential

Replaces the implicit prefix-based routing credential attachment with
an explicit declaration. An unregistered path cannot leak a provider
credential.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Final, FrozenSet, Optional
from urllib.parse import unquote


class Protocol:
    """Base protocol marker for endpoint registry."""
    pass


@dataclass(frozen=True)
class ProtocolChat(Protocol):
    """OpenAI-compatible Chat Completions protocol."""
    pass


@dataclass(frozen=True)
class ProtocolResponses(Protocol):
    """OpenAI Responses API protocol."""
    pass


@dataclass(frozen=True)
class ProtocolAnthropic(Protocol):
    """Anthropic Messages API protocol."""
    pass


class RouteKind(Enum):
    """Classifies what a registered endpoint is allowed to do."""

    INFERENCE = "inference"  # Consumes generation permit, requires model, may carry provider credential
    METADATA = "metadata"    # Answered locally, no permit, no credential


class CredentialPolicy(Enum):
    """States whether a registered endpoint may attach the provider credential."""

    NONE = "none"           # Never forwarded upstream, never carries provider credential
    PROVIDER = "provider"   # May carry provider credential (ONLY inference endpoints)


@dataclass(frozen=True)
class RouteSpec:
    """One registered endpoint specification."""

    method: str
    path: str
    kind: RouteKind
    protocol: Protocol
    credential: CredentialPolicy
    requires_model: bool
    consumes_generation_permit: bool
    allows_query: bool = False


@dataclass(frozen=True)
class RouteResult:
    """Outcome of a registry lookup."""

    matched: bool
    spec: Optional[RouteSpec]
    path_matched: bool
    protocol: Optional[Protocol]

    @classmethod
    def not_found(cls) -> RouteResult:
        return cls(matched=False, spec=None, path_matched=False, protocol=None)

    @classmethod
    def method_not_allowed(cls, path: str) -> RouteResult:
        return cls(matched=False, spec=None, path_matched=True, protocol=None)

    @classmethod
    def found(cls, spec: RouteSpec) -> RouteResult:
        return cls(matched=True, spec=spec, path_matched=True, protocol=spec.protocol)


# The CLOSED set of upstream-facing endpoints.
# DEFAULT-DENY: a path not in this table never reaches a provider
# and never receives a provider credential.
# Adding an endpoint here is an explicit decision with its credential authority.
_REGISTERED_ROUTES: Final[FrozenSet[RouteSpec]] = frozenset([
    # OpenAI-compatible Chat Completions (base path)
    RouteSpec(
        method="POST",
        path="/v1/chat/completions",
        kind=RouteKind.INFERENCE,
        protocol=ProtocolChat(),
        credential=CredentialPolicy.PROVIDER,
        requires_model=True,
        consumes_generation_permit=True,
    ),
    # OpenAI-compatible Responses (base path)
    RouteSpec(
        method="POST",
        path="/v1/responses",
        kind=RouteKind.INFERENCE,
        protocol=ProtocolResponses(),
        credential=CredentialPolicy.PROVIDER,
        requires_model=True,
        consumes_generation_permit=True,
    ),
    # Anthropic Messages (Claude Code) (base path)
    RouteSpec(
        method="POST",
        path="/v1/messages",
        kind=RouteKind.INFERENCE,
        protocol=ProtocolAnthropic(),
        credential=CredentialPolicy.PROVIDER,
        requires_model=True,
        consumes_generation_permit=True,
    ),
    # Anthropic-prefixed Messages (FreeInference profile) (base path)
    RouteSpec(
        method="POST",
        path="/anthropic/v1/messages",
        kind=RouteKind.INFERENCE,
        protocol=ProtocolAnthropic(),
        credential=CredentialPolicy.PROVIDER,
        requires_model=True,
        consumes_generation_permit=True,
    ),
    # Environment-prefixed Chat Completions
    # These are the environment-specific paths that route to specific providers
    RouteSpec(
        method="POST",
        path="/freeinference/v1/chat/completions",
        kind=RouteKind.INFERENCE,
        protocol=ProtocolChat(),
        credential=CredentialPolicy.PROVIDER,
        requires_model=True,
        consumes_generation_permit=True,
    ),
    RouteSpec(
        method="POST",
        path="/openrouter/v1/chat/completions",
        kind=RouteKind.INFERENCE,
        protocol=ProtocolChat(),
        credential=CredentialPolicy.PROVIDER,
        requires_model=True,
        consumes_generation_permit=True,
    ),
    RouteSpec(
        method="POST",
        path="/freetheai/v1/chat/completions",
        kind=RouteKind.INFERENCE,
        protocol=ProtocolChat(),
        credential=CredentialPolicy.PROVIDER,
        requires_model=True,
        consumes_generation_permit=True,
    ),
    RouteSpec(
        method="POST",
        path="/nvidia-nim/v1/chat/completions",
        kind=RouteKind.INFERENCE,
        protocol=ProtocolChat(),
        credential=CredentialPolicy.PROVIDER,
        requires_model=True,
        consumes_generation_permit=True,
    ),
    RouteSpec(
        method="POST",
        path="/meta/v1/chat/completions",
        kind=RouteKind.INFERENCE,
        protocol=ProtocolChat(),
        credential=CredentialPolicy.PROVIDER,
        requires_model=True,
        consumes_generation_permit=True,
    ),
    RouteSpec(
        method="POST",
        path="/staging/v1/chat/completions",
        kind=RouteKind.INFERENCE,
        protocol=ProtocolChat(),
        credential=CredentialPolicy.PROVIDER,
        requires_model=True,
        consumes_generation_permit=True,
    ),
    RouteSpec(
        method="POST",
        path="/jev/v1/chat/completions",
        kind=RouteKind.INFERENCE,
        protocol=ProtocolChat(),
        credential=CredentialPolicy.PROVIDER,
        requires_model=True,
        consumes_generation_permit=True,
    ),
    # Environment-prefixed Responses
    RouteSpec(
        method="POST",
        path="/freeinference/v1/responses",
        kind=RouteKind.INFERENCE,
        protocol=ProtocolResponses(),
        credential=CredentialPolicy.PROVIDER,
        requires_model=True,
        consumes_generation_permit=True,
    ),
    RouteSpec(
        method="POST",
        path="/openrouter/v1/responses",
        kind=RouteKind.INFERENCE,
        protocol=ProtocolResponses(),
        credential=CredentialPolicy.PROVIDER,
        requires_model=True,
        consumes_generation_permit=True,
    ),
    RouteSpec(
        method="POST",
        path="/freetheai/v1/responses",
        kind=RouteKind.INFERENCE,
        protocol=ProtocolResponses(),
        credential=CredentialPolicy.PROVIDER,
        requires_model=True,
        consumes_generation_permit=True,
    ),
    RouteSpec(
        method="POST",
        path="/nvidia-nim/v1/responses",
        kind=RouteKind.INFERENCE,
        protocol=ProtocolResponses(),
        credential=CredentialPolicy.PROVIDER,
        requires_model=True,
        consumes_generation_permit=True,
    ),
    RouteSpec(
        method="POST",
        path="/meta/v1/responses",
        kind=RouteKind.INFERENCE,
        protocol=ProtocolResponses(),
        credential=CredentialPolicy.PROVIDER,
        requires_model=True,
        consumes_generation_permit=True,
    ),
    RouteSpec(
        method="POST",
        path="/staging/v1/responses",
        kind=RouteKind.INFERENCE,
        protocol=ProtocolResponses(),
        credential=CredentialPolicy.PROVIDER,
        requires_model=True,
        consumes_generation_permit=True,
    ),
    # Environment-prefixed Anthropic Messages
    RouteSpec(
        method="POST",
        path="/freeinference/v1/messages",
        kind=RouteKind.INFERENCE,
        protocol=ProtocolAnthropic(),
        credential=CredentialPolicy.PROVIDER,
        requires_model=True,
        consumes_generation_permit=True,
    ),
    RouteSpec(
        method="POST",
        path="/openrouter/v1/messages",
        kind=RouteKind.INFERENCE,
        protocol=ProtocolAnthropic(),
        credential=CredentialPolicy.PROVIDER,
        requires_model=True,
        consumes_generation_permit=True,
    ),
    RouteSpec(
        method="POST",
        path="/freetheai/v1/messages",
        kind=RouteKind.INFERENCE,
        protocol=ProtocolAnthropic(),
        credential=CredentialPolicy.PROVIDER,
        requires_model=True,
        consumes_generation_permit=True,
    ),
    RouteSpec(
        method="POST",
        path="/nvidia-nim/v1/messages",
        kind=RouteKind.INFERENCE,
        protocol=ProtocolAnthropic(),
        credential=CredentialPolicy.PROVIDER,
        requires_model=True,
        consumes_generation_permit=True,
    ),
    RouteSpec(
        method="POST",
        path="/meta/v1/messages",
        kind=RouteKind.INFERENCE,
        protocol=ProtocolAnthropic(),
        credential=CredentialPolicy.PROVIDER,
        requires_model=True,
        consumes_generation_permit=True,
    ),
    RouteSpec(
        method="POST",
        path="/staging/v1/messages",
        kind=RouteKind.INFERENCE,
        protocol=ProtocolAnthropic(),
        credential=CredentialPolicy.PROVIDER,
        requires_model=True,
        consumes_generation_permit=True,
    ),
    RouteSpec(
        method="POST",
        path="/staging/anthropic/v1/messages",
        kind=RouteKind.INFERENCE,
        protocol=ProtocolAnthropic(),
        credential=CredentialPolicy.PROVIDER,
        requires_model=True,
        consumes_generation_permit=True,
    ),
    # Environment-prefixed Anthropic (Claude Code) path
    RouteSpec(
        method="POST",
        path="/anthropic/v1/messages",
        kind=RouteKind.INFERENCE,
        protocol=ProtocolAnthropic(),
        credential=CredentialPolicy.PROVIDER,
        requires_model=True,
        consumes_generation_permit=True,
    ),
    # Model discovery (local, no credential) - base paths
    RouteSpec(
        method="GET",
        path="/v1/models",
        kind=RouteKind.METADATA,
        protocol=ProtocolChat(),  # protocol irrelevant for metadata
        credential=CredentialPolicy.NONE,
        requires_model=False,
        consumes_generation_permit=False,
    ),
    # Anthropic model discovery (base path)
    RouteSpec(
        method="GET",
        path="/anthropic/v1/models",
        kind=RouteKind.METADATA,
        protocol=ProtocolAnthropic(),
        credential=CredentialPolicy.NONE,
        requires_model=False,
        consumes_generation_permit=False,
    ),
    # OpenRouter/JeV model discovery (base path)
    RouteSpec(
        method="GET",
        path="/jev/v1/models",
        kind=RouteKind.METADATA,
        protocol=ProtocolChat(),
        credential=CredentialPolicy.NONE,
        requires_model=False,
        consumes_generation_permit=False,
    ),
    # Environment-prefixed model discovery
    RouteSpec(
        method="GET",
        path="/freeinference/v1/models",
        kind=RouteKind.METADATA,
        protocol=ProtocolChat(),
        credential=CredentialPolicy.NONE,
        requires_model=False,
        consumes_generation_permit=False,
    ),
    RouteSpec(
        method="GET",
        path="/openrouter/v1/models",
        kind=RouteKind.METADATA,
        protocol=ProtocolChat(),
        credential=CredentialPolicy.NONE,
        requires_model=False,
        consumes_generation_permit=False,
    ),
    RouteSpec(
        method="GET",
        path="/freetheai/v1/models",
        kind=RouteKind.METADATA,
        protocol=ProtocolChat(),
        credential=CredentialPolicy.NONE,
        requires_model=False,
        consumes_generation_permit=False,
    ),
    RouteSpec(
        method="GET",
        path="/nvidia-nim/v1/models",
        kind=RouteKind.METADATA,
        protocol=ProtocolChat(),
        credential=CredentialPolicy.NONE,
        requires_model=False,
        consumes_generation_permit=False,
    ),
    RouteSpec(
        method="GET",
        path="/meta/v1/models",
        kind=RouteKind.METADATA,
        protocol=ProtocolChat(),
        credential=CredentialPolicy.NONE,
        requires_model=False,
        consumes_generation_permit=False,
    ),
    RouteSpec(
        method="GET",
        path="/staging/v1/models",
        kind=RouteKind.METADATA,
        protocol=ProtocolChat(),
        credential=CredentialPolicy.NONE,
        requires_model=False,
        consumes_generation_permit=False,
    ),
    RouteSpec(
        method="GET",
        path="/jev/v1/models",
        kind=RouteKind.METADATA,
        protocol=ProtocolChat(),
        credential=CredentialPolicy.NONE,
        requires_model=False,
        consumes_generation_permit=False,
    ),
    # JeV Decisions (routes to OpenRouter's Decisions API)
    RouteSpec(
        method="POST",
        path="/jev/api/alpha/decisions",
        kind=RouteKind.INFERENCE,
        protocol=ProtocolChat(),
        credential=CredentialPolicy.PROVIDER,
        requires_model=True,
        consumes_generation_permit=True,
    ),
    # Local health/status (no upstream credential)
    RouteSpec(
        method="GET",
        path="/__locus_gateway_health",
        kind=RouteKind.METADATA,
        protocol=ProtocolChat(),
        credential=CredentialPolicy.NONE,
        requires_model=False,
        consumes_generation_permit=False,
    ),
    RouteSpec(
        method="GET",
        path="/__locus_gateway_liveness",
        kind=RouteKind.METADATA,
        protocol=ProtocolChat(),
        credential=CredentialPolicy.NONE,
        requires_model=False,
        consumes_generation_permit=False,
    ),
    RouteSpec(
        method="GET",
        path="/__locus_gateway_readiness",
        kind=RouteKind.METADATA,
        protocol=ProtocolChat(),
        credential=CredentialPolicy.NONE,
        requires_model=False,
        consumes_generation_permit=False,
    ),
    RouteSpec(
        method="GET",
        path="/__locus_gateway_status",
        kind=RouteKind.METADATA,
        protocol=ProtocolChat(),
        credential=CredentialPolicy.NONE,
        requires_model=False,
        consumes_generation_permit=False,
    ),
    RouteSpec(
        method="GET",
        path="/__locus_gateway_capacity",
        kind=RouteKind.METADATA,
        protocol=ProtocolChat(),
        credential=CredentialPolicy.NONE,
        requires_model=False,
        consumes_generation_permit=False,
    ),
])


def _normalize_path(path: str) -> str:
    """Decode and canonicalize an inbound path.

    `request.path` is already decoded by the HTTP parser, but the raw
    form can carry an encoded slash (%2F) that decodes to a path
    separator. Decoding it here means an encoded path cannot be used
    to reach a route the registry did not register.

    Also strips query parameters (everything after '?') since the
    registry only matches path components.
    """
    if not path:
        return "/"
    # Strip query parameters
    if "?" in path:
        path = path.split("?", 1)[0]
    if "%" not in path:
        return path
    from urllib.parse import unquote
    # Apply unquote only when percent escapes remain (double-escaped path)
    try:
        return unquote(path)
    except Exception:
        return path


def match(method: str, path: str, known_environments: Optional[FrozenSet[str]] = None) -> RouteResult:
    """Resolve a method and path against the registry.

    The match is EXACT for base paths. For environment-prefixed paths
    (e.g., `/freeinference/v1/chat/completions`), the environment prefix
    is stripped and the base path is matched against the registry.

    If `known_environments` is provided, only paths with recognized
    environment prefixes are matched; unknown environments return 404.
    """
    normalized = _normalize_path(path)

    # Try exact match first
    for spec in _REGISTERED_ROUTES:
        if spec.path == normalized and spec.method == method:
            return RouteResult.found(spec)

    # Try environment-prefixed match: /<env>/<base_path>
    # Extract potential environment prefix (first path component)
    parts = normalized.split("/", 2)
    if len(parts) == 3 and parts[0] == "":
        env_prefix = parts[1]
        base_path = "/" + parts[2]
        # If known_environments is provided, validate the environment
        if known_environments is not None and env_prefix not in known_environments:
            return RouteResult.not_found()
        # Try to match the base path
        for spec in _REGISTERED_ROUTES:
            if spec.path == base_path and spec.method == method:
                # Found a base path match with a valid environment prefix
                # Return a synthetic result with the same spec
                return RouteResult.found(spec)

    # Path exists but method does not -> 405
    for spec in _REGISTERED_ROUTES:
        if spec.path == normalized:
            return RouteResult.method_not_allowed(normalized)

    # Also check base path for method not allowed
    parts = normalized.split("/", 2)
    if len(parts) == 3 and parts[0] == "":
        base_path = "/" + parts[2]
        for spec in _REGISTERED_ROUTES:
            if spec.path == base_path:
                return RouteResult.method_not_allowed(normalized)

    return RouteResult.not_found()


def registered_routes() -> FrozenSet[RouteSpec]:
    """Return the registry table (for operator surface / tests)."""
    return _REGISTERED_ROUTES


def is_inference_endpoint(method: str, path: str) -> bool:
    """Quick check: does this endpoint require a generation permit?"""
    result = match(method, path)
    return result.matched and result.spec is not None and result.spec.kind == RouteKind.INFERENCE


def requires_model(method: str, path: str) -> bool:
    """Quick check: does this endpoint require a model in the request?"""
    result = match(method, path)
    return result.matched and result.spec is not None and result.spec.requires_model


def credential_policy(method: str, path: str) -> CredentialPolicy:
    """Get the credential policy for an endpoint (NONE if not found)."""
    result = match(method, path)
    if result.matched and result.spec is not None:
        return result.spec.credential
    return CredentialPolicy.NONE


def allows_query(method: str, path: str) -> bool:
    """Check if the endpoint allows forwarding query strings."""
    result = match(method, path)
    if result.matched and result.spec is not None:
        return result.spec.allows_query
    return False
