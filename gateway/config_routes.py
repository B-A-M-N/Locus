"""Environment route topology, scoped settings, and path resolution."""
from __future__ import annotations

import math
import os
import re
from dataclasses import dataclass
from typing import Any, Dict, TYPE_CHECKING
from urllib.parse import urlsplit

from gateway.routing import endpoint_id_from_url
if TYPE_CHECKING:
    from gateway.config import GatewayConfig
from gateway.environment import gateway_env

@dataclass(frozen=True)
class RouteContext:
    """Immutable result of resolving a request's environment.

    Resolved exactly once at request entry, before any forwarding or retry
    work, so no retry, failover, or streaming handler can reinterpret the
    destination or substitute another environment.

    ``forwarded_path`` is the upstream path with the local environment prefix
    removed, so the same model ID is valid in either environment and the
    environment is chosen only by the local path prefix.
    """

    environment: str
    upstream_root: str
    forwarded_path: str

    def __post_init__(self) -> None:
        # Derive the credential-free endpoint identity here so logs and
        # circuits never see a credential-bearing URL.
        object.__setattr__(self, "endpoint", endpoint_id_from_url(self.upstream_root))

    endpoint: str = ""


#: Local path prefix that selects the primary environment. Requests under this
#: prefix keep exactly their previous target and authentication behaviour.
PRIMARY_PREFIX = "/v1"
#: Local path prefix for the Anthropic-compatible surface of the primary
#: environment, preserved so existing clients are unaffected.
PRIMARY_ANTHROPIC_PREFIX = "/anthropic/v1"


#: Name pattern for a secondary environment route.
ROUTE_NAME_PATTERN = r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}"


def environment_namespace(name: str) -> str:
    """Canonical environment-variable namespace of an environment name.

    This is the exact normalization used by environment-scoped settings,
    credential identities (``env:FI_GW_<NAME>_API_KEY``) and route enable
    flags: upper-cased with hyphens replaced by underscores. Two distinct
    route names that normalize identically would share a credential and
    control namespace.
    """
    return (name or "").upper().replace("-", "_")


def validate_environment_namespaces(names) -> None:
    """Reject distinct environment names that collapse onto one namespace.

    Covers the primary, every secondary environment, and any name used to key
    environment-bound settings, so limits, route flags, and credential
    identities can never be silently shared. Existing route names are never
    renamed or merged; the colliding pair is reported instead.
    """
    owners: Dict[str, str] = {}
    for name in names:
        namespace = environment_namespace(name)
        owner = owners.setdefault(namespace, name)
        if owner != name:
            raise ValueError(
                f"environment names {owner!r} and {name!r} collide on the "
                f"credential/control namespace {namespace!r} "
                f"(FI_GW_{namespace}_API_KEY); rename one route"
            )


def parse_upstream_spec(spec: str) -> Dict[str, str]:
    """Parse ``name=url,name=url`` into an ordered environment table, fail-closed.

    Audit requirement: malformed routes must fail validation rather than being
    silently ignored. A route entry that is malformed in any way raises
    ``ValueError`` naming the offending entry:

    - a nonblank chunk without ``=`` (no separator),
    - a blank route name,
    - a name not matching ``[A-Za-z0-9][A-Za-z0-9._-]{0,63}``,
    - a blank URL after trimming,
    - a URL that is not a credential-free HTTP(S) URL with a hostname,
    - a duplicate route name (the first value no longer silently wins).

    An explicitly empty or blank spec (or blank chunks, e.g. a trailing
    comma) still yields an empty/partial table without raising, so a
    deployment with no secondary environments behaves exactly as before.
    """
    routes: Dict[str, str] = {}
    seen_names: set = set()
    for chunk in (spec or "").split(","):
        chunk = chunk.strip()
        if not chunk:
            continue
        name, separator, url = chunk.partition("=")
        name = name.strip()
        url = url.strip().rstrip("/")
        if not separator:
            raise ValueError(
                f"LOCUS_UPSTREAMS entry {chunk!r} must be 'name=url'"
            )
        if not name:
            raise ValueError("LOCUS_UPSTREAMS entry has a blank route name")
        if not re.fullmatch(ROUTE_NAME_PATTERN, name):
            raise ValueError(
                f"LOCUS_UPSTREAMS route name {name!r} is invalid "
                f"(must match {ROUTE_NAME_PATTERN})"
            )
        if not url:
            raise ValueError(f"LOCUS_UPSTREAMS route {name!r} has a blank URL")
        if name in seen_names:
            raise ValueError(f"duplicate LOCUS_UPSTREAMS route name {name!r}")
        seen_names.add(name)
        try:
            endpoint_id_from_url(url)
        except ValueError as error:
            raise ValueError(
                f"LOCUS_UPSTREAMS route {name!r} has an invalid URL: {error}"
            ) from None
        routes[name] = url
    return routes


#: Provider-name pattern for an environment->provider binding. Same shape as
#: the upstream-spec route-name check: a conservative identifier, so a value
#: here can never smuggle whitespace or shell/URL syntax into adapter binding.
PROVIDER_NAME_PATTERN = r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}"


def parse_environment_providers(spec: str) -> Dict[str, str]:
    """Parse ``name=provider,name=provider`` into an ordered binding table.

    Mirrors :func:`parse_upstream_spec`: malformed configuration must FAIL
    VALIDATION, never be silently dropped. A malformed entry raises
    ``ValueError`` naming the offending entry:

    - a nonblank chunk without ``=`` (no separator),
    - a blank environment name or blank provider value,
    - a name or provider not matching ``PROVIDER_NAME_PATTERN``,
    - a duplicate environment name (the first value no longer silently wins).

    An explicitly empty or blank spec (or blank chunks, e.g. a trailing
    comma) still yields an empty/partial table without raising, so a
    deployment with no provider rebinding behaves exactly as before. The
    returned mapping preserves insertion order. The provider NAME is resolved
    against the provider registry later, at adapter-binding time, where an
    unknown name raises loudly; this module deliberately does not import the
    provider package (layering: config must not depend on providers).
    """
    bindings: Dict[str, str] = {}
    seen_names: set = set()
    for chunk in (spec or "").split(","):
        chunk = chunk.strip()
        if not chunk:
            continue
        name, separator, provider = chunk.partition("=")
        name = name.strip()
        provider = provider.strip()
        if not separator:
            raise ValueError(
                f"LOCUS_ENVIRONMENT_PROVIDERS entry {chunk!r} must be 'name=provider'"
            )
        if not name:
            raise ValueError(
                "LOCUS_ENVIRONMENT_PROVIDERS entry has a blank environment name"
            )
        if not re.fullmatch(ROUTE_NAME_PATTERN, name):
            raise ValueError(
                f"LOCUS_ENVIRONMENT_PROVIDERS environment name {name!r} is invalid "
                f"(must match {ROUTE_NAME_PATTERN})"
            )
        if not provider:
            raise ValueError(
                f"LOCUS_ENVIRONMENT_PROVIDERS environment {name!r} has a blank provider"
            )
        if not re.fullmatch(PROVIDER_NAME_PATTERN, provider):
            raise ValueError(
                f"LOCUS_ENVIRONMENT_PROVIDERS provider name {provider!r} is invalid "
                f"(must match {PROVIDER_NAME_PATTERN})"
            )
        if name in seen_names:
            raise ValueError(
                f"duplicate LOCUS_ENVIRONMENT_PROVIDERS environment name {name!r}"
            )
        seen_names.add(name)
        bindings[name] = provider
    return bindings


def provider_for_environment(config: GatewayConfig, environment: str) -> str:
    """The provider identity that owns one route environment.

    An explicit environment_providers mapping wins; otherwise the
    environment belongs to the gateway's primary provider
    (config.provider_id), which is the pre-existing behaviour.
    """
    if config.environment_providers:
        from gateway.providers.registry import resolve_name

        return resolve_name(config.environment_providers[environment])
    return config.provider_id


def resolve_environments(config: GatewayConfig) -> Dict[str, str]:
    """Environment table: the primary environment plus every configured extra.

    The primary environment is always present under ``provider_id``, so a
    single-upstream deployment is unchanged. A secondary name colliding with
    ``provider_id`` is skipped so one env edit cannot silently redirect the
    primary environment.
    """
    envs: Dict[str, str] = {config.provider_id: config.upstream}
    for name, upstream in (config.upstreams or {}).items():
        if name == config.provider_id:
            continue
        envs[name] = upstream
    return envs


#: Per-environment limit overrides map ``LOCUS_<NAME>_<SUFFIX>``
#: variable to the GatewayConfig field it overrides. Environments otherwise share
#: one GatewayConfig object (see the controller loop in ``main``), so a slower
#: upstream gets exactly the same slots as a fast one -- two endpoints with one
#: scheduler policy. These overrides give an environment its own policy without a
#: second config object or a second process.
ENVIRONMENT_SETTING_SUFFIXES: Dict[str, str] = {
    "MAX_CONCURRENT": "max_concurrent_global",
    "MAX_PER_CLIENT": "max_concurrent_per_client",
    "MAX_PER_MODEL": "max_concurrent_per_model",
    "MODEL_CEILING": "model_max_concurrent",
    "MAX_QUEUE_WAIT": "max_queue_wait_seconds",
    "DEGRADED_MAX": "degraded_max_concurrent",
    "COOLDOWN_MAX_CONCURRENT": "cooldown_max_concurrent",
    "COOLDOWN_MAX_SECONDS": "cooldown_max_seconds",
    "LATENCY_RATIO": "latency_contraction_ratio",
    "LATENCY_HOLD": "latency_contraction_hold_seconds",
    "DEGRADE_MIN_MODELS": "environment_degradation_min_models",
    "MAX_QUEUED_PER_CLIENT": "max_queued_per_client",
    "MAX_CLIENT_HISTORY": "max_client_history",
    "CLIENT_IDENTITY_MODE": "client_identity_mode",
}


class EnvironmentOverrideError(ValueError):
    """A malformed scoped value rejected before config publication."""

    def __init__(self, environment: str, variable: str,
                 field_name: str, expected_type: str) -> None:
        self.environment = environment
        self.variable = variable
        self.field_name = field_name
        self.expected_type = expected_type
        super().__init__(
            f"{variable} for environment {environment!r} must be a "
            f"{expected_type} (setting {field_name})"
        )


def environment_overrides(name: str, config: GatewayConfig) -> Dict[str, Any]:
    """Overrides for one environment, read from ``LOCUS_<NAME>_<SETTING>``.

    ``<NAME>`` is the environment name uppercased with hyphens replaced by
    underscores (environment names may contain hyphens, env var names cannot).
    A variable that is unset or empty is ignored, so an environment with no
    settings inherits the shared config unchanged. The type is taken from the
    existing field value. Malformed numeric values raise
    :class:`EnvironmentOverrideError`; silently falling back to a broader
    inherited limit is unsafe.
    """
    prefix = f"LOCUS_{name.upper().replace('-', '_')}_"
    overrides: Dict[str, Any] = {}
    for suffix, field_name in ENVIRONMENT_SETTING_SUFFIXES.items():
        raw = gateway_env(prefix + suffix)
        if raw is None or raw == "":
            continue
        current = getattr(config, field_name)
        if isinstance(current, bool):
            continue
        variable = prefix + suffix
        if isinstance(current, int):
            try:
                value: Any = int(raw)
            except ValueError:
                raise EnvironmentOverrideError(
                    name, variable, field_name, "integer") from None
        elif isinstance(current, float):
            try:
                value = float(raw)
            except ValueError:
                raise EnvironmentOverrideError(
                    name, variable, field_name, "finite number") from None
            if not math.isfinite(value):
                raise EnvironmentOverrideError(
                    name, variable, field_name, "finite number")
        else:
            value = raw
        overrides[field_name] = value
    return overrides


def _validate_environment_config(config: GatewayConfig, environment: str) -> None:
    """Validate one environment's effective configuration before it is installed.

    ``environment_overrides`` applies ``dataclasses.replace`` AFTER the base
    config has been validated, so an override that parses but is out of range --
    a negative queue allowance, a zero ceiling -- would otherwise be installed
    silently and surface only as surprising runtime behaviour. Every rejection
    names the environment and the field.
    """
    checks = (
        ("max_concurrent_global", lambda v: v >= 1),
        ("max_concurrent_per_model", lambda v: v >= 0),
        ("model_max_concurrent", lambda v: v >= 0),
        ("degraded_max_concurrent", lambda v: v >= 0),
        ("cooldown_max_concurrent", lambda v: v >= 0),
        ("max_queue_size", lambda v: v >= 1),
        ("max_queued_per_client", lambda v: v >= 1),
        ("max_client_history", lambda v: v >= 1),
        ("client_identity_mode", lambda v: v in {"cooperative", "authenticated"}),
        ("max_queue_wait_seconds", lambda v: v > 0),
        ("latency_contraction_ratio", lambda v: v > 0),
        ("latency_contraction_hold_seconds", lambda v: v >= 0),
    )
    for field, allowed in checks:
        value = getattr(config, field)
        if not allowed(value):
            raise ValueError(
                f"environment={environment} {field}={value!r} is outside the allowed range"
            )
    # Cross-field: an environment switched to authenticated identity must have a
    # credential set to verify against. The base config is validated separately
    # in validate_gateway_config(), but an environment-level CLIENT_IDENTITY_MODE
    # override can flip a single environment to authenticated even when the base
    # is cooperative with no credentials -- which would otherwise reject every
    # request at runtime with no credential ever accepted.
    # A Locus-issued application key is an equally valid credential source: the
    # base validation already accepts the client-key store INSTEAD of
    # LOCUS_CLIENT_CREDENTIALS, so requiring only the static credential list
    # here would refuse to start a key-store-only deployment.
    if (
        config.client_identity_mode == "authenticated"
        and not config.client_credentials
        and not config.client_key_store_path
    ):
        raise ValueError(
            f"environment={environment} client_identity_mode='authenticated' "
            "requires LOCUS_CLIENT_CREDENTIALS or LOCUS_CLIENT_KEY_STORE"
        )


class RouteProviderConfigError(ValueError):
    """A route environment names a provider that is not configured.

    Raised when the per-environment provider binding table omits an
    environment that a request selected. This is a GATEWAY configuration
    defect, not a client error.

    It lives here (not in ``gateway.security``) because ``gateway.config``
    must not import ``gateway.security`` -- that dependency direction is
    fixed. The security layer's ``PrincipalError`` subclass of the same
    name is what the HTTP layer catches; the two are related by intent,
    not by inheritance, precisely so this module stays independent.
    """

    status = 500
    code = "gateway_configuration_error"


class RouteResolutionError(ValueError):
    """Raised when the requested environment is unknown or not configured."""

    def __init__(self, environment: str, reason: str = "unknown environment"):
        self.environment = environment
        self.reason = reason
        super().__init__(f"{reason}: {environment!r}")


def resolve_route(path: str, config: GatewayConfig) -> RouteContext:
    """Resolve the environment for one local request path.

    Selection is by explicit local path prefix only. A path naming an
    environment that is not configured raises RouteResolutionError so the
    request fails locally; it is never forwarded to another environment. A
    path with no environment prefix belongs to the primary environment and is
    forwarded unchanged, preserving existing production clients exactly.
    """
    # Match on the pathname, but carry the original query text through as an
    # opaque suffix. Parsing and rebuilding a query changes valid request
    # targets (duplicate keys, blank values, escapes, ordering, and bare '?').
    request_target = path or ""
    pathname, separator, raw_query = request_target.partition("?")
    query_suffix = f"?{raw_query}" if separator else ""
    environments = resolve_environments(config)

    # Environment prefixes are only recognised when followed by /v1, so a
    # configured environment can never shadow the primary /v1 or /anthropic
    # surfaces by matching a longer unrelated path.
    for name in config.upstreams or {}:
        if name == config.provider_id:
            continue
        if pathname == f"/{name}/api/alpha/decisions":
            return RouteContext(
                environment=name,
                upstream_root=environments[name],
                forwarded_path="/api/alpha/decisions" + query_suffix,
            )
        for prefix in (f"/{name}/v1", f"/{name}/v1beta",
                       f"/{name}/anthropic/v1"):
            if pathname == prefix or pathname.startswith(prefix + "/"):
                forwarded = pathname[len(f"/{name}"):] or "/"
                return RouteContext(
                    environment=name,
                    upstream_root=environments[name],
                    forwarded_path=(forwarded or "/") + query_suffix,
                )

    if pathname in (PRIMARY_PREFIX, PRIMARY_ANTHROPIC_PREFIX) or pathname.startswith(
        PRIMARY_PREFIX + "/"
    ) or pathname.startswith(PRIMARY_ANTHROPIC_PREFIX + "/") \
            or pathname.startswith("/anthropic/") or pathname == "/v1beta" \
            or pathname.startswith("/v1beta/"):
        return RouteContext(
            environment=config.provider_id,
            upstream_root=config.upstream,
            forwarded_path=request_target,
        )

    # An explicit but unrecognised environment prefix fails locally rather than
    # falling back to the primary environment: silently serving a staging
    # request from production (or vice versa) is a cross-environment leak.
    candidate = pathname.strip("/").split("/", 1)[0]
    if (candidate and candidate not in environments
            and not pathname.startswith(("/__locus_gateway", "/__fi_gateway"))):
        if len(candidate) <= 64 and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]*", candidate):
            known = sorted(environments)
            raise RouteResolutionError(
                candidate,
                f"unknown environment {candidate!r} (configured: {', '.join(known)})",
            )

    return RouteContext(
        environment=config.provider_id,
        upstream_root=config.upstream,
        forwarded_path=request_target,
    )


# ---------------------------------------------------------------------------
# Hot reload: validated candidate snapshots installed atomically (Phase 5b)
# ---------------------------------------------------------------------------

