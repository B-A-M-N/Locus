"""TOML configuration schema, secret references, and candidate loading."""
from __future__ import annotations

import math
import os
from collections.abc import Mapping
from typing import Any, Dict, List

from gateway.routing import endpoint_id_from_url

#: Field names in the structured config file that hold secret REFERENCES.
#: A value here must be a reference (``ref:ENV_NAME``, ``env:ENV_NAME`` or
#: ``file:/path``) -- never a literal secret. A bare value with no scheme is
#: rejected so a pasted literal secret can never be silently stored and
#: later echoed in an error, a log line, or a status output.
SECRET_REFERENCE_SCHEMES = ("ref:", "env:", "file:")


def validate_secret_reference(field_name: str, value: Any) -> str:
    """Validate one secret reference; return the reference string.

    Raises ``ConfigFileError`` when the value is a literal secret (no
    reference scheme) so a literal never enters the configuration object and
    therefore can never be echoed by errors, repr, or status output.
    """
    if not isinstance(value, str) or not value:
        raise ConfigFileError(
            f"config file field {field_name!r} must be a nonempty secret reference "
            f"(one of the schemes: "
            f"{', '.join(s.rstrip(':') for s in SECRET_REFERENCE_SCHEMES)})"
        )
    if not value.startswith(SECRET_REFERENCE_SCHEMES):
        raise ConfigFileError(
            f"config file field {field_name!r} must be a secret REFERENCE "
            f"(ref:NAME, env:NAME or file:/path), not a literal value"
        )
    return value


def resolve_secret_reference(reference: str) -> str:
    """Resolve a secret reference to its value from the environment or a file.

    ``env:NAME`` / ``ref:NAME`` read ``os.environ[NAME]``; ``file:/path`` reads
    the first line of the file, trimmed. An unresolvable reference yields an
    empty secret, which downstream validation rejects. The reference itself
    (not the value) is the only thing ever carried in configuration state.
    """
    if reference.startswith("env:") or reference.startswith("ref:"):
        return os.environ.get(reference.partition(":")[2], "")
    if reference.startswith("file:"):
        try:
            with open(reference.partition(":")[2], "r", encoding="utf-8") as handle:
                return handle.readline().strip()
        except OSError:
            return ""
    raise ConfigFileError(f"unsupported secret reference scheme in {reference!r}")


# Structured config file schema (TOML via stdlib tomllib).
#
# Precedence rule: an explicitly present FILE value OVERRIDES the
# environment for the keys it sets; keys absent from the file fall back to
# the FI_GW_* environment variables and their defaults. A deployment with no
# config file behaves exactly as today (env-only). Secret fields in the file
# hold REFERENCES which are resolved from the environment or files at load
# time.
#
# Schema:
#   [gateway]      optional scalars mapping onto GatewayConfig fields
#                  (key = field name; value coerced to the field type)
#   [[providers]]  name = "...", url = "..."         (name must be unique)
#   [[accounts]]   name = "...", upstream = "..."    (secondary environments;
#                  maps onto ``upstreams``; name must be unique)
#   [[models]]     id = "...", provider = "..."      (provider must reference
#                  a declared provider)
#   [[account_capacity_limits]] provider = "...", account = "...",
#                  max_concurrent_requests = N (operator concurrency ceiling
#                  for that exact provider/account pair)
#   [policies]     policy scalars keyed by GatewayConfig field name
#   [secrets]      name = reference string (ref:/env:/file:); a literal here
#                  is rejected before it can be stored or echoed
#
# Unknown tables and unknown [gateway]/[policies] keys are rejected loudly.

_BOOL_FIELD_NAMES = frozenset({
    "stub_detection_enabled", "stub_phrase_detection_enabled",
    "stub_empty_detection_enabled", "fuse_enabled", "log_enabled",
    "allow_insecure_upstream_auth",
})


def _coerce_config_value(field_name: str, value: Any) -> Any:
    """Coerce one file value to its GatewayConfig field type, fail-closed."""
    try:
        default = getattr(GatewayConfig(), field_name)
    except AttributeError:
        raise ConfigFileError(f"unknown configuration key {field_name!r}") from None
    if field_name in _BOOL_FIELD_NAMES or isinstance(default, bool):
        if not isinstance(value, bool):
            raise ConfigFileError(f"config key {field_name!r} must be a boolean")
        return value
    if isinstance(value, bool):
        raise ConfigFileError(f"config key {field_name!r} must be numeric or a string")
    if isinstance(default, int):
        if not isinstance(value, int):
            raise ConfigFileError(f"config key {field_name!r} must be an integer")
        return value
    if isinstance(default, float):
        if not isinstance(value, (int, float)):
            raise ConfigFileError(f"config key {field_name!r} must be a number")
        return float(value)
    if isinstance(default, tuple):
        if field_name == "trusted_proxy_cidrs" and isinstance(value, str):
            from gateway.security.source_attribution import parse_trusted_proxy_cidrs
            try:
                return parse_trusted_proxy_cidrs(value)
            except ValueError as exc:
                raise ConfigFileError(
                    "config key 'trusted_proxy_cidrs' must contain valid networks"
                ) from exc
        raise ConfigFileError(f"config key {field_name!r} has an unsupported type")
    if isinstance(default, str):
        if not isinstance(value, str):
            raise ConfigFileError(f"config key {field_name!r} must be a string")
        return value
    if field_name == "vector_transport_expected_uid":
        # Optional[int]: None stays unset; bool is never an integer.
        if value is None:
            return None
        if isinstance(value, bool) or not isinstance(value, int):
            raise ConfigFileError(
                f"config key {field_name!r} must be an integer or unset"
            )
        return value
    if field_name == "adaptive_target_profiles":
        if not isinstance(value, Mapping):
            raise ConfigFileError(
                f"config key {field_name!r} must be a table"
            )
        return dict(value)
    if field_name == "latency_contraction_ratio_by_model":
        if not isinstance(value, Mapping):
            raise ConfigFileError(
                f"config key {field_name!r} must be a table of model=ratio"
            )
        coerced: Dict[str, float] = {}
        for model_name, ratio in value.items():
            if not isinstance(model_name, str) or not model_name.strip():
                raise ConfigFileError(
                    f"config key {field_name!r} model names must be "
                    "nonempty strings"
                )
            if isinstance(ratio, bool) or not isinstance(ratio, (int, float)):
                raise ConfigFileError(
                    f"config key {field_name!r} ratio for {model_name!r} "
                    "must be a number"
                )
            coerced[model_name] = float(ratio)
        return coerced
    raise ConfigFileError(f"config key {field_name!r} has an unsupported type")


def _collect_validation_reasons(config: GatewayConfig) -> List[str]:
    """Run every validation check and collect ALL failures.

    Reuses :func:`validate_gateway_config` (no duplicated checks) plus the
    fail-closed route parsing above and the duplicate-credential-ownership
    rule. Returns the list of independent failure messages; a secret value
    is never included in a reason string.
    """
    reasons: List[str] = []
    # Re-validate the parsed route table strictly (defence in depth for
    # candidates built programmatically rather than via parse_upstream_spec).
    try:
        parse_upstream_spec(",".join(
            f"{name}={url}" for name, url in (config.upstreams or {}).items()
        ))
    except ValueError as error:
        reasons.append(str(error))
    # Duplicate credential ownership: a credential secret is owned by
    # exactly one client identity. Two clients sharing one secret would let
    # the second client launder the first client's identity, so the same
    # secret value claimed by two owners is a validation failure.
    seen_secret_owners: Dict[str, str] = {}
    for credential in config.client_credentials or ():
        owner = seen_secret_owners.get(credential.secret)
        if owner is not None:
            reasons.append(
                f"credential secret for client {credential.name!r} is already "
                f"owned by client {owner!r} (duplicate credential ownership)"
            )
        else:
            seen_secret_owners[credential.secret] = credential.name
    # The duplicate credential NAME and the negative quota limit are enforced
    # by validate_gateway_config below (which every startup path also runs),
    # so they are not repeated here.
    try:
        validate_gateway_config(config)
    except ValueError as error:
        reasons.append(str(error))
    return reasons


def build_config_from_file(path: str) -> GatewayConfig:
    """Build a candidate ``GatewayConfig`` from a structured TOML file.

    Precedence: a key present in the file OVERRIDES the environment; keys
    absent from the file fall back to the FI_GW_* environment variables and
    their defaults, so a deployment with no config file behaves exactly as
    today. Secret fields hold references (never literal values).

    Raises ``ConfigFileError`` on an unreadable path, invalid TOML, an
    unknown table or key, a wrong-typed value, or a literal where a secret
    reference is expected.
    """
    if not path:
        raise ConfigFileError("configuration file path must not be empty")
    try:
        import tomllib
    except ModuleNotFoundError:  # pragma: no cover - Python < 3.11
        import tomli as tomllib  # type: ignore
    try:
        with open(path, "rb") as handle:
            document = tomllib.load(handle)
    except OSError as error:
        raise ConfigFileError(
            f"cannot read configuration file {path!r}: {error}"
        ) from None
    except tomllib.TOMLDecodeError as error:
        raise ConfigFileError(
            f"configuration file {path!r} is not valid TOML: {error}"
        ) from None
    if not isinstance(document, dict):
        raise ConfigFileError(
            f"configuration file {path!r} must contain a TOML table"
        )

    known_tables = {"gateway", "policies", "secrets", "providers",
                    "accounts", "models", "routing",
                    "account_capacity_limits"}
    for key in document:
        if key not in known_tables:
            raise ConfigFileError(f"unknown configuration table {key!r}")

    # --- Base values from the file ---
    file_overrides: Dict[str, Any] = {}
    gateway_table = document.get("gateway", {})
    if not isinstance(gateway_table, dict):
        raise ConfigFileError("[gateway] must be a table")
    for key, value in gateway_table.items():
        file_overrides[key] = _coerce_config_value(key, value)

    policies_table = document.get("policies", {})
    if not isinstance(policies_table, dict):
        raise ConfigFileError("[policies] must be a table")
    for key, value in policies_table.items():
        if key in file_overrides:
            raise ConfigFileError(
                f"key {key!r} defined in both [gateway] and [policies]"
            )
        file_overrides[key] = _coerce_config_value(key, value)

    routing_table = document.get("routing", {})
    if not isinstance(routing_table, dict):
        raise ConfigFileError("[routing] must be a table")
    allowed_routing_keys = {
        "preferred_targets", "permitted_fallbacks", "required_features",
        "context_tokens", "max_cost_budget", "direct_model_mode",
        "routing_mode",
    }
    unknown_routing_keys = set(routing_table) - allowed_routing_keys
    if unknown_routing_keys:
        raise ConfigFileError(
            "unknown [routing] keys: " + ", ".join(sorted(unknown_routing_keys)))
    for key in ("preferred_targets", "required_features"):
        value = routing_table.get(key, [])
        if not isinstance(value, list) or any(
                not isinstance(item, str) or not item for item in value):
            raise ConfigFileError(
                f"[routing].{key} must be an array of nonempty strings")
    fallbacks = routing_table.get("permitted_fallbacks", {})
    if not isinstance(fallbacks, dict) or any(
            not isinstance(key, str) or not key or not isinstance(values, list)
            or any(not isinstance(item, str) or not item for item in values)
            for key, values in fallbacks.items()):
        raise ConfigFileError(
            "[routing].permitted_fallbacks must map model ids to arrays of strings")
    context_tokens = routing_table.get("context_tokens")
    if context_tokens is not None and (
            isinstance(context_tokens, bool) or not isinstance(context_tokens, int)
            or context_tokens < 0):
        raise ConfigFileError("[routing].context_tokens must be a nonnegative integer")
    max_cost = routing_table.get("max_cost_budget")
    if max_cost is not None and (
            isinstance(max_cost, bool) or not isinstance(max_cost, (int, float))
            or isinstance(max_cost, float) and not math.isfinite(max_cost)
            or max_cost < 0):
        raise ConfigFileError(
            "[routing].max_cost_budget must be a finite nonnegative number")
    direct_mode = routing_table.get("direct_model_mode", "strict")
    if not isinstance(direct_mode, str) or direct_mode not in {
            "strict", "provider_passthrough"}:
        raise ConfigFileError(
            "[routing].direct_model_mode must be 'strict' or "
            "'provider_passthrough'")
    routing_mode = routing_table.get("routing_mode", "provider_routes")
    if not isinstance(routing_mode, str) or routing_mode not in {
            "provider_routes", "unified"}:
        raise ConfigFileError(
            "[routing].routing_mode must be 'provider_routes' or 'unified'")

    providers = document.get("providers", [])
    accounts = document.get("accounts", [])
    models = document.get("models", [])
    account_capacity_limits = document.get("account_capacity_limits", [])
    if not isinstance(providers, list) or not isinstance(accounts, list) \
            or not isinstance(models, list) \
            or not isinstance(account_capacity_limits, list):
        raise ConfigFileError(
            "[[providers]], [[accounts]], [[models]], and "
            "[[account_capacity_limits]] must be arrays of tables"
        )

    provider_names: set = set()
    for provider in providers:
        if (not isinstance(provider, dict)
                or not isinstance(provider.get("name"), str)
                or not provider["name"].strip()):
            raise ConfigFileError(
                "[[providers]] entries need a nonempty string 'name'"
            )
        if provider["name"] in provider_names:
            raise ConfigFileError(f"duplicate provider name {provider['name']!r}")
        provider_names.add(provider["name"])
        url = provider.get("url", "")
        if not isinstance(url, str) or not url:
            raise ConfigFileError(
                f"provider {provider['name']!r} needs a nonempty string 'url'"
            )
        try:
            endpoint_id_from_url(url)
        except ValueError as error:
            raise ConfigFileError(
                f"provider {provider['name']!r} has an invalid URL: {error}"
            ) from None

    route_names: set = set()
    routes: Dict[str, str] = {}
    for account in accounts:
        if not isinstance(account, dict):
            raise ConfigFileError("[[accounts]] entries must be tables")
        name = account.get("name")
        upstream = account.get("upstream", account.get("url", ""))
        if not isinstance(name, str) or not name.strip():
            raise ConfigFileError(
                "[[accounts]] entries need a nonempty string 'name'"
            )
        if not isinstance(upstream, str) or not upstream.strip():
            raise ConfigFileError(
                f"account {name!r} needs a nonempty string 'upstream'"
            )
        try:
            parsed_routes = parse_upstream_spec(f"{name}={upstream}")
        except ValueError as error:
            raise ConfigFileError(str(error)) from None
        if name in route_names:
            raise ConfigFileError(f"duplicate account name {name!r}")
        route_names.add(name)
        routes.update(parsed_routes)

    model_ids: set = set()
    for model in models:
        if (not isinstance(model, dict)
                or not isinstance(model.get("id"), str)
                or not model["id"].strip()):
            raise ConfigFileError(
                "[[models]] entries need a nonempty string 'id'"
            )
        if model["id"] in model_ids:
            raise ConfigFileError(f"duplicate model id {model['id']!r}")
        model_ids.add(model["id"])
        provider = model.get("provider")
        if provider is not None:
            if not isinstance(provider, str) or not provider.strip():
                raise ConfigFileError(
                    f"model {model['id']!r} 'provider' must be a nonempty string"
                )
            if provider not in provider_names:
                raise ConfigFileError(
                    f"model {model['id']!r} references unknown provider "
                    f"{provider!r}"
                )

    capacity_scopes: set = set()
    for record in account_capacity_limits:
        if (not isinstance(record, dict)
                or set(record) != {
                    "provider", "account", "max_concurrent_requests"}):
            raise ConfigFileError(
                "[[account_capacity_limits]] entries need exactly provider, "
                "account, and max_concurrent_requests")
        provider, account = record["provider"], record["account"]
        limit = record["max_concurrent_requests"]
        if (not isinstance(provider, str) or not provider.strip()
                or not isinstance(account, str) or not account.strip()
                or isinstance(limit, bool) or not isinstance(limit, int)
                or limit <= 0):
            raise ConfigFileError(
                "account capacity limits require nonempty provider/account "
                "and a positive integer max_concurrent_requests")
        identity = (provider, account)
        if identity in capacity_scopes:
            raise ConfigFileError(
                "duplicate provider/account capacity limit")
        capacity_scopes.add(identity)

    for model_id in routing_table.get("preferred_targets", ()):
        if model_id not in model_ids:
            raise ConfigFileError(
                f"[routing].preferred_targets references unknown model {model_id!r}")
    for model_id, targets in fallbacks.items():
        if model_id not in model_ids:
            raise ConfigFileError(
                f"[routing].permitted_fallbacks references unknown model {model_id!r}")
        for target in targets:
            if target not in model_ids:
                raise ConfigFileError(
                    f"fallback for model {model_id!r} references unknown model {target!r}")

    # --- Secrets: references only, never literal values ---
    secrets_table = document.get("secrets", {})
    if not isinstance(secrets_table, dict):
        raise ConfigFileError("[secrets] must be a table")
    for field_name, reference in secrets_table.items():
        validate_secret_reference(f"secrets.{field_name}", reference)
        resolve_secret_reference(reference)  # must resolve to a value

    # --- File is the base, environment overrides it ---
    candidate = GatewayConfig.from_env()
    if "account_capacity_limits" in document:
        candidate.account_capacity_limits = tuple(
            dict(record) for record in account_capacity_limits)
    # Keep the validated declarations as data: provider/model catalog
    # compilation belongs to the composition root (per generation), not
    # to the file parser -- but the parser must not drop them either.
    candidate.declared_providers = tuple(dict(p) for p in providers)
    candidate.declared_accounts = tuple(dict(a) for a in accounts)
    candidate.declared_models = tuple(dict(m) for m in models)
    candidate.routing_policy = {
        key: value for key, value in routing_table.items()
        if key not in {"direct_model_mode", "routing_mode"}
    }
    for key, value in file_overrides.items():
        setattr(candidate, key, value)
    # Explicit routing mode is a validated generation input, not router
    # policy data: it is never inferred from registry population.
    # [routing] is the canonical location and wins over a stray
    # [gateway]/[policies] spelling of the same key.
    candidate.direct_model_mode = direct_mode
    candidate.routing_mode = routing_mode
    # File-declared accounts win over same-name env routes, matching the
    # file-overrides-environment precedence rule.
    candidate.upstreams.update(routes)
    return candidate


_MODEL_SPEC_STR_KEYS = (
    "provider",
    "account",
    "upstream_model_id",
    "environment",
    "upstream_root",
    "forwarded_path",
    "credential_id",
    "equivalent_group",
    "model_family",
)


def declared_model_specs(config: GatewayConfig) -> List[Dict[str, Any]]:
    """Translate preserved ``[[models]]`` declarations into spec data.

    Returns plain dicts keyed by :class:`ModelSpec` field names, ready
    for :class:`ModelRegistry` construction by the composition root.
    Parsing/validation of the declarations lives here with the file
    parser; building executable components does not.

    ``id`` and ``provider`` were validated at load; optional keys keep
    their declared value when they have the right type and fall back to
    an empty default otherwise. A wrong-typed optional key raises
    :class:`ConfigFileError` instead of silently compiling a broken
    spec: the file is the operator's explicit intent, and a misshapen
    entry must fail at startup, never route half-configured.
    """
    specs: List[Dict[str, Any]] = []
    for entry in getattr(config, "declared_models", None) or ():
        if not isinstance(entry, Mapping):
            raise ConfigFileError(
                "declared [[models]] entries must be tables")
        model_id = entry.get("id")
        if not isinstance(model_id, str) or not model_id.strip():
            raise ConfigFileError(
                "declared [[models]] entries need a nonempty 'id'")
        spec: Dict[str, Any] = {"model_id": model_id}
        for key in _MODEL_SPEC_STR_KEYS:
            value = entry.get(key, "")
            if value is None:
                value = ""
            if not isinstance(value, str):
                raise ConfigFileError(
                    f"declared model {model_id!r} key {key!r} "
                    "must be a string")
            spec[key] = value
        if not spec["provider"]:
            spec["provider"] = config.provider_id
        if not spec["upstream_model_id"]:
            spec["upstream_model_id"] = model_id
        aliases = entry.get("aliases", ())
        if isinstance(aliases, str):
            aliases = (aliases,)
        if not isinstance(aliases, (list, tuple)) or any(
                not isinstance(a, str) for a in aliases):
            raise ConfigFileError(
                f"declared model {model_id!r} 'aliases' must be a "
                "string or list of strings")
        spec["aliases"] = tuple(aliases)
        capabilities = entry.get("capabilities", {})
        if not isinstance(capabilities, Mapping):
            raise ConfigFileError(
                f"declared model {model_id!r} 'capabilities' must be "
                "a table")
        spec["capabilities"] = dict(capabilities)
        specs.append(spec)
    return specs


def load_initial_config(path: str = "") -> GatewayConfig:
    """Load the startup configuration: optional file base, then env overrides.

    An empty ``path`` means env-only and behaves exactly as today. The
    integration wave calls this at startup and wraps the result in
    :class:`ConfigManager`.
    """
    if not path:
        return GatewayConfig.from_env()
    return build_config_from_file(path)


# Deferred to the bottom on purpose: gateway.config re-exports names from
# this module at ITS module level (line ~521), so importing gateway.config
# up top would be circular -- whichever module was imported first would
# fail with a partially-initialized-module ImportError. Every name used
# above is referenced only inside function bodies or annotations, so by the
# time any of them is resolved this import has already run. GatewayConfig
# and ConfigFileError are defined in gateway.config before its own
# config_file re-export, so both import orders work.
# NOTE: _validate_environment_config is intentionally NOT imported here;
# it was an unused import and is owned by gateway.config_routes.
from gateway.config import (
    ConfigFileError, GatewayConfig,
    parse_upstream_spec, validate_gateway_config,
)
