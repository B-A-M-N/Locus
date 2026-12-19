"""Client credential, permission, and quota configuration parsing."""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Dict, List, Tuple

@dataclass(frozen=True)
class ClientCredential:
    """One operator-managed client credential for authenticated identity mode.

    ``secret`` is excluded from ``repr()`` (and therefore from ``str()``): a
    configuration object is routinely printed in diagnostics, status payloads
    and exception messages, and a client credential must never appear there.
    The secret stays available as an attribute for the authentication path.
    """

    name: str
    secret: str = field(repr=False)


#: Header carrying the gateway client credential. Distinct from the
#: FreeInference upstream API key, and stripped before forwarding.
GATEWAY_CREDENTIAL_HEADER = "X-Locus-Gateway-Credential"
LEGACY_GATEWAY_CREDENTIAL_HEADER = "X-FI-Gateway-Credential"
GATEWAY_STATUS_HEADER = "X-Locus-Gateway-Status-Key"
LEGACY_GATEWAY_STATUS_HEADER = "X-FI-Gateway-Status-Key"

#: Permission names the gateway understands. Scoped permissions use the
#: ``provider:``/``account:``/``model:`` prefixes. Kept here (rather than
#: imported) so this module stays dependency-free; ``gateway.security`` owns
#: the same vocabulary.
KNOWN_PERMISSION_NAMES: Tuple[str, ...] = (
    "*",
    "traffic:use",
    "diagnostics:read",
    "credentials:manage",
    "admin:reload",
)
PERMISSION_SCOPE_PREFIXES: Tuple[str, ...] = ("provider:", "account:", "model:")

#: Quota keys the gateway understands. Must stay identical to
#: ``gateway.security.principal.QUOTA_KEYS``; this module validates operator
#: input against the list without importing it.
KNOWN_QUOTA_KEYS: Tuple[str, ...] = (
    "max_concurrent_requests",
    "max_requests_per_minute",
    "max_daily_spend_usd",
    "max_monthly_spend_usd",
    "max_input_tokens_per_day",
    "max_input_tokens_per_request",
)
#: Quota keys that must be whole numbers.
INTEGER_QUOTA_KEYS: Tuple[str, ...] = (
    "max_concurrent_requests",
    "max_requests_per_minute",
    "max_input_tokens_per_day",
    "max_input_tokens_per_request",
)

#: Shared client-name pattern for grants and credentials.
CLIENT_NAME_PATTERN = r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,63}"


def _valid_client_name(name: str) -> bool:
    return bool(re.fullmatch(CLIENT_NAME_PATTERN, name))


def parse_client_credentials(raw: str) -> Tuple[ClientCredential, ...]:
    """Parse comma-separated ``name:secret`` pairs.

    Raises ``ValueError`` on a malformed entry so a typo in the operator
    configuration fails at startup instead of silently disabling authentication.
    """
    credentials: List[ClientCredential] = []
    seen_names = set()
    for entry in raw.split(","):
        entry = entry.strip()
        if not entry:
            continue
        name, separator, secret = entry.partition(":")
        name = name.strip()
        if not separator or not name or not secret:
            raise ValueError(
                "LOCUS_CLIENT_CREDENTIALS entries must be 'name:secret' pairs"
            )
        if name in seen_names:
            raise ValueError(f"duplicate client credential name {name!r}")
        if not _valid_client_name(name):
            raise ValueError(f"invalid client name {name!r}")
        seen_names.add(name)
        credentials.append(ClientCredential(name=name, secret=secret))
    return tuple(credentials)


def _permission_token_error(token: str) -> str:
    return f"unknown permission {token!r}"


def _is_known_permission(token: str) -> bool:
    if token in KNOWN_PERMISSION_NAMES:
        return True
    for prefix in PERMISSION_SCOPE_PREFIXES:
        if token.startswith(prefix) and len(token) > len(prefix):
            return True
    return False


def parse_client_permissions(raw: str) -> Dict[str, Tuple[str, ...]]:
    """Parse ``LOCUS_CLIENT_PERMISSIONS`` into per-client permission grants.

    Format: ``name:perm,perm;other:perm``. A malformed entry raises
    ``ValueError`` so a typo fails at startup instead of silently granting
    nothing (or silently granting everything) at request time.
    """
    grants: Dict[str, Tuple[str, ...]] = {}
    for segment in (raw or "").split(";"):
        segment = segment.strip()
        if not segment:
            continue
        name, separator, token_spec = segment.partition(":")
        name = name.strip()
        if not separator:
            raise ValueError(
                f"LOCUS_CLIENT_PERMISSIONS entry {segment!r} must be 'name:perm,perm'"
            )
        if not name or not _valid_client_name(name):
            raise ValueError(f"invalid client name {name!r}")
        if name in grants:
            raise ValueError(f"duplicate client name {name!r}")
        tokens = []
        for token in token_spec.split(","):
            token = token.strip()
            if not token:
                continue
            if not _is_known_permission(token):
                raise ValueError(_permission_token_error(token))
            tokens.append(token)
        grants[name] = tuple(sorted(set(tokens)))
    return grants


def parse_provider_limits(raw: str) -> Dict[str, int]:
    """Parse ``LOCUS_PROVIDER_LIMITS`` into per-provider concurrency caps.

    Format: ``name=int,name=int`` (e.g. ``meta=8,openrouter=4``). A
    malformed entry, an unknown name shape, a duplicate, or a negative
    value raises ``ValueError`` so a typo fails at startup instead of
    silently disabling a limit the operator believed was active.
    Explicit entries set a provider ceiling. Multi-provider shared budgets
    also derive a fair default ceiling for providers absent from the map.
    """
    limits: Dict[str, int] = {}
    for segment in (raw or "").split(","):
        segment = segment.strip()
        if not segment:
            continue
        name, eq, value_text = segment.partition("=")
        name = name.strip()
        value_text = value_text.strip()
        if not eq or not name or not value_text:
            raise ValueError(
                f"LOCUS_PROVIDER_LIMITS entry {segment!r} must be 'name=int'"
            )
        if not _valid_client_name(name):
            raise ValueError(f"invalid provider name {name!r}")
        if name in limits:
            raise ValueError(f"duplicate provider name {name!r}")
        try:
            value = int(value_text)
        except ValueError:
            raise ValueError(
                f"provider limit for {name!r} is not an integer"
            ) from None
        if value < 0:
            raise ValueError(
                f"provider limit for {name!r} must not be negative")
        limits[name] = value
    return limits


def parse_provider_batch_profiles(raw: str) -> Dict[str, Any]:
    """Parse ``LOCUS_BATCH_PROVIDER_PROFILES`` into per-provider batch profiles.

    Accepts JSON (e.g. ``{"openai": {"max_active_jobs": 4, ...}}``) or
    semicolon/comma separated segments:
    ``openai:max_active_jobs=4:max_background_inflight=8,anthropic:max_requests_per_batch=500``.
    """
    from gateway.config import ProviderBatchProfile
    import json
    if not raw or not raw.strip():
        return {}
    text = raw.strip()
    if text.startswith("{"):
        try:
            data = json.loads(text)
        except Exception as exc:
            raise ValueError(f"malformed LOCUS_BATCH_PROVIDER_PROFILES JSON: {exc}") from None
        if not isinstance(data, dict):
            raise ValueError("LOCUS_BATCH_PROVIDER_PROFILES JSON must be an object")
        profiles = {}
        for provider, conf in data.items():
            if not isinstance(conf, dict):
                raise ValueError(f"profile for provider {provider!r} must be an object")
            profiles[provider] = ProviderBatchProfile(
                max_active_jobs=int(conf["max_active_jobs"]) if conf.get("max_active_jobs") is not None else None,
                max_background_inflight=int(conf["max_background_inflight"]) if conf.get("max_background_inflight") is not None else None,
                foreground_reserve=int(conf["foreground_reserve"]) if conf.get("foreground_reserve") is not None else None,
                max_requests_per_batch=int(conf["max_requests_per_batch"]) if conf.get("max_requests_per_batch") is not None else None,
                max_payload_bytes=int(conf["max_payload_bytes"]) if conf.get("max_payload_bytes") is not None else None,
            )
        return profiles

    profiles = {}
    for segment in text.split(","):
        segment = segment.strip()
        if not segment:
            continue
        parts = segment.split(":")
        provider = parts[0].strip()
        if not provider:
            raise ValueError(f"missing provider name in {segment!r}")
        kwargs = {}
        for kv in parts[1:]:
            kv = kv.strip()
            if not kv:
                continue
            k, eq, v = kv.partition("=")
            k = k.strip()
            v = v.strip()
            if not eq or not k or not v:
                raise ValueError(f"malformed option {kv!r} in {segment!r}")
            if k not in {"max_active_jobs", "max_background_inflight", "foreground_reserve",
                         "max_requests_per_batch", "max_payload_bytes"}:
                raise ValueError(f"unknown provider batch profile setting {k!r}")
            kwargs[k] = int(v)
        profiles[provider] = ProviderBatchProfile(**kwargs)
    return profiles


def parse_client_quotas(raw: str) -> Dict[str, Dict[str, float]]:
    """Parse ``LOCUS_CLIENT_QUOTAS`` into per-client numeric quota grants.

    Format: ``name:key=value,key=value``. A malformed entry, an unknown key
    or a negative value raises ``ValueError`` so a typo fails at startup
    instead of silently disabling a limit the operator believed was active.
    """
    quotas: Dict[str, Dict[str, float]] = {}
    for segment in (raw or "").split(";"):
        segment = segment.strip()
        if not segment:
            continue
        name, separator, assign_spec = segment.partition(":")
        name = name.strip()
        if not separator:
            raise ValueError(
                f"LOCUS_CLIENT_QUOTAS entry {segment!r} must be 'name:key=value'"
            )
        if not name or not _valid_client_name(name):
            raise ValueError(f"invalid client name {name!r}")
        if name in quotas:
            raise ValueError(f"duplicate client name {name!r}")
        values: Dict[str, float] = {}
        for assignment in assign_spec.split(","):
            assignment = assignment.strip()
            if not assignment:
                continue
            key, eq, value_text = assignment.partition("=")
            key = key.strip()
            value_text = value_text.strip()
            if not eq or not key or not value_text:
                raise ValueError(
                    f"LOCUS_CLIENT_QUOTAS assignment {assignment!r} must be 'key=value'"
                )
            if key not in KNOWN_QUOTA_KEYS:
                raise ValueError(f"unknown quota key {key!r}")
            try:
                if key in INTEGER_QUOTA_KEYS:
                    value: float = int(value_text)
                else:
                    value = float(value_text)
            except ValueError:
                raise ValueError(
                    f"quota {key!r} value {value_text!r} is not a number"
                ) from None
            if value < 0:
                raise ValueError(f"quota {key!r} must not be negative")
            values[key] = value
        quotas[name] = values
    return quotas


def parse_latency_ratio_per_model(raw: str) -> Dict[str, float]:
    """Parse LOCUS_LATENCY_RATIO_PER_MODEL into per-model ratio overrides.

    Format: model=ratio,model=ratio (e.g. minimax-m3.1-flash=3.0). A model
    id may contain /, : and - but never , or =; a malformed entry, a
    duplicate, a non-numeric or non-positive value raises ValueError so a
    typo fails at startup instead of silently keeping the global ratio.
    """
    result: Dict[str, float] = {}
    for segment in (raw or "").split(","):
        segment = segment.strip()
        if not segment:
            continue
        name, eq, value_text = segment.partition("=")
        name = name.strip()
        value_text = value_text.strip()
        if not eq or not name or not value_text:
            raise ValueError(
                f"LOCUS_LATENCY_RATIO_PER_MODEL entry {segment!r} "
                "must be 'model=ratio'"
            )
        if name in result:
            raise ValueError(f"duplicate latency-ratio model {name!r}")
        try:
            value = float(value_text)
        except ValueError:
            raise ValueError(
                f"latency ratio for {name!r} is not a number"
            ) from None
        import math as _math
        if not _math.isfinite(value) or value <= 0:
            raise ValueError(
                f"latency ratio for {name!r} must be positive and finite"
            )
        result[name] = value
    return result
