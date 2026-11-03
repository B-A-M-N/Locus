"""Route identity, failure classification, and rate-limit parsing.

Second pure-function extraction of the gateway/ decomposition. Every symbol
here is stdlib-only and side-effect free: stable route/model identity,
upstream failure classification, and Retry-After / rate-limit-scope parsing.
No scheduling, transport, or admission authority. The canonical and legacy
top-level launch modules re-export these helpers for compatibility.

Cohesion note: retry-after parsing lives here with the other failure-
classification helpers rather than in retries.py, because it is a pure
decoder with no attempt-orchestration state.
"""  # noqa: F401
from __future__ import annotations

import json
import math
import re
import time
from email.utils import parsedate_to_datetime
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import urlsplit


# ---------------------------------------------------------------------------
# Stable route identity and failure classification
# ---------------------------------------------------------------------------


def canonical_model_id(model: Any) -> str:
    """Resolve only the known client context decoration at the gateway edge.

    The canonical model ID is otherwise opaque. In particular, do not split,
    replace, or derive it from a provider/URL suffix: ``glm-5.3-flash`` and
    ``glm-5.3-flashstream`` are distinct IDs and must remain so.
    """
    if not isinstance(model, str):
        return ""
    model = model.strip()
    if not model:
        return ""
    decorated = re.match(r"^(.*)\[([^\[\]\r\n]{1,32})\]$", model)
    return decorated.group(1) or model if decorated else model


def endpoint_id_from_url(url: str) -> str:
    """Return a non-secret endpoint identity suitable for logs and breakers."""
    parsed = urlsplit(url)
    if parsed.scheme not in {"http", "https"} or not parsed.hostname:
        raise ValueError("upstream must be an HTTP(S) URL with a hostname")
    if parsed.username is not None or parsed.password is not None:
        raise ValueError("credential-bearing upstream URLs are not allowed")
    if parsed.query or parsed.fragment:
        raise ValueError("upstream URL must not include a query string or fragment")
    host = parsed.hostname.lower()
    if ":" in host and not host.startswith("["):
        host = f"[{host}]"
    port = parsed.port
    default_port = 443 if parsed.scheme == "https" else 80
    port_part = f":{port}" if port and port != default_port else ""
    path = parsed.path.rstrip("/") or "/"
    return f"{parsed.scheme}://{host}{port_part}{path}"


def build_circuit_id(
    model_id: str, provider_id: str, endpoint_id: str, account_id: str = "",
) -> str:
    """Build a collision-resistant circuit ID for one provider account route.

    Account is part of the health boundary: failures for one billing/key
    account must not open the circuit for another account that happens to use
    the same provider endpoint and model. The secret itself is never included.
    """
    values = (model_id, provider_id, endpoint_id)
    if any(not isinstance(value, str) or not value.strip() for value in values):
        raise ValueError("model, provider, and endpoint IDs must be nonempty")
    return json.dumps(
        {"account": account_id, "endpoint": endpoint_id,
         "model": model_id, "provider": provider_id},
        ensure_ascii=True,
        sort_keys=True,
        separators=(",", ":"),
    )


def validate_route_identities(routes) -> List[str]:
    """Reject duplicate structured route identities before serving traffic."""
    identities = []
    seen = set()
    for route in routes:
        circuit_id = build_circuit_id(
            route["model"], route["provider"], route["endpoint"],
            route.get("account", ""),
        )
        if circuit_id in seen:
            raise ValueError(f"duplicate circuit identity for route {circuit_id}")
        seen.add(circuit_id)
        identities.append(circuit_id)
    return identities


#: Body markers identifying an edge/WAF rejection rather than a provider
#: authentication failure. Cloudflare emits 403 with "error code: 1010" (its
#: browser-integrity/bot block) for requests it refuses at the edge, *before*
#: the origin ever evaluates the credential. Reading that as an authentication
#: failure is doubly wrong: it reports a valid key as invalid, and an auth
#: failure is charged against provider health, so a few blocked client requests
#: can open circuits against a perfectly healthy upstream.
#:
#: Note: the bare word "cloudflare" is a GENERIC marker (see
#: GENERIC_CDN_BODY_MARKERS below), not specific WAF evidence.
EDGE_REJECTION_MARKERS: Tuple[str, ...] = (
    "error code: 1010",
    "error code: 1020",
    "error code: 1006",
    "cf-error",
    "cloudflare",
    "attention required",
    "just a moment",
    "access denied",
    "request blocked",
    "bot management",
    "captcha",
    "are you a robot",
)

#: Generic CDN-presence evidence. These appear on EVERY response a
#: Cloudflare-fronted provider emits -- including ordinary 200 API responses
#: and ordinary provider errors -- so they carry NO information about a WAF
#: challenge. ``cf-ray`` and ``server: cloudflare`` are set on every
#: Cloudflare-fronted response, and the bare word "cloudflare" can appear in
#: any provider prose. They must never, by themselves, classify a failure as
#: an edge rejection: a wrong gateway credential at any CF-fronted provider
#: (OpenAI, Anthropic, ...) returns 401 with these headers, and misreading
#: that as an edge rejection would blame the client instead of quarantining
#: the gateway credential and would make the failure non-retryable.
GENERIC_CDN_BODY_MARKERS: Tuple[str, ...] = ("cloudflare",)
GENERIC_CDN_HEADER_MARKERS: Tuple[str, ...] = ("cf-ray",)

#: Body/header evidence SPECIFIC to a WAF/edge challenge: Cloudflare
#: error-code bodies, the ``cf-mitigated`` header, and challenge/interstitial
#: page markers. Unlike the generic class above, these only appear when the
#: edge itself refused the request.
SPECIFIC_EDGE_BODY_MARKERS: Tuple[str, ...] = tuple(
    marker
    for marker in EDGE_REJECTION_MARKERS
    if marker not in GENERIC_CDN_BODY_MARKERS
)


def classify_failure(
    status: int,
    detail: str = "",
    headers: Optional[Dict[str, str]] = None,
) -> str:
    """
    Classify an upstream result without treating every error as outage.

    Separates three conditions that all arrive as HTTP 403 but need different
    handling: ``edge_rejection`` (a WAF refused us; our credential is fine and
    the *client* is at fault), ``authentication`` (the provider evaluated our
    credential and refused it), and ``rate_limited`` (throttling).

    Evidence rule: only SPECIFIC WAF/edge evidence (Cloudflare error-code
    bodies such as "error code: 1010", the ``cf-mitigated`` header, or a
    challenge/interstitial page) classifies a failure as ``edge_rejection``.
    Generic CDN presence -- ``cf-ray``, ``server: cloudflare``, or the bare
    word "cloudflare" in a body -- appears on every Cloudflare-fronted
    response and is NOT edge evidence on its own. A WAF never issues a 401
    for a challenge, so a 401 must classify as ``authentication`` unless
    SPECIFIC edge evidence is present. A 403 keeps the FI-specific wider
    interpretation pinned by test_edge_rejection.py, including generic CDN
    presence on that status.
    """
    lowered = (detail or "").lower()
    normalized = {str(k).lower(): str(v) for k, v in (headers or {}).items()}

    if status in (401, 403):
        # Only SPECIFIC WAF evidence (error-code bodies, cf-mitigated,
        # challenge pages) proves an edge rejection. The bare word
        # "cloudflare" in a body is generic CDN presence and is handled
        # separately below.
        specific_edge = any(marker in lowered for marker in SPECIFIC_EDGE_BODY_MARKERS)
        if specific_edge or "cf-mitigated" in normalized:
            return "edge_rejection"
        if status == 403:
            # FI-specific 403 contract (pinned by test_edge_rejection.py):
            # on a 403, generic CDN presence (cf-ray / server: cloudflare /
            # the bare word "cloudflare") also indicates an edge rejection,
            # because a plain 403 through Cloudflare is an edge block, not a
            # credential verdict.
            if any(
                marker in lowered for marker in GENERIC_CDN_BODY_MARKERS
            ) or any(marker in normalized for marker in GENERIC_CDN_HEADER_MARKERS):
                return "edge_rejection"
            if normalized.get("server", "").lower().startswith("cloudflare"):
                return "edge_rejection"

    if status == 429 or "rate limit" in lowered or "too many requests" in lowered:
        return "rate_limited"
    if status in (401, 403) or "authentication" in lowered or "unauthorized" in lowered:
        return "authentication"
    if (
        "allcircuitsopenerror" in lowered
        or "all provider circuits" in lowered
        or "keypoolexhausted" in lowered
    ):
        return "provider_route_exhausted"
    if status == 404 and ("model" in lowered or "not found" in lowered):
        return "model_unavailable"
    if status in (500, 502, 503, 504):
        return "upstream_5xx"
    if status == 408 or "timeout" in lowered or "timed out" in lowered:
        return "timeout"
    if "ssl" in lowered or "tls" in lowered:
        return "tls"
    if "connection reset" in lowered or "broken pipe" in lowered:
        return "connection"
    if status == 0:
        return "transport"
    if 400 <= status < 500:
        return "client_request"
    return ""


def retry_after_seconds(value: Optional[str], now: Optional[float] = None) -> Optional[float]:
    """Parse both Retry-After delta-seconds and HTTP-date forms."""
    if not value:
        return None
    try:
        parsed = float(value)
        return max(0.0, parsed) if math.isfinite(parsed) else None
    except (TypeError, ValueError):
        pass
    try:
        date = parsedate_to_datetime(value)
        if date.tzinfo is None:
            date = date.astimezone()
        delay = date.timestamp() - (time.time() if now is None else now)
        return max(0.0, delay) if math.isfinite(delay) else None
    except (TypeError, ValueError, OverflowError):
        return None


def rate_limit_scope(headers: Dict[str, str]) -> str:
    """Return provider-declared scope, preserving unknown when not supplied."""
    normalized = {str(k).lower(): v for k, v in headers.items()}
    declared = (normalized.get("x-ratelimit-scope") or normalized.get("ratelimit-scope") or "").lower()
    if declared in {"model", "route", "per-model", "model-scoped"}:
        return "model"
    if declared in {"account", "global", "account-wide", "provider"}:
        return "account"
    return "unknown"


def rate_limit_scope_source(headers: Dict[str, str], body_scope: str = "") -> str:
    """Describe whether the provider explicitly identified throttle scope."""
    if rate_limit_scope(headers) != "unknown":
        return "header"
    if body_scope in {"account", "model"}:
        return "body"
    return "unknown"


def _safe_provider_identifier(value: Any, limit: int = 96) -> str:
    """Keep only short, structured provider codes suitable for diagnostics."""
    if not isinstance(value, str):
        return ""
    value = value.strip()
    if not value or len(value) > limit or not re.fullmatch(r"[A-Za-z0-9_.:-]+", value):
        return ""
    return value


def safe_rate_limit_metadata(headers: Dict[str, str], error_body: bytes) -> Dict[str, Any]:
    """Extract allowlisted error fields without retaining provider prose/body."""
    payload: Dict[str, Any] = {}
    try:
        decoded = json.loads(error_body[:65_536].decode("utf-8", errors="strict"))
        if isinstance(decoded, dict):
            payload = decoded
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError):
        pass
    error = payload.get("error")
    if not isinstance(error, dict):
        error = {}
    body_scope = (error.get("scope") or payload.get("scope") or "")
    body_scope = body_scope.lower() if isinstance(body_scope, str) else ""
    if body_scope in {"global", "account-wide", "provider"}:
        body_scope = "account"
    if body_scope in {"route", "per-model", "model-scoped"}:
        body_scope = "model"
    if body_scope not in {"account", "model"}:
        body_scope = ""
    request_id = ""
    normalized = {str(key).lower(): value for key, value in headers.items()}
    for key in ("x-request-id", "x-upstream-request-id", "request-id"):
        request_id = _safe_provider_identifier(normalized.get(key, ""), 160)
        if request_id:
            break
    scope = rate_limit_scope(headers)
    if scope == "unknown" and body_scope:
        scope = body_scope
    return {
        "provider_error_code": _safe_provider_identifier(
            error.get("code") or payload.get("code")),
        "provider_error_type": _safe_provider_identifier(
            error.get("type") or payload.get("type")),
        "upstream_request_id": request_id,
        "rate_limit_scope": scope,
        "rate_limit_scope_source": rate_limit_scope_source(headers, body_scope),
    }


def retry_after_from_headers(headers: Dict[str, str]) -> Optional[str]:
    """Case-insensitively derive delay from Retry-After or reset metadata."""
    normalized = {str(key).lower(): value for key, value in headers.items()}
    retry_after = normalized.get("retry-after")
    if retry_after:
        return retry_after
    reset = normalized.get("x-ratelimit-reset")
    if not reset:
        return None
    try:
        value = float(reset)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(value) or value < 0:
        return None
    # Treat large values as absolute Unix timestamps regardless of whether
    # they are already expired. Smaller values are documented relative delays.
    # Millisecond epochs are common in provider APIs and must be normalized
    # before subtraction.
    now = time.time()
    if value >= 100_000_000_000:
        delay = value / 1000.0 - now
    elif value >= 1_000_000_000:
        delay = value - now
    else:
        delay = value
    if not math.isfinite(delay):
        return None
    return str(max(0.0, delay))
def join_upstream_url(base: str, path: str) -> str:
    """Join a configured base and request path without duplicating a root.

    P0-08: the executable destination is validated at construction --
    non-HTTP(S) schemes, credential-bearing bases, and absolute-URL
    paths (a URL-substitution attempt) raise instead of concatenating.
    """
    base = (base or "").rstrip("/")
    if not base:
        raise ValueError("upstream base URL must not be empty")
    parsed_base = urlsplit(base)
    if parsed_base.scheme not in {"http", "https"} or not parsed_base.hostname:
        raise ValueError("upstream base URL must be an HTTP(S) URL with a hostname")
    if parsed_base.username is not None or parsed_base.password is not None:
        raise ValueError("credential-bearing upstream URLs are not allowed")
    if re.match(r"^[A-Za-z][A-Za-z0-9+.-]*://", path or ""):
        raise ValueError("upstream path must not be an absolute URL")
    for root in ("/anthropic", "/v1"):
        if base.endswith(root) and path.startswith(root + "/"):
            path = path[len(root):]
            break
    return base + path
