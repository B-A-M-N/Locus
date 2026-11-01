"""Legacy HTTP bridge into provider adapter execution."""
from __future__ import annotations

import json
import urllib.error
from typing import Any, Optional

from gateway.providers.base import (
    AdapterCapabilitiesError, CanonicalRequest, PreDispatchValidationError,
    ProviderCredential, ProviderTarget,
)
from gateway.transport import (
    OutcomeEvidence, _iter_bytes, classify_dispatch_url_error,
)


def _close_response_stream(response: Any, execution: Any = None) -> None:
    """Best-effort close of an upstream response and its execution.

    Never raises: cleanup must not mask the original failure. Closing
    the raw stream releases the socket; closing the execution handle
    (when it exposes one) releases adapter-level resources.
    """
    for handle in (getattr(response, "stream", None), execution):
        close = getattr(handle, "close", None)
        if callable(close):
            try:
                close()
            except Exception:
                pass


_ADAPTER_INTENT_BY_SUFFIX = (
    ("/v1/chat/completions", "POST", "chat"),
    ("/v1/completions", "POST", "completion"),
    ("/v1/responses", "POST", "responses"),
    ("/v1/messages", "POST", "messages"),
    ("/v1/models", "GET", "models"),
    ("/api/alpha/decisions", "POST", "decisions"),
)


_OUTPUT_CAP_FIELD_BY_INTENT = {
    "chat": "max_tokens",
    "completion": "max_tokens",
    "messages": "max_tokens",
    "responses": "max_output_tokens",
}


def output_cap_field_for_intent(intent: Any) -> Optional[str]:
    """Request field enforcing an output cap for one intent, if known."""
    return _OUTPUT_CAP_FIELD_BY_INTENT.get(intent)


def intent_for(method: str, raw_path: str) -> Optional[str]:
    """Adapter endpoint intent for an HTTP method + path, if mappable.

    Returns ``None`` when the path/method is outside the adapter's
    canonical endpoint set: those requests stay on the legacy
    forwarding path, which preserves arbitrary-path passthrough until
    an adapter owns the endpoint. The cutover branch uses this to
    decide per request, so unmapped traffic is never forced through
    an adapter that cannot preserve it.
    """
    path = raw_path.split("?", 1)[0]
    for suffix, want_method, name in _ADAPTER_INTENT_BY_SUFFIX:
        if method == want_method and path.endswith(suffix):
            return name
    return None


def forward_via_adapter(*, adapter: Any, base_url: str, raw_path: str,
                        method: str, body: bytes, model: str = "",
                        stream_requested: bool = False,
                        client_headers: Any = (),
                        credential_secret: str = "",
                        timeout: float = 60.0,
                        normalize_kwargs: Any = ()) -> Any:
    """Execute one attempt through a provider adapter (legacy 4-tuple).

    The cutover bridge: adapter-owned serialization (``build_request``,
    including sanitized client headers), adapter-owned transport
    (``send`` under the adapter's isolated-opener policy), and the shared
    ``gateway.streaming.normalize_upstream_open`` response handling -- so
    both paths classify, bound, and wrap the upstream identically.

    Returns ``(status, headers, body_iter, error, outcome_phase,
    diagnostics)`` or None when the bridge does not apply (no mappable
    endpoint intent, non-JSON/empty body, plain-http upstream the adapter
    policy refuses). The caller falls back to the legacy construction on
    None and owns retry, relay, and settlement either way.
    """
    from gateway.streaming import normalize_upstream_open

    if adapter is None:
        # P0-08: a missing adapter is a refusal (not_sent), never a
        # silent fallback to the legacy construction without any
        # adapter-owned transport policy.
        return (0, {"content-type": "application/json"},
                _iter_bytes(b""), "adapter_refused", "not_sent", None)
    intent = intent_for(method, raw_path)
    if intent is None:
        return None
    try:
        payload = json.loads(body.decode("utf-8")) if body else None
    except (ValueError, UnicodeDecodeError):
        return None
    if not isinstance(payload, dict) or not payload:
        # The adapter refuses empty payloads locally; the legacy path
        # forwards them. Preserve legacy behavior until that refusal is
        # qualified as its own change.
        return None
    if base_url.startswith("http://"):
        try:
            allow_http = adapter.transport_policy().allow_http
        except Exception:
            allow_http = False
        if not allow_http:
            # P0-08: plaintext to an HTTPS-required route refuses
            # (not_sent) instead of re-entering the legacy path, which
            # could emit the request and its credential as cleartext.
            return (0, {"content-type": "application/json"},
                    _iter_bytes(b""), "adapter_refused", "not_sent", None)
    try:
        provider_request = adapter.build_request(
            CanonicalRequest(
                endpoint=intent,
                model=model,
                stream=stream_requested,
                payload=payload,
                client_headers=dict(client_headers or {}),
            ),
            ProviderTarget(base_url=base_url),
            ProviderCredential(secret=credential_secret),
        )
    except (AdapterCapabilitiesError, PreDispatchValidationError):
        # Proven pre-dispatch refusal: no socket was opened.
        return (0, {"content-type": "application/json"},
                _iter_bytes(b""), "adapter_refused", "not_sent", None)
    except Exception as exc:
        return 0, {}, _iter_bytes(b""), str(exc), "not_sent", None
    outcome_phase = ""
    try:
        execution = adapter.send(provider_request, timeout=timeout)
    except urllib.error.URLError as exc:
        # Only DNS or an observed connect/TLS failure can prove that request
        # bytes were not sent. A familiar errno after a write is UNKNOWN.
        reason = getattr(exc, "reason", exc)
        diagnostic = getattr(exc, "_gw_transport_diagnostic", None)
        phase = (diagnostic.get("phase", "unknown")
                 if isinstance(diagnostic, dict) else "unknown")
        if classify_dispatch_url_error(
                reason, phase=str(phase)) is OutcomeEvidence.NOT_SENT:
            outcome_phase = "not_sent"
        else:
            outcome_phase = "unknown"
        return 0, {}, _iter_bytes(b""), str(reason), outcome_phase, None
    except (AdapterCapabilitiesError, PreDispatchValidationError):
        return (0, {"content-type": "application/json"},
                _iter_bytes(b""), "adapter_refused", "not_sent", None)
    except Exception as exc:
        return 0, {}, _iter_bytes(b""), str(exc), "unknown", None
    response = execution.response
    if response is None:  # pragma: no cover - send always responds
        return 0, {}, _iter_bytes(b""), "adapter_no_response", \
            "unknown", None
    if response.stream is not None:
        status, normalized, body_iter, error, diagnostics = (
            normalize_upstream_open(
                response.status, dict(response.headers or {}),
                response.stream,
                **dict(normalize_kwargs or {}),
            )
        )
    else:
        status, normalized, body_iter, error, _ = (
            normalize_upstream_open(
                response.status, dict(response.headers or {}),
                prebuffered_body=bytes(response.body or b""),
                **dict(normalize_kwargs or {}),
            )
        )
        diagnostics = None
    return status, normalized, body_iter, error, outcome_phase, diagnostics
