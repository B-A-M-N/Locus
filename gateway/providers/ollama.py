"""Ollama adapter: local engine, no auth, ``/api/chat`` surface, NDJSON stream.

Distinct from OpenAI-compatible servers:
  - NO auth header at all (a local engine; sending credentials is wrong);
  - the ``/api/chat`` and ``/api/generate`` surfaces, not ``/v1/*``;
  - the stream is NDJSON (one JSON object per line), NOT SSE -- ``data: [DONE]``
    means nothing here;
  - the terminal rule is Ollama's own: the final line carries
    ``"done": true`` (optionally with the full message and usage). A stream
    that ends without a ``done: true`` line is INCOMPLETE, never success;
  - usage fields are Ollama's own: ``prompt_eval_count`` (input) and
    ``eval_count`` (output).
"""
from __future__ import annotations

import json
from typing import Any, Dict, Iterable, Iterator, Mapping, Optional, Tuple

from gateway.providers.base import (
    FEATURE_MULTIMODAL,
    FEATURE_REASONING,
    FEATURE_STREAMING,
    FEATURE_STRUCTURED_OUTPUT,
    FEATURE_TOOLS,
    FEATURE_USAGE_IN_STREAM,
    AdapterCapabilitiesError,
    AuthScheme,
    CanonicalRequest,
    FramedStreamAdapter,
    ProviderCapabilities,
    ProviderCredential,
    ProviderError,
    ProviderErrorKind,
    ProviderRequest,
    ProviderResponse,
    ProviderTarget,
    ProviderUsage,
    StreamEvent,
    StreamEventKind,
    TokenCount,
    TranslationMode,
    UsageProvenance,
    check_feature_request,
    iter_ndjson,
    join_upstream_url,
    serialize_json,
)

CHAT_PATH = "/api/chat"
GENERATE_PATH = "/api/generate"
TAGS_PATH = "/api/tags"
TERMINAL_FIELD = "done"


class OllamaAdapter(FramedStreamAdapter):
    """Local Ollama engine: no auth, NDJSON streaming, ``done: true`` terminal."""

    name = "ollama"

    def __init__(self, *, context_window: Optional[int] = None) -> None:
        self._context_window = context_window

    # -- capabilities -------------------------------------------------------

    def capabilities(self) -> ProviderCapabilities:
        return ProviderCapabilities(
            provider=self.name,
            protocol_family="ollama-ndjson",
            translation_mode=TranslationMode.NATIVE_PASSTHROUGH,
            auth_scheme=AuthScheme.NONE,
            features=frozenset({
                FEATURE_TOOLS,
                FEATURE_STREAMING,
                FEATURE_STRUCTURED_OUTPUT,
                FEATURE_MULTIMODAL,
                FEATURE_USAGE_IN_STREAM,
            }),
            stream_terminal_kinds=('final NDJSON line with "done": true',),
            context_window=self._context_window,
            extras={"endpoint_path": CHAT_PATH},
        )

    # -- request -------------------------------------------------------------

    def build_request(
        self,
        request: CanonicalRequest,
        target: ProviderTarget,
        credential: ProviderCredential,
    ) -> ProviderRequest:
        check_feature_request(self.capabilities(), request)
        if request.endpoint == "models":
            return ProviderRequest(
                "GET", join_upstream_url(target.base_url, TAGS_PATH),
                self._headers(), b"",
            )
        if request.endpoint not in {"chat", "completion"}:
            raise AdapterCapabilitiesError(
                f"ollama: unsupported endpoint intent {request.endpoint!r}"
            )
        payload = dict(request.payload)
        if not payload:
            raise AdapterCapabilitiesError(
                "ollama: chat request carries no serializable payload"
            )
        if request.model and "model" not in payload:
            payload["model"] = request.model
        if request.stream:
            payload["stream"] = True
        if request.response_format:
            # Ollama's structured-output form is "format": <json schema>, not
            # OpenAI's response_format object. Translate only the schema form.
            fmt = request.response_format
            schema = fmt.get("json_schema", {}).get("schema") if isinstance(fmt, Mapping) else None
            if not isinstance(schema, Mapping):
                raise AdapterCapabilitiesError(
                    "ollama: cannot preserve this response_format shape; "
                    "only a JSON-schema form translates to Ollama's 'format'",
                    feature=FEATURE_STRUCTURED_OUTPUT,
                )
            payload["format"] = dict(schema)
        if request.reasoning:
            # Ollama has a "think" boolean, not OpenAI's reasoning object.
            payload["think"] = True
        body = serialize_json(payload)
        return ProviderRequest(
            "POST", join_upstream_url(target.base_url, CHAT_PATH),
            self._headers(len(body)), body,
        )

    @staticmethod
    def _headers(body_length: int = 0) -> Dict[str, str]:
        # No Authorization header: a local engine must not receive credentials.
        headers: Dict[str, str] = {"Content-Type": "application/json"}
        if body_length:
            headers["Content-Length"] = str(body_length)
        return headers

    # -- errors ---------------------------------------------------------------

    def classify_error(self, response: ProviderResponse) -> Optional[ProviderError]:
        status = response.status
        if 200 <= status < 300:
            if response.stream is not None or not response.body:
                return None
            # Buffered NDJSON/chat body: must look like an Ollama response.
            try:
                payload = json.loads(response.body.decode("utf-8", errors="strict"))
            except (UnicodeDecodeError, json.JSONDecodeError, ValueError):
                return ProviderError(
                    kind=ProviderErrorKind.PROTOCOL_VIOLATION,
                    message="Ollama 200 body is not valid JSON",
                    status=status,
                )
            if not isinstance(payload, dict) or (
                "message" not in payload and "response" not in payload
                and "models" not in payload and "error" not in payload
            ):
                return ProviderError(
                    kind=ProviderErrorKind.PROTOCOL_VIOLATION,
                    message="Ollama 200 body does not match the /api/chat shape",
                    status=status,
                )
            return None
        message = ""
        payload: Any = None
        try:
            payload = json.loads(response.body.decode("utf-8", errors="strict"))
            if isinstance(payload, dict):
                message = str(payload.get("error") or "")
        except (UnicodeDecodeError, json.JSONDecodeError, ValueError):
            message = response.body[:512].decode("utf-8", errors="replace")
        common = {
            "status": status, "provider_code": "", "message": message,
            "raw": payload if isinstance(payload, dict) else None,
        }
        if status == 403:
            return ProviderError(kind=ProviderErrorKind.AUTH_FAILURE, **common)
        if status == 404 and ("model" in message.lower() or "not found" in message.lower()):
            return ProviderError(kind=ProviderErrorKind.INVALID_REQUEST, **common)
        if 400 <= status < 500:
            return ProviderError(kind=ProviderErrorKind.INVALID_REQUEST, **common)
        if status in (500, 502, 503, 504):
            return ProviderError(kind=ProviderErrorKind.UPSTREAM_OUTAGE, **common)
        return ProviderError(kind=ProviderErrorKind.UNKNOWN, **common)

    # -- usage ----------------------------------------------------------------

    def parse_usage(
        self,
        response: ProviderResponse,
        *,
        request: Optional[CanonicalRequest] = None,
        request_body: bytes = b"",
    ) -> ProviderUsage:
        usage: Optional[Mapping[str, Any]] = None
        try:
            payload = json.loads(response.body.decode("utf-8", errors="strict"))
            if isinstance(payload, dict):
                node = payload
                usage = node if ("eval_count" in node or "prompt_eval_count" in node) else None
        except (UnicodeDecodeError, json.JSONDecodeError, ValueError):
            usage = None
        if usage is None:
            return ProviderUsage(
                input_tokens=TokenCount(
                    (max(1, len(request_body) // 4) if request_body else 0),
                    UsageProvenance.ESTIMATED,
                ),
                output_tokens=TokenCount(0, UsageProvenance.ESTIMATED),
                model=(request.model if request else ""),
                raw={},
            )
        input_value = usage.get("prompt_eval_count")
        output_value = usage.get("eval_count")
        input_count = input_value if isinstance(input_value, int) else None
        output_count = output_value if isinstance(output_value, int) else None
        return ProviderUsage(
            input_tokens=TokenCount(
                input_count if input_count is not None else (
                    max(1, len(request_body) // 4) if request_body else 0
                ),
                UsageProvenance.REPORTED if input_count is not None else UsageProvenance.ESTIMATED,
            ),
            output_tokens=TokenCount(
                output_count if output_count is not None else 0,
                UsageProvenance.REPORTED if output_count is not None else UsageProvenance.ESTIMATED,
            ),
            model=(request.model if request else ""),
            raw=dict(usage),
        )

    # -- streaming -------------------------------------------------------------

    def stream_terminal_kinds(self) -> Tuple[str, ...]:
        return ('ndjson "done": true',)

    def _frame_chunks(self, chunks: Iterable[bytes]) -> Iterator[Any]:
        yield from iter_ndjson(chunks, self.max_frame_bytes)

    def _decode_frame(self, frame: Any) -> Dict[str, Any]:
        return frame

    def _interpret_frame(
        self, decoded: Dict[str, Any], state: Dict[str, Any]
    ) -> Iterator[StreamEvent]:
        if decoded.get(TERMINAL_FIELD) is True:
            usage = self._usage_from(decoded)
            if usage is not None:
                yield StreamEvent(kind=StreamEventKind.USAGE, usage=usage)
            yield StreamEvent(
                kind=StreamEventKind.TERMINAL,
                terminal_kind='ndjson "done": true',
                finish_reason=str(decoded.get("done_reason") or ""),
            )
            return
        if decoded.get("error"):
            yield StreamEvent(
                kind=StreamEventKind.ERROR,
                error=ProviderError(
                    kind=ProviderErrorKind.PROTOCOL_VIOLATION,
                    message=str(decoded["error"]),
                ),
            )
            return
        message = decoded.get("message")
        if isinstance(message, dict):
            thinking = message.get("thinking")
            if isinstance(thinking, str) and thinking:
                yield StreamEvent(kind=StreamEventKind.REASONING_DELTA, text=thinking)
            content = message.get("content")
            if isinstance(content, str) and content:
                yield StreamEvent(kind=StreamEventKind.TEXT_DELTA, text=content)
            for call in message.get("tool_calls") or []:
                if isinstance(call, dict):
                    function = call.get("function") or {}
                    yield StreamEvent(
                        kind=StreamEventKind.TOOL_CALL_DELTA,
                        tool_name=str(function.get("name") or ""),
                        tool_arguments=serialize_json(function.get("arguments") or {}).decode("utf-8"),
                    )
            return
        response_text = decoded.get("response")
        if isinstance(response_text, str) and response_text:
            yield StreamEvent(kind=StreamEventKind.TEXT_DELTA, text=response_text)

    @staticmethod
    def _usage_from(node: Mapping[str, Any]) -> Optional[ProviderUsage]:
        input_value = node.get("prompt_eval_count")
        output_value = node.get("eval_count")
        if not isinstance(input_value, int) and not isinstance(output_value, int):
            return None
        return ProviderUsage(
            input_tokens=(
                TokenCount(int(input_value), UsageProvenance.REPORTED)
                if isinstance(input_value, int) and not isinstance(input_value, bool)
                else None
            ),
            output_tokens=(
                TokenCount(int(output_value), UsageProvenance.REPORTED)
                if isinstance(output_value, int) and not isinstance(output_value, bool)
                else None
            ),
            raw=dict(node),
        )

