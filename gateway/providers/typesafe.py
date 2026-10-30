"""TypeSafe's typed System One / Jev Decisions provider adapter."""
from __future__ import annotations

from dataclasses import dataclass, replace
from typing import Any, Dict, Mapping, Optional

from gateway.providers.base import (
    AdapterCapabilitiesError,
    CanonicalRequest,
    ProviderCredential,
    ProviderRequest,
    ProviderResponse,
    ProviderTarget,
    ProviderUsage,
    TokenCount,
    UsageProvenance,
    decode_json_body,
    join_upstream_url,
    serialize_json,
)
from gateway.providers.openai_compatible import (
    OpenAICompatibleAdapter,
    OpenAICompatibleConfig,
)

JEV_MODELS = {
    "typesafe/jev-1.14": "jev-1.14.0",
    "typesafe/jev-latest": "jev-latest",
    "jev-1.14.0": "jev-1.14.0",
    "jev-latest": "jev-latest",
    "jev-preview": "jev-preview",
}
SYSTEMONE_PATH = "/v1/systemone"


@dataclass(frozen=True)
class TypeSafeConfig(OpenAICompatibleConfig):
    base_url: str = "https://api.typesafe.ai"
    supports_tools: bool = False
    supports_structured_output: bool = False
    supports_streaming: bool = False
    supports_multimodal: bool = False
    supports_reasoning: bool = False
    protocol_family: str = "typesafe-system-one"


class TypeSafeAdapter(OpenAICompatibleAdapter):
    """Typed TypeSafe endpoint; no chat compatibility assumptions."""

    name = "typesafe"

    def __init__(self, config: Optional[TypeSafeConfig] = None) -> None:
        self.config = config or TypeSafeConfig()

    def capabilities(self):
        return replace(
            super().capabilities(),
            provider=self.name,
            extras={"endpoint_path": SYSTEMONE_PATH},
        )

    def build_request(
        self,
        request: CanonicalRequest,
        target: ProviderTarget,
        credential: ProviderCredential,
    ) -> ProviderRequest:
        if request.endpoint == "models":
            base = target.base_url or self.config.base_url
            headers = self._headers(target, credential, body=b"", client_headers=request.client_headers)
            return ProviderRequest("GET", join_upstream_url(base, "/v1/models"), headers, b"")
        if request.endpoint != "decisions":
            raise AdapterCapabilitiesError(
                "typesafe: only typed Jev decisions and model discovery are supported",
                feature="endpoint",
            )
        if request.stream:
            raise AdapterCapabilitiesError("typesafe: Jev decisions do not stream", feature="streaming")
        payload = dict(request.payload)
        if not {"model", "state", "questions"}.issubset(payload) or set(payload) - {
            "model", "state", "questions", "assets"
        }:
            raise AdapterCapabilitiesError(
                "typesafe: Jev decisions require exactly model, state, and questions",
                feature="payload",
            )
        model = str(payload.get("model") or request.model or "")
        upstream_model = JEV_MODELS.get(model)
        if upstream_model is None:
            raise AdapterCapabilitiesError(
                "typesafe: Jev route requires an approved TypeSafe Jev model",
                feature="model",
            )
        state = payload.get("state")
        questions = payload.get("questions")
        if not isinstance(state, (str, dict, list)):
            raise AdapterCapabilitiesError(
                "typesafe: Jev state must be a string, object, or array",
                feature="payload",
            )
        if isinstance(questions, list):
            normalized: Dict[str, Mapping[str, Any]] = {}
            for item in questions:
                if not isinstance(item, dict):
                    raise AdapterCapabilitiesError("typesafe: each Jev question must be an object", feature="payload")
                question_id = item.get("id")
                if not isinstance(question_id, str) or not question_id.strip() or question_id in normalized:
                    raise AdapterCapabilitiesError("typesafe: Jev question ids must be unique non-empty strings", feature="payload")
                question = {key: value for key, value in item.items() if key != "id"}
                if question.get("type") not in {"choice", "noul", "score", "box"}:
                    raise AdapterCapabilitiesError("typesafe: unsupported Jev question type", feature="payload")
                normalized[question_id] = question
            questions = normalized
        if not isinstance(questions, dict) or not questions:
            raise AdapterCapabilitiesError(
                "typesafe: Jev decisions require a non-empty question map or identified list",
                feature="payload",
            )
        for question_id, question in questions.items():
            if not isinstance(question_id, str) or not question_id.strip() or not isinstance(question, dict):
                raise AdapterCapabilitiesError("typesafe: malformed Jev question map", feature="payload")
            if question.get("type") not in {"choice", "noul", "score", "box"}:
                raise AdapterCapabilitiesError("typesafe: unsupported Jev question type", feature="payload")
        outbound = {"model": upstream_model, "state": state, "questions": questions}
        assets = payload.get("assets")
        if assets is not None:
            if not isinstance(assets, dict) or not assets:
                raise AdapterCapabilitiesError(
                    "typesafe: assets must be a non-empty object when supplied",
                    feature="payload",
                )
            outbound["assets"] = assets
        body = serialize_json(outbound)
        base = target.base_url or self.config.base_url
        headers = self._headers(
            target, credential, body=body, client_headers=request.client_headers
        )
        if assets is not None or any(q.get("type") == "box" for q in questions.values()):
            headers["TypeSafe-Danger-Zone-Images"] = "true"
        return ProviderRequest(
            "POST", join_upstream_url(base, SYSTEMONE_PATH), headers, body
        )

    def parse_usage(
        self,
        response: ProviderResponse,
        *,
        request: Optional[CanonicalRequest] = None,
        request_body: bytes = b"",
    ) -> ProviderUsage:
        payload = decode_json_body(response)
        usage = payload.get("usage") if isinstance(payload, dict) else None
        usage = usage if isinstance(usage, dict) else {}
        input_tokens = usage.get("input_tokens", usage.get("prompt_tokens"))
        output_tokens = usage.get("output_tokens", usage.get("completion_tokens"))
        input_reported = isinstance(input_tokens, int) and not isinstance(input_tokens, bool)
        output_reported = isinstance(output_tokens, int) and not isinstance(output_tokens, bool)
        estimated_input = max(1, len(request_body) // 4) if request_body else 0
        return ProviderUsage(
            input_tokens=TokenCount(
                input_tokens if input_reported else estimated_input,
                UsageProvenance.REPORTED if input_reported else UsageProvenance.ESTIMATED,
            ),
            output_tokens=TokenCount(
                output_tokens if output_reported else 0,
                UsageProvenance.REPORTED if output_reported else UsageProvenance.ESTIMATED,
            ),
            model=request.model if request else str(usage.get("model") or ""),
            raw=dict(usage),
        )
