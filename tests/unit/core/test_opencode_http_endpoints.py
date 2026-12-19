"""OpenCode native Gemini paths join the canonical request pipeline."""
from __future__ import annotations

import json
from email.message import Message
from types import SimpleNamespace
from unittest import mock

import pytest

from gateway.providers.aggregators import OpenCodeGoAdapter, OpenCodeZenAdapter
from gateway.providers.base import CanonicalRequest
from gateway.runtime.http_request_setup import build_http_request_shape
from gateway.runtime.proxy_request import PreparedProxyRequest, prepare_proxy_request
from gateway.runtime.proxy_request import ProxyRequestRejected
from gateway.providers.opencode import endpoint_url
from gateway.providers.legacy_bridge import intent_for
from gateway.runtime.http_request_setup import OpenCodeRequestValidationError
from gateway.security.endpoint_policy import (
    AccountingPolicy, DispatchPolicy, UnsupportedEndpointMethod,
    resolve_endpoint_policy,
)


def test_fallback_provider_resolution_prefers_generation_config():
    pinned_config = object()
    stale_handler_config = object()
    generation = SimpleNamespace(
        config=pinned_config, provider_adapters={},
        environment_adapters={}, provider_adapter=None)
    route = SimpleNamespace(
        environment="staging", forwarded_path="/v1/chat/completions",
        upstream_root="http://upstream.example")
    handler = SimpleNamespace(
        path=route.forwarded_path, headers=Message(),
        config=stale_handler_config)
    plan = SimpleNamespace(
        target_provider="", route_provider="", endpoint_policy=None)
    seen_configs = []

    def resolve_provider(config, _environment):
        seen_configs.append(config)
        return "pinned-provider"

    with mock.patch(
            "gateway.config.route_provider", side_effect=resolve_provider), \
            mock.patch(
                "gateway.runtime.http_request_setup.select_adapter_for_target",
                return_value=None):
        shape = build_http_request_shape(
            handler=handler, generation=generation, route=route, target=None,
            method="POST", body=b'{"model":"m","messages":[]}',
            route_model="m", route_model_resolved="m", plan=plan)

    assert shape.target_provider == "pinned-provider"
    assert seen_configs == [pinned_config]
    assert seen_configs[0] is not stale_handler_config


def test_gemini_model_in_path_is_bound_before_dispatch():
    path = "/v1beta/models/gemini-4-argon:generateContent"
    headers = Message()
    headers["Content-Length"] = "40"

    handler = SimpleNamespace(
        path=path, headers=headers,
        _read_body=lambda: b'{"contents":[{"parts":[{"text":"hi"}]}]}',
        _extract_model=lambda _body: "",
    )

    seen = {}

    class Coordinator:
        @staticmethod
        def bind_executable_plan(plan, body, raw_model, route_model, method,
                                 session_id=""):
            seen.update(raw_model=raw_model, route_model=route_model,
                        method=method, session_id=session_id)
            return "ok", plan, body, route_model, route_model

    prepared = prepare_proxy_request(
        handler, Coordinator(), SimpleNamespace(route_provider="opencode_go"),
        "POST")
    assert isinstance(prepared, PreparedProxyRequest)
    assert prepared.raw_model == "gemini-4-argon"
    assert seen["raw_model"] == "gemini-4-argon"
    assert seen["route_model"] == "gemini-4-argon"
    policy = resolve_endpoint_policy(
        "POST", SimpleNamespace(environment="opencode_go",
                                forwarded_path=path),
        provider="opencode_go")
    assert policy is not None
    assert policy.dispatch is DispatchPolicy.UPSTREAM
    assert policy.accounting is AccountingPolicy.GENERATION
    assert intent_for("POST", path, provider="opencode_go") == "gemini"
    assert intent_for("POST", path, provider="openrouter") is None


@pytest.mark.parametrize("provider", ["opencode_go", "opencode_zen"])
def test_opencode_identifies_locus_and_preserves_explicit_user_agent(provider):
    from gateway.providers.opencode import build_opencode_request

    adapter = (OpenCodeGoAdapter() if provider == "opencode_go"
               else OpenCodeZenAdapter())
    request = CanonicalRequest(
        endpoint="chat", model="test-model",
        payload={"messages": [{"role": "user", "content": "hi"}]},
        stream=False,
        extra={"opencode_session_id": "session-digest"},
    )
    target = SimpleNamespace(
        base_url=("https://opencode.ai/inference/go" if provider == "opencode_go"
                  else "https://opencode.ai/inference"),
        extra_headers={})
    credential = SimpleNamespace(
        secret="managed-secret", managed_route=True,
        endpoint_credential_policy=None)

    outbound = build_opencode_request(adapter, request, target, credential)
    assert outbound.headers["User-Agent"] == "Locus/1.0.0"

    request = CanonicalRequest(
        endpoint="chat", model="test-model",
        payload={"messages": [{"role": "user", "content": "hi"}]},
        stream=False,
        client_headers={"User-Agent": "my-coding-agent/2.0"},
        extra={"opencode_session_id": "session-digest"},
    )
    outbound = build_opencode_request(adapter, request, target, credential)
    assert outbound.headers["User-Agent"] == "my-coding-agent/2.0"

    request = CanonicalRequest(
        endpoint="chat", model="test-model",
        payload={"messages": [{"role": "user", "content": "hi"}]},
        stream=False,
        client_headers={"user-agent": "lowercase-agent/3.0"},
        extra={"opencode_session_id": "session-digest"},
    )
    outbound = build_opencode_request(adapter, request, target, credential)
    assert outbound.headers["user-agent"] == "lowercase-agent/3.0"
    assert "User-Agent" not in outbound.headers


@pytest.mark.parametrize(("provider", "base", "path", "account"), [
    ("opencode_go", "https://opencode.ai/inference/go",
     "/openai/v1/embeddings", "go-account"),
    ("opencode_zen", "https://opencode.ai/inference",
     "/openai/v1/embeddings", "zen-account"),
])
def test_embeddings_maps_to_console_endpoint_and_preserves_scoped_session(
        provider, base, path, account):
    canonical_path = "/v1/embeddings"
    headers = Message()
    headers["x-opencode-session"] = "conversation-1"
    body = json.dumps({"model": "embed-model", "input": ["hello"]}).encode()
    adapter = (OpenCodeGoAdapter() if provider == "opencode_go"
               else OpenCodeZenAdapter())
    generation = SimpleNamespace(
        provider_adapters={provider: adapter}, environment_adapters={},
        provider_adapter=None)
    target = SimpleNamespace(
        provider=provider, account=account, environment=provider,
        upstream_root=base, base_url="", forwarded_path=canonical_path,
        extra_headers={})
    route = SimpleNamespace(
        environment=provider, forwarded_path=canonical_path, upstream_root=base)
    handler = SimpleNamespace(path=canonical_path, headers=headers, config=None)
    plan = SimpleNamespace(
        generation=generation, target=target, route=route,
        target_provider=provider, route_provider=provider,
        principal=SimpleNamespace(name="caller"),
        endpoint_policy=resolve_endpoint_policy(
            "POST", SimpleNamespace(environment=provider,
                                    forwarded_path=canonical_path),
            provider=provider))

    shape = build_http_request_shape(
        handler=handler, generation=generation, route=route, target=target,
        method="POST", body=body, route_model="embed-model",
        route_model_resolved="embed-model", principal_name="caller", plan=plan)

    assert intent_for("POST", canonical_path, provider=provider) == "embeddings"
    assert intent_for("POST", canonical_path) is None
    assert shape.intent == "embeddings"
    assert "openai_embeddings" in adapter.capabilities().extras["protocols"]
    assert shape.wants_stream is False
    request = adapter.build_request(
        shape.canonical, target,
        SimpleNamespace(secret="managed", endpoint_credential_policy=None,
                        managed_route=False))
    assert request.url == base + path
    assert json.loads(request.body) == {"model": "embed-model", "input": ["hello"]}
    assert request.headers["x-opencode-session"].startswith("locus-")


@pytest.mark.parametrize("provider", ["opencode_go", "opencode_zen"])
def test_embeddings_intent_requires_exact_canonical_path(provider):
    assert intent_for("POST", "/v1/embeddings", provider=provider) == "embeddings"
    assert intent_for("POST", "/prefix/v1/embeddings", provider=provider) is None
    assert intent_for("POST", "/v1/embeddings/extra", provider=provider) is None


@pytest.mark.parametrize("provider", ["opencode_go", "opencode_zen"])
def test_embeddings_streaming_is_rejected_before_dispatch(provider):
    path = "/v1/embeddings"
    adapter = OpenCodeGoAdapter() if provider == "opencode_go" else OpenCodeZenAdapter()
    generation = SimpleNamespace(
        provider_adapters={provider: adapter}, environment_adapters={},
        provider_adapter=None)
    target = SimpleNamespace(
        provider=provider, account="account", environment=provider,
        upstream_root="https://opencode.ai/inference" +
        ("/go" if provider == "opencode_go" else ""),
        base_url="", forwarded_path=path, extra_headers={})
    route = SimpleNamespace(environment=provider, forwarded_path=path,
                             upstream_root=target.upstream_root)
    handler = SimpleNamespace(path=path, headers=Message(), config=None)
    plan = SimpleNamespace(
        generation=generation, target=target, route=route,
        target_provider=provider, route_provider=provider,
        principal=SimpleNamespace(name="caller"), endpoint_policy=None)
    with pytest.raises(OpenCodeRequestValidationError, match="do not support streaming"):
        build_http_request_shape(
            handler=handler, generation=generation, route=route, target=target,
            method="POST", body=b'{"model":"m","input":"x","stream":true}',
            route_model="m", route_model_resolved="m", principal_name="caller",
            plan=plan)


@pytest.mark.parametrize(("provider", "intent", "path", "protocol"), [
    ("opencode_go", "systemone", "/systemone/v1/systemone", "system_one"),
    ("opencode_go", "decisions", "/openai/v1/decisions", "openai_decisions"),
    ("opencode_zen", "systemone", "/systemone/v1/systemone", "system_one"),
    ("opencode_zen", "decisions", "/openai/v1/decisions", "openai_decisions"),
])
def test_decision_endpoints_use_console_paths_without_session_requirement(
        provider, intent, path, protocol):
    adapter = OpenCodeGoAdapter() if provider == "opencode_go" else OpenCodeZenAdapter()
    base = "https://opencode.ai/inference" + (
        "/go" if provider == "opencode_go" else "")
    payload = {"model": "jev-1.14", "state": "decision input",
               "questions": {"urgent": {"type": "noul",
                                             "instructions": "Is this urgent?"}}}
    body = json.dumps(payload).encode()
    path_in = "/v1/systemone" if intent == "systemone" else "/v1/decisions"
    target = SimpleNamespace(
        provider=provider, account=provider + "-account", environment=provider,
        upstream_root=base, base_url="", forwarded_path=path_in,
        extra_headers={})
    route = SimpleNamespace(
        environment=provider, forwarded_path=path_in, upstream_root=base)
    generation = SimpleNamespace(
        provider_adapters={provider: adapter}, environment_adapters={},
        provider_adapter=None)
    handler = SimpleNamespace(path=path_in, headers=Message(), config=None)
    endpoint_policy = resolve_endpoint_policy("POST", route, provider=provider)
    assert endpoint_policy is not None
    assert endpoint_policy.accounting is AccountingPolicy.GENERATION
    plan = SimpleNamespace(
        generation=generation, target=target, route=route,
        target_provider=provider, route_provider=provider,
        principal=SimpleNamespace(name="caller"), endpoint_policy=endpoint_policy)

    shape = build_http_request_shape(
        handler=handler, generation=generation, route=route, target=target,
        method="POST", body=body, route_model="jev-1.14",
        route_model_resolved="jev-1.14", principal_name="caller", plan=plan)
    assert shape.intent == intent
    assert protocol in adapter.capabilities().extras["protocols"]
    request = adapter.build_request(
        shape.canonical, target,
        SimpleNamespace(secret="managed", endpoint_credential_policy=None,
                        managed_route=False))
    assert request.method == "POST"
    assert request.url == base + path
    assert json.loads(request.body) == payload
    assert "x-opencode-session" not in request.headers


@pytest.mark.parametrize("path", ["/v1/systemone", "/v1/decisions"])
def test_decision_routes_are_provider_scoped_and_post_only(path):
    route = SimpleNamespace(environment="openrouter", forwarded_path=path)
    assert resolve_endpoint_policy("POST", route, provider="openrouter") is None
    with pytest.raises(UnsupportedEndpointMethod, match="method GET"):
        resolve_endpoint_policy(
            "GET", SimpleNamespace(environment="opencode_go",
                                   forwarded_path=path),
            provider="opencode_go")
    from gateway.providers.execution import intent_for
    assert intent_for("POST", path, provider="openrouter") is None


@pytest.mark.parametrize(("provider", "intent"), [
    ("opencode_go", "systemone"), ("opencode_go", "decisions"),
    ("opencode_zen", "systemone"), ("opencode_zen", "decisions"),
])
def test_decision_endpoints_reject_streaming_before_dispatch(provider, intent):
    adapter = OpenCodeGoAdapter() if provider == "opencode_go" else OpenCodeZenAdapter()
    path = "/v1/systemone" if intent == "systemone" else "/v1/decisions"
    target = SimpleNamespace(
        provider=provider, account="account", environment=provider,
        upstream_root="https://opencode.ai/inference" + (
            "/go" if provider == "opencode_go" else ""),
        base_url="", forwarded_path=path, extra_headers={})
    route = SimpleNamespace(
        environment=provider, forwarded_path=path,
        upstream_root=target.upstream_root)
    generation = SimpleNamespace(
        provider_adapters={provider: adapter}, environment_adapters={},
        provider_adapter=None)
    handler = SimpleNamespace(path=path, headers=Message(), config=None)
    plan = SimpleNamespace(
        generation=generation, target=target, route=route,
        target_provider=provider, route_provider=provider,
        principal=SimpleNamespace(name="caller"), endpoint_policy=None)
    body = b'{"model":"jev-1.14","state":"input","questions":{},"stream":true}'
    with pytest.raises(OpenCodeRequestValidationError,
                       match="do not support streaming"):
        build_http_request_shape(
            handler=handler, generation=generation, route=route, target=target,
            method="POST", body=body, route_model="jev-1.14",
            route_model_resolved="jev-1.14", principal_name="caller", plan=plan)


@pytest.mark.parametrize("path", ["/v1/systemone", "/v1/decisions"])
def test_legacy_zen_profile_rejects_decision_protocols(path):
    adapter = OpenCodeZenAdapter()
    target = SimpleNamespace(
        provider="opencode_zen", account="zen-account", environment="zen",
        upstream_root="https://opencode.ai/zen/v1",
        base_url="https://opencode.ai/zen/v1", forwarded_path=path,
        extra_headers={})
    route = SimpleNamespace(
        environment="zen", forwarded_path=path,
        upstream_root=target.upstream_root)
    generation = SimpleNamespace(
        provider_adapters={"opencode_zen": adapter}, environment_adapters={},
        provider_adapter=None)
    handler = SimpleNamespace(path=path, headers=Message(), config=None)
    plan = SimpleNamespace(
        generation=generation, target=target, route=route,
        target_provider="opencode_zen", route_provider="opencode_zen",
        principal=SimpleNamespace(name="caller"), endpoint_policy=None)
    with pytest.raises(OpenCodeRequestValidationError, match="profile does not support"):
        build_http_request_shape(
            handler=handler, generation=generation, route=route, target=target,
            method="POST", body=b'{"model":"jev-1.14","state":"input"}',
            route_model="jev-1.14", route_model_resolved="jev-1.14",
            principal_name="caller", plan=plan)


def test_opencode_go_embeddings_does_not_require_session_header():
    adapter = OpenCodeGoAdapter()
    request = adapter.build_request(
        CanonicalRequest(
            endpoint="embeddings", model="embed-model", payload={
                "model": "embed-model", "input": "hello",
            }),
        SimpleNamespace(base_url="https://opencode.ai/inference/go",
                        extra_headers={}),
        SimpleNamespace(secret="managed", endpoint_credential_policy=None,
                        managed_route=False))
    assert request.url == "https://opencode.ai/inference/go/openai/v1/embeddings"
    assert "x-opencode-session" not in request.headers


def test_legacy_zen_profile_rejects_embeddings_from_capability_contract():
    path = "/v1/embeddings"
    adapter = OpenCodeZenAdapter()
    base = "https://opencode.ai/zen/v1"
    generation = SimpleNamespace(
        provider_adapters={"opencode_zen": adapter}, environment_adapters={},
        provider_adapter=None)
    target = SimpleNamespace(
        provider="opencode_zen", account="zen-account", environment="zen",
        upstream_root=base, base_url=base, forwarded_path=path,
        extra_headers={})
    route = SimpleNamespace(environment="zen", forwarded_path=path,
                            upstream_root=base)
    handler = SimpleNamespace(path=path, headers=Message(), config=None)
    plan = SimpleNamespace(
        generation=generation, target=target, route=route,
        target_provider="opencode_zen", route_provider="opencode_zen",
        principal=SimpleNamespace(name="caller"), endpoint_policy=None)
    with pytest.raises(OpenCodeRequestValidationError,
                       match="profile does not support embeddings"):
        build_http_request_shape(
            handler=handler, generation=generation, route=route, target=target,
            method="POST", body=b'{"model":"m","input":"x"}',
            route_model="m", route_model_resolved="m", principal_name="caller",
            plan=plan)


def test_gemini_path_stream_operation_cannot_be_overridden_by_body():
    path = "/v1beta/models/gemini-4-argon:generateContent"
    adapter = OpenCodeGoAdapter()
    generation = SimpleNamespace(
        provider_adapters={"opencode_go": adapter}, environment_adapters={},
        provider_adapter=None)
    target = SimpleNamespace(
        provider="opencode_go", account="go-account", environment="go",
        upstream_root="https://opencode.ai/inference/go", base_url="",
        forwarded_path=path, extra_headers={})
    route = SimpleNamespace(environment="go", forwarded_path=path,
                            upstream_root=target.upstream_root)
    handler = SimpleNamespace(path=path, headers=Message(), config=None)
    plan = SimpleNamespace(
        generation=generation, target=target, route=route,
        target_provider="opencode_go", route_provider="opencode_go",
        principal=SimpleNamespace(name="caller"), endpoint_policy=None)
    with pytest.raises(OpenCodeRequestValidationError,
                       match="must match the endpoint path"):
        build_http_request_shape(
            handler=handler, generation=generation, route=route, target=target,
            method="POST",
            body=b'{"contents":[],"stream":true}', route_model="m",
            route_model_resolved="m", principal_name="caller", plan=plan)


def test_gemini_request_shape_uses_bound_model_and_open_code_namespace():
    path = "/v1beta/models/requested-name:streamGenerateContent"
    headers = Message()
    headers["x-opencode-session"] = "conversation-1"
    headers["Content-Type"] = "application/json"
    body = json.dumps({
        "contents": [{"parts": [{"text": "hi"}]}],
        "generationConfig": {"temperature": 0.2},
    }).encode()
    adapter = OpenCodeGoAdapter()
    generation = SimpleNamespace(
        provider_adapters={"opencode_go": adapter},
        environment_adapters={}, provider_adapter=None)
    target = SimpleNamespace(
        provider="opencode_go", account="go-account", environment="go",
        upstream_root="https://opencode.ai/inference/go", base_url="",
        forwarded_path=path, extra_headers={})
    route = SimpleNamespace(
        environment="go", forwarded_path=path,
        upstream_root="https://opencode.ai/inference/go")
    handler = SimpleNamespace(path=path, headers=headers, config=None)
    plan = SimpleNamespace(
        generation=generation, target=target, route=route,
        target_provider="opencode_go", route_provider="opencode_go",
        principal=SimpleNamespace(name="caller"),
        endpoint_policy=resolve_endpoint_policy(
            "POST", SimpleNamespace(environment="go", forwarded_path=path)))

    shape = build_http_request_shape(
        handler=handler, generation=generation, route=route, target=target,
        method="POST", body=body, route_model="upstream-gemini-name",
        route_model_resolved="requested-name", principal_name="caller",
        plan=plan)
    assert shape.intent == "gemini"
    assert shape.wants_stream is True
    assert shape.canonical.model == "upstream-gemini-name"
    assert "model" not in shape.canonical.payload
    request = adapter.build_request(
        shape.canonical, target,
        SimpleNamespace(secret="managed", endpoint_credential_policy=None,
                        managed_route=False))
    assert request.url.endswith(
        "/google/v1beta/models/upstream-gemini-name:streamGenerateContent")
    assert "x-opencode-session" in request.headers


def test_gemini_path_model_cannot_be_overridden_by_body():
    path = "/v1beta/models/gemini-4-argon:generateContent"
    headers = Message()
    same_model_body = json.dumps({
        "model": "gemini-4-argon", "contents": [],
    }).encode()
    handler = SimpleNamespace(
        path=path, headers=headers,
        _read_body=lambda: same_model_body,
        _extract_model=lambda body: json.loads(body).get("model", ""),
    )
    received = {}

    class Coordinator:
        @staticmethod
        def bind_executable_plan(plan, body, raw_model, route_model, method,
                                 session_id=""):
            received.update(body=json.loads(body), model=raw_model)
            return "ok", plan, body, route_model, route_model

    result = prepare_proxy_request(
        handler, Coordinator(), SimpleNamespace(route_provider="opencode_go"),
        "POST")
    assert isinstance(result, PreparedProxyRequest)
    assert result.raw_model == "gemini-4-argon"
    assert "model" not in received["body"]

    handler._read_body = lambda: json.dumps({
        "model": "other-model", "contents": [],
    }).encode()
    denied = prepare_proxy_request(
        handler, Coordinator(), SimpleNamespace(route_provider="opencode_go"),
        "POST")
    assert isinstance(denied, ProxyRequestRejected)
    assert denied.status == 400
    assert received["model"] == "gemini-4-argon"
