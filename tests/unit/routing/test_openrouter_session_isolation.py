"""F-01 regression: no unscoped OpenRouter session identifier on the wire.

Each case builds the request shape at ``build_http_request_shape`` and then
serializes the FINAL provider request through the real adapter, asserting the
client's original identifier appears nowhere in headers or body.
"""

from __future__ import annotations

import json
from http.client import HTTPMessage
from types import SimpleNamespace

import pytest

from gateway.providers import ProviderCredential, ProviderTarget
from gateway.providers.openrouter import OpenRouterAdapter
from gateway.runtime import http_request_setup
from gateway.runtime.http_request_setup import (
    SessionIsolationError, build_http_request_shape,
)

BASE = "https://openrouter.example"
CHAT = "/v1/chat/completions"
RESPONSES = "/v1/responses"
RAW = "client-session-ABC123"


def _handler(path, header_pairs=()):
    headers = HTTPMessage()
    for key, value in header_pairs:
        headers[key] = value
    return SimpleNamespace(path=path, headers=headers, config=None)


def _wire(path, payload, header_pairs=(), *, adapter=True, principal="p1"):
    adapter_obj = OpenRouterAdapter() if adapter else None
    generation = SimpleNamespace(
        provider_adapters={"openrouter": adapter_obj} if adapter else {},
        environment_adapters={}, provider_adapter=None)
    target = SimpleNamespace(
        provider="openrouter", account="acct", upstream_root=BASE,
        forwarded_path=path)
    body = payload if isinstance(payload, bytes) else json.dumps(payload).encode()
    shape = build_http_request_shape(
        handler=_handler(path, header_pairs), generation=generation,
        route=SimpleNamespace(environment="or", forwarded_path=path,
                              upstream_root=BASE),
        target=target, method="POST", body=body, route_model="m",
        route_model_resolved="m", principal_name=principal)
    if shape.verbatim:
        from gateway.providers.passthrough import PassthroughAdapter
        sender, canonical = PassthroughAdapter(), shape.canonical
    else:
        sender, canonical = shape.adapter, shape.canonical
    request = sender.build_request(
        canonical, ProviderTarget(base_url=BASE, provider="openrouter",
                                  account="acct"),
        ProviderCredential(secret="sk-or-test", provider="openrouter",
                           account="acct"))
    headers = {str(k).lower(): v for k, v in request.headers.items()}
    return headers, bytes(request.body or b"")


def _sessions(headers, body):
    try:
        parsed = json.loads(body) if body else {}
    except ValueError:
        parsed = {}
    return headers.get("x-session-id"), (
        parsed.get("session_id") if isinstance(parsed, dict) else None)


def _assert_scoped(headers, body, raw=RAW):
    assert raw.encode() not in body
    assert all(raw not in str(v) for v in headers.values())
    header_value, body_value = _sessions(headers, body)
    for value in (header_value, body_value):
        assert value is None or str(value).startswith("locus-")


MSG = [{"role": "user", "content": "hi"}]
CASES = [
    (CHAT, {"model": "m", "messages": MSG}),
    (RESPONSES, {"model": "m", "input": "hi"}),
]


@pytest.mark.parametrize("path,base", CASES)
def test_valid_body_session_is_replaced_by_scoped_value(path, base):
    headers, body = _wire(path, dict(base, session_id=RAW))
    _assert_scoped(headers, body)
    assert _sessions(headers, body)[1].startswith("locus-")


@pytest.mark.parametrize("path,base", CASES)
def test_valid_header_session_is_scoped(path, base):
    headers, body = _wire(path, base, [("x-session-id", RAW)])
    _assert_scoped(headers, body)
    assert headers["x-session-id"].startswith("locus-")


@pytest.mark.parametrize("path,base", CASES)
@pytest.mark.parametrize("bad", [
    "has space", "x" * 257, "tab\there", "newline\nid", "uni\u00e9code",
    "", "   ", 12345, ["a"], {"k": "v"}, True, None])
def test_invalid_body_session_never_reaches_upstream(path, base, bad):
    headers, body = _wire(path, dict(base, session_id=bad))
    assert b"session_id" not in body
    assert "x-session-id" not in headers
    assert (str(bad).encode() not in body) or not str(bad).strip()


@pytest.mark.parametrize("path,base", CASES)
def test_invalid_body_with_valid_header_is_replaced_not_kept(path, base):
    headers, body = _wire(path, dict(base, session_id="bad value"),
                          [("x-session-id", RAW)])
    _assert_scoped(headers, body)
    assert b"bad value" not in body


@pytest.mark.parametrize("path,base", CASES)
def test_duplicate_session_headers_are_ambiguous_and_dropped(path, base):
    headers, body = _wire(path, base,
                          [("x-session-id", RAW), ("x-session-id", "other-1")])
    assert "x-session-id" not in headers
    assert RAW.encode() not in body and b"other-1" not in body


@pytest.mark.parametrize("path,base", CASES)
def test_no_session_request_is_unchanged(path, base):
    headers, body = _wire(path, base)
    assert "x-session-id" not in headers
    assert b"session_id" not in body


def test_scope_binding_differs_per_principal():
    a = _wire(CHAT, dict(CASES[0][1], session_id=RAW), principal="a")
    b = _wire(CHAT, dict(CASES[0][1], session_id=RAW), principal="b")
    assert _sessions(*a)[1] != _sessions(*b)[1]


@pytest.mark.parametrize("session", [RAW, "bad value", 7])
def test_verbatim_path_never_forwards_raw_body_session(session):
    payload = {"model": "m", "messages": MSG, "session_id": session}
    headers, body = _wire(CHAT, payload, [("x-session-id", RAW)], adapter=False)
    assert RAW.encode() not in body
    assert b"bad value" not in body
    assert all(RAW not in str(v) for v in headers.values())
    assert b'"session_id": 7' not in body


def test_verbatim_unmapped_endpoint_with_body_session():
    payload = {"model": "m", "input": "x", "session_id": RAW}
    headers, body = _wire("/v1/embeddings", payload, adapter=True)
    assert RAW.encode() not in body
    assert all(RAW not in str(v) for v in headers.values())


def test_faulted_derivation_is_typed_predispatch_error(monkeypatch):
    import gateway.router.affinity as affinity

    def boom(**_kw):
        raise RuntimeError("hmac failure")

    monkeypatch.setattr(affinity, "derive_openrouter_session_id", boom)
    with pytest.raises(SessionIsolationError):
        _wire(CHAT, dict(CASES[0][1], session_id=RAW))
    monkeypatch.setattr(
        affinity, "derive_openrouter_session_id", lambda **_kw: "")
    with pytest.raises(SessionIsolationError):
        _wire(CHAT, dict(CASES[0][1], session_id=RAW))
    # No session supplied: derivation is never attempted, so no failure.
    _wire(CHAT, CASES[0][1])


def test_error_type_is_predispatch_validation():
    from gateway.providers.types import PreDispatchValidationError
    assert issubclass(SessionIsolationError, PreDispatchValidationError)
    assert http_request_setup.isolate_openrouter_session


def _opencode_wire(payload, header_pairs=(), *, provider="opencode_go",
                   account="acct", principal="caller", logical_id="request-1"):
    from gateway.providers.aggregators import OpenCodeGoAdapter, OpenCodeZenAdapter

    path = ("/v1/responses" if "input" in payload
            else "/v1/chat/completions")
    adapter = OpenCodeGoAdapter() if provider == "opencode_go" else OpenCodeZenAdapter()
    base = ("https://opencode.ai/inference/go" if provider == "opencode_go"
            else "https://opencode.ai/inference")
    generation = SimpleNamespace(
        provider_adapters={provider: adapter}, environment_adapters={},
        provider_adapter=None)
    target = SimpleNamespace(
        provider=provider, account=account, upstream_root=base,
        forwarded_path=path)
    plan = SimpleNamespace(logical_request_id=logical_id)
    shape = build_http_request_shape(
        handler=_handler(path, header_pairs), generation=generation,
        route=SimpleNamespace(environment=provider, forwarded_path=path,
                              upstream_root=base), target=target,
        method="POST", body=json.dumps(payload).encode(), route_model="m",
        route_model_resolved="m", principal_name=principal, plan=plan)
    request = shape.adapter.build_request(
        shape.canonical,
        ProviderTarget(base_url=base, provider=provider, account=account),
        ProviderCredential(secret="provider-secret", provider=provider,
                           account=account))
    return ({str(k).lower(): v for k, v in request.headers.items()},
            bytes(request.body))


def test_opencode_session_is_namespaced_and_raw_value_is_removed():
    headers, body = _opencode_wire(
        {"model": "m", "messages": MSG},
        [("x-opencode-session", "native-ses-1")])
    assert RAW.encode() not in body
    assert b"native-ses-1" not in body
    derived = headers["x-opencode-session"]
    assert derived.startswith("locus-")
    assert derived != RAW and derived != "native-ses-1"
    same = _opencode_wire(
        {"model": "m", "messages": MSG},
        [("x-opencode-session", "native-ses-1")])[0]["x-opencode-session"]
    other_caller = _opencode_wire(
        {"model": "m", "messages": MSG},
        [("x-opencode-session", "native-ses-1")], principal="other")[0]["x-opencode-session"]
    other_account = _opencode_wire(
        {"model": "m", "messages": MSG},
        [("x-opencode-session", "native-ses-1")], account="other-account")[0]["x-opencode-session"]
    assert same == derived
    assert other_caller != derived
    assert other_account != derived
    body_headers, sanitized_body = _opencode_wire(
        {"model": "m", "messages": MSG, "session_id": RAW})
    assert b"session_id" not in sanitized_body
    assert RAW.encode() not in sanitized_body
    assert body_headers["x-opencode-session"] != RAW


def test_opencode_go_requires_caller_session_and_keeps_it_stable_across_requests():
    from gateway.providers.types import AdapterCapabilitiesError

    with pytest.raises(AdapterCapabilitiesError, match="requires a validated session"):
        _opencode_wire({"model": "m", "messages": MSG})
    a = _opencode_wire(
        {"model": "m", "messages": MSG},
        [("x-opencode-session", "conversation-1")])[0]["x-opencode-session"]
    b = _opencode_wire(
        {"model": "m", "messages": MSG},
        [("x-opencode-session", "conversation-1")], logical_id="request-2")[0]["x-opencode-session"]
    assert a == b


@pytest.mark.parametrize("header", [
    ("x-opencode-session", "native-1"),
    ("x-session-id", "native-1"),
    ("x-claude-code-session-id", "native-1"),
    ("session-id", "native-1"),
])
def test_opencode_accepts_supported_native_session_headers(header):
    headers, _ = _opencode_wire(
        {"model": "m", "messages": MSG}, [header])
    assert headers["x-opencode-session"].startswith("locus-")
    assert headers["x-opencode-session"] != header[1]


def test_opencode_accepts_codex_responses_session_metadata():
    headers, body = _opencode_wire({
        "model": "m", "input": "hi",
        "client_metadata": {"session_id": "codex-thread-1"},
    })
    assert headers["x-opencode-session"].startswith("locus-")
    assert headers["x-opencode-session"] != "codex-thread-1"
    assert b"codex-thread-1" not in body


@pytest.mark.parametrize("body", [b"not-json", b"[]", b"null"])
def test_opencode_malformed_or_non_object_body_is_rejected_before_passthrough(body):
    from gateway.providers.aggregators import OpenCodeGoAdapter
    from gateway.runtime.http_request_setup import OpenCodeRequestValidationError

    path = "/v1/chat/completions"
    base = "https://opencode.ai/inference/go"
    generation = SimpleNamespace(
        provider_adapters={"opencode_go": OpenCodeGoAdapter()},
        environment_adapters={}, provider_adapter=None)
    target = SimpleNamespace(
        provider="opencode_go", account="acct", upstream_root=base,
        forwarded_path=path)
    with pytest.raises(OpenCodeRequestValidationError):
        build_http_request_shape(
            handler=_handler(path), generation=generation,
            route=SimpleNamespace(environment="opencode_go",
                                  forwarded_path=path, upstream_root=base),
            target=target, method="POST", body=body,
            route_model="m", route_model_resolved="m", principal_name="caller")
