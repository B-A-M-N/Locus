"""Canonical endpoint-policy resolution from router-owned route contexts."""

from types import SimpleNamespace

import pytest

from gateway.security.endpoint_policy import (
    AccountingPolicy,
    CredentialPolicy,
    DispatchPolicy,
    UnsupportedEndpointMethod,
    gemini_endpoint_from_path,
    is_local_only,
    resolve_endpoint_policy,
)


def _route(environment, forwarded_path):
    return SimpleNamespace(environment=environment, forwarded_path=forwarded_path)


def test_configured_environment_uses_canonical_inference_template():
    policy = resolve_endpoint_policy(
        "POST", _route("qa-blue", "/v1/chat/completions?trace=1"))

    assert policy is not None
    assert policy.dispatch is DispatchPolicy.UPSTREAM
    assert policy.credential is CredentialPolicy.PROVIDER
    assert policy.accounting is AccountingPolicy.GENERATION
    assert policy.requires_model is True


def test_provider_dialect_and_special_paths_remain_explicit():
    anthropic = resolve_endpoint_policy(
        "POST", _route("team-anthropic", "/anthropic/v1/messages"))
    decisions = resolve_endpoint_policy(
        "POST", _route("team-openrouter", "/api/alpha/decisions"))

    assert anthropic is not None and anthropic.requires_model
    assert decisions is not None and decisions.accounting is AccountingPolicy.GENERATION


def test_embeddings_is_a_metered_model_bound_provider_endpoint():
    policy = resolve_endpoint_policy(
        "POST", _route("go", "/v1/embeddings"), provider="opencode_go")

    assert policy is not None
    assert policy.dispatch is DispatchPolicy.UPSTREAM
    assert policy.credential is CredentialPolicy.PROVIDER
    assert policy.accounting is AccountingPolicy.GENERATION
    assert policy.requires_model is True
    with pytest.raises(UnsupportedEndpointMethod) as error:
        resolve_endpoint_policy("GET", _route("zen", "/v1/embeddings"),
                                provider="opencode_zen")
    assert error.value.allowed_methods == ("POST",)
    assert resolve_endpoint_policy(
        "POST", _route("other", "/v1/embeddings"), provider="openrouter") is None


def test_gemini_model_path_is_a_bound_generation_endpoint():
    path = "/v1beta/models/google%2Fgemini-4-argon:streamGenerateContent"
    assert gemini_endpoint_from_path(path) == (
        "google/gemini-4-argon", "streamGenerateContent")
    policy = resolve_endpoint_policy(
        "POST", _route("go", path), provider="opencode_go")
    assert policy is not None
    assert policy.dispatch is DispatchPolicy.UPSTREAM
    assert policy.credential is CredentialPolicy.PROVIDER
    assert policy.accounting is AccountingPolicy.GENERATION
    assert policy.requires_model
    with pytest.raises(UnsupportedEndpointMethod) as error:
        resolve_endpoint_policy("GET", _route("go", path), provider="opencode_go")
    assert error.value.allowed_methods == ("POST",)
    assert resolve_endpoint_policy(
        "POST", _route("other", path), provider="openrouter") is None
    assert gemini_endpoint_from_path(
        "/v1beta/models/../../secret:generateContent") is None


def test_registered_endpoint_with_wrong_method_is_distinct_from_unknown_path():
    with pytest.raises(UnsupportedEndpointMethod) as error:
        resolve_endpoint_policy("POST", _route("qa-blue", "/v1/models"))
    assert error.value.allowed_methods == ("GET",)

    assert resolve_endpoint_policy(
        "POST", _route("qa-blue", "/v1/not-registered")) is None


def test_batch_detail_policy_remains_local_and_non_billable():
    policy = resolve_endpoint_policy(
        "GET", _route("qa-blue", "/v1/batches/job-123"))

    assert policy is not None
    assert policy.dispatch is DispatchPolicy.LOCAL
    assert policy.credential is CredentialPolicy.NONE
    assert policy.accounting is AccountingPolicy.NON_BILLABLE


def test_batch_submission_registration_is_local_and_non_billable():
    policy = resolve_endpoint_policy(
        "POST", _route("qa-blue", "/v1/batches"))

    assert policy is not None
    assert policy.dispatch is DispatchPolicy.LOCAL
    assert policy.credential is CredentialPolicy.NONE
    assert policy.accounting is AccountingPolicy.NON_BILLABLE
    assert policy.requires_model is False


def test_batch_policy_matches_only_implemented_client_operations():
    detail = resolve_endpoint_policy(
        "GET", _route("qa-blue", "/v1/batches/job-123"))
    cancel = resolve_endpoint_policy(
        "POST", _route("qa-blue", "/v1/batches/job-123/cancel"))

    assert detail is not None and detail.dispatch is DispatchPolicy.LOCAL
    assert cancel is not None and cancel.dispatch is DispatchPolicy.LOCAL
    with pytest.raises(UnsupportedEndpointMethod) as collection:
        resolve_endpoint_policy("GET", _route("qa-blue", "/v1/batches"))
    assert collection.value.allowed_methods == ("POST",)
    with pytest.raises(UnsupportedEndpointMethod) as delete:
        resolve_endpoint_policy("DELETE", _route("qa-blue", "/v1/batches/job-123"))
    assert delete.value.allowed_methods == ("GET",)

    # Results and collection routes are not implemented and must never be
    # advertised as local batch operations by policy.
    assert resolve_endpoint_policy(
        "GET", _route("qa-blue", "/v1/batches/job-123/results")) is None


def test_opencode_go_usage_is_registered_as_local_only_control_path():
    assert is_local_only("/__locus_gateway_opencode_go_usage")
