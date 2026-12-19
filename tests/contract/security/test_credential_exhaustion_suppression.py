"""P0-1 end-to-end: provider-confirmed exhaustion suppresses only the
affected credential identity.

First request with key A receives a definitive quota-exhausted response
and the coordinator records it against A's exact identity. The next
request using A is rejected locally before dispatch (upstream never
contacted again). An independent key B remains usable.
"""

from types import SimpleNamespace
import uuid

import pytest

from gateway.credentials.health import default_registry
from gateway.providers.base import ProviderError, ProviderErrorKind
from gateway.providers.execution import AttemptResult
from gateway.runtime.context import RequestPlan, RequestResources
from gateway.runtime.coordinator import RequestCoordinator
from gateway.transport import OutcomeEvidence


def _plan():
    generation = SimpleNamespace(accounting_service=None, config=None)
    route = SimpleNamespace(environment="test-env")
    return RequestPlan(
        logical_request_id="lreq-e2e-1",
        generation=generation,
        route=route,
        principal=SimpleNamespace(name="client-a", permissions=()),
    )


def _run(plan, execute, **kwargs):
    resources = RequestResources()
    coord = RequestCoordinator(handler=SimpleNamespace())
    kwargs.setdefault("adapter", SimpleNamespace(name="fake-adapter"))
    kwargs.setdefault("target", SimpleNamespace(provider="p1"))
    kwargs.setdefault("request", SimpleNamespace(kind="fake"))
    kwargs.setdefault("credential", SimpleNamespace(secret="s3cr3t"))
    kwargs.setdefault("max_attempts", 1)
    with resources:
        return coord.execute_logical_request(plan, resources, execute=execute,
                                             **kwargs)


def _quota_hit():
    return AttemptResult(
        adapter_name="fake-adapter",
        target=SimpleNamespace(provider="p1"),
        request=SimpleNamespace(kind="fake"),
        status=403,
        error=ProviderError(kind=ProviderErrorKind.QUOTA_EXHAUSTED,
                            message="daily key limit exceeded"),
        evidence=OutcomeEvidence.EXECUTED)


def _ok():
    return AttemptResult(adapter_name="fake-adapter",
                         target=SimpleNamespace(provider="p1"),
                         request=SimpleNamespace(kind="fake"),
                         status=200)


def test_quota_exhaustion_blocks_only_the_affected_key():
    tag = uuid.uuid4().hex[:8]
    key_a = "e2e-key-A-%s" % tag
    key_b = "e2e-key-B-%s" % tag
    calls = {"a": 0, "b": 0}

    def execute(**kw):
        raise AssertionError("must be replaced per request")

    # 1. First request with key A: upstream confirms quota exhaustion.
    def execute_a(**kw):
        calls["a"] += 1
        return _quota_hit()

    registry = default_registry()
    assert registry.dispatchable(key_a)[0] is True
    out1 = _run(_plan(), execute_a, credential_id=key_a,
                credential_version="1")
    assert out1.status == "failed"
    assert calls["a"] == 1
    ok, state, _ = registry.dispatchable(key_a)
    assert ok is False, "key A must be locally ineligible after 403 quota"
    assert state == "quota_exhausted"

    # 2. Same key A again: rejected before dispatch, no upstream call,
    # evidence NOT_SENT, no replay.
    def execute_never(**kw):
        calls["a"] += 1
        return _ok()

    out2 = _run(_plan(), execute_never, credential_id=key_a,
                credential_version="1")
    assert out2.status == "failed"
    assert calls["a"] == 1, "exhausted key must not reach upstream again"
    assert out2.result.evidence == OutcomeEvidence.NOT_SENT

    # 3. Independent key B: unaffected, dispatches and succeeds.
    def execute_b(**kw):
        calls["b"] += 1
        return _ok()

    out3 = _run(_plan(), execute_b, credential_id=key_b,
                credential_version="1")
    assert out3.status == "completed"
    assert calls["b"] == 1


def test_rotation_version_is_not_blocked_by_old_version_exhaustion():
    """Sticky provider feedback belongs to the exact leased key version."""
    tag = uuid.uuid4().hex[:8]
    credential_id = "managed-rotating-%s" % tag
    calls = {"v1": 0, "v2": 0}

    def old_version(**_kwargs):
        calls["v1"] += 1
        return _quota_hit()

    registry = default_registry()
    first = _run(_plan(), old_version, credential_id=credential_id,
                 credential_version="1")
    assert first.status == "failed"
    assert calls["v1"] == 1
    assert registry.dispatchable(
        credential_id, credential_version="1")[0] is False
    assert registry.dispatchable(
        credential_id, credential_version="2")[0] is True

    def new_version(**_kwargs):
        calls["v2"] += 1
        return _ok()

    promoted = _run(_plan(), new_version, credential_id=credential_id,
                    credential_version="2")
    assert promoted.status == "completed"
    assert calls == {"v1": 1, "v2": 1}
    assert registry.dispatchable(
        credential_id, credential_version="2")[0] is True

    # The old sticky result remains attached to v1, including after v2 has
    # succeeded; a stale in-flight v1 attempt cannot poison or clear v2.
    blocked = _run(_plan(), new_version, credential_id=credential_id,
                   credential_version="1")
    assert blocked.status == "failed"
    assert blocked.result.evidence == OutcomeEvidence.NOT_SENT
    assert calls == {"v1": 1, "v2": 1}
    assert registry.dispatchable(
        credential_id, credential_version="2")[0] is True


def _auth_hit():
    return AttemptResult(
        adapter_name="fake-adapter",
        target=SimpleNamespace(provider="p1"),
        request=SimpleNamespace(kind="fake"),
        status=401,
        error=ProviderError(kind=ProviderErrorKind.AUTH_FAILURE,
                            message="invalid api key"),
        evidence=OutcomeEvidence.EXECUTED)


def test_auth_failure_blocks_only_the_affected_key():
    """P1-13: an HTTP 401 refuses subsequent same-identity requests
    locally (no upstream contact) while another identity is unaffected."""
    tag = uuid.uuid4().hex[:8]
    key_a = "auth-key-A-%s" % tag
    key_b = "auth-key-B-%s" % tag
    calls = {"a": 0, "b": 0}

    def execute_a(**kw):
        calls["a"] += 1
        return _auth_hit()

    registry = default_registry()
    assert registry.dispatchable(key_a)[0] is True
    out1 = _run(_plan(), execute_a, credential_id=key_a,
                credential_version="1")
    assert out1.status == "failed"
    assert calls["a"] == 1
    ok, state, _ = registry.dispatchable(key_a)
    assert ok is False, "key A must be locally ineligible after 401"
    assert state == "auth_failed"

    def execute_never(**kw):
        calls["a"] += 1
        return _ok()

    out2 = _run(_plan(), execute_never, credential_id=key_a,
                credential_version="1")
    assert out2.status == "failed"
    assert calls["a"] == 1, "revoked key must not reach upstream again"
    assert out2.result.evidence == OutcomeEvidence.NOT_SENT

    def execute_b(**kw):
        calls["b"] += 1
        return _ok()

    out3 = _run(_plan(), execute_b, credential_id=key_b,
                credential_version="1")
    assert out3.status == "completed"
    assert calls["b"] == 1


def test_health_check_exception_releases_lease_exactly_once(monkeypatch):
    """P0-2: a raising health check on a strict env refuses without
    leaking the managed lease (in-flight count returns to baseline)."""
    from gateway.credentials.health import default_registry
    from gateway.credentials.manager import CredentialManager
    from gateway.credentials.resolution import (
        ManagedCredentialUnavailable, resolve_credential_binding)

    mgr = CredentialManager()
    record = mgr.register(provider="p9", account="a9", secret="s9")
    baseline = mgr.inflight_count(record.credential_id, record.version)

    def boom(identity):
        raise RuntimeError("health store exploded")

    monkeypatch.setattr(default_registry(), "dispatchable", boom)
    with pytest.raises(ManagedCredentialUnavailable):
        resolve_credential_binding(
            mgr, "p9", "a9",
            environment="jev",  # managed-only strict env
            provider_id="p9",
            allow_passthrough=False)
    assert mgr.inflight_count(
        record.credential_id, record.version) == baseline
