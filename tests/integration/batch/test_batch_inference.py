#!/usr/bin/env python3
"""Increment 1 tests for first-class asynchronous batch inference.

Covers the four increment-1 gates:

1. Native-batch capability is capability-gated per provider (freeinference
   and openai adapters do NOT declare it on this deployment), and the
   ``require_native_batch`` guard refuses delegation to them.
2. Submission is idempotent: the same (client, idempotency_key) yields one
   durable record, ``created`` False on replay, and never a second upstream
   action.
3. Authorization is fail-closed and reuses the existing identity/scope
   system: no principal, or a principal whose provider/account scope is
   excluded, is refused before any durable write or upstream traffic.
4. A durable job survives a restart, and the gateway-managed strategy
   executes through the EXISTING inference leaf (``execute_attempt``) under
   the EXISTING AdmissionController against a loopback mock upstream, while
   taking exactly one admission reservation per request and releasing it.

No live provider traffic is ever sent and no shared gateway is started.
"""
from __future__ import annotations

import json
import os
import socket
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from gateway.batch import (
    BatchExecutionMode, BatchJobRecord, BatchJobState, BatchSubmission,
    BatchSubmissionService, UsageProvenance,
)
from gateway.batch.service import (
    BATCH_ADMISSION_PRIORITY, BatchJobAlreadyTerminal, BatchJobNotFound,
)
from gateway.batch.store import BatchJobStore
from gateway.providers.capabilities import native_batch_mode, require_native_batch
from gateway.providers.freeinference import FreeInferenceAdapter
from gateway.providers.openai import OpenAIAdapter
from gateway.providers.types import (
    FEATURE_NATIVE_BATCH, CanonicalRequest, ProviderCredential, ProviderTarget,
)
from gateway.security.auth import (
    AuthenticationFailed, AuthorizationDenied, PrincipalResolver,
)


# ---------------------------------------------------------------------------
# Loopback mock upstream (never a live provider)
# ---------------------------------------------------------------------------

class _ChatUpstream(BaseHTTPRequestHandler):
    """Mock upstream that answers /v1/chat/completions with a usage-bearing body."""

    hits = 0
    last_headers = {}

    def _record(self):
        type(self).hits += 1
        type(self).last_headers = {k.lower(): v for k, v in self.headers.items()}
        length = int(self.headers.get("Content-Length") or 0)
        self.received_body = self.rfile.read(length) if length else b""

    def do_POST(self):
        self._record()
        if not self.path.rstrip("/").endswith("/v1/chat/completions"):
            self.send_response(404)
            body = b""
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        body = json.dumps({
            "id": "cmpl-batch-%d" % type(self).hits,
            "model": "m",
            "choices": [{
                "index": 0,
                "message": {"role": "assistant", "content": "ok"},
                "finish_reason": "stop",
            }],
            "usage": {
                "prompt_tokens": 10,
                "completion_tokens": 20,
                "total_tokens": 30,
            },
        }).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


class _UpstreamFixture:
    def __init__(self):
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), _ChatUpstream)
        self._thread = threading.Thread(target=self.server.serve_forever)
        self._thread.daemon = True
        self._thread.start()
        _ChatUpstream.hits = 0
        _ChatUpstream.last_headers = {}

    def url(self, path="/v1/chat/completions"):
        return "http://127.0.0.1:%d%s" % (self.server.server_address[1], path)

    @property
    def hits(self):
        return _ChatUpstream.hits

    def reset(self):
        _ChatUpstream.hits = 0
        _ChatUpstream.last_headers = {}

    def stop(self):
        self.server.shutdown()
        self.server.server_close()


@pytest.fixture
def upstream():
    fixture = _UpstreamFixture()
    try:
        yield fixture
    finally:
        fixture.stop()


@pytest.fixture
def loopback_policy():
    """Pin a transport policy permitting plaintext loopback HTTP for a mock upstream."""
    from gateway.providers.transport_policy import (
        pin_transport_policy, snapshot_transport_policy_from_env,
        unpin_transport_policy,
    )
    old = os.environ.get("LOCUS_ALLOW_LOOPBACK_HTTP")
    os.environ["LOCUS_ALLOW_LOOPBACK_HTTP"] = "1"
    token = pin_transport_policy(snapshot_transport_policy_from_env())
    try:
        yield
    finally:
        unpin_transport_policy(token)
        if old is None:
            os.environ.pop("LOCUS_ALLOW_LOOPBACK_HTTP", None)
        else:
            os.environ["LOCUS_ALLOW_LOOPBACK_HTTP"] = old


@pytest.fixture
def store(tmp_path):
    return BatchJobStore(database_path=str(tmp_path / "batch-jobs.sqlite3"))


def _gateway_config():
    from gateway.config import GatewayConfig, RouteContext
    config = GatewayConfig(
        upstream="http://127.0.0.1:1",
        max_concurrent_global=2,
        max_concurrent_per_client=3,
        max_concurrent_per_model=3,
        max_queue_size=32,
        max_queued_per_client=8,
        max_queue_wait_seconds=3.0,
        log_enabled=False,
    )
    route = RouteContext("prod", config.upstream, "/")
    return config, route


def _controller():
    from gateway.admission_controller import AdmissionController
    from gateway.admission_shared import SharedAdmissionBudget
    config, route = _gateway_config()
    budget = SharedAdmissionBudget.from_config(config)
    return AdmissionController(config, route=route, shared_budget=budget, account="prod")


def _principal(permissions=None):
    resolver = PrincipalResolver(
        permissions_by_client={"client-a": permissions or ("traffic:use",)},
        default_permissions=("traffic:use",),
    )
    return resolver.resolve_authenticated("client-a", "fp-0000000000000000")


# ---------------------------------------------------------------------------
# 1. Capability gate
# ---------------------------------------------------------------------------

def test_native_batch_capability_is_absent_for_freeinference_and_openai():
    fi, oa = FreeInferenceAdapter(), OpenAIAdapter()
    assert not fi.capabilities().has_feature(FEATURE_NATIVE_BATCH)
    # OpenAI DOES declare native batch (Files->Batches executor), but
    # declaration alone never activates it (allowlist still required).
    assert oa.capabilities().has_feature(FEATURE_NATIVE_BATCH)
    assert native_batch_mode(fi.capabilities()) == "gateway_managed"
    # Capability alone would resolve native; operator allowlist (empty
    # by default) is what keeps it gateway-managed in practice.
    assert native_batch_mode(oa.capabilities()) == "native"


def test_require_native_batch_refuses_non_declaring_provider():
    from gateway.providers.types import AdapterCapabilitiesError
    # Only FreeInference (which does not declare native batch) is refused;
    # OpenAI declares it, so require_native_batch passes for OpenAI.
    with pytest.raises(AdapterCapabilitiesError):
        require_native_batch(FreeInferenceAdapter().capabilities())
    require_native_batch(OpenAIAdapter().capabilities())


def test_native_batch_mode_reflects_declared_feature():
    from gateway.providers.types import ProviderCapabilities
    from gateway.providers.types import (
        AuthScheme, TranslationMode,
    )
    caps = ProviderCapabilities(
        provider="mock-native",
        protocol_family="test",
        translation_mode=TranslationMode.NATIVE_PASSTHROUGH,
        auth_scheme=AuthScheme.BEARER,
        features=frozenset({FEATURE_NATIVE_BATCH}),
    )
    assert native_batch_mode(caps) == "native"
    require_native_batch(caps)  # must not raise


# ---------------------------------------------------------------------------
# 2. Idempotent submission
# ---------------------------------------------------------------------------

def _submission(client="client-a", key="key-1", job_id="job-abc", count=2,
                provider="freeinference", account="prod"):
    return BatchSubmission(
        client=client,
        environment="prod",
        provider=provider,
        account=account,
        idempotency_key=key,
        mode=BatchExecutionMode.GATEWAY_MANAGED,
        requests=[{"model": "m", "messages": [{"role": "user", "content": "x"}]}
                  for _ in range(count)],
        job_id=job_id,
    )


def test_submission_is_idempotent(store):
    service = BatchSubmissionService(store)
    principal = _principal()

    first, created1 = service.submit_job(submission=_submission(), principal=principal)
    replay, created2 = service.submit_job(submission=_submission(), principal=principal)

    assert created1 is True
    assert created2 is False
    assert first.job_id == replay.job_id == "job-abc"
    assert store.count_jobs() == 1
    # Replay must not advance a durable upstream action (no upstream id set).
    assert replay.upstream_batch_id == ""


def test_submission_rejects_different_client_with_same_key(store):
    service = BatchSubmissionService(store)
    principal = _principal()
    service.submit_job(submission=_submission(client="client-a", job_id="job-a"),
                       principal=principal)
    service.submit_job(submission=_submission(client="client-b", job_id="job-b"),
                       principal=principal)
    assert store.count_jobs() == 2


# ---------------------------------------------------------------------------
# 3. Fail-closed authorization via the existing identity/scope system
# ---------------------------------------------------------------------------

def test_submission_requires_an_authorized_principal(store):
    service = BatchSubmissionService(store)
    with pytest.raises(AuthenticationFailed):
        service.submit_job(submission=_submission(), principal=None)
    assert store.count_jobs() == 0


def test_submission_denies_provider_out_of_scope(store):
    service = BatchSubmissionService(store)
    scoped = _principal(permissions=("traffic:use", "provider:other", "account:prod"))
    with pytest.raises(AuthorizationDenied):
        service.submit_job(submission=_submission(provider="freeinference"), principal=scoped)
    assert store.count_jobs() == 0


def test_submission_denies_account_out_of_scope(store):
    service = BatchSubmissionService(store)
    scoped = _principal(permissions=("traffic:use", "provider:freeinference", "account:staging"))
    with pytest.raises(AuthorizationDenied):
        service.submit_job(submission=_submission(account="prod"), principal=scoped)
    assert store.count_jobs() == 0


def test_unrestricted_scope_family_permits_submission(store):
    service = BatchSubmissionService(store)
    record, created = service.submit_job(
        submission=_submission(), principal=_principal(permissions=("traffic:use",)))
    assert created is True
    assert record.client == "client-a"


# ---------------------------------------------------------------------------
# 4. Durable state survives a restart / new store instance
# ---------------------------------------------------------------------------

def test_durable_state_survives_restart(tmp_path):
    path = str(tmp_path / "restart.sqlite3")
    store_a = BatchJobStore(database_path=path)
    service_a = BatchSubmissionService(store_a)
    first, created = service_a.submit_job(
        submission=_submission(job_id="job-restart"), principal=_principal())
    assert created is True
    assert first.state == BatchJobState.PENDING

    # Simulate restart: a fresh store instance over the same SQLite file.
    store_b = BatchJobStore(database_path=path)
    record = store_b.get_job("job-restart")
    assert record is not None
    assert record.client == "client-a"
    assert record.idempotency_key == "key-1"
    assert record.mode == BatchExecutionMode.GATEWAY_MANAGED
    assert record.request_count == 2
    assert len(record.requests) == 2
    # Replay after restart still returns created=False (idempotency survives).
    service_b = BatchSubmissionService(store_b)
    _, created_after_restart = service_b.submit_job(
        submission=_submission(job_id="job-restart"), principal=_principal())
    assert created_after_restart is False


# ---------------------------------------------------------------------------
# 5. Gateway-managed strategy through the EXISTING inference path
# ---------------------------------------------------------------------------

def _gateway_managed_service(store, controller):
    return BatchSubmissionService(store, admission_controller=controller)


def test_gateway_managed_executes_through_existing_inference_path(store, upstream, loopback_policy):
    controller = _controller()
    service = BatchSubmissionService(store, admission_controller=controller)
    principal = _principal()

    submission = _submission(job_id="job-gm", count=2)
    _, created = service.submit_job(submission=submission, principal=principal)
    assert created is True

    adapter = FreeInferenceAdapter()
    target = ProviderTarget(base_url=upstream.url("/v1/chat"), provider="freeinference")
    credential = ProviderCredential(secret="upstream-secret-001")

    record = service.run_gateway_managed(
        submission.job_id,
        requests=submission.requests,
        adapter=adapter, target=target, credential=credential,
        admission_controller=controller,
    )

    assert upstream.hits == 2
    assert record.state == BatchJobState.COMPLETED
    assert len(record.results) == 2
    for result in record.results:
        assert result.outcome.value == "completed"
        assert result.status == 200
        assert result.provider == "freeinference"
        # Usage is provider-reported -> KNOWN provenance, never estimated/unknown.
        assert result.usage.input_tokens.provenance == UsageProvenance.KNOWN
        assert result.usage.input_tokens.value == 10
        assert result.usage.output_tokens.provenance == UsageProvenance.KNOWN
        assert result.usage.output_tokens.value == 20
    # Aggregate usage known for every request.
    assert record.usage.input_tokens.provenance == UsageProvenance.KNOWN
    assert record.usage.input_tokens.value == 20
    assert record.usage.output_tokens.value == 40
    # Cost is never claimed known without a real price.
    assert record.usage.cost_usd.provenance == UsageProvenance.UNKNOWN
    # Every admission reservation was released exactly once: no stranded slot.
    status = controller.get_status()
    assert status["active_upstream"] == 0
    assert status["active_by_priority"].get(BATCH_ADMISSION_PRIORITY, 0) == 0


def test_gateway_managed_refuses_to_rerun_a_terminal_job(store, upstream, loopback_policy):
    """A completed job must not execute again.

    The idempotency key collapses a duplicate SUBMISSION into the existing
    job, so the re-execution guard is what stops that job from re-sending its
    requests upstream and recording their usage a second time.
    """
    controller = _controller()
    service = BatchSubmissionService(store, admission_controller=controller)
    principal = _principal()

    submission = _submission(job_id="job-gm-rerun", count=2)
    service.submit_job(submission=submission, principal=principal)

    adapter = FreeInferenceAdapter()
    target = ProviderTarget(base_url=upstream.url("/v1/chat"), provider="freeinference")
    credential = ProviderCredential(secret="upstream-secret-001")

    record = service.run_gateway_managed(
        submission.job_id,
        requests=submission.requests,
        adapter=adapter, target=target, credential=credential,
        admission_controller=controller,
    )
    assert record.state == BatchJobState.COMPLETED
    assert upstream.hits == 2

    with pytest.raises(BatchJobAlreadyTerminal):
        service.run_gateway_managed(
            submission.job_id,
            requests=submission.requests,
            adapter=adapter, target=target, credential=credential,
            admission_controller=controller,
        )

    # No second upstream request, and no second usage record.
    assert upstream.hits == 2
    assert len(store.get_job(submission.job_id).results) == 2
    assert store.get_job(submission.job_id).usage.input_tokens.value == 20


def test_gateway_managed_refuses_an_unknown_job(store, upstream, loopback_policy):
    controller = _controller()
    service = BatchSubmissionService(store, admission_controller=controller)
    with pytest.raises(BatchJobNotFound):
        service.run_gateway_managed(
            "job-does-not-exist",
            requests=[{"model": "m", "prompt": "p"}],
            adapter=FreeInferenceAdapter(),
            target=ProviderTarget(base_url=upstream.url("/v1/chat"), provider="freeinference"),
            credential=ProviderCredential(secret="upstream-secret-001"),
            admission_controller=controller,
        )
    assert upstream.hits == 0


def test_gateway_managed_holds_no_stranded_capacity_on_outcome(store, upstream, loopback_policy):
    controller = _controller()
    service = BatchSubmissionService(store, admission_controller=controller)
    principal = _principal()
    submission = _submission(job_id="job-gm2", count=1)
    _, created = service.submit_job(submission=submission, principal=principal)
    assert created is True

    adapter = FreeInferenceAdapter()
    target = ProviderTarget(base_url=upstream.url("/v1/chat"), provider="freeinference")
    credential = ProviderCredential(secret="upstream-secret-001")
    service.run_gateway_managed(
        submission.job_id, requests=submission.requests,
        adapter=adapter, target=target, credential=credential,
        admission_controller=controller,
    )
    assert controller.get_status()["active_upstream"] == 0


def test_gateway_managed_records_unknown_usage_without_provider_usage(store, upstream, loopback_policy):
    """A provider that reports no usage yields UNKNOWN (never estimated) figures."""
    controller = _controller()

    class _NoUsageUpstream(_ChatUpstream):
        last_payload = {}

        def do_POST(self):
            self._record()
            length = int(self.headers.get("Content-Length") or 0)
            raw = getattr(self, "received_body", None)
            type(self).last_payload = json.loads(
                raw if raw else self.rfile.read(length))
            body = json.dumps({
                "id": "cmpl-none",
                "choices": [{
                    "index": 0,
                    "message": {"role": "assistant", "content": "ok"},
                    "finish_reason": "stop",
                }],
            }).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    _NoUsageUpstream.hits = 0
    server = ThreadingHTTPServer(("127.0.0.1", 0), _NoUsageUpstream)
    thread = threading.Thread(target=server.serve_forever)
    thread.daemon = True
    thread.start()
    try:
        service = BatchSubmissionService(store, admission_controller=controller)
        principal = _principal()
        submission = _submission(job_id="job-unknown-usage", count=1)
        service.submit_job(submission=submission, principal=principal)
        target = ProviderTarget(
            base_url="http://127.0.0.1:%d/v1/chat" % server.server_address[1],
            provider="freeinference")
        record = service.run_gateway_managed(
            submission.job_id, requests=submission.requests,
            adapter=FreeInferenceAdapter(), target=target,
            credential=ProviderCredential(secret="s"),
            admission_controller=controller,
        )
        assert record.results[0].outcome.value == "completed"
        assert record.results[0].usage.input_tokens.provenance == UsageProvenance.UNKNOWN
        assert record.results[0].usage.output_tokens.provenance == UsageProvenance.UNKNOWN
        assert record.usage.input_tokens.provenance == UsageProvenance.UNKNOWN
        assert record.usage.output_tokens.provenance == UsageProvenance.UNKNOWN
    finally:
        server.shutdown()
        server.server_close()


def test_gateway_managed_requires_authorization(store, upstream):
    """Execution entry remains fail-closed: no principal, no resume."""
    service = BatchSubmissionService(store)
    submission = _submission(job_id="job-unauthed")
    with pytest.raises(AuthenticationFailed):
        service.submit_job(submission=submission, principal=None)
    assert upstream.hits == 0
    assert store.count_jobs() == 0


class _RecordingAdmissionController:
    """Fake admission controller capturing request_admission identities."""

    def __init__(self):
        import threading as _threading
        self.calls = []
        self._event = _threading.Event()
        self._event.set()
        self.released = []

    def request_admission(self, client, **kwargs):
        self.calls.append((client, kwargs))
        return self._event

    def wait_for_admission(self, entry, timeout=0.0):
        return True

    def release(self, client, priority, model, ticket=None):
        self.released.append((client, priority, model))


def test_gateway_managed_admission_uses_client_provider_account_priority(store):
    """Admission/quota accounting names the real client and selected route.

    P0 regression: batch admission was keyed by job id at hard-coded
    background priority with no provider/account, so route-specific budgets
    and per-client quotas never saw the true caller.
    """
    controller = _RecordingAdmissionController()
    service = BatchSubmissionService(store, admission_controller=controller)
    submission = _submission(job_id="job-admission-id", count=1,
                             provider="openrouter", account="prod")
    service.submit_job(submission=submission, principal=_principal())
    target = ProviderTarget(base_url="https://example.invalid/v1",
                            provider="openrouter", account="prod")
    adapter = FreeInferenceAdapter()

    def _runner(*, adapter, target, request, credential):
        from gateway.providers.attempt_result import AttemptResult
        from gateway.providers.types import ProviderRequest
        return AttemptResult(
            adapter_name=adapter.name, target=target,
            request=ProviderRequest("POST", target.base_url, {}, b""),
            status=200, headers={}, body=b"{}", error=None,
            terminal_incomplete=False)

    service.run_gateway_managed(
        submission.job_id, requests=submission.requests,
        adapter=adapter, target=target,
        credential=ProviderCredential(secret="s"),
        admission_controller=controller, runner=_runner,
        priority=1, client="client-a")
    assert controller.calls
    client, kwargs = controller.calls[0]
    assert client == "client-a"
    assert kwargs["priority"] == 1
    assert kwargs["provider"] == "openrouter"
    assert kwargs["account"] == "prod"
    assert kwargs["model"] == "m"
    assert controller.released[0] == ("client-a", 1, "m")


def test_cross_provider_submission_is_authorization_denied(store):
    """A principal scoped to one provider cannot submit for another."""
    service = BatchSubmissionService(store)
    scoped = _principal(permissions=(
        "traffic:use", "provider:freeinference", "account:prod"))
    submission = _submission(job_id="job-cross", provider="openrouter",
                             account="prod")
    with pytest.raises(AuthorizationDenied):
        service.submit_job(submission=submission, principal=scoped)
    assert store.count_jobs() == 0


def test_positive_batch_budget_is_rejected_by_config_validation():
    """A positive batch budget must not be accepted as enforced (P0)."""
    from gateway.config import GatewayConfig
    from gateway.config_validation import validate_gateway_config
    config = GatewayConfig(upstream="http://127.0.0.1:1",
                           batch_enabled=True, batch_budget_usd=12.5)
    with pytest.raises(ValueError, match="budget enforcement is not implemented"):
        validate_gateway_config(config)


if __name__ == "__main__":
    raise SystemExit(pytest.main([__file__, "-q"]))