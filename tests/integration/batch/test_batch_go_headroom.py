"""Go-authoritative background permit for native batch (synthetic, no sidecar).

When the request's capacity mode is ``go``,
``ForegroundHeadroomGuard.acquire`` must admit the background
submission through the pinned Go authority (via
``gateway.runtime.coordinator_admission.capacity_authority_for``)
instead of the Python-only ``HeadroomPermit`` reservation, hold that
Go permit across the provider submission handoff, and release it on
provider-handoff completion. A failed submission must settle the
permit (no leak). The Python-mode path is unchanged.

A fake Go authority stands in for the sidecar client; a scripted
loopback transport stands in for the provider. No sockets, no live
traffic.
"""
from __future__ import annotations

import json
from types import SimpleNamespace

import pytest

from gateway.batch import (
    BatchExecutionMode, BatchJobState, BatchSubmission, BatchSubmissionService,
)
from gateway.batch.headroom import (
    ForegroundHeadroomGuard, GoHeadroomPermit, HeadroomPermit,
)
from gateway.batch.native_common import (
    BatchHeadroomNotConfigured, BatchHeadroomUnavailable,
    BatchProviderRetryableError,
)
from gateway.batch.openai_executor import OpenAINativeBatchExecutor
from gateway.batch.store import BatchExecutorAuthority, BatchJobStore
from gateway.config import GatewayConfig
from gateway.providers.types import (
    FEATURE_NATIVE_BATCH, AuthScheme, ProviderCapabilities, TranslationMode,
)
from gateway.runtime.capacity_authority import (
    AcquireResult, CancelResult, CapacityAuthorityError, ReleaseResult,
)
from gateway.security.auth import PrincipalResolver

OPENAI_REQUESTS = [
    {"model": "gpt-x", "input": "hello"},
]


def _caps():
    return ProviderCapabilities(
        provider="openai", protocol_family="test",
        translation_mode=TranslationMode.NATIVE_PASSTHROUGH,
        auth_scheme=AuthScheme.BEARER,
        features=frozenset({FEATURE_NATIVE_BATCH}))


def _principal():
    resolver = PrincipalResolver(
        permissions_by_client={"client-a": ("traffic:use",)},
        default_permissions=("traffic:use",))
    return resolver.resolve_authenticated("client-a", "fp-0000000000000000")


@pytest.fixture
def store(tmp_path):
    return BatchJobStore(database_path=str(tmp_path / "jobs.sqlite3"))


class _FakeGoAuthority:
    """Test double for the pinned Go capacity authority."""

    mode = "go"

    def __init__(self, *, verdict="admitted", grant=True):
        self.verdict = verdict
        self.grant = grant
        self.requests = []   # (CapacityRequest, timeout_s)
        self.live = {}       # logical_request_id -> ticket
        self.releases = []   # (ticket, outcome)
        self.cancels = []    # tickets withdrawn via cancel/cancel_ticket
        self._n = 0

    def _ticket(self, request):
        self._n += 1
        return SimpleNamespace(
            reservation_id="rsv-%d" % self._n, epoch=1,
            logical=request.logical_request_id,
            queue_token="qt-%d" % self._n, queue_position=0)

    def acquire(self, request, timeout_s=0.0):
        self.requests.append((request, timeout_s))
        if self.verdict == "admitted":
            ticket = self._ticket(request)
            self.live[request.logical_request_id] = ticket
            return AcquireResult(
                verdict="admitted", reason="admitted", ticket=ticket,
                reservation_id=ticket.reservation_id, epoch=ticket.epoch)
        if self.verdict == "queued":
            ticket = self._ticket(request)
            return AcquireResult(
                verdict="queued", reason="queued", ticket=ticket,
                reservation_id=ticket.reservation_id,
                queue_token=ticket.queue_token,
                queue_position=ticket.queue_position, epoch=ticket.epoch)
        return AcquireResult(
            verdict="rejected", reason="no-capacity", ticket=None)

    def wait_grant(self, ticket, timeout_s=0.0, cancel_check=None):
        if self.grant:
            self.live[ticket.logical] = ticket
            return True
        return False

    def cancel_ticket(self, request, ticket):
        self.cancels.append(ticket)
        return "cancelled"

    def cancel(self, request, queue_token="", ticket=None):
        self.cancels.append(ticket)
        return CancelResult(removed=1)

    def release(self, ticket, *, outcome="succeeded"):
        self.releases.append((ticket, outcome))
        self.live.pop(getattr(ticket, "logical", ""), None)
        return ReleaseResult(settled=True)


def _go_guard(fake, **overrides):
    params = dict(reserve=1, enabled=True, probe_timeout=2.0,
                  capacity_mode="go",
                  authority_factory=lambda h, logical_request_id="", mode=None,
                  **kw: fake)
    params.update(overrides)
    return ForegroundHeadroomGuard(None, **params)


def _gen():
    from gateway.runtime.context import RuntimeGeneration
    return RuntimeGeneration(
        generation=9, config=None, controllers={},
        batch_executor_authority=BatchExecutorAuthority(
            executor_id="openai-native-batch", generation=9))


def _submit_job(store, job_id):
    service = BatchSubmissionService(store)
    sub = BatchSubmission(
        client="client-a", environment="prod", provider="openai",
        account="prod", idempotency_key="k-%s" % job_id,
        mode=BatchExecutionMode.NATIVE, requests=OPENAI_REQUESTS,
        job_id=job_id,
        # The executable capacity scope travels with the durable record:
        # the Go permit is built from THESE values, so the scope cannot
        # drift between submission and admission.
        model="gpt-x", models=["gpt-x"], target_id="cred-openai-1",
        endpoint="https://api.openai.test", credential_scope="cred-openai-1",
        runtime_generation=9)
    record, created = service.submit_job(submission=sub, principal=_principal())
    assert created
    return record


def _executor(store, transport, guard):
    return OpenAINativeBatchExecutor(
        store=store, provider_caps=_caps(), native_providers=("openai",),
        principal=_principal(), transport=transport,
        credential_resolver=lambda p, a, e: "test-secret",
        require_foreground_headroom=True, headroom_guard=guard,
        authority=OpenAINativeBatchExecutor.authority_from_runtime(_gen()))


class _HoldingTransport:
    """Scripted loopback transport recording Go-permit occupancy per call."""

    def __init__(self, script, fake):
        self.script = list(script)
        self.fake = fake
        self.live_during_calls = []

    def __call__(self, method, url, headers, body):
        # The Go permit must be held across the whole handoff: every
        # provider call observes the live Go-side reservation.
        self.live_during_calls.append(dict(self.fake.live))
        status, payload = self.script.pop(0)
        if isinstance(payload, BaseException):
            raise payload
        if isinstance(payload, bytes):
            return status, {}, payload
        return status, {}, json.dumps(payload).encode()


def _success_script():
    return [
        (200, {"id": "file-go"}),
        (200, {"id": "batch_go", "status": "validating"}),
    ]


def test_go_permit_held_during_submit_and_released_on_completion(store):
    """Go permit spans the handoff; released exactly once on completion."""
    fake = _FakeGoAuthority()
    guard = _go_guard(fake)
    transport = _HoldingTransport(_success_script(), fake)
    ex = _executor(store, transport, guard)
    _submit_job(store, "job-go-ok")
    record = ex.submit("job-go-ok", model="gpt-x")
    assert record.state == BatchJobState.QUEUED
    assert record.upstream_batch_id
    # Held during submission: every provider call saw the live permit.
    assert len(transport.live_during_calls) == 2
    assert all(live for live in transport.live_during_calls)
    # Released on provider-handoff completion: settled once, no leak.
    assert fake.live == {}
    assert len(fake.releases) == 1
    assert fake.releases[0][1] == "succeeded"
    assert fake.cancels == []
    # The background request the guard admitted.
    (request, timeout_s), = fake.requests
    assert request.logical_request_id == "batch-job-go-ok"
    assert request.workload_class == "background"
    assert request.priority == guard.submit_priority
    assert request.client_id == "client-a"
    assert request.provider_id == "openai"
    assert timeout_s == guard.probe_timeout


def test_go_failed_submission_settles_permit(store):
    """A provider fault during the handoff still settles the Go permit."""
    fake = _FakeGoAuthority()
    guard = _go_guard(fake)
    transport = _HoldingTransport(
        [(500, {"error": {"message": "simulated upstream 500"}})], fake)
    ex = _executor(store, transport, guard)
    _submit_job(store, "job-go-fail")
    with pytest.raises(BatchProviderRetryableError):
        ex.submit("job-go-fail", model="gpt-x")
    assert transport.live_during_calls, "the provider call must have run"
    assert all(transport.live_during_calls), "permit must span the fault"
    # Settled despite the failure: exactly one release, nothing live.
    assert fake.live == {}
    assert len(fake.releases) == 1
    assert store.get_job("job-go-fail").state == BatchJobState.SUBMITTING


def test_go_queued_wait_timeout_withdraws_ticket(store):
    """A Go queue wait that never grants cancels the ticket, no leak."""
    fake = _FakeGoAuthority(verdict="queued", grant=False)
    guard = _go_guard(fake)
    record = SimpleNamespace(
        job_id="job-go-q", client="client-a", provider="openai",
        account="prod", environment="prod", model="gpt-x",
        models=["gpt-x"], target_id="cred-openai-1",
        credential_scope="cred-openai-1")
    with pytest.raises(BatchHeadroomUnavailable):
        guard.acquire(record)
    assert len(fake.cancels) == 1
    assert fake.live == {}
    assert fake.releases == []


def test_go_rejected_fails_closed_without_permit(store):
    """A Go rejection raises typed with nothing held to settle."""
    fake = _FakeGoAuthority(verdict="rejected")
    guard = _go_guard(fake)
    record = SimpleNamespace(
        job_id="job-go-r", client="client-a", provider="openai",
        account="prod", environment="prod", model="gpt-x",
        models=["gpt-x"], target_id="cred-openai-1",
        credential_scope="cred-openai-1")
    with pytest.raises(BatchHeadroomUnavailable):
        guard.acquire(record)
    assert fake.live == {}
    assert fake.releases == []
    assert fake.cancels == []


def test_go_acquire_fault_fails_closed(store):
    """A Go authority fault maps to typed fail-closed, no permit issued."""
    class _Faulting(_FakeGoAuthority):
        def acquire(self, request, timeout_s=0.0):
            self.requests.append((request, timeout_s))
            raise CapacityAuthorityError("socket_down", "no sidecar")

    fake = _Faulting()
    guard = _go_guard(fake)
    record = SimpleNamespace(
        job_id="job-go-e", client="client-a", provider="openai",
        account="prod", environment="prod", model="gpt-x",
        models=["gpt-x"], target_id="cred-openai-1",
        credential_scope="cred-openai-1")
    with pytest.raises(BatchHeadroomUnavailable):
        guard.acquire(record)
    assert fake.live == {}
    assert fake.releases == []


def test_record_capacity_mode_selects_go_path():
    """The request's own capacity mode picks the Go path (default guard)."""
    fake = _FakeGoAuthority()
    guard = ForegroundHeadroomGuard(
        None, reserve=1, enabled=True, probe_timeout=2.0,
        authority_factory=lambda h, logical_request_id="", mode=None,
        **kw: fake)
    record = SimpleNamespace(
        job_id="job-go-rec", client="client-a", provider="openai",
        account="prod", environment="prod", capacity_mode="go",
        model="gpt-x", models=["gpt-x"], target_id="cred-openai-1",
        credential_scope="cred-openai-1")
    permit = guard.acquire(record)
    assert permit is not None
    try:
        assert isinstance(permit, GoHeadroomPermit)
        assert len(fake.live) == 1
    finally:
        permit.release()
    assert fake.live == {}
    assert len(fake.releases) == 1


def test_python_mode_path_unchanged():
    """Default mode never consults the Go factory; real controller used."""
    from gateway.admission_controller import AdmissionController
    from gateway.admission_shared import SharedAdmissionBudget

    def _forbidden_factory(*args, **kwargs):
        raise AssertionError("python path must not consult the Go authority")

    config = GatewayConfig(
        log_enabled=False, max_concurrent_global=2,
        max_concurrent_per_client=8, max_concurrent_per_model=8)
    budget = SharedAdmissionBudget.from_config(config)
    controller = AdmissionController(
        config, shared_budget=budget, account="env-a")
    guard = ForegroundHeadroomGuard(
        controller, reserve=1, enabled=True, probe_timeout=2.0,
        authority_factory=_forbidden_factory)
    permit = guard.acquire()
    assert permit is not None
    try:
        assert isinstance(permit, HeadroomPermit)
        assert not isinstance(permit, GoHeadroomPermit)
        assert controller._active_count == 1
        assert budget.gateway_active == 1
    finally:
        permit.release()
    assert controller._active_count == 0
    assert budget.gateway_active == 0
