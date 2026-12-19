#!/usr/bin/env python3
"""Regression: admission-authorized submission permits span the handoff.

The old ``check()`` proved a foreground slot and released it; the
later native submit re-admitted separately, so the proven slot could be
taken between check and submit (and separate guard instances hold
separate locks). Executors must now ``acquire()`` a permit -- a HELD
priority-0 admission reservation from the shared admission authority --
spanning the provider submission handoff, and release it on every
completion/failure path without holding a worker slot for the whole
remote batch lifetime.

Synthetic loopback transports only; no live provider traffic.
"""
from __future__ import annotations

import json
import threading
import time

import pytest

from gateway.admission_controller import AdmissionController
from gateway.admission_shared import SharedAdmissionBudget
from gateway.batch import (
    BatchExecutionMode, BatchJobState, BatchSubmission, BatchSubmissionService,
)
from gateway.batch.anthropic_executor import AnthropicNativeBatchExecutor
from gateway.batch.headroom import ForegroundHeadroomGuard
from gateway.batch.native_common import (
    BatchHeadroomNotConfigured, BatchHeadroomUnavailable,
    BatchProviderRetryableError,
)
from gateway.batch.openai_executor import OpenAINativeBatchExecutor
from gateway.batch.openrouter_executor import OpenRouterNativeBatchExecutor
from gateway.batch.store import BatchExecutorAuthority, BatchJobStore
from gateway.config import GatewayConfig
from gateway.providers.types import (
    FEATURE_NATIVE_BATCH, AuthScheme, ProviderCapabilities, TranslationMode,
)
from gateway.security.auth import PrincipalResolver

ANTHROPIC_REQUESTS = [
    {"model": "claude-x", "max_tokens": 16,
     "messages": [{"role": "user", "content": "hello"}]},
]
OPENAI_REQUESTS = [
    {"model": "gpt-x", "input": "hello"},
]
OPENROUTER_REQUESTS = [
    {"model": "m1", "messages": [{"role": "user", "content": "hello"}]},
]

PROVIDERS = ("anthropic", "openai", "openrouter")


def _caps(provider):
    return ProviderCapabilities(
        provider=provider, protocol_family="test",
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


def _controller(capacity=2):
    config = GatewayConfig(
        log_enabled=False,
        max_concurrent_global=capacity,
        max_concurrent_per_client=8,
        max_concurrent_per_model=8,
    )
    budget = SharedAdmissionBudget.from_config(config)
    return config, budget, AdmissionController(
        config, shared_budget=budget, account="env-a")


def _guard(controller, *, reserve=1, probe_timeout=5.0, enabled=True):
    return ForegroundHeadroomGuard(
        controller, reserve=reserve, enabled=enabled,
        probe_timeout=probe_timeout)


def _gen(executor_id):
    from gateway.runtime.context import RuntimeGeneration
    return RuntimeGeneration(
        generation=9, config=None, controllers={},
        batch_executor_authority=BatchExecutorAuthority(
            executor_id=executor_id, generation=9))


def _submit_job(store, job_id, *, provider):
    requests = {
        "anthropic": ANTHROPIC_REQUESTS,
        "openai": OPENAI_REQUESTS,
        "openrouter": OPENROUTER_REQUESTS,
    }[provider]
    service = BatchSubmissionService(store)
    sub = BatchSubmission(
        client="client-a", environment="prod", provider=provider,
        account="prod", idempotency_key=f"k-{job_id}",
        mode=BatchExecutionMode.NATIVE, requests=requests, job_id=job_id)
    record, created = service.submit_job(
        submission=sub, principal=_principal())
    assert created
    return record


def _submit_executor(store, transport, controller, provider, *,
                     require_headroom=True, guard=None):
    kw = dict(
        store=store, provider_caps=_caps(provider),
        native_providers=(provider,), principal=_principal(),
        transport=transport, credential_resolver=lambda p, a, e: "test-secret",
        require_foreground_headroom=require_headroom, headroom_guard=guard)
    if provider == "anthropic":
        kw["authority"] = AnthropicNativeBatchExecutor.authority_from_runtime(
            _gen("anthropic-native-batch"))
        return AnthropicNativeBatchExecutor(**kw)
    if provider == "openai":
        kw["authority"] = OpenAINativeBatchExecutor.authority_from_runtime(
            _gen("openai-native-batch"))
        return OpenAINativeBatchExecutor(**kw)
    kw["authority"] = OpenRouterNativeBatchExecutor.authority_from_runtime(
        _gen("openrouter-native-batch"))
    return OpenRouterNativeBatchExecutor(**kw)


def _submit_call(ex, provider, job_id):
    if provider == "anthropic":
        return ex.submit(job_id)
    if provider == "openai":
        return ex.submit(job_id, model="gpt-x")
    return ex.submit(job_id, model="m1", endpoint="chat")


class _RecordingTransport:
    """Scripted loopback transport recording admission occupancy per call."""

    def __init__(self, script, controller, budget, *, block_first=None):
        self.script = list(script)
        self.controller = controller
        self.budget = budget
        self.block_first = block_first  # threading.Event: wait before 1st call
        self.calls = []
        self.active_during_calls = []
        self._first_done = False

    def __call__(self, method, url, headers, body):
        self.calls.append((method, url, headers, body))
        if self.block_first is not None and not self._first_done:
            self._first_done = True
            assert self.block_first.wait(timeout=30)
        self.active_during_calls.append((
            self.controller._active_count, self.budget.gateway_active))
        status, payload = self.script.pop(0)
        if isinstance(payload, BaseException):
            raise payload
        if isinstance(payload, bytes):
            return status, {}, payload
        return status, {}, json.dumps(payload).encode()


def _success_script(provider):
    if provider == "anthropic":
        return [(200, {"id": "msgbatch_h", "processing_status": "in_progress"})]
    if provider == "openai":
        return [
            (200, {"id": "file-h"}),
            (200, {"id": "batch_h", "status": "validating"}),
        ]
    return [(202, {"id": "batch_h", "status": "in_progress"})]


def _assert_balanced(controller, budget, *, active=0):
    assert controller._active_count == active
    assert budget.gateway_active == active
    assert len(controller._queue) == 0
    assert controller._accounting_anomalies == 0
    assert budget.accounting_anomalies == 0


@pytest.mark.parametrize("provider", PROVIDERS)
def test_handoff_holds_permit_then_releases(store, provider):
    """The permit is held across the provider call, released right after.

    During the transport the admission slot is occupied (handoff
    covered); once submit returns QUEUED -- and through later polling,
    i.e. the remote lifetime -- no worker slot is held.
    """
    _config, budget, controller = _controller(capacity=4)
    guard = _guard(controller)
    script = _success_script(provider)
    if provider == "anthropic":
        script += [(200, {"id": "msgbatch_h", "processing_status": "in_progress"})]
    elif provider == "openai":
        script += [(200, {"id": "batch_h", "status": "in_progress",
                          "output_file_id": None, "error_file_id": None})]
    else:
        script += [(200, {"status": "in_progress"})]
    transport = _RecordingTransport(script, controller, budget)
    ex = _submit_executor(store, transport, controller, provider, guard=guard)
    _submit_job(store, f"job-h-{provider}", provider=provider)
    record = _submit_call(ex, provider, f"job-h-{provider}")
    assert record.state == BatchJobState.QUEUED
    assert record.upstream_batch_id
    # Held for the whole handoff: every provider call saw the slot taken.
    assert transport.active_during_calls, "expected provider traffic"
    for local_active, gateway_active in transport.active_during_calls[:(
            2 if provider == "openai" else 1)]:
        assert local_active == 1
        assert gateway_active == 1
    _assert_balanced(controller, budget)
    # Remote lifetime (supervisor polling) holds no worker slot.
    again = ex.poll_once(f"job-h-{provider}")
    assert again.state in (BatchJobState.QUEUED, BatchJobState.RUNNING)
    _assert_balanced(controller, budget)


@pytest.mark.parametrize("provider", PROVIDERS)
def test_simultaneous_submissions_preserve_reserve(store, provider):
    """Two contenders, two guard instances, one sub-reserve slot: one wins.

    Capacity 3 / reserve 1 with one background slot held: the winner
    blocks inside its provider call while holding the permit (the
    background submission's own reservation, leaving exactly the
    foreground reserve free). The loser -- a separate guard instance
    with its own lock -- is refused by the post-acquisition gate and
    hands its reservation straight back instead of observing a stale
    instant and submitting past the reserve.
    """
    _config, budget, controller = _controller(capacity=3)
    bg = controller.request_admission("bg-client", priority=1, timeout=5.0, model="")
    assert controller.wait_for_admission(bg, timeout=5.0)
    assert budget.gateway_active == 1
    proceed = threading.Event()
    entered = threading.Event()

    class _Gated(_RecordingTransport):
        def __call__(self, method, url, headers, body):
            self.calls.append((method, url, headers, body))
            if not self._first_done:
                self._first_done = True
                entered.set()
                assert proceed.wait(timeout=30)
            self.active_during_calls.append((
                self.controller._active_count, self.budget.gateway_active))
            status, payload = self.script.pop(0)
            if isinstance(payload, bytes):
                return status, {}, payload
            return status, {}, json.dumps(payload).encode()

    transport = _Gated(_success_script(provider), controller, budget)
    ex1 = _submit_executor(
        store, transport, controller, provider,
        guard=_guard(controller, probe_timeout=5.0))
    _submit_job(store, f"job-w1-{provider}", provider=provider)
    _submit_job(store, f"job-w2-{provider}", provider=provider)
    winner = {}

    def _run_winner():
        try:
            winner["record"] = _submit_call(ex1, provider, f"job-w1-{provider}")
        except Exception as exc:  # pragma: no cover - must succeed
            winner["error"] = exc

    thread = threading.Thread(target=_run_winner)
    thread.start()
    try:
        assert entered.wait(timeout=30)
        # Winner holds the last free slot through its handoff: the loser
        # (a separate guard instance with its own lock) refuses fast.
        ex2 = _submit_executor(
            store, _RecordingTransport([], controller, budget),
            controller, provider, guard=_guard(controller, probe_timeout=5.0))
        started = time.monotonic()
        with pytest.raises(BatchHeadroomUnavailable):
            _submit_call(ex2, provider, f"job-w2-{provider}")
        assert time.monotonic() - started < 2.5
    finally:
        proceed.set()
        thread.join(timeout=30)
    assert "record" in winner, winner.get("error")
    assert winner["record"].state == BatchJobState.QUEUED
    # Only the background slot remains; the permit was released.
    _assert_balanced(controller, budget, active=1)
    controller.release("bg-client", 1, "", ticket=bg)
    _assert_balanced(controller, budget)


@pytest.mark.parametrize("provider", PROVIDERS)
def test_check_only_guard_fails_closed(store, provider):
    """Mandatory headroom never silently downgrades to a check-only guard.

    A wired guard without ``acquire()`` cannot span the submission
    handoff, so the submit fails closed typed instead of proceeding on
    a prove-then-release check.
    """
    _config, budget, controller = _controller(capacity=4)
    ex = _submit_executor(
        store, _RecordingTransport([], controller, budget),
        controller, provider, guard=lambda record: None)
    _submit_job(store, f"job-x-{provider}", provider=provider)
    with pytest.raises(BatchHeadroomNotConfigured):
        _submit_call(ex, provider, f"job-x-{provider}")
    _assert_balanced(controller, budget)
    ex2 = _submit_executor(
        store, _RecordingTransport([], controller, budget),
        controller, provider, guard=object())
    _submit_job(store, f"job-x2-{provider}", provider=provider)
    with pytest.raises(BatchHeadroomNotConfigured):
        _submit_call(ex2, provider, f"job-x2-{provider}")
    _assert_balanced(controller, budget)


@pytest.mark.parametrize("provider", PROVIDERS)
def test_check_headroom_probe_acquires_and_releases(store, provider):
    """The probe shim acquires a real permit and hands it straight back."""
    _config, budget, controller = _controller(capacity=4)
    ex = _submit_executor(
        store, _RecordingTransport([], controller, budget),
        controller, provider, guard=_guard(controller))
    _submit_job(store, f"job-p-{provider}", provider=provider)
    record = store.get_job(f"job-p-{provider}")
    assert record is not None
    ex._check_headroom(record)  # 0 active: probe passes, holds nothing
    _assert_balanced(controller, budget)
    held = []
    try:
        for i in range(4):
            ticket = controller.request_admission(
                f"bg-{i}", priority=1, timeout=2.0, model="")
            assert ticket is not None
            assert controller.wait_for_admission(ticket, timeout=2.0)
            held.append((f"bg-{i}", ticket))
        with pytest.raises(BatchHeadroomUnavailable):
            ex._check_headroom(record)
    finally:
        for client, ticket in held:
            controller.release(client, 1, "", ticket=ticket)
    _assert_balanced(controller, budget)


@pytest.mark.parametrize("provider", PROVIDERS)
def test_permit_released_on_submit_fault(store, provider):
    """A provider fault during the handoff releases the permit.

    A 500 from the provider exercises each executor's submit-fault
    path (retryable/uncertain accounting + typed error); in every case
    the held admission slot is handed back with no anomaly.
    """
    _config, budget, controller = _controller(capacity=4)
    script = [(500, {"error": {"message": "simulated upstream 500"}})]
    if provider == "openai":
        # The fault lands on the file-upload leg: the job stays
        # SUBMITTING and claimable within its retry budget.
        expected_state = BatchJobState.SUBMITTING
    else:
        # Ambiguous create failure: UNCERTAIN, never resubmitted.
        expected_state = BatchJobState.UNCERTAIN
    transport = _RecordingTransport(script, controller, budget)
    ex = _submit_executor(
        store, transport, controller, provider,
        guard=_guard(controller))
    _submit_job(store, f"job-f-{provider}", provider=provider)
    with pytest.raises(BatchProviderRetryableError):
        _submit_call(ex, provider, f"job-f-{provider}")
    assert transport.calls, "the provider call must have been attempted"
    assert store.get_job(f"job-f-{provider}").state == expected_state
    _assert_balanced(controller, budget)


@pytest.mark.parametrize("provider", PROVIDERS)
def test_permit_released_on_cancel(store, provider):
    """Cancel after a guarded submit leaves admission balanced."""
    _config, budget, controller = _controller(capacity=4)
    script = _success_script(provider)
    if provider == "anthropic":
        script += [(200, {"id": "msgbatch_h",
                          "processing_status": "canceling"})]
    elif provider == "openai":
        script += [(200, {"id": "batch_h", "status": "cancelling"})]
    transport = _RecordingTransport(script, controller, budget)
    ex = _submit_executor(
        store, transport, controller, provider,
        guard=_guard(controller))
    _submit_job(store, f"job-c-{provider}", provider=provider)
    record = _submit_call(ex, provider, f"job-c-{provider}")
    assert record.state == BatchJobState.QUEUED
    _assert_balanced(controller, budget)
    _record, action = ex.request_cancel(f"job-c-{provider}")
    assert action in ("cancellation_requested", "cancelled")
    # Neither the permit handoff nor the cancel path leaked or
    # double-released: counters balance with no anomaly.
    _assert_balanced(controller, budget)


@pytest.mark.parametrize("provider", PROVIDERS)
def test_disabled_mode_unchanged(store, provider):
    """Disabled guard (or headroom not required) never touches admission."""
    _config, budget, controller = _controller(capacity=4)
    # Required but the guard itself is disabled: no-op, submit proceeds,
    # and the shared authority is never consulted.
    transport = _RecordingTransport(
        _success_script(provider), controller, budget)
    ex = _submit_executor(
        store, transport, controller, provider,
        guard=_guard(controller, enabled=False))
    _submit_job(store, f"job-d1-{provider}", provider=provider)
    record = _submit_call(ex, provider, f"job-d1-{provider}")
    assert record.state == BatchJobState.QUEUED
    assert transport.active_during_calls
    assert all(seen == (0, 0) for seen in transport.active_during_calls)
    _assert_balanced(controller, budget)
    # Not required with an enabled guard wired: also never consulted.
    transport2 = _RecordingTransport(
        _success_script(provider), controller, budget)
    ex2 = _submit_executor(
        store, transport2, controller, provider,
        require_headroom=False, guard=_guard(controller))
    _submit_job(store, f"job-d2-{provider}", provider=provider)
    record2 = _submit_call(ex2, provider, f"job-d2-{provider}")
    assert record2.state == BatchJobState.QUEUED
    assert all(seen == (0, 0) for seen in transport2.active_during_calls)
    _assert_balanced(controller, budget)
