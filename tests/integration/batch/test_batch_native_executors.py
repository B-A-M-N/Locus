#!/usr/bin/env python3
"""Anthropic/OpenAI native batch executors + priced budget + headroom.

Synthetic loopback transports only; no live provider traffic. All
executors are default-off: constructed explicitly with
FEATURE_NATIVE_BATCH + operator allowlist + RuntimeGeneration-derived
authority + managed-credential resolver.
"""
from __future__ import annotations

import json

import pytest

from gateway.batch import (
    BatchExecutionMode, BatchJobState, BatchSubmission, BatchSubmissionService,
)
from gateway.batch.anthropic_executor import AnthropicNativeBatchExecutor
from gateway.batch.openai_executor import OpenAINativeBatchExecutor
from gateway.batch.native_common import (
    BatchNativeValidationError, BatchProviderRetryableError,
    BatchUpstreamNotFound,
    BatchResultArtifactError,
)
from gateway.batch.store import (
    BatchExecutorAuthority, BatchJobStore,
)
from gateway.providers.types import (
    FEATURE_NATIVE_BATCH, AuthScheme, ProviderCapabilities, TranslationMode,
)
from gateway.security.auth import PrincipalResolver

ANTHROPIC_REQUESTS = [
    {"model": "claude-x", "max_tokens": 16,
     "messages": [{"role": "user", "content": "hello"}]},
    {"model": "claude-x", "max_tokens": 32, "system": "be brief",
     "tools": [{"name": "t", "description": "d", "input_schema": {"type": "object"}}],
     "messages": [{"role": "user", "content": "world"}]},
]
OPENAI_REQUESTS = [
    {"model": "gpt-x", "input": "hello"},
    {"model": "gpt-x", "input": "world"},
]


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


def _submit(store, job_id, *, provider, requests):
    service = BatchSubmissionService(store)
    sub = BatchSubmission(
        client="client-a", environment="prod", provider=provider, account="prod",
        idempotency_key=f"k-{job_id}", mode=BatchExecutionMode.NATIVE,
        requests=requests, job_id=job_id)
    record, created = service.submit_job(submission=sub, principal=_principal())
    assert created
    return record


def _gen(executor_id):
    from gateway.runtime.context import RuntimeGeneration
    return RuntimeGeneration(
        generation=3, config=None, controllers={},
        batch_executor_authority=BatchExecutorAuthority(
            executor_id=executor_id, generation=3))


class _Transport:
    """Synthetic loopback transport scripted by (method, path-suffix)."""

    def __init__(self, script):
        self.script = list(script)  # (status, payload_dict_or_bytes)
        self.calls = []

    def __call__(self, method, url, headers, body):
        self.calls.append((method, url, headers, body))
        assert any(k.lower() in ("authorization", "x-api-key") for k in headers)
        status, payload = self.script.pop(0)
        if isinstance(payload, bytes):
            return status, {}, payload
        return status, {}, json.dumps(payload).encode()


def _anthropic_executor(store, transport, **kw):
    opts = dict(
        store=store, provider_caps=_caps("anthropic"),
        native_providers=("anthropic",), principal=_principal(),
        transport=transport, credential_resolver=lambda p, a, e: "test-secret",
        authority=AnthropicNativeBatchExecutor.authority_from_runtime(
            _gen("anthropic-native-batch")))
    opts.update(kw)
    return AnthropicNativeBatchExecutor(**opts)


def _openai_executor(store, transport, **kw):
    opts = dict(
        store=store, provider_caps=_caps("openai"),
        native_providers=("openai",), principal=_principal(),
        transport=transport, credential_resolver=lambda p, a, e: "test-secret",
        authority=OpenAINativeBatchExecutor.authority_from_runtime(
            _gen("openai-native-batch")))
    opts.update(kw)
    return OpenAINativeBatchExecutor(**opts)


# -- Anthropic -----------------------------------------------------------------

def test_anthropic_adapter_declares_native_batch():
    from gateway.providers.anthropic import AnthropicAdapter
    assert AnthropicAdapter().capabilities().has_feature(FEATURE_NATIVE_BATCH)


def test_anthropic_validation_max_tokens_and_recursive_stream(store):
    ex = _anthropic_executor(store, _Transport([]))
    with pytest.raises(BatchNativeValidationError):
        ex.validate_requests([{"model": "claude-x", "max_tokens": 0,
                               "messages": [{"role": "user", "content": "x"}]}])
    with pytest.raises(BatchNativeValidationError):
        ex.validate_requests([{"model": "claude-x",
                               "messages": [{"role": "user", "content": "x"}]}])
    with pytest.raises(BatchNativeValidationError):
        ex.validate_requests([{"model": "claude-x", "max_tokens": 4,
                               "params": {"stream": True},
                               "messages": [{"role": "user", "content": "x"}]}])
    # Mixed request types (system/tools on one, plain on the other) pass.
    bodies = ex.validate_requests(ANTHROPIC_REQUESTS)
    assert len(bodies) == 2
    payload = ex.build_submit_payload(ANTHROPIC_REQUESTS)
    assert [r["custom_id"] for r in payload["requests"]] == ["req-0", "req-1"]
    assert payload["requests"][0]["params"]["max_tokens"] == 16


def test_anthropic_full_lifecycle_and_cancel_partial_reconcile(store):
    _submit(store, "job-a", provider="anthropic", requests=ANTHROPIC_REQUESTS)
    results_jsonl = "\n".join(json.dumps(r) for r in [
        {"custom_id": "req-0", "result": {"type": "succeeded", "message": {
            "id": "msg_1", "model": "claude-x",
            "usage": {"input_tokens": 5, "output_tokens": 7}}}},
        {"custom_id": "req-1", "result": {"type": "errored", "error": {
            "type": "invalid_request_error", "message": "bad"}}},
    ]) + "\n"
    transport = _Transport([
        (200, {"id": "msgbatch_1", "processing_status": "in_progress"}),
        (200, {"id": "msgbatch_1", "processing_status": "in_progress"}),
        (200, {"id": "msgbatch_1", "processing_status": "ended",
               "results_url": "https://api.anthropic.com/v1/messages/batches/msgbatch_1/results"}),
        (200, results_jsonl.encode()),
    ])
    ex = _anthropic_executor(store, transport)
    record = ex.submit("job-a")
    assert record.state == BatchJobState.QUEUED
    assert record.upstream_batch_id == "msgbatch_1"
    # Auth headers come from the existing Anthropic adapter.
    headers = transport.calls[0][2]
    assert any(k.lower() == "x-api-key" and v == "test-secret" for k, v in headers.items())
    assert any(k.lower() == "anthropic-version" and v == "2023-06-01" for k, v in headers.items())
    final = ex.poll_until_terminal("job-a")
    assert final.state == BatchJobState.COMPLETED
    assert final.results[0].outcome.value == "completed"
    assert final.results[0].usage.input_tokens.value == 5
    assert final.results[1].outcome.value == "failed"
    service = BatchSubmissionService(store)
    artifact = service.get_result_artifact("job-a", client="client-a")
    assert artifact["upstream_batch_id"] == "msgbatch_1"
    assert service.get_result_artifact("job-a", client="client-b") is None


def test_anthropic_cancel_endpoint_wired_and_partial_reconciled(store):
    _submit(store, "job-ac", provider="anthropic", requests=ANTHROPIC_REQUESTS)
    results_jsonl = json.dumps(
        {"custom_id": "req-0", "result": {"type": "succeeded", "message": {
            "id": "m", "model": "claude-x",
            "usage": {"input_tokens": 2, "output_tokens": 3}}}}) + "\n"
    transport = _Transport([
        (200, {"id": "msgbatch_c", "processing_status": "in_progress"}),
        (200, {"id": "msgbatch_c", "processing_status": "canceling"}),  # cancel POST
        (200, {"id": "msgbatch_c", "processing_status": "canceled",
               "results_url": "https://api.anthropic.com/x/results"}),
        (200, results_jsonl.encode()),
    ])
    ex = _anthropic_executor(store, transport)
    ex.submit("job-ac")
    record, action = ex.request_cancel("job-ac")
    assert action == "cancellation_requested"
    assert record.state == BatchJobState.QUEUED  # not locally-cancelled
    assert transport.calls[1][0] == "POST"
    assert transport.calls[1][1].endswith("/cancel")
    final = ex.poll_once("job-ac")
    assert final.state == BatchJobState.CANCELLED
    # Partial: the one succeeded request is reconciled, not dropped.
    assert [r.outcome.value for r in final.results] == ["completed"]


def test_anthropic_expired_is_failed_and_429_retryable(store):
    _submit(store, "job-ae", provider="anthropic", requests=ANTHROPIC_REQUESTS)
    ex = _anthropic_executor(store, _Transport([(429, {"error": {"message": "slow"}})]))
    with pytest.raises(BatchProviderRetryableError):
        ex.submit("job-ae")
    assert store.get_job("job-ae").state == BatchJobState.SUBMITTING
    ex2 = _anthropic_executor(store, _Transport([
        (200, {"id": "msgbatch_e", "processing_status": "in_progress"}),
        (200, {"id": "msgbatch_e", "processing_status": "expired",
               "results_url": None}),
    ]))
    ex2.submit("job-ae")
    final = ex2.poll_once("job-ae")
    assert final.state == BatchJobState.FAILED  # 24h expiry -> FAILED


# -- OpenAI ----------------------------------------------------------------------

def test_openai_adapter_declares_native_batch():
    from gateway.providers.openai import OpenAIAdapter
    assert OpenAIAdapter().capabilities().has_feature(FEATURE_NATIVE_BATCH)


def test_openai_file_jsonl_and_single_model(store):
    ex = _openai_executor(store, _Transport([]))
    jsonl = ex.build_file_jsonl(OPENAI_REQUESTS, model="gpt-x")
    lines = jsonl.decode().strip().splitlines()
    assert len(lines) == 2
    first = json.loads(lines[0])
    assert first["custom_id"] == "req-0"
    assert first["url"] == "/v1/responses"
    with pytest.raises(BatchNativeValidationError):
        ex.validate_requests([{"model": "other"}], model="gpt-x")
    batch = ex.build_batch_payload("file-1")
    assert batch["completion_window"] == "24h"
    assert batch["endpoint"] == "/v1/responses"


def _openai_output_jsonl():
    return "\n".join(json.dumps(r) for r in [
        {"custom_id": "req-0", "response": {"status_code": 200, "body": {
            "id": "resp_1", "model": "gpt-x",
            "usage": {"prompt_tokens": 4, "completion_tokens": 6}}}},
        {"custom_id": "req-1", "response": {"status_code": 400, "body": {}}},
    ]) + "\n"


def test_openai_full_lifecycle_files_to_output(store):
    _submit(store, "job-o", provider="openai", requests=OPENAI_REQUESTS)
    transport = _Transport([
        (200, {"id": "file-1"}),                                  # upload
        (200, {"id": "batch_1", "status": "validating"}),          # create
        (200, {"id": "batch_1", "status": "in_progress",
               "output_file_id": None, "error_file_id": None}),
        (200, {"id": "batch_1", "status": "completed",
               "output_file_id": "file-out", "error_file_id": None}),
        (200, _openai_output_jsonl().encode()),                    # output fetch
    ])
    ex = _openai_executor(store, transport)
    record = ex.submit("job-o", model="gpt-x")
    assert record.state == BatchJobState.QUEUED
    assert record.upstream_batch_id == "batch_1"
    assert transport.calls[0][1].endswith("/v1/files")  # upload first
    assert transport.calls[1][1].endswith("/v1/batches")  # then create
    final = ex.poll_until_terminal("job-o")
    assert final.state == BatchJobState.COMPLETED
    assert final.results[0].usage.output_tokens.value == 6
    assert final.results[1].outcome.value == "failed"


def test_openai_cancel_and_expired_charges_completed(store):
    _submit(store, "job-oc", provider="openai", requests=OPENAI_REQUESTS)
    transport = _Transport([
        (200, {"id": "file-9"}),
        (200, {"id": "batch_9", "status": "validating"}),
        (200, {"id": "batch_9", "status": "cancelling"}),        # cancel POST
        (200, {"id": "batch_9", "status": "cancelled",
               "output_file_id": "file-out9", "error_file_id": None}),
        (200, _openai_output_jsonl().encode()),
    ])
    ex = _openai_executor(store, transport)
    ex.submit("job-oc", model="gpt-x")
    record, action = ex.request_cancel("job-oc")
    assert action == "cancellation_requested"
    assert transport.calls[2][1].endswith("/cancel")
    final = ex.poll_once("job-oc")
    assert final.state == BatchJobState.CANCELLED
    # Both results arrived in the output file and are reconciled.
    assert len(final.results) == 2

    _submit(store, "job-ox", provider="openai", requests=OPENAI_REQUESTS)
    output = json.dumps(
        {"custom_id": "req-0", "response": {"status_code": 200, "body": {
            "id": "r", "model": "gpt-x",
            "usage": {"prompt_tokens": 1, "completion_tokens": 1}}}}) + "\n"
    transport2 = _Transport([
        (200, {"id": "file-x"}),
        (200, {"id": "batch_x", "status": "validating"}),
        (200, {"id": "batch_x", "status": "expired",
               "output_file_id": "file-outx", "error_file_id": None}),
        (200, output.encode()),
    ])
    ex2 = _openai_executor(store, transport2)
    ex2.submit("job-ox", model="gpt-x")
    final2 = ex2.poll_once("job-ox")
    assert final2.state == BatchJobState.FAILED
    # Completed-in-expired-batch is still charged/reconciled.
    assert final2.results[0].outcome.value == "completed"
    assert final2.results[0].usage.input_tokens.value == 1


@pytest.mark.parametrize("provider", ["anthropic", "openai"])
def test_native_cancel_missing_provider_job_marks_live_job_uncertain(store, provider):
    _submit(store, "job-cancel-missing-" + provider, provider=provider,
            requests=ANTHROPIC_REQUESTS if provider == "anthropic" else OPENAI_REQUESTS)
    job_id = "job-cancel-missing-" + provider
    store.update_state(job_id, BatchJobState.QUEUED, upstream_batch_id="remote-404")
    transport = _Transport([(404, {"error": {"message": "missing"}})])
    executor = (
        _anthropic_executor(store, transport) if provider == "anthropic"
        else _openai_executor(store, transport))

    with pytest.raises(BatchUpstreamNotFound):
        executor.request_cancel(job_id)

    assert store.get_job(job_id).state == BatchJobState.UNCERTAIN


@pytest.mark.parametrize("provider", ["anthropic", "openai"])
def test_native_cancel_404_cannot_reopen_concurrently_terminal_job(store, provider):
    job_id = "job-cancel-terminal-race-" + provider
    _submit(store, job_id, provider=provider,
            requests=ANTHROPIC_REQUESTS if provider == "anthropic" else OPENAI_REQUESTS)
    store.update_state(job_id, BatchJobState.QUEUED, upstream_batch_id="remote-race")

    class TerminalizingTransport(_Transport):
        def __call__(self, method, url, headers, body):
            result = super().__call__(method, url, headers, body)
            store.update_state(job_id, BatchJobState.COMPLETED)
            return result

    transport = TerminalizingTransport([(404, {"error": {"message": "missing"}})])
    executor = (
        _anthropic_executor(store, transport) if provider == "anthropic"
        else _openai_executor(store, transport))

    with pytest.raises(BatchUpstreamNotFound):
        executor.request_cancel(job_id)

    assert store.get_job(job_id).state == BatchJobState.COMPLETED


# -- Budget ----------------------------------------------------------------------

def _guard(limit="100"):
    from decimal import Decimal
    from gateway.accounting.budgets import BudgetGuard
    from gateway.accounting.ledger import SpendLedger
    from gateway.accounting.budget_types import _Limit, BudgetPeriod, BudgetScope
    ledger = SpendLedger()
    guard = BudgetGuard(ledger, (
        _Limit(BudgetScope.GLOBAL, BudgetPeriod.DAILY, Decimal(limit)),))
    return guard, ledger


def test_priced_budget_reserve_and_settle_known(store):
    guard, ledger = _guard()
    _submit(store, "job-b", provider="anthropic", requests=ANTHROPIC_REQUESTS)
    results_jsonl = "\n".join(json.dumps(r) for r in [
        {"custom_id": "req-0", "result": {"type": "succeeded", "message": {
            "id": "m", "model": "claude-x",
            "usage": {"input_tokens": 5, "output_tokens": 7}}}},
        {"custom_id": "req-1", "result": {"type": "succeeded", "message": {
            "id": "m2", "model": "claude-x",
            "usage": {"input_tokens": 1, "output_tokens": 1}}}},
    ]) + "\n"
    transport = _Transport([
        (200, {"id": "msgbatch_b", "processing_status": "in_progress"}),
        (200, {"id": "msgbatch_b", "processing_status": "ended",
               "results_url": "https://api.anthropic.com/x/results"}),
        (200, results_jsonl.encode()),
    ])
    ex = _anthropic_executor(
        store, transport, budget_usd=50.0, budget_guard=guard,
        estimate_micros=10_000_000)
    ex.submit("job-b")
    # Atomic reserve before submit: one outstanding hold for the estimate.
    assert len(guard._holds) == 1 and not guard._holds[0].released
    hold = guard._holds[0]
    final = ex.poll_until_terminal("job-b")
    assert final.state == BatchJobState.COMPLETED
    # KNOWN usage settled: hold released, attempt booked in the SAME ledger.
    assert hold.released
    assert ledger._entries, "spend must be booked in the existing ledger"
    assert not guard._liabilities  # nothing retained on KNOWN


def test_priced_budget_retains_liability_when_usage_unknown(store):
    guard, ledger = _guard()
    _submit(store, "job-bu", provider="anthropic", requests=ANTHROPIC_REQUESTS)
    # Results without usage -> UNKNOWN -> liability retained.
    results_jsonl = "\n".join(json.dumps(r) for r in [
        {"custom_id": "req-0", "result": {"type": "succeeded", "message": {
            "id": "m", "model": "claude-x"}}},
        {"custom_id": "req-1", "result": {"type": "succeeded", "message": {
            "id": "m2", "model": "claude-x"}}},
    ]) + "\n"
    transport = _Transport([
        (200, {"id": "msgbatch_u", "processing_status": "in_progress"}),
        (200, {"id": "msgbatch_u", "processing_status": "ended",
               "results_url": "https://api.anthropic.com/x/results"}),
        (200, results_jsonl.encode()),
    ])
    ex = _anthropic_executor(
        store, transport, budget_usd=50.0, budget_guard=guard,
        estimate_micros=5_000_000)
    ex.submit("job-bu")
    hold = guard._holds[0]
    final = ex.poll_until_terminal("job-bu")
    assert final.state == BatchJobState.COMPLETED
    assert hold.released
    assert len(guard._liabilities) == 1  # estimate retained, not freed
    assert str(guard._liabilities[0].amount) == "5"


def test_priced_budget_fails_closed_without_estimate_or_guard(store):
    _submit(store, "job-bf", provider="anthropic", requests=ANTHROPIC_REQUESTS)
    ex = _anthropic_executor(store, _Transport([]), budget_usd=10.0)
    with pytest.raises(Exception) as ei:
        ex.submit("job-bf")
    assert "budget" in str(ei.value).lower()
    _submit(store, "job-bf2", provider="anthropic", requests=ANTHROPIC_REQUESTS)
    guard, _ledger = _guard()
    ex2 = _anthropic_executor(
        store, _Transport([]), budget_usd=10.0, budget_guard=guard,
        estimate_micros=0)
    with pytest.raises(Exception):
        ex2.submit("job-bf2")


def test_budget_exceeded_denies_before_submit(store):
    guard, _ledger = _guard(limit="0.001")  # 1 milli-USD
    _submit(store, "job-bx", provider="anthropic", requests=ANTHROPIC_REQUESTS)
    ex = _anthropic_executor(
        store, _Transport([]), budget_usd=10.0, budget_guard=guard,
        estimate_micros=10_000_000)
    with pytest.raises(Exception) as ei:
        ex.submit("job-bx")
    assert "budget" in str(ei.value).lower() or "exceeded" in str(ei.value).lower()


# -- Headroom ----------------------------------------------------------------------

def _controller(capacity=2):
    from gateway.admission_controller import AdmissionController
    from gateway.config import GatewayConfig
    config = GatewayConfig(upstream="http://127.0.0.1:1",
                           max_concurrent_global=capacity)
    return AdmissionController(config)


def test_headroom_disabled_by_default(store):
    from gateway.batch.headroom import ForegroundHeadroomGuard
    guard = ForegroundHeadroomGuard(None, enabled=False)
    guard.check()  # no-op, no controller needed


def test_headroom_probe_under_saturated_background_load(store):
    from gateway.batch.headroom import ForegroundHeadroomGuard
    from gateway.batch.native_common import BatchHeadroomUnavailable
    controller = _controller(capacity=2)
    guard = ForegroundHeadroomGuard(controller, reserve=1, enabled=True)
    # Saturate with background work: 1 active (capacity 2, reserve 1).
    entry = controller.request_admission("bg-client", priority=2, timeout=5.0, model="")
    assert controller.wait_for_admission(entry, timeout=5.0)
    try:
        # One foreground slot remains: probe passes (and releases).
        guard.check()
        assert controller._active_count == 1  # probe slot released
        # Saturate fully: second background slot.
        entry2 = controller.request_admission("bg-client", priority=2, timeout=5.0, model="")
        assert controller.wait_for_admission(entry2, timeout=5.0)
        with pytest.raises(BatchHeadroomUnavailable):
            guard.check()
    finally:
        controller.release("bg-client", 2, "", ticket=entry)
        try:
            controller.release("bg-client", 2, "", ticket=entry2)
        except Exception:
            pass


def test_headroom_required_without_guard_fails_closed(store):
    _submit(store, "job-h", provider="anthropic", requests=ANTHROPIC_REQUESTS)
    ex = _anthropic_executor(store, _Transport([]),
                             require_foreground_headroom=True)
    with pytest.raises(Exception) as ei:
        ex.submit("job-h")
    assert "headroom" in str(ei.value).lower()


def test_native_executor_factory_does_not_initialize_service_when_disallowed():
    from gateway.batch.native_executor_factory import build_native_executor

    service_calls = []
    capacity_calls = []
    result = build_native_executor(
        provider="openai", principal=None, environment="prod",
        generation=None, policy={"native_providers": ()},
        get_service=lambda: service_calls.append("unexpected"),
        capacity_mode_resolver=lambda *_args: capacity_calls.append("unexpected"),
    )
    assert result is None
    assert service_calls == []
    assert capacity_calls == []


# -- Wiring default-off --------------------------------------------------------------

def test_handler_native_construction_default_off():
    """No allowlist / no authority -> executor is None (501 stays)."""
    from gateway.runtime.handler_batch import GatewayBatchMixin
    mixin = object.__new__(GatewayBatchMixin)
    policy = {"native_providers": (), "budget_usd": 0.0,
              "foreground_headroom_enabled": False,
              "foreground_headroom_reserve": 1}
    assert mixin._native_executor_for(
        provider="anthropic", principal=None, environment="prod",
        generation=None, policy=policy) is None
    # Allowlisted but no generation authority -> still None.
    policy2 = dict(policy, native_providers=("anthropic",))
    assert mixin._native_executor_for(
        provider="anthropic", principal=None, environment="prod",
        generation=None, policy=policy2) is None


def test_generation_installs_authority_only_when_allowlisted():
    from gateway.config import GatewayConfig
    from gateway.runtime.generation_build import build_generation
    from gateway.batch.store import BatchExecutorAuthority
    config = GatewayConfig(upstream="http://127.0.0.1:1")
    gen = build_generation(config, generation_number=1)
    assert getattr(gen, "batch_executor_authority", None) is None
    config2 = GatewayConfig(upstream="http://127.0.0.1:1",
                            batch_native_providers=("anthropic",))
    gen2 = build_generation(config2, generation_number=2)
    assert isinstance(gen2.batch_executor_authority, BatchExecutorAuthority)
    assert gen2.batch_executor_authority.generation == 2
    # Controllers stay AdmissionController-only.
    from gateway.admission_controller import AdmissionController
    assert all(isinstance(c, AdmissionController)
               for c in gen2.controllers.values())


def test_artifact_failure_is_typed_anthropic(store):
    _submit(store, "job-af", provider="anthropic", requests=ANTHROPIC_REQUESTS)
    results_jsonl = "\n".join(json.dumps(r) for r in [
        {"custom_id": "req-0", "result": {"type": "succeeded", "message": {
            "id": "m", "model": "claude-x",
            "usage": {"input_tokens": 1, "output_tokens": 1}}}},
        {"custom_id": "req-1", "result": {"type": "succeeded", "message": {
            "id": "m2", "model": "claude-x",
            "usage": {"input_tokens": 1, "output_tokens": 1}}}},
    ]) + "\n"
    transport = _Transport([
        (200, {"id": "msgbatch_af", "processing_status": "in_progress"}),
        (200, {"id": "msgbatch_af", "processing_status": "ended",
               "results_url": "https://api.anthropic.com/x/results"}),
        (200, results_jsonl.encode()),
    ])
    ex = _anthropic_executor(store, transport)
    ex.submit("job-af")
    import sqlite3
    conn = sqlite3.connect(store.database_path)
    conn.execute(
        "CREATE TRIGGER fail_artifact_a BEFORE INSERT "
        "ON batch_job_results_artifact BEGIN SELECT RAISE(ABORT, "
        "'injected artifact failure'); END")
    conn.commit(); conn.close()
    with pytest.raises(BatchResultArtifactError):
        ex.poll_once("job-af")
    assert store.get_job("job-af").state == BatchJobState.UNCERTAIN
