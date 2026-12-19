"""Managed batch inference must take its permit from the serving Go authority."""
from types import SimpleNamespace
import threading

import pytest

from gateway.batch.go_admission import (
    GoBatchAdmissionDenied, GoBatchAdmissionUncertain, GoBatchPermit,
    acquire_go_batch_permit,
)
from gateway.batch.job import RequestOutcome
from gateway.batch.managed_runner import ManagedBatchRunner
from gateway.providers.types import ProviderTarget
from gateway.runtime.capacity_authority import AcquireResult


class _Store:
    def get_job(self, _job_id):
        return SimpleNamespace(cancel_requested=False)


class _GoAuthority:
    mode = "go"

    def __init__(self, *, verdict="admitted", grant=True,
                 cancel_state="cancelled", release_error=False,
                 renew_entered=None, renew_release=None):
        self.verdict = verdict
        self.grant = grant
        self.cancel_state = cancel_state
        self.release_error = release_error
        self.renew_entered = renew_entered
        self.renew_release = renew_release
        self.requests = []
        self.releases = []
        self.cancelled = []

    def acquire(self, request, timeout_s=0):
        self.requests.append(request)
        ticket = SimpleNamespace(
            reservation_id="r-1", lease_ttl_ms=60000, logical=request.logical_request_id,
            queue_token="q-1", queue_position=0)
        return AcquireResult(verdict=self.verdict, reason="test",
                             ticket=ticket,
                             reservation_id=ticket.reservation_id)

    def wait_grant(self, _ticket, timeout_s=0, cancel_check=None):
        return self.grant

    def cancel_ticket(self, _request, ticket):
        self.cancelled.append(ticket)
        return self.cancel_state

    def release(self, ticket, outcome="succeeded"):
        self.releases.append((ticket, outcome))
        if self.release_error:
            raise RuntimeError("release uncertain")

    def renew(self, _ticket, additional_ttl_ms=60000):
        if self.renew_entered is not None:
            self.renew_entered.set()
        if self.renew_release is not None:
            self.renew_release.wait(5)
        return SimpleNamespace(ok=True)


def _scope():
    return {
        "model": "upstream-model",
        "target_id": "credential-ref-7",
        "endpoint": "https://provider.example/v1",
        "credential_scope": "credential-health-7",
        "runtime_generation": 7,
    }


def _run(authority, execute):
    runner = ManagedBatchRunner(_Store())
    return runner._run_one(
        None, "job-1", 2, {"model": "alias-model"},
        lambda _idx, item: SimpleNamespace(model=item["model"]),
        execute, object(),
        ProviderTarget(base_url="https://provider.example/v1",
                       provider="provider-x", account="account-y"),
        object(), 5.0, None, client="client-z", provider="provider-x",
        go_authority=authority, capacity_mode="go", environment="prod",
        runtime_generation=7, policy_generation=11,
        capacity_scope=_scope())


def test_managed_item_acquires_full_go_scope_before_dispatch_and_settles_once():
    authority = _GoAuthority()
    sent = []
    result = _run(authority, lambda **_kwargs: (
        sent.append(True) or SimpleNamespace(
            status=200, error=None, terminal_incomplete=False,
            evidence=SimpleNamespace(value="complete"), usage=None)))

    assert result.outcome == RequestOutcome.COMPLETED
    assert sent == [True]
    assert len(authority.requests) == 1
    request = authority.requests[0]
    assert (request.client_id, request.provider_id, request.account_id,
            request.environment, request.model_id, request.target_id,
            request.endpoint, request.credential_scope,
            request.runtime_generation, request.policy_generation,
            request.workload_class) == (
                "client-z", "provider-x", "account-y", "prod",
                "upstream-model", "credential-ref-7",
                "https://provider.example/v1", "credential-health-7",
                7, 11, "background")
    assert len(authority.releases) == 1
    assert authority.releases[0][1] == "succeeded"


def test_production_handler_dispatch_passes_pinned_go_client_and_revision(monkeypatch):
    from types import SimpleNamespace

    import gateway.runtime.handler_batch as handler_batch
    from gateway.runtime.context import RuntimeGeneration

    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "go")
    authority = _GoAuthority()
    runtime = SimpleNamespace(
        go_capacity_client=authority,
        _go_policy_receipt={"policy_revision": 19})
    generation = RuntimeGeneration(
        generation=17,
        config=SimpleNamespace(
            capacity_authority_mode="go", routing_mode="provider_routes",
            provider_id="provider-x"),
        controllers={"prod": object()},
        capacity_mode="go")
    pinned_controller = generation.controllers["prod"]
    stale_controller = object()
    handler = SimpleNamespace(
        server=SimpleNamespace(application=SimpleNamespace(runtime=runtime)),
        admission_controller=stale_controller,
        _batch_execution_resolver=None,
        _get_batch_service=lambda: object(),
        _batch_policy=lambda _config: {
            "scheduling_priority": 2, "provider_profiles": {}},
    )
    captured = {}
    monkeypatch.setattr(
        handler_batch, "dispatch_gateway_managed_job",
        lambda *args, **kwargs: captured.update(args=args, kwargs=kwargs))

    handler_batch.GatewayBatchMixin._dispatch_batch_job(
        handler, "job-1", [{"model": "m"}],
        principal=SimpleNamespace(name="client-z", permissions=()),
        environment="prod", generation=generation,
        selected_provider="provider-x", selected_account="account-y")

    assert captured["kwargs"]["capacity_mode"] == "go"
    assert captured["kwargs"]["go_authority"] is authority
    assert captured["kwargs"]["admission_controller"] is pinned_controller
    assert captured["kwargs"]["admission_controller"] is not stale_controller
    assert captured["kwargs"]["runtime_generation"] == 17
    assert captured["kwargs"]["policy_generation"] == 19


def test_production_batch_dispatch_fails_closed_without_route_controller(
        monkeypatch):
    from types import SimpleNamespace

    import gateway.runtime.handler_batch as handler_batch
    from gateway.batch.job import BatchJobState
    from gateway.runtime.context import RuntimeGeneration

    failed = []
    service = SimpleNamespace(store=SimpleNamespace(
        transition_if=lambda job_id, from_states, state: failed.append(
            (job_id, from_states, state))))
    generation = RuntimeGeneration(
        generation=17,
        config=SimpleNamespace(
            capacity_authority_mode="python", routing_mode="provider_routes",
            provider_id="provider-x"),
        controllers={"other-environment": object()},
        capacity_mode="python")
    handler = SimpleNamespace(
        admission_controller=object(),
        _batch_execution_resolver=None,
        _get_batch_service=lambda: service,
        _batch_policy=lambda _config: {
            "scheduling_priority": 2, "provider_profiles": {}},
    )
    launched = []
    monkeypatch.setattr(
        handler_batch, "dispatch_gateway_managed_job",
        lambda *args, **kwargs: launched.append((args, kwargs)))

    handler_batch.GatewayBatchMixin._dispatch_batch_job(
        handler, "job-missing-controller", [{"model": "m"}],
        principal=SimpleNamespace(name="client-z", permissions=()),
        environment="prod", generation=generation,
        selected_provider="provider-x", selected_account="account-y")

    assert failed == [(
        "job-missing-controller", (BatchJobState.PENDING,),
        BatchJobState.FAILED)]
    assert launched == []


def test_batch_runtime_authority_comes_from_serving_application():
    from types import SimpleNamespace

    import gateway.runtime.handler_batch as handler_batch
    from gateway.runtime.composition import RuntimePublicationError

    serving_runtime = SimpleNamespace(
        publication_failure=("capacity_policy_publication",),
        generation=SimpleNamespace(generation=8))
    stale_handler_runtime = SimpleNamespace(
        publication_failure=(), generation=SimpleNamespace(generation=3))
    handler = SimpleNamespace(
        server=SimpleNamespace(application=SimpleNamespace(
            runtime=serving_runtime)),
        runtime=stale_handler_runtime)

    assert handler_batch.GatewayBatchMixin._batch_runtime(handler) \
        is serving_runtime
    with pytest.raises(RuntimePublicationError):
        handler_batch.GatewayBatchMixin._assert_upstream_dispatch_ready(
            handler)


def test_batch_application_without_runtime_does_not_adopt_handler_runtime():
    import gateway.runtime.handler_batch as handler_batch

    handler = SimpleNamespace(
        server=SimpleNamespace(application=SimpleNamespace(runtime=None)),
        runtime=SimpleNamespace(publication_failure=()))

    with pytest.raises(RuntimeError, match="no initialized runtime"):
        handler_batch.GatewayBatchMixin._batch_runtime(handler)


def test_batch_service_uses_request_generation_from_serving_application(
        monkeypatch):
    import gateway.batch.store as batch_store
    import gateway.runtime.batch_runtime_owner as batch_owner
    import gateway.runtime.handler_batch as handler_batch

    active_runtime_generation = SimpleNamespace(
        config=SimpleNamespace(batch_enabled=True))
    request_generation = SimpleNamespace(
        config=SimpleNamespace(batch_enabled=True), generation=9)
    stale_handler_generation = SimpleNamespace(
        config=SimpleNamespace(batch_enabled=False), generation=2)
    active_runtime = SimpleNamespace(generation=active_runtime_generation)
    captured = {}

    class Owner:
        def get_service(self, **kwargs):
            captured.update(kwargs)
            return "batch-service"

    def runtime_owner(runtime, _target_cls):
        captured["runtime"] = runtime
        return Owner()

    monkeypatch.setattr(batch_store, "default_job_store_path", lambda: "db")
    monkeypatch.setattr(batch_owner, "runtime_owner", runtime_owner)
    monkeypatch.setattr(handler_batch, "batch_runtime_policy", lambda _cfg: {})
    handler = SimpleNamespace(
        server=SimpleNamespace(application=SimpleNamespace(
            runtime=active_runtime)),
        _request_generation=request_generation,
        generation=stale_handler_generation)

    result = handler_batch.GatewayBatchMixin._get_batch_service(handler)

    assert result == "batch-service"
    assert captured["runtime"] is active_runtime
    assert captured["generation"] is request_generation


def test_queued_promotion_race_is_released_without_provider_dispatch():
    authority = _GoAuthority(verdict="queued", grant=False,
                             cancel_state="granted")
    sent = []
    result = _run(authority, lambda **_kwargs: sent.append(True))

    assert result.outcome == RequestOutcome.FAILED
    assert sent == []
    assert len(authority.cancelled) == 1
    assert len(authority.releases) == 1
    assert authority.releases[0][1] == "cancelled"


def test_ambiguous_go_release_marks_item_uncertain():
    authority = _GoAuthority(release_error=True)
    result = _run(authority, lambda **_kwargs: SimpleNamespace(
        status=200, error=None, terminal_incomplete=False,
        evidence=SimpleNamespace(value="complete"), usage=None))

    assert result.outcome == RequestOutcome.UNCERTAIN
    assert result.error_kind == "capacity_authority_settlement_uncertain"


def test_settlement_failure_overrides_known_predispatch_refusal():
    from gateway.providers.types import PreDispatchValidationError

    authority = _GoAuthority(release_error=True)
    result = _run(authority, lambda **_kwargs: (_ for _ in ()).throw(
        PreDispatchValidationError("invalid request")))

    assert result.outcome == RequestOutcome.UNCERTAIN
    assert result.error_kind == "provider_request_rejected_before_send"


def test_provider_execution_exception_is_durably_uncertain(tmp_path):
    from gateway.batch.job import BatchJobState
    from gateway.batch.service import BatchSubmissionService
    from gateway.batch.store import BatchJobStore
    from tests.integration.batch.test_batch_inference import _principal, _submission

    store = BatchJobStore(database_path=str(tmp_path / "batch-raise.sqlite3"))
    service = BatchSubmissionService(store)
    submission = _submission(job_id="job-execute-raise", count=2)
    service.submit_job(submission=submission, principal=_principal())
    authority = _GoAuthority()
    calls = []

    def execute(**_kwargs):
        calls.append(True)
        raise OSError("transport ended after possible send")

    record = service.run_gateway_managed(
        submission.job_id, requests=submission.requests,
        execution_resolver=lambda _idx, _item: (
            object(), ProviderTarget(
                base_url="https://provider.example/v1",
                provider="provider-x", account="account-y"),
            object(), _scope()),
        runner=execute, client="client-z", provider="provider-x",
        capacity_mode="go", go_authority=authority, environment="prod",
        runtime_generation=7, policy_generation=11)

    assert record.state == BatchJobState.UNCERTAIN
    assert calls == [True]
    assert record.results[0].outcome == RequestOutcome.UNCERTAIN
    assert record.results[0].error_kind == "provider_execution_outcome_unknown"
    assert record.results[1].evidence == "not_dispatched_after_uncertain"


def test_uncertain_go_settlement_stops_remaining_items_and_marks_job(tmp_path):
    from gateway.batch.job import BatchJobState
    from gateway.batch.service import BatchSubmissionService
    from gateway.batch.store import BatchJobStore
    from tests.integration.batch.test_batch_inference import _principal, _submission

    store = BatchJobStore(database_path=str(tmp_path / "batch.sqlite3"))
    service = BatchSubmissionService(store)
    submission = _submission(job_id="job-uncertain-go", count=2)
    service.submit_job(submission=submission, principal=_principal())
    authority = _GoAuthority(release_error=True)
    sent = []
    record = service.run_gateway_managed(
        submission.job_id, requests=submission.requests,
        execution_resolver=lambda _idx, _item: (
            object(), ProviderTarget(
                base_url="https://provider.example/v1",
                provider="provider-x", account="account-y"),
            object(), _scope()),
        runner=lambda **_kwargs: (
            sent.append(True) or SimpleNamespace(
                status=200, error=None, terminal_incomplete=False,
                evidence=SimpleNamespace(value="complete"), usage=None)),
        client="client-z", provider="provider-x", capacity_mode="go",
        go_authority=authority, environment="prod", runtime_generation=7,
        policy_generation=11)

    assert record.state == BatchJobState.UNCERTAIN
    assert sent == [True]
    assert [result.outcome for result in record.results] == [
        RequestOutcome.UNCERTAIN, RequestOutcome.CANCELLED]
    assert record.results[1].evidence == "not_dispatched_after_uncertain"


def test_queued_timeout_requires_confirmed_cancellation():
    authority = _GoAuthority(verdict="queued", grant=False,
                             cancel_state="cancelled")
    request = SimpleNamespace(logical_request_id="queued-1")
    try:
        acquire_go_batch_permit(authority, request, timeout_s=0.01)
    except GoBatchAdmissionDenied as exc:
        assert not exc.cancelled
    else:
        raise AssertionError("queued timeout should deny dispatch")
    assert len(authority.cancelled) == 1


def test_ambiguous_queued_cancellation_is_uncertain_and_never_dispatches():
    authority = _GoAuthority(verdict="queued", grant=False,
                             cancel_state="unknown")
    sent = []
    result = _run(authority, lambda **_kwargs: sent.append(True))

    assert result.outcome == RequestOutcome.UNCERTAIN
    assert sent == []


def test_settlement_does_not_release_while_renewal_rpc_is_in_flight():
    entered = threading.Event()
    finish = threading.Event()
    authority = _GoAuthority(
        renew_entered=entered, renew_release=finish)
    ticket = SimpleNamespace(reservation_id="r-1", lease_ttl_ms=1)
    permit = GoBatchPermit(authority, SimpleNamespace(), ticket)
    try:
        assert entered.wait(2)
        try:
            permit.settle()
        except GoBatchAdmissionUncertain:
            pass
        else:
            raise AssertionError("in-flight renewal must leave settlement uncertain")
        assert authority.releases == []
    finally:
        finish.set()
