import json
import pytest
from types import SimpleNamespace
from unittest import mock

from gateway.config import GatewayConfig, ProviderBatchProfile
from gateway.config_clients import parse_provider_batch_profiles
from gateway.config_validation import validate_gateway_config
from gateway.batch.job import (
    BatchExecutionMode, BatchJobRecord, BatchJobState, BatchRequestResult,
    RequestOutcome,
)
from gateway.batch.service import BatchSubmission, BatchSubmissionService
from gateway.batch.store import BatchJobStore


def _runtime_config(**overrides):
    from gateway.config import ClientCredential

    values = dict(
        upstream="http://127.0.0.1:9", provider_id="test",
        status_api_key="s",
        client_credentials=(ClientCredential("ci", "secret-one"),),
    )
    values.update(overrides)
    return GatewayConfig(**values)


def test_parse_provider_batch_profiles_json():
    raw = json.dumps({
        "openai": {
            "max_active_jobs": 4,
            "max_background_inflight": 8,
            "foreground_reserve": 2,
            "max_requests_per_batch": 500,
            "max_payload_bytes": 1048576,
        }
    })
    profiles = parse_provider_batch_profiles(raw)
    assert "openai" in profiles
    p = profiles["openai"]
    assert p.max_active_jobs == 4
    assert p.max_background_inflight == 8
    assert p.foreground_reserve == 2
    assert p.max_requests_per_batch == 500
    assert p.max_payload_bytes == 1048576


def test_parse_provider_batch_profiles_segments():
    raw = "anthropic:max_active_jobs=2:max_background_inflight=4,openrouter:max_requests_per_batch=100"
    profiles = parse_provider_batch_profiles(raw)
    assert len(profiles) == 2
    assert profiles["anthropic"].max_active_jobs == 2
    assert profiles["anthropic"].max_background_inflight == 4
    assert profiles["openrouter"].max_requests_per_batch == 100


def test_validate_gateway_config_provider_batch_profiles():
    base = GatewayConfig(
        batch_enabled=True,
        batch_provider_profiles={
            "openai": ProviderBatchProfile(
                max_active_jobs=2,
                max_background_inflight=4,
                foreground_reserve=1,
                max_requests_per_batch=100,
                max_payload_bytes=10000,
            )
        }
    )
    validate_gateway_config(base)

    # Negative validation: negative active jobs
    invalid = GatewayConfig(
        batch_enabled=True,
        batch_provider_profiles={
            "openai": ProviderBatchProfile(max_active_jobs=-1)
        }
    )
    with pytest.raises(ValueError, match="max_active_jobs.*must be non-negative"):
        validate_gateway_config(invalid)

    # Negative validation: 0 inflight (must be >= 1)
    invalid_inflight = GatewayConfig(
        batch_enabled=True,
        batch_provider_profiles={
            "openai": ProviderBatchProfile(max_background_inflight=0)
        }
    )
    with pytest.raises(ValueError, match="max_background_inflight.*must be positive"):
        validate_gateway_config(invalid_inflight)


def test_run_gateway_managed_concurrent_execution(tmp_path):
    store = BatchJobStore(tmp_path / "batch.db")
    service = BatchSubmissionService(store)

    sub = BatchSubmission(
        client="test-client",
        environment="freeinference",
        provider="freeinference",
        account="prod",
        idempotency_key="key-concurrent-1",
        mode=BatchExecutionMode.GATEWAY_MANAGED,
        requests=[
            {"model": "test-m", "messages": [{"role": "user", "content": f"msg {i}"}]}
            for i in range(10)
        ],
    )
    from gateway.security import PrincipalResolver
    resolver = PrincipalResolver(permissions_by_client={"test-client": ("traffic:use",)})
    principal = resolver.resolve_authenticated("test-client", "cred-id")
    record, _ = service.submit_job(submission=sub, principal=principal)

    def dummy_runner(adapter, target, request, credential):
        import time
        time.sleep(0.01)
        return SimpleNamespace(status=200, error=None, evidence=SimpleNamespace(value="ok"))

    done = service.run_gateway_managed(
        record.job_id,
        requests=sub.requests,
        runner=dummy_runner,
        max_concurrency=4,
    )
    assert done.state == BatchJobState.COMPLETED
    results = store.get_job(record.job_id).results
    assert len(results) == 10
    # Outcomes are in order
    for idx, r in enumerate(results):
        assert r.index == idx
        assert r.outcome == RequestOutcome.COMPLETED


def test_dispatch_window_drains_launched_work_and_stops_on_uncertain():
    import threading

    from gateway.batch.dispatch_window import run_dispatch_window

    launched = []
    recorded = []
    lock = threading.Lock()
    both_started = threading.Barrier(2)
    uncertain_recorded = threading.Event()

    def execute(index):
        with lock:
            launched.append(index)
        both_started.wait(timeout=2)
        if index == 1:
            assert uncertain_recorded.wait(timeout=2)
        return index

    def record(index):
        recorded.append(index)
        if index == 0:
            uncertain_recorded.set()

    result = run_dispatch_window(
        total=5,
        max_workers=2,
        execute_item=execute,
        cancel_requested=lambda: False,
        record_result=record,
        is_uncertain=lambda index: index == 0,
    )

    assert set(launched) == {0, 1}
    assert {index for index, _ in result.results} == {0, 1}
    assert set(recorded) == {0, 1}
    assert result.next_index == 2
    assert result.stop_reason == "uncertain"


def test_dispatch_window_cancellation_precedes_uncertain_result():
    from gateway.batch.dispatch_window import run_dispatch_window

    checks = iter((False, True))
    result = run_dispatch_window(
        total=3,
        max_workers=2,
        execute_item=lambda index: index,
        cancel_requested=lambda: next(checks, True),
        record_result=lambda _item: None,
        is_uncertain=lambda index: index == 0,
    )

    assert result.next_index == 1
    assert result.stop_reason == "cancelled"


def test_early_queue_rejection_on_deadline_expiry(tmp_path):
    store = BatchJobStore(tmp_path / "batch.db")
    service = BatchSubmissionService(store)

    sub = BatchSubmission(
        client="test-client",
        environment="freeinference",
        provider="freeinference",
        account="prod",
        idempotency_key="key-deadline-1",
        mode=BatchExecutionMode.GATEWAY_MANAGED,
        requests=[{"model": "test-m", "messages": []}],
    )
    from gateway.security import PrincipalResolver
    resolver = PrincipalResolver(permissions_by_client={"test-client": ("traffic:use",)})
    principal = resolver.resolve_authenticated("test-client", "cred-id")
    record, _ = service.submit_job(submission=sub, principal=principal)

    mock_controller = mock.Mock()
    done = service.run_gateway_managed(
        record.job_id,
        requests=sub.requests,
        admission_controller=mock_controller,
        queue_wait=0.0,
    )
    results = store.get_job(record.job_id).results
    assert len(results) == 1
    assert results[0].outcome == RequestOutcome.FAILED
    assert results[0].error_kind == "admission_denied"
    assert results[0].evidence == "queue_deadline_expired"
    # Never called request_admission because it failed fast
    mock_controller.request_admission.assert_not_called()


def test_http_submission_provider_profile_limits():
    from tests.integration.batch.test_batch_inference_http import _GatewayFixture, _submit_body
    profile_json = json.dumps({"freeinference": {"max_requests_per_batch": 2}})
    profiles = parse_provider_batch_profiles(profile_json)
    fixture = _GatewayFixture({"batch_provider_profiles": profiles})
    try:
        # 3 requests exceeds provider max_requests_per_batch of 2
        status, body = fixture._request(
            "POST", "/v1/batches",
            _submit_body(job_count=3, key="limit-test-1"),
            client="client-a")
        assert status == 400
        assert body["error"]["code"] == "batch_too_large"
        assert "provider maximum is 2" in body["error"]["message"]

        # 2 requests succeeds
        status_ok, body_ok = fixture._request(
            "POST", "/v1/batches",
            _submit_body(job_count=2, key="limit-test-2"),
            client="client-a")
        assert status_ok == 201
    finally:
        fixture.close()


def test_http_submission_provider_profile_max_active_jobs(monkeypatch):
    from tests.integration.batch.test_batch_inference_http import _GatewayFixture, _submit_body
    from gateway.runtime.entrypoint import GatewayHandler

    # This test qualifies submission admission. Keep accepted jobs pending so
    # their capacity remains active; an unbound provider adapter can fail the
    # jobs asynchronously before the third request observes the limit.
    monkeypatch.setattr(
        GatewayHandler, "_dispatch_created_batch_job",
        lambda *args, **kwargs: None)
    profile_json = json.dumps({"freeinference": {"max_active_jobs": 2}})
    profiles = parse_provider_batch_profiles(profile_json)
    fixture = _GatewayFixture({"batch_provider_profiles": profiles})
    try:
        # First job succeeds (created=True)
        status1, body1 = fixture._request(
            "POST", "/v1/batches",
            _submit_body(job_count=1, key="active-test-1"),
            client="client-a")
        assert status1 == 201
        assert body1["created"] is True

        # Second job succeeds (now 2 active jobs)
        status2, body2 = fixture._request(
            "POST", "/v1/batches",
            _submit_body(job_count=1, key="active-test-2"),
            client="client-a")
        assert status2 == 201
        assert body2["created"] is True

        # Third job exceeds max_active_jobs of 2 -> 429 batch_capacity_exceeded
        status3, body3 = fixture._request(
            "POST", "/v1/batches",
            _submit_body(job_count=1, key="active-test-3"),
            client="client-a")
        assert status3 == 429
        assert body3["error"]["code"] == "batch_capacity_exceeded"
        assert "Too many active batch jobs for provider 'freeinference'" in body3["error"]["message"]
    finally:
        fixture.close()


def test_batch_job_record_terminal_properties():
    j_pending = BatchJobRecord(
        job_id="j1", client="client-a", environment="prod", provider="openai", account="prod",
        mode=BatchExecutionMode.GATEWAY_MANAGED, state=BatchJobState.PENDING)
    assert not j_pending.terminal
    assert not j_pending.is_terminal

    j_submitting = BatchJobRecord(
        job_id="j2", client="client-a", environment="prod", provider="openai", account="prod",
        mode=BatchExecutionMode.GATEWAY_MANAGED, state=BatchJobState.SUBMITTING)
    assert not j_submitting.terminal
    assert not j_submitting.is_terminal

    j_completed = BatchJobRecord(
        job_id="j3", client="client-a", environment="prod", provider="openai", account="prod",
        mode=BatchExecutionMode.GATEWAY_MANAGED, state=BatchJobState.COMPLETED)
    assert j_completed.terminal
    assert j_completed.is_terminal

    j_failed = BatchJobRecord(
        job_id="j4", client="client-a", environment="prod", provider="openai", account="prod",
        mode=BatchExecutionMode.GATEWAY_MANAGED, state=BatchJobState.FAILED)
    assert j_failed.terminal
    assert j_failed.is_terminal

    j_cancelled = BatchJobRecord(
        job_id="j5", client="client-a", environment="prod", provider="openai", account="prod",
        mode=BatchExecutionMode.GATEWAY_MANAGED, state=BatchJobState.CANCELLED)
    assert j_cancelled.terminal
    assert j_cancelled.is_terminal

    j_uncertain = BatchJobRecord(
        job_id="j6", client="client-a", environment="prod", provider="openai", account="prod",
        mode=BatchExecutionMode.GATEWAY_MANAGED, state=BatchJobState.UNCERTAIN)
    assert not j_uncertain.terminal
    assert not j_uncertain.is_terminal


def test_supervisor_config_validation():
    valid = GatewayConfig(
        batch_enabled=True,
        batch_supervisor_max_concurrent_polls=5,
        batch_supervisor_base_backoff_seconds=2.0,
        batch_supervisor_max_backoff_seconds=30.0,
        batch_supervisor_scan_interval_seconds=10.0,
    )
    validate_gateway_config(valid)

    # Max backoff < base backoff must fail
    invalid_backoff = GatewayConfig(
        batch_enabled=True,
        batch_supervisor_base_backoff_seconds=10.0,
        batch_supervisor_max_backoff_seconds=5.0,
    )
    with pytest.raises(ValueError, match="MAX_BACKOFF_SECONDS must be >= base backoff"):
        validate_gateway_config(invalid_backoff)


def test_batch_policy_status_reporting():
    from gateway.runtime.handler_control import GatewayControlMixin
    from gateway.batch.job import BatchJobState

    host = mock.Mock()
    host.health_service = None
    host.admission_controller = mock.Mock()
    host.admission_controller.get_status.return_value = {"status": "ok"}
    host._batch_service = mock.Mock()
    host._batch_service.active_job_count.return_value = 3
    host._batch_service.store = mock.Mock()
    host._batch_service.store.count_jobs_in_states.return_value = 2

    config = GatewayConfig(
        batch_enabled=True,
        batch_provider_profiles={
            "openai": ProviderBatchProfile(max_active_jobs=4, max_background_inflight=8)
        },
        batch_supervisor_max_concurrent_polls=12,
        batch_supervisor_base_backoff_seconds=1.5,
    )
    host._active_config.return_value = config
    host.admission_controllers = {}
    host._authorize_control_endpoint.return_value = True
    host.server = None
    host.runtime = None
    host.generation = None

    with mock.patch("json.dumps") as mock_dumps:
        mock_dumps.side_effect = lambda obj, **kw: "{}"
        GatewayControlMixin._handle_status(host)
        status = mock_dumps.call_args[0][0]

    bp = status["batch_policy"]
    assert bp["enabled"] is True
    assert bp["active_jobs"] == 3
    assert bp["queue_depth"] == 2
    assert bp["provider_profiles"]["openai"]["max_background_inflight"] == 8
    assert bp["supervisor"]["max_concurrent_polls"] == 12
    assert bp["supervisor"]["base_backoff_seconds"] == 1.5


def test_batch_policy_projection_without_service_reports_unknown_activity():
    from gateway.batch.status import batch_policy_status

    status = batch_policy_status(GatewayConfig(batch_enabled=False), None, None)

    assert status["enabled"] is False
    # No service/store: the count is UNKNOWN, not zero (LOC-R35-008).
    assert status["active_jobs"] is None
    assert status["queue_depth"] is None
    assert status["provider_modes"] == {}


def test_batch_policy_projection_uses_pinned_generation_capabilities(monkeypatch):
    from gateway.batch.status import batch_policy_status
    from gateway.providers.types import FEATURE_NATIVE_BATCH

    generation = object()
    adapter = mock.Mock()
    adapter.capabilities.return_value.has_feature.side_effect = (
        lambda feature: feature == FEATURE_NATIVE_BATCH)
    selected = []

    def select(actual_generation, provider, environment):
        selected.append((actual_generation, provider, environment))
        return adapter

    monkeypatch.setattr(
        "gateway.router.adapter_selection.select_adapter_for_target", select)
    config = GatewayConfig(
        batch_enabled=True,
        provider_id="openai",
        environment_providers={"staging": "openai"},
    )

    status = batch_policy_status(config, generation, None)

    assert selected == [(generation, "openai", "staging")]
    assert status["provider_modes"]["openai"] == {
        "native_batch": True, "mode": "native"}


def test_batch_status_uses_application_generation_config_and_capabilities(monkeypatch):
    from gateway.runtime.handler_control import GatewayControlMixin
    from gateway.providers.types import FEATURE_NATIVE_BATCH

    active_config = GatewayConfig(batch_enabled=False)
    generation_config = GatewayConfig(
        batch_enabled=True, provider_id="openai")
    generation = SimpleNamespace(config=generation_config)
    adapter = mock.Mock()
    adapter.capabilities.return_value.has_feature.side_effect = (
        lambda feature: feature == FEATURE_NATIVE_BATCH)
    selected = []
    monkeypatch.setattr(
        "gateway.router.adapter_selection.select_adapter_for_target",
        lambda actual, provider, environment: (
            selected.append((actual, provider, environment)) or adapter),
    )

    host = mock.Mock()
    host.health_service = None
    host.admission_controller.get_status.return_value = {"status": "ok"}
    host._active_config.return_value = active_config
    host.admission_controllers = {}
    host._authorize_control_endpoint.return_value = True
    host.server.application.generation = generation
    # A stale compatibility mirror must not supply batch adapter selection.
    host.generation = object()
    host._batch_service = None

    with mock.patch("json.dumps") as mock_dumps:
        mock_dumps.side_effect = lambda obj, **kw: "{}"
        GatewayControlMixin._handle_status(host)
        status = mock_dumps.call_args[0][0]

    assert selected == [(generation, "openai", "")]
    assert status["settings"]["batch_enabled"] is True
    assert status["batch_policy"]["enabled"] is True
    assert status["batch_policy"]["provider_modes"]["openai"] == {
        "native_batch": True, "mode": "native"}


def test_batch_cache_affinity_hint_forwarding():
    from gateway.router.affinity import default_store, CacheAffinityTarget
    store = default_store()
    store.remember_route(
        principal_name="client-a",
        provider="openrouter",
        account="freeinference",
        model_key="glm-5",
        client_session_id="sess-1",
        target=CacheAffinityTarget(
            provider="openrouter", account="freeinference",
            model_id="glm-5", registry_model="glm-5"),
    )
    recalled = store.recall_for_route(
        principal_name="client-a",
        provider="openrouter",
        account="freeinference",
        model_key="glm-5",
        client_session_id="sess-1",
    )
    assert recalled is not None
    assert recalled.provider == "openrouter"
    assert recalled.model_id == "glm-5"


def test_batch_authorization_client_key_scope_restrictions():
    from gateway.security.auth import AuthorizationDenied
    from gateway.security.authorization import parse_permission_tokens
    principal = SimpleNamespace(
        name="ci",
        permissions=parse_permission_tokens((
            "traffic:use", "model:code-fast", "model:general",
            "provider:freeinference", "account:freeinference",
            "provider:openrouter", "account:openrouter",
        )),
    )
    # Restricted key
    client_key = SimpleNamespace(
        name="ci",
        providers=("freeinference",),
        accounts=("freeinference",),
        models=("code-fast",),
    )

    # 1. Unpermitted provider
    with pytest.raises(AuthorizationDenied, match="provider 'openrouter' is not permitted"):
        BatchSubmissionService.authorize_submission(
            principal, provider="openrouter", account="freeinference", client_key=client_key)

    # 2. Unpermitted account
    with pytest.raises(AuthorizationDenied, match="account 'other' is not permitted"):
        BatchSubmissionService.authorize_submission(
            principal, provider="freeinference", account="other", client_key=client_key)

    # 3. Unpermitted model
    with pytest.raises(AuthorizationDenied, match="model 'general' is not permitted"):
        BatchSubmissionService.authorize_submission(
            principal, provider="freeinference", account="freeinference",
            client_key=client_key, models=["general"])

    # 4. Missing/empty model when key restricts models
    with pytest.raises(AuthorizationDenied, match="model '' is not permitted"):
        BatchSubmissionService.authorize_submission(
            principal, provider="freeinference", account="freeinference",
            client_key=client_key, models=[""])

    # 5. Permitted provider, account, and model
    BatchSubmissionService.authorize_submission(
        principal, provider="freeinference", account="freeinference",
        client_key=client_key, models=["code-fast"])


def test_batch_provider_wide_shared_background_concurrency():
    import tempfile
    import threading
    import time
    from pathlib import Path

    with tempfile.TemporaryDirectory() as temp:
        store = BatchJobStore(database_path=Path(temp) / "jobs.sqlite3")
        service = BatchSubmissionService(store)

        active_in_flight = 0
        max_observed_in_flight = 0
        lock = threading.Lock()

        def slow_execute(**kwargs):
            nonlocal active_in_flight, max_observed_in_flight
            with lock:
                active_in_flight += 1
                if active_in_flight > max_observed_in_flight:
                    max_observed_in_flight = active_in_flight
            time.sleep(0.05)
            with lock:
                active_in_flight -= 1
            return SimpleNamespace(status=200, error=None, usage=None)

        job1 = BatchJobRecord(
            job_id="j1", client="client-a", environment="prod", provider="shared-prov", account="prod",
            mode=BatchExecutionMode.GATEWAY_MANAGED, state=BatchJobState.PENDING,
            requests=[{"custom_id": f"r-{i}", "model": "m"} for i in range(4)],
            request_count=4, created_at=time.time(), updated_at=time.time())
        store.submit(job1)

        job2 = BatchJobRecord(
            job_id="j2", client="client-b", environment="prod", provider="shared-prov", account="prod",
            mode=BatchExecutionMode.GATEWAY_MANAGED, state=BatchJobState.PENDING,
            requests=[{"custom_id": f"r-{i}", "model": "m"} for i in range(4)],
            request_count=4, created_at=time.time(), updated_at=time.time())
        store.submit(job2)

        # Both jobs configured with concurrency 4, but provider max_background_inflight is 2
        t1 = threading.Thread(
            target=service.run_gateway_managed,
            args=("j1",),
            kwargs={"requests": job1.requests, "runner": slow_execute, "max_concurrency": 4,
                    "provider": "shared-prov", "max_background_inflight": 2})
        t2 = threading.Thread(
            target=service.run_gateway_managed,
            args=("j2",),
            kwargs={"requests": job2.requests, "runner": slow_execute, "max_concurrency": 4,
                    "provider": "shared-prov", "max_background_inflight": 2})

        t1.start()
        t2.start()
        t1.join()
        t2.join()

        rec1 = store.get_job("j1")
        rec2 = store.get_job("j2")
        assert rec1.state == BatchJobState.COMPLETED
        assert rec2.state == BatchJobState.COMPLETED
        assert max_observed_in_flight <= 2


def test_batch_parallel_cancellation_bounded_sliding_window():
    import tempfile
    import threading
    import time
    from pathlib import Path

    with tempfile.TemporaryDirectory() as temp:
        store = BatchJobStore(database_path=Path(temp) / "jobs.sqlite3")
        service = BatchSubmissionService(store)

        executed_indices = []
        lock = threading.Lock()

        def mock_exec(request, **kwargs):
            with lock:
                executed_indices.append(request.index if hasattr(request, "index") else 0)
                if len(executed_indices) == 1:
                    # Request cancellation after first task runs
                    store.set_cancel_requested("cancel-job", True)
            time.sleep(0.04)
            return SimpleNamespace(status=200, error=None, usage=None)

        job = BatchJobRecord(
            job_id="cancel-job", client="client-a", environment="prod", provider="p", account="a",
            mode=BatchExecutionMode.GATEWAY_MANAGED, state=BatchJobState.PENDING,
            requests=[{"custom_id": f"r-{i}", "model": "m"} for i in range(8)],
            request_count=8, created_at=time.time(), updated_at=time.time())
        store.submit(job)

        rec = service.run_gateway_managed(
            "cancel-job", requests=job.requests, runner=mock_exec, max_concurrency=2)
        assert rec.state == BatchJobState.CANCELLED

        results = store.get_job("cancel-job").results
        assert len(results) == 8
        cancelled_results = [r for r in results if r.outcome == RequestOutcome.CANCELLED]
        assert len(cancelled_results) > 0
        for cr in cancelled_results:
            assert cr.evidence == "cancelled_before_dispatch"
        # Bounded sliding window ensures we did not execute all 8 tasks
        assert len(executed_indices) < 8


def test_batch_atomic_active_jobs_enforcement():
    import tempfile
    import time
    from pathlib import Path
    from gateway.batch.store import BatchCapacityExceeded

    with tempfile.TemporaryDirectory() as temp:
        store = BatchJobStore(database_path=Path(temp) / "jobs.sqlite3")

        j1 = BatchJobRecord(
            job_id="j1", client="client-a", environment="prod", provider="openai", account="prod",
            mode=BatchExecutionMode.GATEWAY_MANAGED, state=BatchJobState.PENDING,
            requests=[{"custom_id": "r1"}], request_count=1,
            created_at=time.time(), updated_at=time.time())
        store.submit(j1, max_active_jobs=1)

        j2 = BatchJobRecord(
            job_id="j2", client="client-a", environment="prod", provider="openai", account="prod",
            mode=BatchExecutionMode.GATEWAY_MANAGED, state=BatchJobState.PENDING,
            requests=[{"custom_id": "r2"}], request_count=1,
            created_at=time.time(), updated_at=time.time())

        # Exceeds max_active_jobs=1
        with pytest.raises(BatchCapacityExceeded, match="Too many active batch jobs"):
            store.submit(j2, max_active_jobs=1)

        # Provider specific cap
        with pytest.raises(BatchCapacityExceeded, match="Too many active batch jobs for provider 'openai'"):
            store.submit(j2, max_provider_active_jobs=1)


def test_staged_key_rotation_workflow():
    import tempfile
    from pathlib import Path
    from gateway.credentials.client_api_keys import ClientAPIKeyStore

    with tempfile.TemporaryDirectory() as temp:
        store_path = Path(temp) / "keys.json"
        store = ClientAPIKeyStore(store_path)

        # 1. Create initial key
        key1, secret1 = store.create(
            "muse", ["freeinference"], ["freeinference"], models=["code-fast"])
        assert store.verify(secret1) is not None

        # 2. Stage rotation (candidate key created, old key remains active)
        cand_key, cand_secret = store.stage_rotation(
            "muse", ["freeinference"], key_id=key1.key_id)
        assert cand_key.key_id != key1.key_id
        # Both keys are active!
        assert store.verify(secret1) is not None
        assert store.verify(cand_secret) is not None

        # 3. Retire / revoke the old key
        retired = store.revoke("muse", key_id=key1.key_id)
        assert retired.revoked_at is not None
        # Old key rejected, candidate key still valid
        assert store.verify(secret1) is None
        assert store.verify(cand_secret) is not None


def test_foreground_reserve_admission_enforcement():
    from gateway.admission_controller import AdmissionController
    from gateway.config_routes import RouteContext

    config = GatewayConfig(
        provider_id="freeinference",
        max_concurrent_global=10,
        batch_provider_profiles={
            "freeinference": ProviderBatchProfile(foreground_reserve=3)
        }
    )
    ctl = AdmissionController(
        config, route=RouteContext("freeinference", "http://127.0.0.1:9001", "/"))

    # Priority 0 (foreground) sees full capacity
    assert ctl._effective_max_concurrent(priority=0) == 10
    # Priority > 0 (background batch) reserves 3 slots -> 7
    assert ctl._effective_max_concurrent(priority=2) == 7


def test_provider_capacity_authority_contraction_preserves_reservations():
    """Contraction lowers ceiling while preserving active reservations and blocking new dispatch."""
    import threading
    import time
    from gateway.batch.service import ProviderCapacityAuthority

    auth = ProviderCapacityAuthority(limit=4)
    # 4 workers acquire permits
    assert auth.acquire(timeout=0.1) is True
    assert auth.acquire(timeout=0.1) is True
    assert auth.acquire(timeout=0.1) is True
    assert auth.acquire(timeout=0.1) is True
    assert auth.active == 4

    # Contraction: lower ceiling to 2
    auth.update_limit(2)
    assert auth.limit == 2
    assert auth.active == 4  # Active permits preserved!

    # 5th worker attempting acquire must block / time out because active (4) >= limit (2)
    assert auth.acquire(timeout=0.05) is False

    # Release permit 1: active -> 3 (still >= 2, so acquire still fails)
    auth.release()
    assert auth.active == 3
    assert auth.acquire(timeout=0.05) is False

    # Release permit 2: active -> 2 (still >= 2, so acquire still fails)
    auth.release()
    assert auth.active == 2
    assert auth.acquire(timeout=0.05) is False

    # Release permit 3: active -> 1 (< 2, so new acquire succeeds!)
    auth.release()
    assert auth.active == 1
    assert auth.acquire(timeout=0.1) is True
    assert auth.active == 2

    # Clean up
    auth.release()
    auth.release()
    assert auth.active == 0


def test_provider_capacity_authority_expansion_wakes_waiters():
    """Expansion immediately unblocks waiting acquire requests."""
    import threading
    import time
    from gateway.batch.service import ProviderCapacityAuthority

    auth = ProviderCapacityAuthority(limit=1)
    assert auth.acquire(timeout=0.1) is True
    assert auth.active == 1

    acquired_worker2 = False
    def worker2():
        nonlocal acquired_worker2
        acquired_worker2 = auth.acquire(timeout=2.0)

    t = threading.Thread(target=worker2)
    t.start()
    time.sleep(0.05)
    assert not acquired_worker2

    # Expand ceiling to 2: worker2 should wake up immediately
    auth.update_limit(2)
    t.join(timeout=1.0)
    assert acquired_worker2 is True
    assert auth.active == 2

    auth.release()
    auth.release()
    assert auth.active == 0


def test_provider_capacity_authority_stable_across_generation_reload():
    """GatewayBatchService maintains one stable provider authority across reloads."""
    import threading
    from gateway.batch.service import GatewayBatchService

    auth_name = "test-reload-provider"
    # Gen 1 sets limit 2 and acquires
    GatewayBatchService.set_provider_capacity(auth_name, 2)
    slot1 = GatewayBatchService._acquire_provider_slot(auth_name, timeout=0.1)
    slot2 = GatewayBatchService._acquire_provider_slot(auth_name, timeout=0.1)
    assert slot1 is not None and slot2 is not None

    authority = GatewayBatchService.get_provider_authority(auth_name)
    assert authority.active == 2
    assert authority.limit == 2

    # Simulated reload: Gen 2 contracts limit to 1 via configuration publication
    GatewayBatchService.set_provider_capacity(auth_name, 1)
    assert authority.limit == 1
    assert authority.active == 2  # Active permits from Gen 1 still held!

    # New slot acquire must wait because active (2) >= new limit (1)
    new_slot_acquired = False
    def try_acquire():
        nonlocal new_slot_acquired
        try:
            s = GatewayBatchService._acquire_provider_slot(auth_name, limit=1, timeout=0.05)
            new_slot_acquired = s is not None
        except TimeoutError:
            new_slot_acquired = False

    t = threading.Thread(target=try_acquire)
    t.start()
    t.join()
    assert not new_slot_acquired
    assert authority.active == 2  # Active permits from Gen 1 still held!

    # Gen 1 workers release slots
    GatewayBatchService._release_provider_slot(slot1)
    GatewayBatchService._release_provider_slot(slot2)
    assert authority.active == 0


def test_old_worker_cannot_override_contracted_capacity_ceiling():
    """Contraction from 4 to 1 remains effective; old workers cannot overwrite ceiling."""
    from gateway.batch.service import GatewayBatchService, ProviderCapacityAuthority

    prov = "test-contract-4-to-1-immutable"
    GatewayBatchService.set_provider_capacity(prov, 4)
    auth = GatewayBatchService.get_provider_authority(prov)
    assert auth.limit == 4

    # 4 workers acquire all available slots
    s1 = GatewayBatchService._acquire_provider_slot(prov, limit=4, timeout=0.1)
    s2 = GatewayBatchService._acquire_provider_slot(prov, limit=4, timeout=0.1)
    s3 = GatewayBatchService._acquire_provider_slot(prov, limit=4, timeout=0.1)
    s4 = GatewayBatchService._acquire_provider_slot(prov, limit=4, timeout=0.1)
    assert auth.active == 4
    assert auth.limit == 4

    # Gen 2 contracts ceiling to 1
    GatewayBatchService.set_provider_capacity(prov, 1)
    assert auth.limit == 1
    assert auth.active == 4  # Active permits preserved!

    # Old worker running with old generation limit=4 attempts to acquire
    # Must fail (timeout) and MUST NOT overwrite auth.limit back to 4!
    timed_out = False
    try:
        GatewayBatchService._acquire_provider_slot(prov, limit=4, timeout=0.05)
    except TimeoutError:
        timed_out = True
    assert timed_out is True
    assert auth.limit == 1  # Crucial: policy was NOT overwritten by worker!
    assert auth.active == 4

    # Release permit 1: active -> 3 (still >= 1)
    GatewayBatchService._release_provider_slot(s1)
    assert auth.active == 3
    assert auth.limit == 1

    # Old worker tries again: still times out, limit unchanged
    try:
        GatewayBatchService._acquire_provider_slot(prov, limit=4, timeout=0.05)
        assert False, "Should have timed out"
    except TimeoutError:
        pass
    assert auth.limit == 1
    assert auth.active == 3

    # Release permit 2: active -> 2
    GatewayBatchService._release_provider_slot(s2)
    assert auth.active == 2

    # Release permit 3: active -> 1
    GatewayBatchService._release_provider_slot(s3)
    assert auth.active == 1

    # At active == 1 (== limit 1), slot still cannot be acquired
    try:
        GatewayBatchService._acquire_provider_slot(prov, limit=4, timeout=0.05)
        assert False, "Should have timed out at limit ceiling"
    except TimeoutError:
        pass
    assert auth.limit == 1
    assert auth.active == 1

    # Release permit 4: active -> 0 (< limit 1)
    GatewayBatchService._release_provider_slot(s4)
    assert auth.active == 0
    assert auth.limit == 1

    # Now new slot acquisition succeeds
    s_new = GatewayBatchService._acquire_provider_slot(prov, timeout=0.1)
    assert s_new is not None
    assert auth.active == 1
    assert auth.limit == 1

    # Clean up
    GatewayBatchService._release_provider_slot(s_new)
    assert auth.active == 0


def test_runtime_generation_publication_owns_provider_capacity():
    """Startup and reload install caps through the capacity owner."""
    from gateway.config import ProviderBatchProfile
    from gateway.runtime.composition import build_runtime

    prov = "runtime-pub-test-prov"
    config_gen1 = _runtime_config(
        batch_provider_profiles={prov: ProviderBatchProfile(
            max_background_inflight=4)}
    )
    runtime = build_runtime(config_gen1, source="batch-capacity-startup-test")

    capacity = runtime.batch_runtime_owner.provider_capacity
    auth = capacity.get_provider_authority(prov)
    assert auth.limit == 4

    # Worker acquires a slot under Gen 1
    slot = capacity._acquire_provider_slot(prov, timeout=0.1)
    assert auth.active == 1

    config_gen2 = _runtime_config(
        batch_provider_profiles={prov: ProviderBatchProfile(
            max_background_inflight=1)}
    )
    prepared = runtime.prepare_generation(
        config_gen2, source="batch-capacity-contraction-test")
    runtime.install_generation(prepared)

    # Authority contracted to 1, active slot preserved
    assert auth.limit == 1
    assert auth.active == 1

    # Gen 1 worker attempt with legacy limit=4 cannot alter ceiling
    try:
        capacity._acquire_provider_slot(prov, limit=4, timeout=0.05)
    except TimeoutError:
        pass
    assert auth.limit == 1
    assert auth.active == 1

    # Removing a profile means new-generation dispatch receives no
    # max_background_inflight value and does not acquire this authority.
    # Keep the stable registry entry intact for work pinned to older
    # generations that may still hold permits.
    removed_profile = _runtime_config(batch_provider_profiles={})
    removed_prepared = runtime.prepare_generation(
        removed_profile, source="batch-capacity-profile-removal-test")
    removed_generation = runtime.install_generation(removed_prepared)
    assert removed_generation.config.batch_provider_profiles == {}
    assert auth.limit == 1
    assert auth.active == 1

    # Clean up
    capacity._release_provider_slot(slot)
    assert auth.active == 0
    assert auth.limit == 1


def test_batch_provider_capacity_is_isolated_between_runtime_owners():
    from gateway.config import ProviderBatchProfile
    from gateway.runtime.composition import build_runtime

    provider = "runtime-isolated-capacity-test"
    left = build_runtime(_runtime_config(batch_provider_profiles={
        provider: ProviderBatchProfile(max_background_inflight=2)}),
        source="batch-capacity-left-runtime")
    right = build_runtime(_runtime_config(batch_provider_profiles={
        provider: ProviderBatchProfile(max_background_inflight=1)}),
        source="batch-capacity-right-runtime")

    left_capacity = left.batch_runtime_owner.provider_capacity
    right_capacity = right.batch_runtime_owner.provider_capacity
    left_authority = left_capacity.get_provider_authority(provider)
    right_authority = right_capacity.get_provider_authority(provider)
    assert left_authority is not right_authority
    assert left_authority.limit == 2
    assert right_authority.limit == 1

    left_slot = left_capacity._acquire_provider_slot(provider, timeout=0.1)
    right_slot = right_capacity._acquire_provider_slot(provider, timeout=0.1)
    assert left_slot is left_authority
    assert right_slot is right_authority
    left_capacity._release_provider_slot(left_slot)
    right_capacity._release_provider_slot(right_slot)


def test_batch_runtime_owner_injects_capacity_into_service_runner(tmp_path):
    from gateway.runtime.batch_runtime_owner import BatchRuntimeOwner

    owner = BatchRuntimeOwner()
    service = owner.get_service(
        store_path=str(tmp_path / "batch-owner.sqlite"), generation=None,
        policy={}, executor_factory=None)
    assert service.provider_capacity is owner.provider_capacity
    assert service._runner().provider_capacity is owner.provider_capacity
    owner.shutdown()


def test_provider_capacity_publication_failure_fails_closed(monkeypatch):
    """A failed capacity effect leaves the installed generation fenced."""
    from gateway.config import ProviderBatchProfile
    from gateway.runtime.composition import (
        RuntimePublicationError, build_runtime,
    )

    prov = "runtime-pub-fail-prov"
    runtime = build_runtime(_runtime_config(), source="capacity-failure-base")
    config_fail = _runtime_config(
        batch_provider_profiles={prov: ProviderBatchProfile(
            max_background_inflight=2)}
    )
    prepared = runtime.prepare_generation(
        config_fail, source="capacity-failure-test")

    # Inject failure into this runtime's set_provider_capacity owner.
    def _faulty_set_capacity(provider, limit):
        raise RuntimeError("simulated capacity allocation failure in provider authority")

    monkeypatch.setattr(
        runtime.batch_runtime_owner.provider_capacity,
        "set_provider_capacity", _faulty_set_capacity)

    with pytest.raises(RuntimePublicationError) as exc_info:
        runtime.install_generation(prepared)

    assert exc_info.value.generation == prepared.generation
    assert "batch_provider_capacity_publication" in exc_info.value.effects
    assert "batch_provider_capacity_publication" in runtime.publication_failure

    # Assert dispatch is blocked fail-closed
    with pytest.raises(RuntimePublicationError):
        runtime.assert_dispatch_ready()


def test_handler_projection_does_not_publish_batch_capacity():
    """Capacity mutation belongs to generation publication, not mirrors."""
    from types import SimpleNamespace
    from gateway.batch.provider_capacity import ProviderCapacityRegistry
    from gateway.runtime.publication import publish_runtime_to_handler

    prov = "handler-projection-capacity-test"
    authority = ProviderCapacityRegistry.get_provider_authority(
        prov, default_limit=7)
    runtime = SimpleNamespace(
        generation=SimpleNamespace(
            generation=3,
            config=SimpleNamespace(
                batch_provider_profiles={prov: SimpleNamespace(
                    max_background_inflight=2)}),
            environments={}, controllers={}, principal_resolver=None,
            credential_manager=None, model_router=None,
            provider_adapter=None, environment_adapters={},
            adapter_terminal_detection=False, operational_views=None,
            health_service=None, lifecycle_v2=False,
            accounting_service=None, uncertain_attempts=(),
        ),
        manager=None, audit_log=None,
    )

    publish_runtime_to_handler(runtime, SimpleNamespace())

    assert authority.limit == 7


def test_startup_batch_capacity_publication_failure_refuses_runtime(monkeypatch):
    from gateway.config import ProviderBatchProfile
    from gateway.runtime.composition import (
        RuntimePublicationError, build_runtime,
    )
    from gateway.batch.provider_capacity import ProviderCapacityOwner

    def _fail_publish(_owner, provider, limit):
        raise RuntimeError("simulated authority failure")

    monkeypatch.setattr(
        ProviderCapacityOwner, "set_provider_capacity", _fail_publish)
    config = _runtime_config(batch_provider_profiles={
        "startup-capacity-fail": ProviderBatchProfile(
            max_background_inflight=2),
    })

    with pytest.raises(RuntimePublicationError) as exc_info:
        build_runtime(config, source="batch-capacity-startup-failure-test")

    assert "batch_provider_capacity_publication" in exc_info.value.effects


def test_removed_profile_dispatch_does_not_use_stale_registry(monkeypatch):
    from types import SimpleNamespace
    from gateway.batch.dispatch import dispatch_gateway_managed_job
    from gateway.batch.provider_capacity import ProviderCapacityRegistry
    from gateway.config import ProviderBatchProfile
    from gateway.runtime.composition import build_runtime

    provider = "removed-profile-dispatch-test"
    runtime = build_runtime(_runtime_config(batch_provider_profiles={
        provider: ProviderBatchProfile(max_background_inflight=2),
    }), source="batch-capacity-removal-base")
    authority = ProviderCapacityRegistry.get_provider_authority(provider)
    held = authority.acquire(timeout=0.1)
    assert held
    removed_generation = runtime.install_generation(
        runtime.prepare_generation(
            _runtime_config(batch_provider_profiles={}),
            source="batch-capacity-removal-test"))
    observed = {}

    class _Service:
        def run_gateway_managed(self, *args, **kwargs):
            observed.update(kwargs)

    class _ImmediateThread:
        def __init__(self, *, target, **_kwargs):
            self.target = target

        def start(self):
            self.target()

    import gateway.batch.dispatch as dispatch_module
    monkeypatch.setattr(dispatch_module.threading, "Thread", _ImmediateThread)
    from gateway.batch.runtime_policy import batch_runtime_policy
    new_policy = batch_runtime_policy(removed_generation.config)
    provider_profile = new_policy["provider_profiles"].get(provider)
    assert provider_profile is None
    dispatch_gateway_managed_job(
        "removed-profile-job", (), service=_Service(),
        execution_resolver=lambda *_args: None,
        admission_controller=None, priority=2, client="test",
        provider=provider, provider_profile=provider_profile,
    )

    assert observed["max_background_inflight"] is None
    assert authority.active == 1
    authority.release()
    assert authority.active == 0



def test_batch_job_access_revalidation_unit():
    """BatchSubmissionService.authorize_job_access enforces client, provider, account, model, and env restrictions."""
    from gateway.batch.service import BatchSubmissionService
    from gateway.batch.job import BatchJobRecord, BatchExecutionMode, BatchJobState
    from gateway.credentials.client_api_keys import ClientAPIKey
    from types import SimpleNamespace
    from gateway.security.auth import AuthorizationDenied, AuthenticationFailed
    from gateway.security.authorization import parse_permission_tokens

    principal_ci = SimpleNamespace(
        name="ci",
        permissions=parse_permission_tokens([
            "traffic:use", "provider:freeinference", "account:freeinference",
            "provider:openrouter", "account:openrouter", "model:code-fast",
        ]),
        quotas={"max_concurrent_requests": 4},
        environments={"freeinference", "openrouter"})

    principal_other = SimpleNamespace(
        name="other-client",
        permissions=parse_permission_tokens(["traffic:use"]),
        quotas={},
        environments={"freeinference"})

    record = BatchJobRecord(
        job_id="job-1", client="ci", environment="freeinference",
        provider="freeinference", account="freeinference",
        mode=BatchExecutionMode.GATEWAY_MANAGED, state=BatchJobState.COMPLETED,
        requests=[{"index": 0, "model": "code-fast", "fingerprint": "abc"}])

    # 1. Other principal cannot access ci's job
    with pytest.raises(AuthorizationDenied, match="unauthorized job access"):
        BatchSubmissionService.authorize_job_access(principal_other, record)

    # 2. Key with allowed scope succeeds
    key_allowed = ClientAPIKey(
        key_id="k-ok", name="ci", verifier="v",
        environments=("freeinference", "openrouter"),
        created_at=0.0,
        providers=("freeinference",), accounts=("freeinference",),
        models=("code-fast",))
    BatchSubmissionService.authorize_job_access(principal_ci, record, client_key=key_allowed)

    # 3. Sibling key with provider mismatch fails
    key_prov_mismatch = ClientAPIKey(
        key_id="k-bad-prov", name="ci", verifier="v",
        environments=("freeinference", "openrouter"),
        created_at=0.0,
        providers=("openrouter",), accounts=("freeinference",),
        models=("code-fast",))
    with pytest.raises(AuthorizationDenied, match="provider 'freeinference' is not permitted"):
        BatchSubmissionService.authorize_job_access(principal_ci, record, client_key=key_prov_mismatch)

    # 4. Sibling key with model mismatch fails
    key_model_mismatch = ClientAPIKey(
        key_id="k-bad-model", name="ci", verifier="v",
        environments=("freeinference", "openrouter"),
        created_at=0.0,
        providers=("freeinference",), accounts=("freeinference",),
        models=("other-model",))
    with pytest.raises(AuthorizationDenied, match="model 'code-fast' is not permitted"):
        BatchSubmissionService.authorize_job_access(principal_ci, record, client_key=key_model_mismatch)

    # 5. Sibling key with environment mismatch fails
    key_env_mismatch = ClientAPIKey(
        key_id="k-bad-env", name="ci", verifier="v",
        environments=("openrouter",),
        created_at=0.0,
        providers=("freeinference",), accounts=("freeinference",),
        models=("code-fast",))
    with pytest.raises(AuthorizationDenied, match="environment 'freeinference' is not permitted"):
        BatchSubmissionService.authorize_job_access(principal_ci, record, client_key=key_env_mismatch)


def test_get_authorized_batch_job_does_not_mask_store_failures():
    import sqlite3

    class BrokenStore:
        def get_job(self, _job_id):
            raise sqlite3.OperationalError("database unavailable")

    service = BatchSubmissionService(BrokenStore())
    with pytest.raises(sqlite3.OperationalError, match="database unavailable"):
        service.get_authorized_job("job-1", SimpleNamespace(name="ci"))
