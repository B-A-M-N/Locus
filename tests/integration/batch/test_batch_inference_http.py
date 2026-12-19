#!/usr/bin/env python3
"""Increment 2 tests: the HTTP batch surface, ownership, and operator controls.

Exercises the REAL gateway request path (GatewayHandler over a loopback
ThreadingHTTPServer) for:

1. Endpoint authorization reused from the existing identity layer: a request
   with no authorized client identity is rejected, and a non-owning client is
   never told a job exists (404, indistinguishable from a missing job).
2. Idempotent submission through the HTTP path (replay returns the stored
   record, never a second upstream action).
3. Cancellation semantics: PENDING/QUEUED cancels locally; RUNNING marks
   cancellation-requested (never silently cancelled).
4. Disabled-by-default rejection.
5. Operator control endpoints require the status credential; the list is
   paginated and bounded so a dashboard proxy cannot blow its body cap.
6. Generation-checked batch policy updates: a stale expected_generation or an
   invalid candidate leaves the active generation unchanged.

No live provider traffic is sent and no shared gateway is started.
"""
from __future__ import annotations

import json
import os
import tempfile
import threading
import urllib.error
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.request import Request, urlopen

import pytest

from gateway.admission import AdmissionController
from gateway.config import GatewayConfig, RouteContext
from gateway.runtime.entrypoint import GatewayHandler
from gateway.runtime.batch_runtime_owner import BatchRuntimeOwner
from tests.integration.batch.test_batch_inference import _UpstreamFixture


def _origin_handler():
    class Origin(BaseHTTPRequestHandler):
        def _reply(self, status, body):
            self.send_response(status)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_POST(self):
            self._reply(404, b"{}")

        def do_GET(self):
            self._reply(404, b"{}")

        def log_message(self, *_a):
            pass

    return Origin


def _make_config(*, batch_enabled=True, origin="http://127.0.0.1:9", **kw):
    kw.setdefault("batch_max_active_jobs", 0)  # unlimited unless a test opts in
    return GatewayConfig(
        upstream=origin,
        provider_id="freeinference",
        status_api_key="opsecret-000000000000",
        batch_enabled=batch_enabled,
        **kw,
    )


class _GatewayFixture:
    """A real GatewayHandler server with an isolated, temp batch job store."""

    def __init__(self, config_kwargs):
        self.saved = {
            name: getattr(GatewayHandler, name)
            for name in (
                "config", "admission_controllers", "admission_controller",
                "environments", "principal_resolver",
            )
        }
        self._tmp = tempfile.TemporaryDirectory()
        self._store_path = os.path.join(self._tmp.name, "batch-jobs.sqlite3")
        os.environ["LOCUS_BATCH_JOB_STORE_PATH"] = self._store_path
        origin = ThreadingHTTPServer(("127.0.0.1", 0), _origin_handler())
        threading.Thread(target=origin.serve_forever, daemon=True).start()
        self._origin = origin
        self.config = _make_config(
            origin="http://127.0.0.1:%d" % origin.server_address[1],
            **config_kwargs)
        route = RouteContext(self.config.provider_id, self.config.upstream, "/")
        self.controller = AdmissionController(self.config, route=route)
        GatewayHandler.config = self.config
        GatewayHandler.admission_controllers = {self.config.provider_id: self.controller}
        GatewayHandler.admission_controller = self.controller
        GatewayHandler.environments = {self.config.provider_id: self.config.upstream}
        from gateway.security.auth import PrincipalResolver
        GatewayHandler.principal_resolver = PrincipalResolver()
        self.gateway = ThreadingHTTPServer(("127.0.0.1", 0), GatewayHandler)
        threading.Thread(target=self.gateway.serve_forever, daemon=True).start()

        # Initialize batch runtime if batch is enabled
        if getattr(self.config, "batch_enabled", False):
            from gateway.runtime.handler_batch import initialize_batch_runtime
            try:
                initialize_batch_runtime(handler=GatewayHandler)
            except Exception as exc:
                import logging
                logging.getLogger(__name__).error("failed to initialize batch runtime in test fixture: %s", exc)
                raise RuntimeError(f"failed to initialize batch runtime: {exc}") from exc

    def url(self, path):
        return "http://127.0.0.1:%d%s" % (self.gateway.server_address[1], path)

    def _request(self, method, path, body=None, *, client="client-a",
                 status_key=None, content_type="application/json",
                 bearer_token=None):
        headers = {}
        if bearer_token is not None:
            headers["Authorization"] = f"Bearer {bearer_token}"
        elif client is not None:
            headers["X-Locus-Local-Client"] = client
        if status_key is not None:
            headers["X-Locus-Gateway-Status-Key"] = status_key
        payload = None
        if body is not None:
            headers["Content-Type"] = content_type
            payload = json.dumps(body).encode() if not isinstance(body, bytes) else body
        req = Request(self.url(path), data=payload, headers=headers, method=method)
        try:
            with urlopen(req, timeout=8) as response:
                return response.status, json.loads(response.read().decode() or "null")
        except urllib.error.HTTPError as exc:
            raw = exc.read().decode("utf-8", "replace")
            try:
                return exc.code, json.loads(raw)
            except (ValueError, TypeError):
                return exc.code, {"error": {"code": "nonjson", "message": raw[:200]}}

    def store(self):
        from gateway.batch.store import BatchJobStore
        return BatchJobStore(database_path=self._store_path)

    def close(self):
        try:
            self.gateway.shutdown()
            self.gateway.server_close()
        finally:
            self.controller.close()
            self._origin.shutdown()
            self._origin.server_close()
            for name, value in self.saved.items():
                setattr(GatewayHandler, name, value)
            os.environ.pop("LOCUS_BATCH_JOB_STORE_PATH", None)
            self._tmp.cleanup()


def _submit_body(job_count=2, key="key-1", provider="freeinference", account="prod", **kw):
    body = {
        "provider": provider,
        "account": account,
        "idempotency_key": key,
        "requests": [{"model": "m", "messages": [{"role": "user", "content": "x"}]}
                     for _ in range(job_count)],
    }
    body.update(kw)
    return body


@pytest.fixture
def batch_gw():
    fixture = _GatewayFixture({})
    from gateway.runtime.entrypoint import GatewayHandler
    from gateway.providers.freeinference import FreeInferenceAdapter
    from gateway.providers.types import ProviderTarget, ProviderCredential
    upstream = _UpstreamFixture()
    upstream_url = upstream.url("/v1/chat/completions")

    def _resolver(index, item):
        return (
            FreeInferenceAdapter(),
            ProviderTarget(base_url=upstream_url, provider="freeinference"),
            ProviderCredential(secret="upstream-secret-001"),
        )

    GatewayHandler._batch_execution_resolver = staticmethod(_resolver)
    GatewayHandler._legacy_batch_runtime_owner = BatchRuntimeOwner()
    if fixture.config.batch_enabled:
        from gateway.runtime.handler_batch import initialize_batch_runtime
        initialize_batch_runtime(handler=GatewayHandler)
    try:
        yield fixture
    finally:
        GatewayHandler._batch_execution_resolver = None
        GatewayHandler._legacy_batch_runtime_owner = BatchRuntimeOwner()
        fixture.close()
        upstream.stop()


@pytest.fixture
def batch_gw_disabled():
    fixture = _GatewayFixture({"batch_enabled": False})
    try:
        yield fixture
    finally:
        fixture.close()


# ---------------------------------------------------------------------------
# 1. Disabled by default + identity / authorization
# ---------------------------------------------------------------------------

def test_submit_is_rejected_when_batch_disabled(batch_gw_disabled):
    status, body = batch_gw_disabled._request(
        "POST", "/v1/batches", _submit_body(), client="client-a")
    assert status == 403
    assert body["error"]["code"] == "batch_disabled"


def test_submit_without_authorized_identity_is_rejected(batch_gw):
    # Cooperative identity mode demands X-Locus-Local-Client; absent -> no
    # principal, rejected exactly like an ordinary request.
    status, body = batch_gw._request(
        "POST", "/v1/batches", _submit_body(), client=None)
    assert status == 400
    assert body["error"]["code"] == "invalid_client_identity"


@pytest.mark.parametrize(
    ("raw_body", "message"),
    [
        (b"{", "Batch submission body must be valid JSON."),
        (b"[]", "Batch submission body must be a JSON object."),
    ],
)
@pytest.mark.parametrize("operator", [False, True], ids=["client", "operator"])
def test_submit_rejects_invalid_json_envelope_without_persisting(
        batch_gw, raw_body, message, operator):
    if operator:
        path = "/__locus_gateway_batches/submit"
        kwargs = {"client": None,
                  "status_key": batch_gw.config.status_api_key}
    else:
        path = "/v1/batches"
        kwargs = {"client": "client-a"}

    status, body = batch_gw._request("POST", path, raw_body, **kwargs)

    assert status == 400
    assert body["error"]["code"] == "invalid_batch_submission"
    assert body["error"]["message"] == message
    assert batch_gw.store().count_jobs() == 0


def test_get_job_without_authorized_identity_is_rejected(batch_gw):
    status, _ = batch_gw._request("GET", "/v1/batches/whatever", client=None)
    assert status == 400


# ---------------------------------------------------------------------------
# 2. Submission + status through the HTTP path
# ---------------------------------------------------------------------------

def test_submit_creates_job_and_status_reads_it(batch_gw, monkeypatch):
    # This test checks the stored submission; keep the asynchronous worker
    # from racing the status read and changing the job's state.
    monkeypatch.setattr(GatewayHandler, "_dispatch_created_batch_job", lambda *args, **kwargs: None)
    admission_calls = []
    request_admission = batch_gw.controller.request_admission

    def record_admission(*args, **kwargs):
        admission_calls.append((args, kwargs))
        return request_admission(*args, **kwargs)

    monkeypatch.setattr(batch_gw.controller, "request_admission", record_admission)
    status, body = batch_gw._request(
        "POST", "/v1/batches", _submit_body(), client="client-a")
    assert status == 201
    assert body["created"] is True
    job_id = body["job_id"]
    assert body["status"] == "pending"
    assert body["mode"] == "gateway_managed"
    assert body["request_count"] == 2

    status, detail = batch_gw._request(
        "GET", "/v1/batches/%s" % job_id, client="client-a")
    assert status == 200
    assert detail["job"]["job_id"] == job_id
    assert detail["job"]["client"] == "client-a"
    assert detail["job"]["state"] == "pending"
    assert len(detail["job"]["requests"]) == 2
    assert admission_calls == []
    # Content never stored: only a bounded descriptor + fingerprint survive.
    assert "messages" not in json.dumps(detail["job"]["requests"])
    assert detail["job"]["usage"]["input_tokens"]["provenance"] == "unknown"
    assert detail["job"]["usage"]["cost_usd"]["provenance"] == "unknown"


def test_submission_is_idempotent_through_http(batch_gw):
    first_status, first = batch_gw._request(
        "POST", "/v1/batches", _submit_body(), client="client-a")
    assert first_status == 201 and first["created"] is True
    replay_status, replay = batch_gw._request(
        "POST", "/v1/batches", _submit_body(), client="client-a")
    assert replay_status == 200
    assert replay["created"] is False
    assert replay["job_id"] == first["job_id"]
    # The replayed submission must not have created a second upstream batch.
    status, detail = batch_gw._request(
        "GET", "/v1/batches/%s" % first["job_id"], client="client-a")
    assert detail["job"]["upstream_batch_id"] == ""


def test_max_active_jobs_cap_is_enforced_at_submission():
    fixture = _GatewayFixture({"batch_max_active_jobs": 2})
    try:
        # With execution wired, jobs settle quickly, so the cap is proven by
        # submitting a burst: at least two jobs are accepted and at least
        # one submission is rejected while two are still active.
        created = 0
        rejected = 0
        for i in range(8):
            status, body = fixture._request(
                "POST", "/v1/batches", _submit_body(key="cap-%d" % i),
                client="client-a")
            if status == 201:
                created += 1
            elif status == 429:
                rejected += 1
                assert body["error"]["code"] == "batch_capacity_exceeded"
            else:  # pragma: no cover - unexpected
                raise AssertionError(body)
        assert created >= 2
        assert rejected >= 1
    finally:
        fixture.close()


def test_submission_rejects_a_job_over_max_size():
    fixture = _GatewayFixture({"batch_max_job_size": 3})
    try:
        status, body = fixture._request(
            "POST", "/v1/batches", _submit_body(job_count=5, key="size"),
            client="client-a")
        assert status == 400
        assert body["error"]["code"] == "batch_too_large"
    finally:
        fixture.close()


# ---------------------------------------------------------------------------
# 3. Ownership: another client is never told a job exists
# ---------------------------------------------------------------------------

def test_reading_another_clients_job_is_404(batch_gw):
    _, created = batch_gw._request(
        "POST", "/v1/batches", _submit_body(key="owner-key"), client="client-a")
    job_id = created["job_id"]
    status, body = batch_gw._request(
        "GET", "/v1/batches/%s" % job_id, client="client-b")
    assert status == 404
    assert body["error"]["code"] == "batch_job_not_found"
    # The owning client can still read it.
    status, _ = batch_gw._request(
        "GET", "/v1/batches/%s" % job_id, client="client-a")
    assert status == 200


def test_cancelling_another_clients_job_is_404(batch_gw):
    _, created = batch_gw._request(
        "POST", "/v1/batches", _submit_body(key="owner2"), client="client-a")
    status, _ = batch_gw._request(
        "POST", "/v1/batches/%s/cancel" % created["job_id"], client="client-b")
    assert status == 404


# ---------------------------------------------------------------------------
# 4. Cancellation semantics
# ---------------------------------------------------------------------------

def _wait_job_terminal(batch_gw, job_id, timeout=30.0):
    import time as _time
    deadline = _time.time() + timeout
    while _time.time() < deadline:
        _, detail = batch_gw._request(
            "GET", "/v1/batches/%s" % job_id, client="client-a")
        if detail["job"]["state"] in ("completed", "failed", "cancelled", "uncertain"):
            return detail["job"]
        _time.sleep(0.05)
    raise AssertionError(f"job {job_id} did not reach a terminal state: {detail}")


def test_cancel_pending_job_cancels_locally(batch_gw, monkeypatch):
    monkeypatch.setattr(GatewayHandler, "_dispatch_created_batch_job", lambda *args, **kwargs: None)
    _, created = batch_gw._request(
        "POST", "/v1/batches", _submit_body(key="cancel1"), client="client-a")
    status, body = batch_gw._request(
        "POST", "/v1/batches/%s/cancel" % created["job_id"], client="client-a")
    assert status == 200
    assert body["action"] == "cancelled"
    job = _wait_job_terminal(batch_gw, created["job_id"])
    assert job["state"] == "cancelled"


def test_cancel_running_job_requests_cancellation_not_drop(batch_gw, monkeypatch):
    # Exercise the durable RUNNING transition without a worker racing the
    # deliberately simulated in-flight job to a terminal state.
    monkeypatch.setattr(GatewayHandler, "_dispatch_created_batch_job", lambda *args, **kwargs: None)
    _, created = batch_gw._request(
        "POST", "/v1/batches", _submit_body(key="cancel2"), client="client-a")
    job_id = created["job_id"]
    # Force the job into RUNNING (as an executor would) via the durable store.
    from gateway.batch.store import BatchJobStore
    from gateway.batch.job import BatchJobState
    store = BatchJobStore(database_path=os.environ["LOCUS_BATCH_JOB_STORE_PATH"])
    store.update_state(job_id, BatchJobState.RUNNING)

    status, body = batch_gw._request(
        "POST", "/v1/batches/%s/cancel" % job_id, client="client-a")
    assert status == 200
    assert body["action"] == "cancellation_requested"
    assert body["state"] == "running"
    assert body["cancel_requested"] is True
    status, detail = batch_gw._request("GET", "/v1/batches/%s" % job_id, client="client-a")
    assert status == 200
    assert detail["job"]["state"] == "running"
    assert detail["job"]["cancel_requested"] is True


@pytest.mark.parametrize("operator", [False, True], ids=["client", "operator"])
def test_native_cancel_http_dispatches_with_authorized_generation(
        batch_gw, monkeypatch, operator):
    from types import SimpleNamespace

    from gateway.batch import BatchExecutionMode, BatchJobRecord, BatchJobState
    store = batch_gw.store()
    record = BatchJobRecord(
        job_id="http-native-cancel-" + str(operator), client="client-a",
        environment="prod", provider="openai", account="prod",
        mode=BatchExecutionMode.NATIVE, state=BatchJobState.QUEUED,
        upstream_batch_id="remote-http-cancel", requests=[], request_count=0)
    store.submit(record)
    observed = {}

    class Executor:
        def request_cancel(self, job_id):
            observed["job_id"] = job_id
            return store.get_job(job_id), "cancellation_requested"

    def native_executor(self, **kwargs):
        observed.update(kwargs)
        return Executor()

    monkeypatch.setattr(GatewayHandler, "_native_executor_for", native_executor)
    if operator:
        generation = SimpleNamespace(
            config=batch_gw.config,
            principal_resolver=SimpleNamespace(
                resolve_cooperative=lambda name: SimpleNamespace(name=name)))
        monkeypatch.setattr(
            GatewayHandler, "_new_request_coordinator",
            lambda _self: SimpleNamespace(
                prepare_request=lambda: generation))
        path = "/__locus_gateway_batches/%s/cancel" % record.job_id
        status_key = "opsecret-000000000000"
    else:
        path = "/v1/batches/%s/cancel" % record.job_id
        status_key = None

    status, body = batch_gw._request(
        "POST", path, client=None if operator else "client-a",
        status_key=status_key)

    assert status == 200
    assert body["action"] == "cancellation_requested"
    assert body["cancel_requested"] is True
    assert observed["job_id"] == record.job_id
    assert observed["provider"] == "openai"
    assert observed["environment"] == "prod"
    assert observed["generation"] is not None
    assert observed["principal"] is not None


def test_native_cancel_http_provider_error_preserves_durable_intent(
        batch_gw, monkeypatch):
    from gateway.batch import BatchExecutionMode, BatchJobRecord, BatchJobState
    from gateway.batch.native_common import BatchProviderRetryableError

    store = batch_gw.store()
    record = BatchJobRecord(
        job_id="http-native-cancel-error", client="client-a",
        environment="prod", provider="anthropic", account="prod",
        mode=BatchExecutionMode.NATIVE, state=BatchJobState.QUEUED,
        upstream_batch_id="remote-http-error", requests=[], request_count=0)
    store.submit(record)

    class FailingExecutor:
        def request_cancel(self, _job_id):
            raise BatchProviderRetryableError("provider details", status=503)

    monkeypatch.setattr(
        GatewayHandler, "_native_executor_for",
        lambda _self, **_kwargs: FailingExecutor())
    status, body = batch_gw._request(
        "POST", "/v1/batches/%s/cancel" % record.job_id, client="client-a")

    assert status == 503
    assert body["error"]["code"] == "batch_provider_cancel_unavailable"
    assert "provider details" not in body["error"]["message"]
    persisted = store.get_job(record.job_id)
    assert persisted.state == BatchJobState.QUEUED
    assert persisted.cancel_requested is True


def test_cancel_terminal_job_is_noop_conflict(batch_gw):
    _, created = batch_gw._request(
        "POST", "/v1/batches", _submit_body(key="cancel3"), client="client-a")
    job_id = created["job_id"]
    # Wait for the real executor to settle the job (credential resolution
    # fails in this fixture, so it terminates FAILED), then cancel must be
    # a terminal no-op conflict.
    job = _wait_job_terminal(batch_gw, job_id)
    assert job["state"] in ("failed", "completed", "cancelled")
    status, body = batch_gw._request(
        "POST", "/v1/batches/%s/cancel" % job_id, client="client-a")
    assert status == 409
    assert body["action"] == "terminal"


# ---------------------------------------------------------------------------
# 5. Operator control endpoints: status credential, pagination, body bound
# ---------------------------------------------------------------------------

def test_control_list_requires_status_credential(batch_gw):
    status, _ = batch_gw._request("GET", "/__locus_gateway_batches")
    assert status == 401


def test_control_list_is_observational_and_paginated(batch_gw):
    for i in range(6):
        batch_gw._request("POST", "/v1/batches",
                          _submit_body(key="list-%d" % i), client="client-a")
    status, body = batch_gw._request(
        "GET", "/__locus_gateway_batches?limit=4", client=None,
        status_key="opsecret-000000000000")
    assert status == 200
    assert body["enabled"] is True
    assert body["count"] == 4
    assert body["has_more"] is True
    assert len(body["jobs"]) == 4
    # Paginate on: next page must not overlap the first.
    nxt = body["next_cursor"]
    status, page2 = batch_gw._request(
        "GET", "/__locus_gateway_batches?limit=4&cursor=%s" % nxt,
        client=None, status_key="opsecret-000000000000")
    assert page2["count"] == 2
    assert page2["has_more"] is False
    ids = [j["job_id"] for j in body["jobs"] + page2["jobs"]]
    assert len(ids) == len(set(ids))  # no overlaps


def test_control_list_reports_retention_failure_without_exception_details(
        batch_gw, monkeypatch):
    from gateway.runtime.entrypoint import GatewayHandler

    service = GatewayHandler._legacy_batch_runtime_owner.service
    calls = []
    batch_gw.config.batch_retention_seconds = 3600

    def fail_staging():
        raise RuntimeError("private database path")

    def terminal_sweep(cutoff):
        calls.append(cutoff)
        return 0

    monkeypatch.setattr(service.store, "prune_staged_payloads", fail_staging)
    monkeypatch.setattr(service.store, "prune_terminal", terminal_sweep)
    status, body = batch_gw._request(
        "GET", "/__locus_gateway_batches", client=None,
        status_key="opsecret-000000000000")

    assert status == 200
    assert calls
    assert body["retention_cleanup"]["completed"] is False
    assert body["retention_cleanup"]["failure_code"] == (
        "staged_payload_prune_failed")
    assert body["retention_cleanup"]["terminal_jobs"]["completed"] is True
    assert "private database path" not in json.dumps(body)


def test_control_list_never_exceeds_dashboard_body_cap(batch_gw):
    for i in range(40):
        batch_gw._request("POST", "/v1/batches",
                          _submit_body(key="big-%d" % i), client="client-a")
    status, body = batch_gw._request(
        "GET", "/__locus_gateway_batches?limit=1000", client=None,
        status_key="opsecret-000000000000")
    # The limit is clamped to the page bound (no unbounded serialization).
    assert status == 200
    assert body["count"] <= 100
    from gateway.dashboard import _MAX_GATEWAY_BODY
    assert len(json.dumps(body)) < _MAX_GATEWAY_BODY


def test_control_cancel_requires_status_credential(batch_gw):
    _, created = batch_gw._request(
        "POST", "/v1/batches", _submit_body(key="ctrl-cancel"), client="client-a")
    status, _ = batch_gw._request(
        "POST", "/__locus_gateway_batches/%s/cancel" % created["job_id"])
    assert status == 401


def test_control_cancel_works_with_status_credential(batch_gw):
    _, created = batch_gw._request(
        "POST", "/v1/batches", _submit_body(key="ctrl-cancel2"), client="client-a")
    status, body = batch_gw._request(
        "POST", "/__locus_gateway_batches/%s/cancel" % created["job_id"],
        client=None, status_key="opsecret-000000000000")
    # With execution wired the job may already be RUNNING (cancellation
    # requested) or already terminal (409). Both are honest outcomes.
    assert status in (200, 409)
    if status == 200:
        assert body["action"] in ("cancelled", "cancellation_requested")


def test_control_detail_requires_status_credential(batch_gw):
    _, created = batch_gw._request(
        "POST", "/v1/batches", _submit_body(key="ctrl-detail"), client="client-a")
    status, _ = batch_gw._request(
        "GET", "/__locus_gateway_batches/%s" % created["job_id"])
    assert status == 401


# ---------------------------------------------------------------------------
# 6. Generation-checked batch policy update (rejected candidate is inactive)
# ---------------------------------------------------------------------------

def test_generation_checked_batch_policy_update():
    from gateway.config import (
        ClientCredential, ConfigManager, ConfigValidationError, GenerationConflict,
    )
    base = GatewayConfig(
        port=18769, bind="127.0.0.1", upstream="https://freeinference.org",
        provider_id="freeinference",
        client_credentials=(ClientCredential("ci", "secret-one"),),
    )
    manager = ConfigManager(base, source="test")
    before = manager.snapshot
    assert before.config.batch_enabled is False

    # Enable batch against the current generation: succeeds, generation bumps.
    candidate = GatewayConfig(
        port=18769, bind="127.0.0.1", upstream="https://freeinference.org",
        provider_id="freeinference",
        client_credentials=(ClientCredential("ci", "secret-one"),),
        batch_enabled=True,
    )
    new_generation = manager.install(
        candidate, source="test", expected_generation=before.generation)
    assert new_generation == before.generation + 1
    assert manager.snapshot.config.batch_enabled is True

    # A stale expected_generation is rejected and does NOT alter the active one.
    active = manager.snapshot
    with pytest.raises(GenerationConflict):
        manager.install(candidate, source="test",
                        expected_generation=active.generation + 99)
    assert manager.snapshot is active

    # An invalid batch candidate is rejected; the active generation is unchanged.
    bad = GatewayConfig(
        port=18769, bind="127.0.0.1", upstream="https://freeinference.org",
        provider_id="freeinference",
        client_credentials=(ClientCredential("ci", "secret-one"),),
        batch_enabled=True, batch_execution_mode="bogus",
    )
    still = manager.snapshot
    with pytest.raises(ConfigValidationError):
        manager.install(bad, source="test",
                        expected_generation=still.generation)
    assert manager.snapshot is still
    # The active generation must not have picked up the invalid mode.
    assert manager.snapshot.config.batch_execution_mode == "provider_default"


if __name__ == "__main__":
    raise SystemExit(pytest.main([__file__, "-q"]))
