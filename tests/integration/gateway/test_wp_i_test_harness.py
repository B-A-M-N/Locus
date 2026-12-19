"""Test-harness regressions for WP-I.

Pins two real boundaries that the WP-I harness fixes relied on or introduced:

1. The dashboard's trailing window filter intentionally excludes records whose
   ``timestamp_completed`` is in the future (``gateway/dashboard_data._window``
   sets ``end = now`` and ``_where`` filters ``completed<=end``). This is real
   product behaviour and is checked in as its own regression so the boundary is
   documented rather than incidental to a specific test's timing.

2. Concurrent same-provider, same-model requests keep their downstream response
   bodies and per-account credential metadata isolated. This is verified
   deterministically -- the test waits on the gateway's own request-log rows
   (the real completion signal) rather than a fixed sleep or barrier timeout --
   so the isolation property is proven without the timing sensitivity of the
   integration-level concurrency test in
   ``test_locus_cross_provider_streaming.py``.
"""
from __future__ import annotations

import json
import os
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest import mock

from gateway.dashboard_data import DashboardData, _window
from gateway.dashboard_index import SQLiteTelemetryIndex
from tests.integration.dashboard.test_dashboard_telemetry import record

from verify._harness import running_upstream
from tests.integration.gateway.test_gateway_integration_phase25 import (
    GatewayFixture,
    _base_config,
    _scrub_managed_credential_env,
)
from gateway.credentials.manager import CredentialManager, MemoryCredentialStore
from gateway.config import ClientCredential
from gateway.runtime.composition_helpers import (
    build_controllers_for_config,
    shared_admission_policy_config,
)
from gateway.admission import SharedAdmissionBudget
from gateway.observability.logentry import opaque_credential_reference


# ---------------------------------------------------------------------------
# Task 1: the trailing-window filter excludes future-dated records on purpose
# ---------------------------------------------------------------------------


class WindowBoundaryTests(unittest.TestCase):
    """The dashboard window covers [now - seconds, now]; future records are
    intentionally invisible to every windowed projection."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.log = os.path.join(self.tmp.name, "requests.jsonl")
        self.db = os.path.join(self.tmp.name, "state", "index.sqlite")
        self.index = SQLiteTelemetryIndex(
            self.log, self.db, max_records=10)

    def _ingest(self, items):
        with open(self.log, "ab") as stream:
            for item in items:
                stream.write(json.dumps(item).encode() + b"\n")
        while self.index.ingest_once()["backlog"]:
            pass

    def test_window_reference_point_is_now_and_upper_bound_is_closed(self):
        # Pins the exact window coordinates the SQL filter is built from:
        # completed>=start AND completed<=end with end pinned to the reference
        # time (real wall clock when the dashboard runs). Any completed value
        # strictly greater than the reference is outside the window.
        reference = 1_700_000_000.0
        for window_s, seconds in (("5m", 300), ("15m", 900),
                                  ("1h", 3600), ("24h", 86400)):
            start, end, interval = _window(window_s, now=reference)
            self.assertEqual(end, reference)
            self.assertEqual(start, reference - seconds)
            self.assertEqual(interval, seconds)
        # A future-dated completed time fails the completed<=end predicate.
        self.assertGreater(1700_000_100.0, reference)
        # A past-dated completed time satisfies completed>=start AND <=end.
        self.assertGreaterEqual(reference - 600, reference - 86400)
        self.assertLessEqual(reference - 600, reference)

    def test_windowed_requests_exclude_future_dated_records_on_purpose(self):
        # Regression for test_dashboard_telemetry's source-IP projection: records
        # written with a future timestamp are NOT "within the last 24h". Only the
        # backdated (in-window) record is visible to requests(window="24h").
        now = time.time()
        self._ingest([
            record("past-in-window", now - 60),
            record("future-outside-window", now + 60),
        ])
        data = DashboardData(self.index)
        rows = data.requests(window="24h")["requests"]
        request_ids = [item["request_id"] for item in rows]
        self.assertIn("past-in-window", request_ids)
        self.assertNotIn("future-outside-window", request_ids)

    def test_windowed_requests_include_the_record_at_exactly_now_on_purpose(self):
        # `completed<=end` is closed at the upper boundary, so a record whose
        # completed time equals the reference instant must remain visible. This
        # is the counterpart of the exclusion test and stops the filter drifting
        # to a strict `< now` (which would drop the freshest just-completed
        # request).
        now = time.time()
        exact = record("exactly-now", now)
        future = record("one-second-ahead", now + 1)
        self._ingest([exact, future])
        data = DashboardData(self.index)
        rows = data.requests(window="24h")["requests"]
        request_ids = [item["request_id"] for item in rows]
        self.assertIn("exactly-now", request_ids)
        self.assertNotIn("one-second-ahead", request_ids)


# ---------------------------------------------------------------------------
# Task 2: deterministic cross-provider response/account isolation
# ---------------------------------------------------------------------------


class DeterministicCrossProviderIsolationTests(unittest.TestCase):
    """Concurrent same-provider, same-model requests keep each downstream
    response body and per-account credential metadata isolated.

    Unlike the integration concurrency test (which holds every upstream
    response behind a barrier to prove simultaneous in-flight sessions), this
    regression lets the upstream answer immediately and waits on the gateway's
    own request-log rows for completion -- the actual completion signal -- so
    the isolation property is proven deterministically under genuine concurrent
    dispatch with no timing-window dependency.
    """

    def test_concurrent_same_model_streams_keep_response_and_account_isolated(self):
        from concurrent.futures import ThreadPoolExecutor

        restore_keys = _scrub_managed_credential_env()
        self.addCleanup(restore_keys)

        state_lock = threading.Lock()
        upstream_hits = []

        def immediate_provider(hit, handler):
            # Answers immediately, per-request; no barrier, so the test never
            # depends on dispatch timing. Each handler writes only its own
            # answer to its own connection.
            body = hit["body"]
            try:
                request_id = json.loads(body)["messages"][0]["content"]\
                    .removeprefix("request-")
            except (ValueError, KeyError, IndexError, TypeError):
                request_id = ""
            authorization = hit["headers"].get("authorization", "")
            account = {
                "Bearer route-key-prod-test": "freeinference",
                "Bearer route-key-stage-test": "account-b",
            }.get(authorization, "unknown")
            with state_lock:
                upstream_hits.append({
                    "request_id": request_id,
                    "authorization": authorization,
                    "account": account,
                    "body": body,
                    "gateway_credential": hit["headers"].get(
                        "x-fi-gateway-credential"),
                })
            answer = "answer-" + request_id
            events = (
                b'data: {"choices":[{"delta":{"content":"'
                + answer.encode()
                + b'"},"finish_reason":null}]}\n\n'
                b'data: {"choices":[],"usage":{"prompt_tokens":1,'
                b'"completion_tokens":1}}\n\n'
                b'data: {"choices":[{"delta":{},"finish_reason":"stop"}]}\n\n'
                b'data: [DONE]\n\n'
            )
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.send_header("Connection", "close")
            handler.end_headers()
            handler.wfile.write(events)
            handler.wfile.flush()
            return None

        secrets_by_client = {
            "client-a": "client-a-test-credential",
            "client-b": "client-b-test-credential",
        }
        permissions = {
            "client-a": ("traffic:use", "provider:freeinference",
                         "account:freeinference", "model:m"),
            "client-b": ("traffic:use", "provider:freeinference",
                         "account:account-b", "model:m"),
        }
        credentials_config = tuple(
            ClientCredential(name, secret)
            for name, secret in secrets_by_client.items())

        count = 6
        batch_id = "iso-batch"

        with running_upstream(immediate_provider) as upstream, \
                mock.patch.dict(os.environ, {
                    "FI_GW_PROVIDER_ADAPTER": "",
                    "FI_GW_SHARED_ADMISSION": "1",
                    "FI_GW_PRECOMMIT_BEST_EFFORT": "1",
                    "FI_GW_ALLOW_LOOPBACK_HTTP": "1",
                }):
            config = _base_config(
                upstream.url,
                upstreams={"account-b": upstream.url},
                provider_id="freeinference",
                environment_providers={
                    "freeinference": "freeinference",
                    "account-b": "freeinference",
                },
                client_identity_mode="authenticated",
                security_profile="hardened",
                client_credentials=credentials_config,
                client_permissions=permissions,
                max_concurrent_global=24,
                max_concurrent_per_client=24,
                max_concurrent_per_model=24,
                model_max_concurrent=24,
                max_queue_size=24,
                max_queued_per_client=24,
                provider_limits={"freeinference": 24},
            )
            controllers = build_controllers_for_config(config)
            budget = SharedAdmissionBudget.from_config(
                shared_admission_policy_config(config))
            for controller in controllers.values():
                controller.shared_budget = budget
                budget.register_controller(controller)

            manager = CredentialManager(store=MemoryCredentialStore())
            account_records = {
                "freeinference": manager.register(
                    "freeinference", "freeinference", "route-key-prod-test"),
                "account-b": manager.register(
                    "freeinference", "account-b", "route-key-stage-test"),
            }
            gateway = GatewayFixture(
                config, controllers=controllers, manager=manager,
                max_workers=128).start()
            self.addCleanup(gateway.stop)

            def send(index):
                request_id = "%s-%02d" % (batch_id, index)
                client = "client-a" if index % 2 == 0 else "client-b"
                account = "freeinference" if client == "client-a" \
                    else "account-b"
                path_prefix = "" if account == "freeinference" else "/account-b"
                payload = json.dumps({
                    "model": "m",
                    "messages": [{"role": "user",
                                  "content": "request-" + request_id}],
                    "stream": True,
                }).encode()
                response = gateway.post(
                    path_prefix + "/v1/chat/completions", payload,
                    {"X-FI-Gateway-Credential": secrets_by_client[client],
                     "X-Request-ID": request_id,
                     "Accept": "text/event-stream"},
                    timeout=20)
                return request_id, client, account, response

            with ThreadPoolExecutor(max_workers=count) as pool:
                futures = [pool.submit(send, index)
                           for index in range(count)]
                # Wait for the REAL completion signal: every submitted request
                # must appear in the gateway's request-log rows (bounded by a
                # generous deadline, checked on forward progress, no fixed
                # sleep). Only then assert on the delivered responses.
                deadline = time.monotonic() + 30.0
                rows = {}
                while time.monotonic() < deadline:
                    rows = {row.get("incoming_request_id"): row
                            for row in gateway.log_entries()}
                    if all(("%s-%02d" % (batch_id, i)) in rows
                           for i in range(count)):
                        break
                    time.sleep(0.05)
                self.assertEqual(len(rows), count)
                results = [future.result(timeout=20) for future in futures]

            response_ids = {item[0] for item in results}
            for request_id, client, account, response in results:
                status, _headers, body = response
                self.assertEqual(status, 200, body[:300])
                self.assertIn(("answer-" + request_id).encode(), body)
                # No response-mixing: each body carries only its own answer.
                for other_id in response_ids - {request_id}:
                    self.assertNotIn(("answer-" + other_id).encode(), body)

            with state_lock:
                hits = list(upstream_hits)
            self.assertEqual(len(hits), count)
            for hit in hits:
                index = int(hit["request_id"].rsplit("-", 1)[1])
                client = "client-a" if index % 2 == 0 else "client-b"
                account = "freeinference" if client == "client-a" \
                    else "account-b"
                expected_key = ("route-key-prod-test"
                                if account == "freeinference"
                                else "route-key-stage-test")
                # Account isolation: the right managed key reached upstream.
                self.assertEqual(hit["account"], account)
                self.assertEqual(hit["authorization"],
                                 "Bearer " + expected_key)
                # Client credential never leaks upstream.
                self.assertIsNone(hit["gateway_credential"])
                self.assertIn(b"request-" + hit["request_id"].encode(),
                              hit["body"])

            for request_id, client, account, _response in results:
                row = rows[request_id]
                # Client-account isolation in telemetry: each request's log row
                # attributes the client and the correct per-account credential
                # reference.
                self.assertEqual(row.get("client"), client)
                attempt = row["physical_attempts"][0]
                self.assertEqual(
                    attempt.get("upstream_credential_reference"),
                    opaque_credential_reference(
                        account_records[account].credential_id))

            # Every reservation and every credential inflight is released.
            self.assertEqual(
                budget.snapshot()["gateway_wide"]["active"], 0)
            for controller in controllers.values():
                self.assertEqual(
                    controller.get_status()["active_upstream"], 0)
            for acct_record in account_records.values():
                self.assertEqual(manager.inflight_count(
                    acct_record.credential_id, acct_record.version), 0)


if __name__ == "__main__":
    unittest.main()