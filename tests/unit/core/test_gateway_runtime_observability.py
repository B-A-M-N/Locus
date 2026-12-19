"""Wave 6 R9: live telemetry and operational truthfulness.

Proves, through the real gateway with real upstreams:
- headers + completed observations for one attempt collapse into exactly
  one physical-attempt record (one success; headers are never counted as
  completion);
- a 200 whose body truncates is an error, never a completed success;
- two physical attempts under one logical request produce two attempt
  records and one logical request-log record;
- configured providers are listed unverified until a live outcome
  confirms them, then flip to verified;
- the request log carries route identity, credential fingerprint, usage
  provenance and terminal state -- and never credentials or prompt bodies.
"""

from __future__ import annotations

import json
import time
import unittest
import sys
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parents[3]))

from verify._harness import http_request, running_upstream
from tests.integration.gateway.test_gateway_integration_phase25 import (
    CLIENT_SECRET,
    GatewayFixture,
    _AUTH,
    _base_config,
    _controllers_for,
)

from fi_gateway import GatewayHandler
from gateway.credentials.manager import CredentialManager
from gateway.config import ClientCredential
from gateway.observability.health import (
    HealthService,
    ProviderHealthReporter,
    seed_provider_health,
)
from gateway.observability.views import OperationalViews


UPSTREAM_SECRET = "upstream-secret-r9-001"
ENV = "freeinference"
PROMPT_MARKER = "PROMPT_MARKER_OBSERVABILITY_XYZ"


def echo_responder(hit, handler):
    body = json.dumps({
        "id": "m1",
        "model": "served",
        "content": [{"type": "text", "text": "ok"}],
        "usage": {"input_tokens": 10, "output_tokens": 5},
    }).encode()
    return (200, {"Content-Type": "application/json",
                  "Content-Length": str(len(body))}, body)


class LiveTelemetryTests(unittest.TestCase):
    def _start(self, upstream, **config_overrides):
        auth = dict(_AUTH)
        auth.update(config_overrides)
        config = _base_config(upstream.url, **auth)
        controllers = _controllers_for(config, {ENV: upstream.url})
        manager = CredentialManager()
        manager.register(ENV, ENV, UPSTREAM_SECRET, actor="op")
        gateway = GatewayFixture(
            config, controllers=controllers, manager=manager).start()
        self.addCleanup(gateway.stop)
        self.views = OperationalViews()
        self.health = HealthService()
        saved_views = GatewayHandler.operational_views
        saved_health = GatewayHandler.health_service
        GatewayHandler.operational_views = self.views
        GatewayHandler.health_service = self.health
        seed_provider_health(self.health, {ENV: upstream.url}, ENV)

        def restore():
            GatewayHandler.operational_views = saved_views
            GatewayHandler.health_service = saved_health

        self.addCleanup(restore)
        return gateway

    def _post(self, gateway, payload):
        status, _headers, body = gateway.post(
            "/v1/chat/completions", json.dumps(payload).encode())
        return status, body

    def _provider_row(self, env=ENV):
        rows = self.views.provider_health_view()["providers"]
        return next(r for r in rows if r["provider"] == env)

    def test_pinned_generation_can_disable_handler_operational_views(self):
        from gateway.runtime.http_attempt_session import (
            _resolve_operational_views,
        )

        stale_views = object()
        handler = SimpleNamespace(operational_views=stale_views)
        self.assertIsNone(_resolve_operational_views(handler, None))
        self.assertIs(stale_views, _resolve_operational_views(handler))

    def test_provider_health_reports_to_request_generation_not_handler_mirror(self):
        class Recorder:
            def __init__(self):
                self.reports = []

            def report_provider(self, *args, **kwargs):
                self.reports.append((args, kwargs))

        active = Recorder()
        stale = Recorder()
        reporter = SimpleNamespace(
            _request_generation=SimpleNamespace(health_service=active),
            health_service=stale,
            config=SimpleNamespace(provider_id="core"),
        )

        ProviderHealthReporter._report_provider_health(reporter, "core", 503)
        ProviderHealthReporter._report_provider_health(reporter, "core", 200)

        self.assertEqual(len(active.reports), 2)
        self.assertEqual([entry[0][2] for entry in active.reports],
                         [False, True])
        self.assertEqual(stale.reports, [])

    def test_success_counts_once_not_twice(self):
        with running_upstream(echo_responder) as upstream:
            gateway = self._start(upstream)
            status, body = self._post(
                gateway,
                {"model": "m", "messages": [{"role": "user",
                                             "content": "hi"}]})
            self.assertEqual(status, 200, body[:300])
            # The provider row's "accepted" bucket is decremented by
            # observe_delivery_completion, which runs after the downstream
            # writes settle -- that is, after the client has already
            # received the response. The completed request record is emitted
            # after that cleanup, so wait on it before reading the provider
            # row, or the read races the write. Same convention as
            # test_unknown_dispatch_is_recorded_once_without_replay and
            # test_request_log_has_provenance_without_secrets.
            gateway.wait_for_log_entries(count=1, timeout=1.0, settle=0.0)
            row = self._provider_row()
            # Headers (accepted) + completion collapsed into one attempt:
            # exactly one request, no error, nothing left "accepted".
            self.assertEqual(row["requests"], 1)
            self.assertEqual(row["errors"], 0)
            self.assertEqual(row["accepted"], 0)

    def test_repeated_large_failure_is_suppressed_across_clients(self):
        hits = []

        def failing_upstream(_hit, _handler):
            hits.append(1)
            body = b'{"error":{"message":"temporary upstream failure"}}'
            return (504, {"Content-Type": "application/json",
                          "Content-Length": str(len(body))}, body)

        credentials = (
            ClientCredential("ci", CLIENT_SECRET),
            ClientCredential("other", "other-client-secret"),
        )
        with running_upstream(failing_upstream) as upstream:
            gateway = self._start(
                upstream, client_credentials=credentials,
                max_retries_large=0, max_retries_very_large=0,
            )
            payload = json.dumps({
                "model": "m",
                "messages": [{"role": "user", "content": "x" * 500_000}],
            }).encode()
            status, _headers, _body = gateway.post(
                "/v1/chat/completions", payload)
            self.assertEqual(status, 504)
            status, headers, body = gateway.post(
                "/v1/chat/completions", payload,
                headers={"X-FI-Gateway-Credential": "other-client-secret"},
            )
            self.assertEqual(status, 503, body[:300])
            self.assertEqual(headers.get("retry-after"), "60")
            self.assertEqual(len(hits), 1)

    def test_truncated_200_is_an_error_never_a_success(self):
        partial = b'{"id":"x","content":"half'

        def truncate(hit, handler):
            handler.send_response(200)
            handler.send_header("Content-Type", "application/json")
            handler.send_header("Content-Length", "200")
            handler.end_headers()
            handler.wfile.write(partial)
            handler.wfile.flush()
            handler.close_connection = True
            try:
                handler.connection.shutdown(2)  # socket.SHUT_RDWR
            except OSError:
                pass
            return None

        with running_upstream(truncate) as upstream:
            gateway = self._start(upstream)
            status, body = self._post(
                gateway,
                {"model": "m", "messages": [{"role": "user",
                                             "content": "hi"}]})
            self.assertIn(status, (502, 503, 504))
            row = self._provider_row()
            self.assertEqual(row["requests"], 1)
            self.assertEqual(row["errors"], 1)

    def test_unknown_dispatch_is_recorded_once_without_replay(self):
        def flaky(hit, handler):
            if hit["index"] == 0:
                handler.close_connection = True
                try:
                    handler.connection.shutdown(2)
                except OSError:
                    pass
                return None
            return echo_responder(hit, handler)

        with running_upstream(flaky) as upstream:
            gateway = self._start(
                upstream, max_retries_small=3, retry_total_seconds=5)
            status, body = self._post(
                gateway,
                {"model": "m", "messages": [{"role": "user",
                                             "content": "hi"}]})
            self.assertEqual(status, 504, body[:300])
            self.assertEqual(upstream.hit_count(), 1)
            row = self._provider_row()
            # The connection failed after dispatch with no proof that the
            # provider did not execute; retain one uncertain attempt.
            self.assertEqual(row["requests"], 1)
            self.assertEqual(row["errors"], 1)
            # The log write lands in settle after delivery; poll for the
            # expected content instead of asserting a first read, which
            # races the write when threads execute truly in parallel
            # (no-GIL). Same convention as
            # test_request_log_has_provenance_without_secrets.
            deadline = time.monotonic() + 5.0
            entries = []
            while time.monotonic() < deadline:
                entries = [e for e in gateway.log_entries()
                           if "event_type" not in e]
                if entries:
                    break
                time.sleep(0.05)
            # One logical record, with one uncertain physical attempt.
            self.assertEqual(len(entries), 1)
            entry = entries[0]
            self.assertEqual(entry.get("downstream_status"), 504)
            self.assertEqual(entry.get("physical_attempt_count"), 1)
            attempts = entry.get("physical_attempts", [])
            self.assertEqual(len(attempts), 1)

    def test_configured_provider_unverified_until_live_outcome(self):
        with running_upstream(echo_responder) as upstream:
            gateway = self._start(upstream)
            # Seeded config is ready (assumed usable) but labeled unverified.
            readiness = self.health.readiness()
            self.assertTrue(readiness["ready"])
            self.assertIn(ENV, readiness["unverified_providers"])
            status, _ = self._post(
                gateway,
                {"model": "m", "messages": [{"role": "user",
                                             "content": "hi"}]})
            self.assertEqual(status, 200)
            # A live outcome confirms the provider: no longer unverified.
            #
            # The confirmation lands when the request SETTLES, which is
            # after the response is delivered. Reading the readiness
            # view immediately races that write under full-suite load,
            # so the assertion polls for the transition instead of
            # assuming it has already happened. (The sibling log-write
            # assertion below polls for the same reason.)
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline:
                if ENV not in self.health.readiness()["unverified_providers"]:
                    break
                time.sleep(0.02)
            self.assertNotIn(
                ENV, self.health.readiness()["unverified_providers"])

    def test_request_log_has_provenance_without_secrets(self):
        with running_upstream(echo_responder) as upstream:
            gateway = self._start(upstream)
            status, _ = self._post(
                gateway,
                {"model": "m", "messages": [{"role": "user",
                                             "content": PROMPT_MARKER}]})
            self.assertEqual(status, 200)
            # The log write lands in settle after delivery; poll for the
            # expected content instead of asserting a first read, which
            # races the write under full-suite load.
            deadline = time.monotonic() + 5.0
            lines = ""
            while time.monotonic() < deadline:
                with open(gateway.log_path, encoding="utf-8") as stream:
                    lines = stream.read()
                if "physical_attempts" in lines:
                    break
                time.sleep(0.05)
            self.assertIn("physical_attempts", lines)
            # Prompt bodies never reach the log...
            self.assertNotIn(PROMPT_MARKER, lines)
            # ...and neither does any credential value.
            self.assertNotIn(UPSTREAM_SECRET, lines)
            self.assertNotIn(CLIENT_SECRET, lines)
            entries = [e for e in gateway.log_entries()
                       if "event_type" not in e]
            self.assertTrue(entries)
            entry = entries[-1]
            # Provenance present: route identity, credential fingerprint
            # (never the secret), model identities, terminal state.
            self.assertEqual(entry.get("provider_id"), ENV)
            self.assertTrue(entry.get("credential_id"))
            self.assertEqual(entry.get("model"), "m")
            self.assertTrue(entry.get("final_gateway_outcome"))
            attempts = entry.get("physical_attempts", [])
            self.assertEqual(len(attempts), 1)
            self.assertIn("request_id", attempts[0])


if __name__ == "__main__":
    unittest.main()
