"""Cross-provider streaming isolation and disconnect cleanup regression."""

from __future__ import annotations

import http.client
import json
import os
import select
import socket
import struct
import threading
import time
import unittest
from unittest import mock

from verify._harness import running_upstream
from tests.integration.gateway.test_gateway_integration_phase25 import (
    CLIENT_SECRET,
    GatewayFixture,
    _AUTH,
    _base_config,
    _scrub_managed_credential_env,
)

from fi_gateway import GatewayHandler
from gateway.credentials.manager import CredentialManager, MemoryCredentialStore
from gateway.config import ClientCredential
from gateway.providers.binding import bind_provider_adapters
from gateway.runtime.composition_helpers import (
    build_controllers_for_config,
    shared_admission_policy_config,
)
from gateway.admission import SharedAdmissionBudget

# A concurrent same-provider batch is expected to reach the upstream in a burst
# (observed <100 ms even under synthetic CPU load). These are generous bounds
# only for detecting a genuine dispatch stall/deadlock; real batches quiesce in
# far less than the settle window. A fixed wall-clock wait is fragile on a
# loaded machine (dispatch can momentarily be delayed past the bound even when
# every request genuinely arrives), so the test waits on forward progress.
_BATCH_ENTRY_SETTLE_S = 10.0   # no new upstream arrival -> stalled
_BATCH_ENTRY_DEADLINE_S = 60.0  # absolute cap on waiting for the batch to arrive

#: The burst client's read deadline. The fixture HOLDS every upstream
#: response until all requests of the batch have entered, so a client
#: waits at least as long as the batch takes to assemble. That is a
#: scheduling window, not an assertion: on an oversubscribed machine the
#: batch entry can take longer than a short client timeout, and a client
#: that times out DISCONNECTS -- the gateway then correctly refuses to
#: replay an upstream it can no longer prove executed, which used to be
#: reported as an unexplained 504. The deadline must therefore cover the
#: batch-entry deadline with room for the stream itself.
_BATCH_CLIENT_TIMEOUT_S = _BATCH_ENTRY_DEADLINE_S + 30.0

#: The fixture's own barrier answer: what the UPSTREAM returns when the
#: test has not released the barrier in time.
_UPSTREAM_BARRIER_BODY = b'{"error":"test barrier timed out"}'


def _classify_burst_outcome(status, body):
    """Which of the three 504-class outcomes one burst request produced.

    The three are DIFFERENT defects with different owners:

    - ``upstream_barrier_expired`` -- the test's own barrier timed out and
      the fixture answered 504. A harness scheduling failure, not a
      gateway defect.
    - ``completed_without_terminal_evidence`` -- the upstream returned a
      full HTTP 200 and the response body arrived, but no valid terminal
      event did. The gateway delivered an answer it cannot prove ended.
    - ``gateway_status_<code>`` -- the gateway itself answered with a
      non-200 (its own deadline, admission or retry outcome).

    A bare ``assertEqual(status, 200)`` would report all three as the same
    failure and hide which of them actually happened.
    """
    if status == 504 and _UPSTREAM_BARRIER_BODY in (body or b""):
        return "upstream_barrier_expired"
    if status == 200 and b"data: [DONE]" not in (body or b""):
        return "completed_without_terminal_evidence"
    return "gateway_status_%s" % status


class CrossProviderStreamingTests(unittest.TestCase):
    def test_same_provider_model_streams_keep_client_account_and_response_isolation(self):
        """Exercise interleaved same-model streams at several burst sizes.

        Both route environments use one provider adapter and the same model,
        while the authenticated clients are restricted to different accounts
        with different managed keys. Each batch holds every upstream response
        until all requests have dispatched, making overlap deterministic.
        """
        from concurrent.futures import ThreadPoolExecutor
        from gateway.observability.logentry import opaque_credential_reference

        restore_keys = _scrub_managed_credential_env()
        self.addCleanup(restore_keys)

        batch_state = {"batch_id": "", "entered": [], "entered_at": {},
                       "all_entered": threading.Event(),
                       "release": threading.Event(), "expected": 0}
        state_lock = threading.Lock()
        upstream_hits = []

        def correlated_provider(hit, handler):
            authorization = hit["headers"].get("authorization", "")
            body = hit["body"]
            try:
                request_content = json.loads(body)["messages"][0]["content"]
            except (ValueError, KeyError, IndexError, TypeError):
                request_content = ""
            request_id = request_content.removeprefix("request-")
            batch_id = request_id.rsplit("-", 1)[0]
            route_account = {
                "Bearer route-key-prod-test": "freeinference",
                "Bearer route-key-stage-test": "account-b",
            }.get(authorization, "unknown")
            with state_lock:
                upstream_hits.append({
                    "request_id": request_id,
                    "batch_id": batch_id,
                    "authorization": authorization,
                    "path": handler.path,
                    "body": body,
                    "account": route_account,
                    "gateway_credential": hit["headers"].get(
                        "x-fi-gateway-credential"),
                })
                if batch_id == batch_state["batch_id"] and request_id:
                    batch_state["entered"].append(request_id)
                    batch_state["entered_at"][request_id] = time.monotonic()
                    if len(batch_state["entered"]) == batch_state["expected"]:
                        batch_state["all_entered"].set()
            if not batch_state["release"].wait(timeout=30):
                return (504, {"Content-Type": "application/json"},
                        b'{"error":"test barrier timed out"}')
            answer = "answer-" + request_id
            events = (
                b'data: {"choices":[{"delta":{"content":"'
                + answer.encode()
                + b'"},"finish_reason":null}]}'
                b'\n\n'
                b'data: {"choices":[],"usage":{"prompt_tokens":1,'
                b'"completion_tokens":1}}\n\n'
                b'data: {"choices":[{"delta":{},"finish_reason":"stop"}]}'
                b'\n\n'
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
            "client-a": (
                "traffic:use", "provider:freeinference",
                "account:freeinference", "model:m"),
            "client-b": (
                "traffic:use", "provider:freeinference",
                "account:account-b", "model:m"),
        }
        credentials_config = tuple(
            ClientCredential(name, secret)
            for name, secret in secrets_by_client.items())
        with running_upstream(correlated_provider) as upstream, \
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
                # The fixture HOLDS every upstream response until the
                # whole batch has entered, so a request's relay lives at
                # least as long as the batch takes to assemble. The shared
                # fixture default is a ONE-second end-to-end deadline: at
                # it, the deadline timer fires mid-relay under load and
                # shuts the upstream socket down, which reads back as a
                # clean end of stream and settles the attempt as an
                # uncertain upstream outcome -- the 504s this file used to
                # report unexplained. The deadline must cover the
                # batch-entry deadline plus the stream; the concurrency,
                # isolation and cleanup assertions are unchanged.
                retry_total_seconds=90,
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
            bind_provider_adapters(GatewayHandler, config)

            for count in (2, 8, 12):
                with self.subTest(concurrent_requests=count):
                    batch_id = "batch-%d" % count
                    batch_state.update({
                        "batch_id": batch_id,
                        "entered": [],
                        "entered_at": {},
                        "expected": count,
                        "all_entered": threading.Event(),
                        "release": threading.Event(),
                    })

                    def send(index):
                        request_id = "%s-%02d" % (batch_id, index)
                        client = "client-a" if index % 2 == 0 else "client-b"
                        account = (
                            "freeinference" if client == "client-a"
                            else "account-b")
                        path_prefix = "" if account == "freeinference" else "/account-b"
                        payload = json.dumps({
                            "model": "m",
                            "messages": [{"role": "user",
                                          "content": "request-" + request_id}],
                            "stream": True,
                        }).encode()
                        response = gateway.post(
                            path_prefix + "/v1/chat/completions", payload,
                            {
                                "X-FI-Gateway-Credential":
                                    secrets_by_client[client],
                                "X-Request-ID": request_id,
                                "Accept": "text/event-stream",
                            }, timeout=_BATCH_CLIENT_TIMEOUT_S)
                        return request_id, client, account, response

                    with ThreadPoolExecutor(max_workers=count) as pool:
                        futures = [pool.submit(send, index)
                                   for index in range(count)]
                        # Wait for every request to reach the upstream while the
                        # upstream still holds every response: `all_entered` is
                        # set only when `count` requests are simultaneously in
                        # flight upstream, which is the concurrency proof. Wait
                        # on forward progress (actual upstream arrivals) rather
                        # than a fixed wall-clock timeout so a momentarily
                        # delayed dispatch on a loaded machine does not cause a
                        # spurious failure; only a stalled batch (no new arrival
                        # for `settle`, or past the absolute deadline) is a hard
                        # failure, surfaced by the assertion below.
                        all_entered = batch_state["all_entered"]
                        last_progress = time.monotonic()
                        entered_seen = 0
                        deadline = time.monotonic() + _BATCH_ENTRY_DEADLINE_S
                        try:
                            while not all_entered.is_set() and \
                                    time.monotonic() < deadline:
                                if time.monotonic() - last_progress > \
                                        _BATCH_ENTRY_SETTLE_S:
                                    break
                                all_entered.wait(timeout=0.05)
                                with state_lock:
                                    n = len(batch_state["entered"])
                                if n != entered_seen:
                                    entered_seen = n
                                    last_progress = time.monotonic()
                            # Hard gate: every request must have reached the
                            # upstream concurrently before its response is held
                            # and released. Failure here means dispatch stalled
                            # or was serialized rather than running concurrently.
                            self.assertEqual(
                                len(set(batch_state["entered"])), count,
                                "not every same-provider request reached "
                                "upstream concurrently (%d/%d) entered_at=%r" % (
                                    entered_seen, count,
                                    batch_state.get("entered_at", {})))
                        finally:
                            # Always release the barrier, also on a failed
                            # batch, so upstream handler threads that reached
                            # it are never left blocked. A leaked blocked
                            # thread would accumulate across batches within
                            # one process (as in a full-suite run) and fray the
                            # very concurrency this test exercises.
                            batch_state["release"].set()
                        results = []
                        for future in futures:
                            try:
                                results.append(future.result(
                                    timeout=_BATCH_CLIENT_TIMEOUT_S))
                            except Exception as exc:
                                # A client that never received a response is
                                # its own outcome class; record it as one.
                                results.append((
                                    None, None,
                                    b"await_error:%s:%s" % (
                                        type(exc).__name__.encode("utf-8"),
                                        str(exc)[:120].encode("utf-8"))))

                    response_ids = {item[0] for item in results}
                    for request_id, client, account, response in results:
                        status, _headers, body = response
                        outcome = _classify_burst_outcome(status, body)
                        if outcome != "gateway_status_200":
                            with state_lock:
                                hits = [hit for hit in upstream_hits
                                        if hit["batch_id"] == batch_id]
                            self.fail(
                                "burst request %s did not deliver a "
                                "terminated stream (%s): status=%r "
                                "body_head=%r upstream_hits=%d "
                                "client=%s account=%s"
                                % (request_id, outcome, status,
                                   (body or b"")[:200], len(hits), client,
                                   account))
                        self.assertIn(
                            ("answer-" + request_id).encode(), body)
                        for other_id in response_ids - {request_id}:
                            self.assertNotIn(
                                ("answer-" + other_id).encode(), body)

                    with state_lock:
                        hits = [hit for hit in upstream_hits
                                if hit["batch_id"] == batch_id]
                    self.assertEqual(len(hits), count)
                    for hit in hits:
                        request_id = hit["request_id"]
                        index = int(request_id.rsplit("-", 1)[1])
                        client = "client-a" if index % 2 == 0 else "client-b"
                        account = (
                            "freeinference" if client == "client-a"
                            else "account-b")
                        expected_key = (
                            "route-key-prod-test" if account == "freeinference"
                            else "route-key-stage-test")
                        self.assertEqual(hit["account"], account)
                        self.assertEqual(hit["authorization"],
                                         "Bearer " + expected_key)
                        self.assertIsNone(hit["gateway_credential"])
                        self.assertIn(("request-" + request_id).encode(),
                                      hit["body"])

                    log_rows = {
                        row.get("incoming_request_id"): row
                        for row in gateway.log_entries()
                        if row.get("incoming_request_id", "").startswith(
                            batch_id + "-")
                    }
                    self.assertEqual(len(log_rows), count)
                    for request_id, client, account, _response in results:
                        row = log_rows[request_id]
                        self.assertEqual(row.get("client"), client)
                        attempt = row["physical_attempts"][0]
                        self.assertEqual(
                            attempt.get("upstream_credential_reference"),
                            opaque_credential_reference(
                                account_records[account].credential_id))
                    self.assertEqual(
                        budget.snapshot()["gateway_wide"]["active"], 0)
                    for controller in controllers.values():
                        self.assertEqual(
                            controller.get_status()["active_upstream"], 0)
                    for record in account_records.values():
                        self.assertEqual(manager.inflight_count(
                            record.credential_id, record.version), 0)

    def test_slow_stream_does_not_block_other_provider_and_disconnect_drains(self):
        slow_started = threading.Event()
        slow_observed_close = threading.Event()
        release_slow = threading.Event()
        slow_finished = threading.Event()

        def slow_provider(_hit, handler):
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.end_headers()
            handler.wfile.write(
                b'data: {"choices":[{"delta":{"content":"slow"}}]}\n\n')
            handler.wfile.flush()
            slow_started.set()
            try:
                # Keep the mock upstream blocked until the gateway closes its
                # socket after the downstream client disconnects. This proves
                # cancellation propagates while the provider is still stalled.
                while not release_slow.is_set():
                    readable, _, _ = select.select(
                        [handler.connection], [], [], 0.05)
                    if readable:
                        try:
                            if not handler.connection.recv(
                                    1, socket.MSG_PEEK):
                                slow_observed_close.set()
                                break
                        except OSError:
                            slow_observed_close.set()
                            break
                if release_slow.is_set():
                    handler.wfile.write(
                        b'data: {"choices":[{"delta":{},"finish_reason":"stop"}]}\n\n'
                        b'data: [DONE]\n\n')
                    handler.wfile.flush()
            except (BrokenPipeError, ConnectionResetError, OSError):
                pass
            finally:
                slow_finished.set()
            return None

        def fast_provider(_hit, _handler):
            _handler.send_response(200)
            _handler.send_header("Content-Type", "text/event-stream")
            _handler.end_headers()
            for frame in (
                b'data: {"choices":[{"delta":{"role":"assistant"},"finish_reason":null}]}\n\n',
                b'data: {"choices":[{"delta":{"content":"fast"},"finish_reason":null}]}\n\n',
                b'data: {"choices":[{"delta":{},"finish_reason":"stop"}]}\n\n',
                b'data: [DONE]\n\n',
            ):
                _handler.wfile.write(frame)
                _handler.wfile.flush()
            return None

        with running_upstream(slow_provider) as slow_upstream, \
                running_upstream(fast_provider) as fast_upstream, \
                mock.patch.dict(os.environ, {
                    "FI_GW_PROVIDER_ADAPTER": "",
                    "FI_GW_SHARED_ADMISSION": "1",
                    "FI_GW_PRECOMMIT_BEST_EFFORT": "1",
                    "FI_GW_ALLOW_LOOPBACK_HTTP": "1",
                }):
            auth = dict(_AUTH)
            auth["client_credentials"] = (
                ClientCredential("slow-client", "slow-client-secret"),
                ClientCredential("fast-client", "fast-client-secret"),
            )
            config = _base_config(
                slow_upstream.url,
                upstreams={"openrouter": fast_upstream.url},
                **auth,
                max_concurrent_global=2,
                provider_limits={"freeinference": 1, "openrouter": 1},
                environment_providers={
                    "freeinference": "freeinference",
                    "openrouter": "openrouter",
                },
            )
            controllers = build_controllers_for_config(config)
            shared_budget = SharedAdmissionBudget.from_config(
                shared_admission_policy_config(config))
            for controller in controllers.values():
                controller.shared_budget = shared_budget
                shared_budget.register_controller(controller)

            credentials = CredentialManager(store=MemoryCredentialStore())
            slow_credential = credentials.register(
                "freeinference", "freeinference", "slow-provider-key")
            fast_credential = credentials.register(
                "openrouter", "openrouter", "fast-provider-key")
            gateway = GatewayFixture(
                config, controllers=controllers, manager=credentials).start()
            self.addCleanup(gateway.stop)
            bind_provider_adapters(GatewayHandler, config)

            slow_payload = json.dumps({
                "model": "m-slow",
                "messages": [{"role": "user", "content": "hold this stream"}],
                "stream": True,
            }).encode()
            conn = http.client.HTTPConnection(
                "127.0.0.1", gateway.port, timeout=8)
            try:
                conn.request(
                    "POST", "/v1/chat/completions", body=slow_payload,
                    headers={
                        "Content-Type": "application/json",
                        "X-FI-Gateway-Credential": "slow-client-secret",
                        "Accept": "text/event-stream",
                    },
                )
                response = conn.getresponse()
                self.assertEqual(response.status, 200)
                first = response.read(
                    len(b'data: {"choices":[{"delta":{"content":"slow"}}]}\n\n'))
                self.assertIn(b'"slow"', first)
                self.assertTrue(slow_started.wait(timeout=3))

                # Keep a second stream active on another provider and model.
                fast_payload = json.dumps({
                    "model": "m-fast",
                    "messages": [{"role": "user", "content": "independent"}],
                    "stream": True,
                }).encode()
                fast_conn = http.client.HTTPConnection(
                    "127.0.0.1", gateway.port, timeout=5)
                fast_conn.request(
                    "POST", "/openrouter/v1/chat/completions",
                    body=fast_payload,
                    headers={
                        "Content-Type": "application/json",
                        "X-FI-Gateway-Credential": "fast-client-secret",
                        "Accept": "text/event-stream",
                    })
                fast_response = fast_conn.getresponse()
                self.assertEqual(fast_response.status, 200)
                fast_body = fast_response.read()
                fast_conn.close()
                self.assertIn(b'"content":"fast"', fast_body)
                self.assertFalse(slow_finished.is_set())
                self.assertEqual(slow_upstream.hit_count(), 1)
                self.assertEqual(fast_upstream.hit_count(), 1)

                # Drop the downstream while the upstream is held, then release
                # it so the relay observes the cancellation on its next write.
                # HTTPConnection transfers socket ownership to HTTPResponse
                # after getresponse(), so close the response-owned socket.
                downstream_sock = conn.sock
                if response.fp is not None:
                    downstream_sock = getattr(
                        getattr(response.fp, "raw", None), "_sock", None
                    ) or downstream_sock
                if downstream_sock is not None:
                    downstream_sock.setsockopt(
                        socket.SOL_SOCKET,
                        socket.SO_LINGER,
                        struct.pack("ii", 1, 0),
                    )
                response.close()
                conn.close()
                self.assertTrue(
                    slow_observed_close.wait(timeout=3),
                    "gateway left provider stream open after client disconnect")
                self.assertTrue(slow_finished.wait(timeout=5))
            finally:
                release_slow.set()
                conn.close()

            deadline = time.monotonic() + 5
            active = inflight = []
            entries = []
            while time.monotonic() < deadline:
                active = [c.get_status()["active_upstream"]
                          for c in controllers.values()]
                inflight = [credentials.inflight_count(
                    r.credential_id, r.version)
                    for r in (slow_credential, fast_credential)]
                entries = gateway.log_entries()
                if (not any(active) and not any(inflight)
                        and any(e.get("cancellation_cause") ==
                                "client_disconnected" for e in entries)):
                    break
                time.sleep(0.05)
            self.assertEqual(active, [0, 0])
            self.assertEqual(inflight, [0, 0])
            self.assertTrue(any(
                e.get("cancellation_cause") == "client_disconnected"
                for e in entries),
                "gateway did not record client cancellation: %r" % [
                    {k: e.get(k) for k in (
                        "downstream_status", "downstream_outcome",
                        "final_gateway_outcome", "cancellation_cause",
                        "gateway_error_code", "stream_requested",
                    )} for e in entries
                ])
    def test_absolute_request_budget_closes_an_active_stream(self):
        upstream_closed = threading.Event()

        def long_stream(_hit, handler):
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.end_headers()
            handler.wfile.write(
                b'data: {"choices":[{"delta":{"content":"started"},'
                b'"finish_reason":null}]}\n\n')
            handler.wfile.flush()
            try:
                while True:
                    readable, _, _ = select.select(
                        [handler.connection], [], [], 0.05)
                    if readable:
                        try:
                            if not handler.connection.recv(
                                    1, socket.MSG_PEEK):
                                upstream_closed.set()
                                break
                        except OSError:
                            upstream_closed.set()
                            break
            finally:
                upstream_closed.set()
            return None

        with running_upstream(long_stream) as upstream, \
                mock.patch.dict(os.environ, {
                    "FI_GW_PROVIDER_ADAPTER": "",
                    "FI_GW_SHARED_ADMISSION": "1",
                    "FI_GW_PRECOMMIT_BEST_EFFORT": "1",
                    "FI_GW_ALLOW_LOOPBACK_HTTP": "1",
                }):
            config = _base_config(
                upstream.url, **_AUTH,
                retry_total_seconds=1.0,
                max_concurrent_global=1,
                environment_providers={"freeinference": "freeinference"},
            )
            controllers = build_controllers_for_config(config)
            shared_budget = SharedAdmissionBudget.from_config(
                shared_admission_policy_config(config))
            for controller in controllers.values():
                controller.shared_budget = shared_budget
                shared_budget.register_controller(controller)
            credentials = CredentialManager(store=MemoryCredentialStore())
            credentials.register(
                "freeinference", "freeinference", "deadline-upstream-key")
            gateway = GatewayFixture(
                config, controllers=controllers, manager=credentials).start()
            self.addCleanup(gateway.stop)
            bind_provider_adapters(GatewayHandler, config)

            payload = json.dumps({
                "model": "m-deadline",
                "messages": [{"role": "user", "content": "long"}],
                "stream": True,
            }).encode()
            conn = http.client.HTTPConnection(
                "127.0.0.1", gateway.port, timeout=5)
            conn.request(
                "POST", "/v1/chat/completions", body=payload,
                headers={
                    "Content-Type": "application/json",
                    "X-FI-Gateway-Credential": CLIENT_SECRET,
                    "Accept": "text/event-stream",
                })
            response = conn.getresponse()
            self.assertEqual(response.status, 200)
            prefix = response.read1(4096)
            self.assertIn(b"started", prefix)
            self.assertTrue(
                upstream_closed.wait(timeout=3),
                "absolute logical-request deadline did not close upstream")
            try:
                tail = response.read()
            except http.client.IncompleteRead as exc:
                tail = exc.partial
            self.assertNotIn(b"[DONE]", prefix + tail)
            response.close()
            conn.close()

            deadline = time.monotonic() + 3
            entries = []
            while time.monotonic() < deadline:
                entries = gateway.log_entries()
                if entries:
                    break
                time.sleep(0.05)
            self.assertTrue(entries)
            self.assertEqual(entries[-1]["downstream_status"], 200)
            self.assertIs(entries[-1]["terminal_event_present"], False)
            self.assertEqual(entries[-1]["cancellation_cause"],
                             "request_deadline")

    def test_twelve_concurrent_streams_transition_timestamps(self):
        """Bounded reproduction instrumentation for the deferred 11/12.

        Records, per request, upstream-entry and client-completion
        monotonic timestamps plus controller admission counters before
        and after the batch. Production telemetry does not emit
        per-request admission/dispatch/release timestamps, and adding
        product instrumentation is out of scope for this remediation;
        this test therefore proves what is observable without product
        changes: every request enters upstream before any completes
        (true concurrency), entry spread is bounded and reported, and
        admission counters return to baseline (exactly-once release).

        If the 11/12 stall reproduces, entered_at identifies exactly
        which request was late and by how much. If it does not, the
        DEFERRED disposition stands with this evidence attached.
        """
        restore_keys = _scrub_managed_credential_env()
        self.addCleanup(restore_keys)

        entered_at = {}
        completed_at = {}
        state_lock = threading.Lock()
        release = threading.Event()
        count = 12

        def timing_provider(hit, handler):
            try:
                request_content = json.loads(hit["body"])["messages"][0]["content"]
            except (ValueError, KeyError, IndexError, TypeError):
                request_content = ""
            request_id = request_content.removeprefix("request-")
            with state_lock:
                entered_at.setdefault(request_id, time.monotonic())
            release.wait(timeout=30)
            answer = "answer-" + request_id
            events = (
                b'data: {"choices":[{"delta":{"content":"'
                + answer.encode()
                + b'"},"finish_reason":null}]}\n\n'
                b'data: [DONE]\n\n')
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
        with running_upstream(timing_provider) as upstream, \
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
                # The fixture HOLDS every upstream response until the
                # whole batch has entered, so a request's relay lives at
                # least as long as the batch takes to assemble. The shared
                # fixture default is a ONE-second end-to-end deadline: at
                # it, the deadline timer fires mid-relay under load and
                # shuts the upstream socket down, which reads back as a
                # clean end of stream and settles the attempt as an
                # uncertain upstream outcome -- the 504s this file used to
                # report unexplained. The deadline must cover the
                # batch-entry deadline plus the stream; the concurrency,
                # isolation and cleanup assertions are unchanged.
                retry_total_seconds=90,
            )
            controllers = build_controllers_for_config(config)
            budget = SharedAdmissionBudget.from_config(
                shared_admission_policy_config(config))
            for controller in controllers.values():
                controller.shared_budget = budget
                budget.register_controller(controller)
            manager = CredentialManager(store=MemoryCredentialStore())
            manager.register("freeinference", "freeinference",
                             "route-key-prod-test")
            manager.register("freeinference", "account-b",
                             "route-key-stage-test")
            gateway = GatewayFixture(
                config, controllers=controllers, manager=manager,
                max_workers=128).start()
            self.addCleanup(gateway.stop)
            bind_provider_adapters(GatewayHandler, config)

            def send(index):
                request_id = "timing-%02d" % index
                client = "client-a" if index % 2 == 0 else "client-b"
                account = ("freeinference" if client == "client-a"
                           else "account-b")
                path_prefix = "" if account == "freeinference" else "/account-b"
                payload = json.dumps({
                    "model": "m",
                    "messages": [{"role": "user",
                                  "content": "request-" + request_id}],
                    "stream": True,
                }).encode()
                started = time.monotonic()
                response = gateway.post(
                    path_prefix + "/v1/chat/completions", payload,
                    {"X-FI-Gateway-Credential": secrets_by_client[client],
                     "X-Request-ID": request_id,
                     "Accept": "text/event-stream"}, timeout=30)
                with state_lock:
                    completed_at[request_id] = time.monotonic()
                return request_id, started, response

            from concurrent.futures import ThreadPoolExecutor
            with ThreadPoolExecutor(max_workers=count) as pool:
                futures = [pool.submit(send, i) for i in range(count)]
                # Release the upstream barrier only after all 12 entered.
                deadline = time.monotonic() + _BATCH_ENTRY_DEADLINE_S
                try:
                    while len(entered_at) < count and \
                            time.monotonic() < deadline:
                        time.sleep(0.02)
                finally:
                    release.set()
                results = [f.result(timeout=30) for f in futures]

            self.assertEqual(
                len(entered_at), count,
                "not all requests entered upstream; entered_at=%r"
                % (entered_at,))
            for request_id, started, response in results:
                status, _headers, body = response
                self.assertEqual(status, 200, body[:300])
                self.assertIn(("answer-" + request_id).encode(), body)
                # Entry precedes completion for every request.
                self.assertLessEqual(entered_at[request_id],
                                     completed_at[request_id])
            first_entry = min(entered_at.values())
            last_entry = max(entered_at.values())
            first_complete = min(completed_at.values())
            # True concurrency: all entered before the first completes.
            self.assertLessEqual(
                last_entry, first_complete,
                "requests were serialized: last entry %.3f after first "
                "completion (spread=%.3fs)"
                % (last_entry - first_complete, last_entry - first_entry))
            # Diagnostic bound for stall reproduction: entry spread.
            self.assertLess(
                last_entry - first_entry, 30.0,
                "upstream entry spread too large: %.3fs entered_at=%r"
                % (last_entry - first_entry, entered_at))
            for controller in controllers.values():
                status = controller.get_status()
                self.assertEqual(status["active_upstream"], 0,
                                 "admission leaked after batch")
                self.assertEqual(status["queued"], 0)


if __name__ == "__main__":
    unittest.main()
