"""Regression coverage for large-request duplicate-failure backoff classification.

The duplicate-failure cooldown must only be driven by terminal evidence
that the failure belongs to the upstream execution:

* a 2xx alone never clears it (a client-disconnected HTTP 200 is not a
  proven complete success),
* a 502/503/504 alone never records it (a downstream delivery failure or
  client disconnect can masquerade as provider overload),
* uncertain execution records with the ``uncertain_execution`` basis and
  is reported as an unsafe duplicate risk, because the upstream may have
  run metered inference.

The unit tests drive ``GatewayLoggingMixin._complete_request_log`` with
fabricated ``RequestLogEntry`` objects against a real ``AdmissionController``;
the duplicate-rejection response tests drive the admission response mixin
directly with a stubbed wire.
"""

import io
import json
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parents[3]))

from fi_gateway import AdmissionController, GatewayConfig

from gateway.admission_diagnostics import (
    LARGE_REQUEST_BASIS_CLIENT_DISCONNECT,
    LARGE_REQUEST_BASIS_DOWNSTREAM,
    LARGE_REQUEST_BASIS_UNCERTAIN,
    LARGE_REQUEST_BASIS_UPSTREAM,
    classify_large_request_failure_basis,
)
from gateway.observability.logentry import RequestLogEntry
from gateway.runtime.handler_logging import GatewayLoggingMixin
from gateway.runtime.proxy_admission import ProxyAdmissionResponseMixin


class _LoggingHarness(GatewayLoggingMixin):
    """Smallest handler shell that can run _complete_request_log."""

    def __init__(self, controller):
        self._controller = controller
        self.log_file_handle = None
        self.config = SimpleNamespace(log_enabled=False)

    def _ctl(self):
        return self._controller


class _ResponseHarness(ProxyAdmissionResponseMixin, GatewayLoggingMixin):
    """Handler shell for the admission rejection responses (no socket)."""

    def __init__(self, controller):
        self._controller = controller
        self.log_file_handle = None
        self.config = SimpleNamespace(log_enabled=False)
        self.close_connection = False
        self.sent_status = None
        self.sent_headers = []
        self.wfile = io.BytesIO()
        self.header_controller = None

    def _ctl(self):
        return self._controller

    def _gateway_response_headers(self, route_model, attempt, request_id="",
                                  *, controller=None):
        self.header_controller = controller
        return {}

    def send_response(self, code, message=None):
        self.sent_status = code

    def send_header(self, name, value):
        self.sent_headers.append((name, value))

    def end_headers(self):
        pass


def _controller(now):
    return AdmissionController(
        GatewayConfig(small_threshold=1), clock=lambda: now[0])


def _seed_fingerprint(controller, client="muse-code"):
    body = json.dumps({"model": "glm", "input": "x" * 80_000}).encode()
    diagnostic = controller.record_large_request(
        "POST", "/v1/responses", "glm", body, 50_000, client=client)
    return diagnostic["fingerprint"]


def _entry(fingerprint, **overrides):
    entry = RequestLogEntry(
        client="muse-code",
        request_fingerprint=fingerprint,
        request_size_bucket="large",
        physical_attempt_count=1,
    )
    for key, value in overrides.items():
        setattr(entry, key, value)
    return entry


class ClassifyFailureBasisTests(unittest.TestCase):
    """Pure-function checks for the terminal-evidence classifier."""

    def test_uncertain_execution_outranks_client_disconnect(self):
        # Mid-stream client disconnect that left the upstream outcome
        # unobserved: the duplicate risk is the dominant fact.
        self.assertEqual(
            classify_large_request_failure_basis(
                final_gateway_outcome="uncertain_outcome",
                downstream_outcome="disconnected",
                cancellation_cause="client_disconnected"),
            LARGE_REQUEST_BASIS_UNCERTAIN)

    def test_upstream_5xx_category_is_upstream_failure(self):
        self.assertEqual(
            classify_large_request_failure_basis(
                final_gateway_outcome="upstream_error",
                upstream_failure_category="upstream_5xx"),
            LARGE_REQUEST_BASIS_UPSTREAM)

    def test_transport_and_incomplete_categories_are_upstream_failure(self):
        for category in ("transport", "incomplete_response", "truncated"):
            self.assertEqual(
                classify_large_request_failure_basis(
                    failure_category=category),
                LARGE_REQUEST_BASIS_UPSTREAM,
                msg=category)

    def test_uncertain_gateway_codes(self):
        for code in ("UPSTREAM_OUTCOME_UNCERTAIN", "GATEWAY_PRECOMMIT_FAILED"):
            self.assertEqual(
                classify_large_request_failure_basis(
                    gateway_error_code=code),
                LARGE_REQUEST_BASIS_UNCERTAIN,
                msg=code)

    def test_downstream_delivery_failure_without_upstream_evidence(self):
        self.assertEqual(
            classify_large_request_failure_basis(
                final_gateway_outcome="delivery_failed",
                downstream_outcome="delivery_failed",
                failure_category="delivery"),
            LARGE_REQUEST_BASIS_DOWNSTREAM)

    def test_pure_client_disconnect(self):
        self.assertEqual(
            classify_large_request_failure_basis(
                final_gateway_outcome="client_disconnected",
                downstream_outcome="disconnected",
                cancellation_cause="client_disconnected"),
            LARGE_REQUEST_BASIS_CLIENT_DISCONNECT)

    def test_downstream_only_categories_never_become_upstream(self):
        for category in ("delivery", "client_disconnected", "gateway_capacity",
                         "route_disabled", "authentication"):
            self.assertNotEqual(
                classify_large_request_failure_basis(
                    failure_category=category),
                LARGE_REQUEST_BASIS_UPSTREAM,
                msg=category)


class CompleteRequestLogBackoffTests(unittest.TestCase):
    """Drive _complete_request_log with fabricated RequestLogEntry objects."""

    def setUp(self):
        self.now = [100.0]
        self.controller = _controller(self.now)
        self.addCleanup(self.controller.close)
        self.harness = _LoggingHarness(self.controller)
        self.fingerprint = _seed_fingerprint(self.controller)

    def _record_upstream_failure(self):
        basis = self.controller.record_large_request_failure(
            "muse-code", self.fingerprint,
            final_gateway_outcome="upstream_error",
            upstream_failure_category="upstream_5xx")
        assert basis == LARGE_REQUEST_BASIS_UPSTREAM

    def test_client_disconnected_http_200_does_not_clear_backoff(self):
        self._record_upstream_failure()
        self.assertEqual(
            self.controller.large_request_retry_after(
                "muse-code", self.fingerprint), 60)
        entry = _entry(
            self.fingerprint,
            downstream_status=200,
            http_status=200,
            final_gateway_outcome="client_disconnected",
            downstream_outcome="disconnected",
            cancellation_cause="client_disconnected")
        self.harness._complete_request_log(entry)
        self.assertEqual(
            self.controller.large_request_retry_after(
                "muse-code", self.fingerprint), 60,
            "a cut-off 200 must not clear the active cooldown")
        self.assertEqual(
            self.controller.large_request_retry_safety(
                "muse-code", self.fingerprint), "retry_after_cooldown")

    def test_downstream_delivery_failure_does_not_record_backoff(self):
        for status in (502, 503, 504):
            entry = _entry(
                self.fingerprint,
                downstream_status=status,
                http_status=status,
                final_gateway_outcome="delivery_failed",
                downstream_outcome="delivery_failed",
                failure_category="delivery",
                physical_attempt_count=2)
            self.harness._complete_request_log(entry)
            self.assertEqual(
                self.controller.large_request_retry_after(
                    "muse-code", self.fingerprint), 0,
                "delivery failure must not record a cooldown (%d)" % status)
            self.assertEqual(
                self.controller.large_request_retry_safety(
                    "muse-code", self.fingerprint), "")

    def test_genuine_upstream_5xx_records_backoff_with_upstream_basis(self):
        entry = _entry(
            self.fingerprint,
            downstream_status=502,
            http_status=502,
            final_gateway_outcome="upstream_error",
            upstream_failure_category="upstream_5xx",
            failure_category="upstream_5xx",
            gateway_error_code="UPSTREAM_TRANSPORT_ERROR",
            physical_attempt_count=2)
        self.harness._complete_request_log(entry)
        self.assertEqual(
            self.controller.large_request_retry_after(
                "muse-code", self.fingerprint), 60)
        self.assertEqual(
            self.controller.large_request_retry_safety(
                "muse-code", self.fingerprint), "retry_after_cooldown")

    def test_uncertain_execution_records_unsafe_duplicate_risk(self):
        entry = _entry(
            self.fingerprint,
            downstream_status=504,
            http_status=504,
            final_gateway_outcome="uncertain_outcome",
            gateway_error_code="UPSTREAM_OUTCOME_UNCERTAIN",
            physical_attempt_count=1)
        self.harness._complete_request_log(entry)
        self.assertEqual(
            self.controller.large_request_retry_after(
                "muse-code", self.fingerprint), 60)
        self.assertEqual(
            self.controller.large_request_retry_safety(
                "muse-code", self.fingerprint), "unsafe_duplicate_risk")

    def test_proven_success_clears_backoff(self):
        self._record_upstream_failure()
        self.assertEqual(
            self.controller.large_request_retry_after(
                "muse-code", self.fingerprint), 60)
        entry = _entry(
            self.fingerprint,
            downstream_status=200,
            http_status=200,
            final_gateway_outcome="success",
            downstream_outcome="closed_after_delivery",
            cancellation_cause="client_closed_after_delivery")
        self.harness._complete_request_log(entry)
        self.assertEqual(
            self.controller.large_request_retry_after(
                "muse-code", self.fingerprint), 0)
        self.assertEqual(
            self.controller.large_request_retry_safety(
                "muse-code", self.fingerprint), "")

    def test_finalization_uses_explicit_controller_owner(self):
        self._record_upstream_failure()
        self.harness._ctl = lambda: (_ for _ in ()).throw(
            AssertionError("log finalization consulted handler mirror"))
        entry = _entry(
            self.fingerprint,
            downstream_status=200,
            http_status=200,
            final_gateway_outcome="success",
            downstream_outcome="delivered",
        )

        self.harness._complete_request_log(
            entry, controller=self.controller)

        self.assertEqual(
            self.controller.large_request_retry_after(
                "muse-code", self.fingerprint), 0)

    def test_finalization_passes_pinned_config_to_logging(self):
        config = SimpleNamespace(log_enabled=False)
        captured = {}
        self.harness._log_request = (
            lambda _entry, **kwargs: captured.update(kwargs))
        entry = _entry("")

        self.harness._complete_request_log(
            entry, controller=self.controller, config=config)

        self.assertIs(captured.get("config"), config)

    def test_zero_attempts_503_does_not_record_backoff(self):
        entry = _entry(
            self.fingerprint,
            downstream_status=503,
            http_status=503,
            final_gateway_outcome="upstream_error",
            upstream_failure_category="upstream_5xx",
            physical_attempt_count=0)
        self.harness._complete_request_log(entry)
        self.assertEqual(
            self.controller.large_request_retry_after(
                "muse-code", self.fingerprint), 0)

    def test_backoff_rejection_itself_does_not_extend_cooldown(self):
        self._record_upstream_failure()
        entry = _entry(
            self.fingerprint,
            downstream_status=503,
            http_status=503,
            gateway_error_code="GATEWAY_REPEAT_FAILURE_BACKOFF",
            final_gateway_outcome="repeat_failure_backoff",
            physical_attempt_count=3)
        self.harness._complete_request_log(entry)
        self.assertEqual(
            self.controller.large_request_retry_after(
                "muse-code", self.fingerprint), 60,
            "the backoff rejection must not stack another cooldown")


class ControllerBasisTests(unittest.TestCase):
    """Controller-level semantics for the typed failure basis."""

    def setUp(self):
        self.now = [100.0]
        self.controller = _controller(self.now)
        self.addCleanup(self.controller.close)
        self.fingerprint = _seed_fingerprint(self.controller)

    def test_legacy_no_evidence_call_still_records(self):
        basis = self.controller.record_large_request_failure(
            "muse-code", self.fingerprint)
        self.assertEqual(basis, LARGE_REQUEST_BASIS_UPSTREAM)
        self.assertEqual(
            self.controller.large_request_retry_after(
                "muse-code", self.fingerprint), 60)

    def test_downstream_evidence_records_nothing(self):
        basis = self.controller.record_large_request_failure(
            "muse-code", self.fingerprint,
            final_gateway_outcome="delivery_failed",
            downstream_outcome="delivery_failed",
            failure_category="delivery")
        self.assertEqual(basis, "")
        self.assertEqual(
            self.controller.large_request_retry_after(
                "muse-code", self.fingerprint), 0)

    def test_client_disconnect_evidence_records_nothing(self):
        basis = self.controller.record_large_request_failure(
            "muse-code", self.fingerprint,
            final_gateway_outcome="client_disconnected",
            cancellation_cause="client_disconnected",
            downstream_outcome="disconnected")
        self.assertEqual(basis, "")
        self.assertEqual(
            self.controller.large_request_retry_after(
                "muse-code", self.fingerprint), 0)

    def test_safety_empty_without_active_cooldown(self):
        self.controller.record_large_request_failure(
            "muse-code", self.fingerprint,
            final_gateway_outcome="uncertain_outcome")
        self.now[0] += 301.0
        self.assertEqual(
            self.controller.large_request_retry_safety(
                "muse-code", self.fingerprint), "")

    def test_missing_basis_fails_closed_to_unsafe(self):
        self.controller.record_large_request_failure(
            "muse-code", self.fingerprint,
            final_gateway_outcome="upstream_error",
            upstream_failure_category="upstream_5xx")
        # Simulate a legacy state entry recorded before bases existed.
        key = self.controller._large_request_state_key(
            "muse-code", self.fingerprint)
        self.controller._recent_large_requests[key].pop("failure_basis", None)
        self.assertEqual(
            self.controller.large_request_retry_safety(
                "muse-code", self.fingerprint), "unsafe_duplicate_risk")

    def test_clear_removes_basis(self):
        self.controller.record_large_request_failure(
            "muse-code", self.fingerprint,
            final_gateway_outcome="uncertain_outcome")
        self.controller.clear_large_request_failure(
            "muse-code", self.fingerprint)
        self.assertEqual(
            self.controller.large_request_retry_after(
                "muse-code", self.fingerprint), 0)
        self.assertEqual(
            self.controller.large_request_retry_safety(
                "muse-code", self.fingerprint), "")


class DuplicateBackoffResponseTests(unittest.TestCase):
    """The duplicate-backoff rejection body and log carry the classification."""

    def setUp(self):
        self.now = [100.0]
        self.controller = _controller(self.now)
        self.addCleanup(self.controller.close)
        self.harness = _ResponseHarness(self.controller)
        self.fingerprint = _seed_fingerprint(self.controller)

    def _body(self):
        return json.loads(self.harness.wfile.getvalue().decode("utf-8"))

    def test_unsafe_duplicate_risk_reported_with_503_and_retry_after(self):
        self.controller.record_large_request_failure(
            "muse-code", self.fingerprint,
            final_gateway_outcome="uncertain_outcome",
            gateway_error_code="UPSTREAM_OUTCOME_UNCERTAIN")
        entry = _entry(self.fingerprint)
        self.harness._respond_duplicate_large_request("glm", entry, 60)
        body = self._body()
        self.assertEqual(self.harness.sent_status, 503)
        self.assertIn(("Retry-After", "60"), self.harness.sent_headers)
        self.assertEqual(body["error_code"], "GATEWAY_REPEAT_FAILURE_BACKOFF")
        self.assertEqual(body["retry_safety"], "unsafe_duplicate_risk")
        self.assertEqual(
            entry.stream_diagnostics["large_request_retry_safety"],
            "unsafe_duplicate_risk")
        # Completing the log for the rejection itself must not stack
        # another cooldown on top of the active one.
        self.assertEqual(
            self.controller.large_request_retry_after(
                "muse-code", self.fingerprint), 60)

    def test_proven_upstream_backoff_reports_retry_after_cooldown(self):
        self.controller.record_large_request_failure(
            "muse-code", self.fingerprint,
            final_gateway_outcome="upstream_error",
            upstream_failure_category="upstream_5xx")
        entry = _entry(self.fingerprint)
        self.harness._respond_duplicate_large_request("glm", entry, 60)
        body = self._body()
        self.assertEqual(self.harness.sent_status, 503)
        self.assertEqual(body["retry_safety"], "retry_after_cooldown")
        self.assertEqual(
            entry.stream_diagnostics["large_request_retry_safety"],
            "retry_after_cooldown")

    def test_duplicate_response_uses_explicit_controller_owner(self):
        self.controller.record_large_request_failure(
            "muse-code", self.fingerprint,
            final_gateway_outcome="uncertain_outcome")
        self.harness._ctl = lambda: (_ for _ in ()).throw(
            AssertionError("response consulted handler controller mirror"))
        self.harness._complete_request_log = lambda _entry, **_kwargs: None
        entry = _entry(self.fingerprint)

        self.harness._respond_duplicate_large_request(
            "glm", entry, 60, controller=self.controller)

        self.assertIs(self.harness.header_controller, self.controller)
        self.assertEqual(self._body()["retry_safety"],
                         "unsafe_duplicate_risk")

    def test_admission_rejection_exposes_safety_only_with_active_backoff(self):
        rejection = SimpleNamespace(
            reason="queue_full",
            controller_status={
                "health_state": "busy",
                "last_upstream_status": 0,
                "upstream_request_id": "",
                "physical_attempt_count": 0,
                "estimated_tokens_basis": "",
                "last_attempt": {},
            },
            diagnostic={"retry_admission_reason": "queue_full"},
            retry_after=5,
            upstream_rate_limited=False,
            error_message="gateway queue is full",
            error_code="GATEWAY_QUEUE_FULL",
            downstream_status=503,
        )

        # Without an active large-request cooldown the key stays absent.
        entry = _entry(self.fingerprint, physical_attempt_count=0)
        self.harness._respond_admission_rejection(
            rejection,
            route_model="glm",
            large_request_diagnostic={"fingerprint": self.fingerprint,
                                      "repeat_count": 1},
            incoming_request_id="",
            log_entry=entry)
        body = self._body()
        self.assertNotIn("large_request_retry_safety", body)
        self.assertNotIn("large_request_retry_safety", entry.stream_diagnostics)

        # With one, the same typed classification is exposed.
        self.controller.record_large_request_failure(
            "muse-code", self.fingerprint,
            final_gateway_outcome="uncertain_outcome")
        self.now[0] += 1.0
        self.harness.wfile = io.BytesIO()
        entry = _entry(self.fingerprint, physical_attempt_count=0)
        self.harness._respond_admission_rejection(
            rejection,
            route_model="glm",
            large_request_diagnostic={"fingerprint": self.fingerprint,
                                      "repeat_count": 2},
            incoming_request_id="",
            log_entry=entry)
        body = self._body()
        self.assertEqual(
            body["large_request_retry_safety"], "unsafe_duplicate_risk")
        self.assertEqual(
            entry.stream_diagnostics["large_request_retry_safety"],
            "unsafe_duplicate_risk")

    def test_admission_rejection_uses_explicit_controller_owner(self):
        rejection = SimpleNamespace(
            reason="queue_full",
            controller_status={
                "health_state": "busy", "last_upstream_status": 0,
                "upstream_request_id": "", "physical_attempt_count": 0,
                "estimated_tokens_basis": "", "last_attempt": {},
            },
            diagnostic={"retry_admission_reason": "queue_full"},
            retry_after=5, upstream_rate_limited=False,
            error_message="gateway queue is full",
            error_code="GATEWAY_QUEUE_FULL", downstream_status=503,
        )
        self.harness._ctl = lambda: (_ for _ in ()).throw(
            AssertionError("rejection consulted handler controller mirror"))
        self.harness._complete_request_log = lambda _entry, **_kwargs: None
        entry = _entry(self.fingerprint, physical_attempt_count=0)

        self.harness._respond_admission_rejection(
            rejection, route_model="glm",
            large_request_diagnostic={}, incoming_request_id="",
            log_entry=entry, controller=self.controller)

        self.assertIs(self.harness.header_controller, self.controller)
        self.assertEqual(self.harness.sent_status, 503)


if __name__ == "__main__":
    unittest.main()
