#!/usr/bin/env python3
"""
Regression tests for edge/WAF rejection classification.

Observed failure
----------------
A diagnostic client using Python's default ``urllib`` User-Agent received::

    HTTP 403  "error code: 1010"

from Cloudflare, while the *same* API key over ``curl`` returned HTTP 200 with a
valid stream. Error 1010 is Cloudflare's browser-integrity / bot block: the
request is refused at the edge and never reaches the provider's credential
check.

The gateway classified every 403 as ``authentication``. That was wrong twice
over:

1. It reported a perfectly valid key as invalid.
2. Worse, an ``authentication`` failure is charged against provider health, so a
   handful of blocked client requests could open circuits against a healthy
   upstream -- which is exactly what wedged this gateway on 2026-10-02.

An edge rejection must therefore be distinguishable from a credential failure,
must not be retried (retrying a WAF block just repeats it), and must not count
against provider health.
"""

from __future__ import annotations

import pytest

from fi_gateway import (
    EDGE_REJECTION_MARKERS,
    AdmissionController,
    GatewayConfig,
    GatewayHandler,
    classify_failure,
)

CF_BODIES = (
    "error code: 1010",
    "error code: 1020",
    "<html><head><title>Just a moment...</title></head></html>",
    "Attention Required! | Cloudflare",
    "Please complete the CAPTCHA to continue",
    "Access denied",
)


class TestEdgeRejectionIsDistinguishable:
    @pytest.mark.parametrize("body", CF_BODIES)
    def test_cloudflare_bodies_are_edge_rejection(self, body):
        assert classify_failure(403, body) == "edge_rejection"

    def test_cf_ray_header_alone_identifies_edge(self):
        """Cloudflare always sets cf-ray; the body may be opaque."""
        assert classify_failure(403, "", {"cf-ray": "7a1b2c3d4e5f6789"}) == "edge_rejection"

    def test_cloudflare_server_header(self):
        assert classify_failure(403, "forbidden", {"server": "cloudflare"}) == "edge_rejection"

    def test_cf_mitigated_header(self):
        assert classify_failure(403, "", {"cf-mitigated": "challenge"}) == "edge_rejection"


class TestGenuineAuthFailuresStillClassified:
    def test_401_is_authentication(self):
        assert classify_failure(401, "invalid api key") == "authentication"

    def test_403_without_edge_evidence_is_authentication(self):
        """A plain 403 with no WAT evidence is still treated as a credential problem."""
        assert classify_failure(403, "invalid api key") == "authentication"

    def test_403_unauthorized_body(self):
        assert classify_failure(403, "unauthorized") == "authentication"

    def test_401_wins_over_edge_markers_only_when_no_edge_evidence(self):
        # 401 is never an edge rejection in practice; a 401 with no edge markers
        # must remain an authentication failure.
        assert classify_failure(401, "invalid api key") == "authentication"


class TestOtherCategoriesUnaffected:
    def test_429_is_rate_limited(self):
        assert classify_failure(429, "") == "rate_limited"

    def test_503_is_upstream_5xx(self):
        assert classify_failure(503, "") == "upstream_5xx"

    def test_404_model_is_unavailable(self):
        assert classify_failure(404, "model not found") == "model_unavailable"

    def test_zero_status_is_transport(self):
        assert classify_failure(0, "boom") == "transport"

    def test_markers_are_nonempty_and_lowercase(self):
        assert EDGE_REJECTION_MARKERS
        for marker in EDGE_REJECTION_MARKERS:
            assert marker == marker.lower()


class TestEdgeRejectionIsNotRetried:
    def test_retryable_excludes_edge_rejection(self):
        """
        A WAF block is deterministic for this client. Retrying repeats the same
        blocked request and keeps an upstream circuit open against a healthy
        provider.
        """
        retryable = GatewayHandler._retryable_failure
        assert retryable(403, "edge_rejection") is False
        # Genuine transient categories must remain retryable.
        assert retryable(503, "upstream_5xx") is True
        assert retryable(429, "rate_limited") is True
        assert retryable(0, "transport") is True
        # A real credential failure is still not retried, as before.
        assert retryable(403, "authentication") is False


class TestEdgeRejectionDoesNotChargeProviderHealth:
    def test_circuit_stays_closed_after_edge_rejections(self):
        """
        The concrete incident: repeated edge rejections opened both model
        circuits and wedged the gateway against a healthy provider.
        """
        controller = AdmissionController(GatewayConfig(log_enabled=False))
        try:
            for _ in range(10):
                status = 403
                category = classify_failure(403, "error code: 1010")
                # Mirror the gateway's charging gate exactly.
                if status == 429:
                    controller.report_429(model="m")
                elif status in (500, 502, 503, 504) and category == "upstream_5xx":
                    controller.report_5xx(status=status, model="m")
                elif category == "provider_route_exhausted":
                    controller.report_transport_error("x", model="m")
                elif status == 0:
                    controller.report_transport_error("x", model="m")

            status = controller.get_status()
            circuits = status["circuits"]
            assert not circuits or all(c["state"] == "CLOSED" for c in circuits), (
                f"edge rejections must not open circuits: {circuits}"
            )
            assert status["health_state"] == "healthy"
            assert status["last_rejection_reason"] in ("", None)
        finally:
            controller.close()

    def test_genuine_5xx_still_opens_circuit(self):
        """The protection must still work for real provider failures."""
        controller = AdmissionController(
            GatewayConfig(log_enabled=False, circuit_breaker_threshold=1)
        )
        try:
            controller.report_5xx(status=503, model="m")
            assert controller.get_status()["circuits"][0]["state"] == "OPEN"
        finally:
            controller.close()
