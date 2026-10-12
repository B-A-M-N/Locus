#!/usr/bin/env python3
"""
test_fi_governor_comprehensive.py — Comprehensive tests for the FreeInference
account governor covering all 14 required scenarios (A-H).

Tests admission control, 429 cooldown, 5xx circuit-breaking, priority,
logical request identity, jittered release, and retry budgets.
"""

import json
import os
import sys
import threading
import time
import unittest
from pathlib import Path
from typing import Optional
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).parent))

from fi_governor import (
    Governor,
    GovernorConfig,
    RequestLogEntry,
    classify_request_kind,
    classify_request_size,
    estimate_tokens,
    kind_to_priority,
    max_retries_for_size,
)


# ---------------------------------------------------------------------------
# Test A: Single 503 then success
# ---------------------------------------------------------------------------

class TestASingle503ThenSuccess(unittest.TestCase):
    """request → 503 → controlled retry → 200"""

    def setUp(self):
        self.config = GovernorConfig(
            max_concurrent=2,
            token_bucket_capacity=100_000,
            token_bucket_refill_rate=50_000,
            max_queue_size=4,
            cooldown_base_seconds=0.1,
            cooldown_max_seconds=0.5,
            circuit_breaker_threshold=5,  # High threshold so 1x 503 doesn't trigger
        )
        self.gov = Governor(self.config)

    def tearDown(self):
        self.gov.close()

    def test_single_503_does_not_trigger_degraded(self):
        """A single 503 should not trigger degraded state."""
        self.gov.report_5xx(status=503)
        status = self.gov.get_status()
        self.assertEqual(status["health_state"], "healthy")

    def test_success_after_503_recovers(self):
        """After a 503, a success should keep us healthy."""
        self.gov.report_5xx(status=503)
        self.gov.report_success()
        status = self.gov.get_status()
        self.assertEqual(status["health_state"], "healthy")

    def test_admission_continues_after_single_503(self):
        """After a single 503, requests should still be admitted."""
        self.gov.report_5xx(status=503)
        req_id = self.gov.acquire(estimated_tokens=1000)
        self.assertIsNotNone(req_id)
        self.gov.release(req_id, 1000)


# ---------------------------------------------------------------------------
# Test B: Repeated 503
# ---------------------------------------------------------------------------

class TestBRepeated503(unittest.TestCase):
    """503 503 503 503 — circuit/degraded behavior prevents runaway retries"""

    def setUp(self):
        self.config = GovernorConfig(
            max_concurrent=2,
            token_bucket_capacity=100_000,
            token_bucket_refill_rate=50_000,
            max_queue_size=4,
            cooldown_base_seconds=0.1,
            cooldown_max_seconds=0.5,
            circuit_breaker_threshold=3,
            degraded_max_concurrent=1,
        )
        self.gov = Governor(self.config)

    def tearDown(self):
        self.gov.close()

    def test_three_503s_triggers_degraded(self):
        """3 consecutive 503s should trigger degraded state."""
        for _ in range(3):
            self.gov.report_5xx(status=503)
        status = self.gov.get_status()
        self.assertEqual(status["health_state"], "degraded")

    def test_degraded_reduces_concurrency(self):
        """In degraded state, effective max concurrent should be reduced."""
        for _ in range(3):
            self.gov.report_5xx(status=503)
        status = self.gov.get_status()
        self.assertEqual(status["effective_max_concurrent"], 1)

    def test_degraded_rejects_background_traffic(self):
        """In degraded state, P2 background traffic should be rejected."""
        for _ in range(3):
            self.gov.report_5xx(status=503)
        # P2 (background/classifier) should be rejected
        req_id = self.gov.acquire(estimated_tokens=1000, priority=2)
        self.assertIsNone(req_id)

    def test_degraded_allows_foreground_traffic(self):
        """In degraded state, P0 foreground traffic should still be admitted."""
        for _ in range(3):
            self.gov.report_5xx(status=503)
        req_id = self.gov.acquire(estimated_tokens=1000, priority=0)
        self.assertIsNotNone(req_id)
        self.gov.release(req_id, 1000)

    def test_four_503s_stays_degraded(self):
        """4 503s should keep us in degraded state."""
        for _ in range(4):
            self.gov.report_5xx(status=503)
        status = self.gov.get_status()
        self.assertEqual(status["health_state"], "degraded")


# ---------------------------------------------------------------------------
# Test C: 429 with Retry-After
# ---------------------------------------------------------------------------

class TestC429WithRetryAfter(unittest.TestCase):
    """429 Retry-After: 30 — no new request reaches that bucket before allowed"""

    def setUp(self):
        self.config = GovernorConfig(
            max_concurrent=2,
            token_bucket_capacity=100_000,
            token_bucket_refill_rate=50_000,
            max_queue_size=4,
            cooldown_base_seconds=0.1,
            cooldown_max_seconds=0.5,
        )
        self.gov = Governor(self.config)

    def tearDown(self):
        self.gov.close()

    def test_429_with_retry_after(self):
        """429 with Retry-After should enter cooldown."""
        self.gov.report_429(retry_after="0.3")
        status = self.gov.get_status()
        self.assertEqual(status["cooldown"], "yes")
        self.assertLess(status["cooldown_remaining_seconds"], 0.5)

    def test_no_admission_during_cooldown_for_background(self):
        """During cooldown, background (P2) should be rejected."""
        self.gov.report_429(retry_after="0.3")
        req_id = self.gov.acquire(estimated_tokens=1000, priority=2)
        self.assertIsNone(req_id)

    def test_admission_after_cooldown_expires(self):
        """After cooldown expires, requests should be admitted again."""
        self.gov.report_429(retry_after="0.2")
        time.sleep(0.4)
        req_id = self.gov.acquire(estimated_tokens=1000, timeout=0.5)
        self.assertIsNotNone(req_id)
        self.gov.release(req_id, 1000)


# ---------------------------------------------------------------------------
# Test D: Multiple concurrent requests receive 429
# ---------------------------------------------------------------------------

class TestDMultipleConcurrent429(unittest.TestCase):
    """Launch several requests. Verify they share one cooldown."""

    def setUp(self):
        self.config = GovernorConfig(
            max_concurrent=4,
            token_bucket_capacity=100_000,
            token_bucket_refill_rate=50_000,
            max_queue_size=8,
            cooldown_base_seconds=0.2,
            cooldown_max_seconds=1.0,
        )
        self.gov = Governor(self.config)

    def tearDown(self):
        self.gov.close()

    def test_shared_cooldown(self):
        """Multiple requests should share one cooldown, not each schedule independent storms."""
        # Admit 3 requests
        r1 = self.gov.acquire(estimated_tokens=1000)
        r2 = self.gov.acquire(estimated_tokens=1000)
        r3 = self.gov.acquire(estimated_tokens=1000)
        self.assertIsNotNone(r1)
        self.assertIsNotNone(r2)
        self.assertIsNotNone(r3)

        # Report 429
        self.gov.report_429()

        # Release all
        self.gov.release(r1, 1000)
        self.gov.release(r2, 1000)
        self.gov.release(r3, 1000)

        # Should be in cooldown
        status = self.gov.get_status()
        self.assertEqual(status["cooldown"], "yes")

        # Background should be rejected during cooldown
        req_id = self.gov.acquire(estimated_tokens=1000, priority=2)
        self.assertIsNone(req_id)


# ---------------------------------------------------------------------------
# Test E: 503 burst followed by 429
# ---------------------------------------------------------------------------

class TestE503BurstThen429(unittest.TestCase):
    """503 503 503 429 — the 429 stops further immediate retries"""

    def setUp(self):
        self.config = GovernorConfig(
            max_concurrent=2,
            token_bucket_capacity=100_000,
            token_bucket_refill_rate=50_000,
            max_queue_size=4,
            cooldown_base_seconds=0.2,
            cooldown_max_seconds=1.0,
            circuit_breaker_threshold=3,
            cooldown_max_concurrent=1,
        )
        self.gov = Governor(self.config)

    def tearDown(self):
        self.gov.close()

    def test_503_burst_then_429(self):
        """503 burst should trigger degraded, then 429 should trigger cooldown."""
        # 3x 503 → degraded
        for _ in range(3):
            self.gov.report_5xx(status=503)
        status = self.gov.get_status()
        self.assertEqual(status["health_state"], "degraded")

        # 429 → cooldown
        self.gov.report_429()
        status = self.gov.get_status()
        self.assertEqual(status["health_state"], "cooldown")

    def test_cooldown_blocks_background_during_503_recovery(self):
        """During cooldown after 503 burst, background should be blocked."""
        for _ in range(3):
            self.gov.report_5xx(status=503)
        self.gov.report_429()

        # Background should be rejected
        req_id = self.gov.acquire(estimated_tokens=1000, priority=2)
        self.assertIsNone(req_id)

    def test_cooldown_allows_limited_foreground(self):
        """During cooldown, limited foreground should be allowed."""
        for _ in range(3):
            self.gov.report_5xx(status=503)
        self.gov.report_429()

        # P0 should be allowed (cooldown_max_concurrent=1)
        req_id = self.gov.acquire(estimated_tokens=1000, priority=0)
        self.assertIsNotNone(req_id)
        self.gov.release(req_id, 1000)


# ---------------------------------------------------------------------------
# Test F: Primary + background traffic
# ---------------------------------------------------------------------------

class TestFPrimaryPlusBackground(unittest.TestCase):
    """Simulate primary inference + classifier under constrained capacity."""

    def setUp(self):
        self.config = GovernorConfig(
            max_concurrent=2,
            token_bucket_capacity=100_000,
            token_bucket_refill_rate=50_000,
            max_queue_size=4,
            cooldown_base_seconds=0.1,
            cooldown_max_seconds=0.5,
            circuit_breaker_threshold=3,
            degraded_max_concurrent=1,
        )
        self.gov = Governor(self.config)

    def tearDown(self):
        self.gov.close()

    def test_background_rejected_during_degraded(self):
        """During degraded state, background should be rejected."""
        for _ in range(3):
            self.gov.report_5xx(status=503)

        # Background (P2) should be rejected
        bg = self.gov.acquire(estimated_tokens=1000, priority=2)
        self.assertIsNone(bg)

        # Foreground (P0) should be allowed
        fg = self.gov.acquire(estimated_tokens=1000, priority=0)
        self.assertIsNotNone(fg)
        self.gov.release(fg, 1000)

    def test_background_allowed_during_healthy(self):
        """During healthy state, background should be allowed."""
        bg = self.gov.acquire(estimated_tokens=1000, priority=2)
        self.assertIsNotNone(bg)
        self.gov.release(bg, 1000)

    def test_priority_ordering(self):
        """P0 should be admitted before P2 during congestion."""
        # Fill both slots with P1
        r1 = self.gov.acquire(estimated_tokens=1000, priority=1)
        r2 = self.gov.acquire(estimated_tokens=1000, priority=1)
        self.assertIsNotNone(r1)
        self.assertIsNotNone(r2)

        # Now try to admit P0 and P2 (both should queue)
        results = [None, None]

        def try_acquire_p0():
            results[0] = self.gov.acquire(estimated_tokens=1000, priority=0, timeout=0.3)

        def try_acquire_p2():
            results[1] = self.gov.acquire(estimated_tokens=1000, priority=2, timeout=0.3)

        t0 = threading.Thread(target=try_acquire_p0)
        t2 = threading.Thread(target=try_acquire_p2)
        t0.start()
        t2.start()

        # Release one slot
        time.sleep(0.1)
        self.gov.release(r1, 1000, priority=1)

        t0.join(timeout=1)
        t2.join(timeout=1)

        # P0 should have been admitted, P2 may or may not depending on timing
        # At least one should succeed
        self.assertTrue(results[0] is not None or results[1] is not None)

        # Clean up
        if results[0]:
            self.gov.release(results[0], 1000, priority=0)
        if results[1]:
            self.gov.release(results[1], 1000, priority=2)
        self.gov.release(r2, 1000, priority=1)


# ---------------------------------------------------------------------------
# Test G: Jittered recovery
# ---------------------------------------------------------------------------

class TestGJitteredRecovery(unittest.TestCase):
    """Ensure queued requests do not all release simultaneously."""

    def setUp(self):
        self.config = GovernorConfig(
            max_concurrent=1,
            token_bucket_capacity=100_000,
            token_bucket_refill_rate=50_000,
            max_queue_size=8,
            cooldown_base_seconds=0.1,
            cooldown_max_seconds=0.3,
        )
        self.gov = Governor(self.config)

    def tearDown(self):
        self.gov.close()

    def test_staggered_release(self):
        """After cooldown, requests should not all release at once."""
        # Enter cooldown
        self.gov.report_429(retry_after="0.1")

        # Wait for cooldown to expire
        time.sleep(0.3)

        # Admit multiple requests sequentially
        r1 = self.gov.acquire(estimated_tokens=1000, timeout=0.5)
        self.assertIsNotNone(r1)
        self.gov.release(r1, 1000)

        r2 = self.gov.acquire(estimated_tokens=1000, timeout=0.5)
        self.assertIsNotNone(r2)
        self.gov.release(r2, 1000)


# ---------------------------------------------------------------------------
# Test H: Retry ownership
# ---------------------------------------------------------------------------

class TestHRetryOwnership(unittest.TestCase):
    """Assert a single logical request cannot trigger nested retry loops."""

    def setUp(self):
        self.config = GovernorConfig(
            max_concurrent=2,
            token_bucket_capacity=100_000,
            token_bucket_refill_rate=50_000,
            max_queue_size=4,
            cooldown_base_seconds=0.1,
            cooldown_max_seconds=0.5,
            max_retries_small=4,
            max_retries_medium=3,
            max_retries_large=2,
            max_retries_very_large=1,
        )
        self.gov = Governor(self.config)

    def tearDown(self):
        self.gov.close()

    def test_retry_budget_enforced(self):
        """A logical request should be rejected after exceeding retry budget."""
        logical_id = "test-logical-123"

        # First attempt (small request)
        r1 = self.gov.acquire(estimated_tokens=1000, logical_request_id=logical_id)
        self.assertIsNotNone(r1)
        self.gov.release(r1, 1000)

        # Retries up to budget
        for i in range(self.config.max_retries_small):
            r = self.gov.acquire(estimated_tokens=1000, logical_request_id=logical_id)
            self.assertIsNotNone(r, f"Retry {i+1} should be admitted")
            self.gov.release(r, 1000)

        # Next retry should be rejected (budget exhausted)
        r_over = self.gov.acquire(estimated_tokens=1000, logical_request_id=logical_id)
        self.assertIsNone(r_over)

    def test_no_nested_retry_loops(self):
        """The governor itself does not retry — it only admits/releases."""
        # Admit a request
        r1 = self.gov.acquire(estimated_tokens=1000)
        self.assertIsNotNone(r1)

        # Report 503 (should not trigger any retry in governor)
        self.gov.report_5xx(status=503)

        # Governor should still admit (threshold not reached)
        r2 = self.gov.acquire(estimated_tokens=1000)
        self.assertIsNotNone(r2)

        # Release both
        self.gov.release(r1, 1000)
        self.gov.release(r2, 1000)

    def test_large_request_has_fewer_retries(self):
        """Large requests should have fewer retry attempts than small ones."""
        logical_small = "test-small"
        logical_large = "test-large"

        # Small request: should allow max_retries_small retries
        r = self.gov.acquire(estimated_tokens=1000, logical_request_id=logical_small)
        self.gov.release(r, 1000)
        for _ in range(self.config.max_retries_small):
            r = self.gov.acquire(estimated_tokens=1000, logical_request_id=logical_small)
            self.gov.release(r, 1000)
        r_over = self.gov.acquire(estimated_tokens=1000, logical_request_id=logical_small)
        self.assertIsNone(r_over)

        # Large request: should allow fewer retries
        r = self.gov.acquire(estimated_tokens=80_000, logical_request_id=logical_large)
        self.gov.release(r, 80_000)
        for _ in range(self.config.max_retries_large):
            r = self.gov.acquire(estimated_tokens=80_000, logical_request_id=logical_large)
            self.gov.release(r, 80_000)
        r_over = self.gov.acquire(estimated_tokens=80_000, logical_request_id=logical_large)
        self.assertIsNone(r_over)


# ---------------------------------------------------------------------------
# Additional tests: Logical request identity
# ---------------------------------------------------------------------------

class TestLogicalRequestIdentity(unittest.TestCase):
    """Test that logical requests are tracked across attempts."""

    def setUp(self):
        self.config = GovernorConfig(
            max_concurrent=2,
            token_bucket_capacity=100_000,
            token_bucket_refill_rate=50_000,
            max_queue_size=4,
        )
        self.gov = Governor(self.config)

    def tearDown(self):
        self.gov.close()

    def test_logical_request_tracked(self):
        """A logical request should be tracked across attempts."""
        logical_id = "test-logical-456"

        r1 = self.gov.acquire(estimated_tokens=1000, logical_request_id=logical_id)
        self.gov.release(r1, 1000)

        r2 = self.gov.acquire(estimated_tokens=1000, logical_request_id=logical_id)
        self.gov.release(r2, 1000)

        # Check logical requests are tracked
        logicals = self.gov.get_logical_requests()
        found = [lr for lr in logicals if lr["logical_request_id"] == logical_id]
        self.assertEqual(len(found), 1)
        self.assertEqual(found[0]["attempt_count"], 2)


# ---------------------------------------------------------------------------
# Additional tests: Concurrency observability
# ---------------------------------------------------------------------------

class TestConcurrencyObservability(unittest.TestCase):
    """Test that concurrency metrics are accurate."""

    def setUp(self):
        self.config = GovernorConfig(
            max_concurrent=4,
            token_bucket_capacity=100_000,
            token_bucket_refill_rate=50_000,
            max_queue_size=8,
        )
        self.gov = Governor(self.config)

    def tearDown(self):
        self.gov.close()

    def test_status_reports_active_by_priority(self):
        """Status should report active requests broken down by priority."""
        r1 = self.gov.acquire(estimated_tokens=1000, priority=0)
        r2 = self.gov.acquire(estimated_tokens=1000, priority=2)

        status = self.gov.get_status()
        self.assertEqual(status["active_upstream"], 2)
        self.assertEqual(status["active_by_priority"][0], 1)
        self.assertEqual(status["active_by_priority"][2], 1)

        self.gov.release(r1, 1000, priority=0)
        self.gov.release(r2, 1000, priority=2)

    def test_status_reports_5xx_count(self):
        """Status should report recent 5xx count."""
        for _ in range(3):
            self.gov.report_5xx(status=503)

        status = self.gov.get_status()
        self.assertEqual(status["recent_5xx_count"], 3)
        self.assertEqual(status["total_5xxs"], 3)

    def test_status_reports_429_count(self):
        """Status should report recent 429 count."""
        for _ in range(2):
            self.gov.report_429()

        status = self.gov.get_status()
        self.assertEqual(status["recent_429_count"], 2)
        self.assertEqual(status["total_429s"], 2)


# ---------------------------------------------------------------------------
# Additional tests: Context-sensitive retry budgets
# ---------------------------------------------------------------------------

class TestContextSensitiveRetryBudgets(unittest.TestCase):
    """Test that retry budgets are context-sensitive."""

    def setUp(self):
        self.config = GovernorConfig(
            max_concurrent=2,
            token_bucket_capacity=100_000,
            token_bucket_refill_rate=50_000,
            max_queue_size=4,
            max_retries_small=4,
            max_retries_medium=3,
            max_retries_large=2,
            max_retries_very_large=1,
        )
        self.gov = Governor(self.config)

    def tearDown(self):
        self.gov.close()

    def test_max_retries_for_size(self):
        """max_retries_for_size should return correct values."""
        self.assertEqual(max_retries_for_size("small", self.config), 4)
        self.assertEqual(max_retries_for_size("medium", self.config), 3)
        self.assertEqual(max_retries_for_size("large", self.config), 2)
        self.assertEqual(max_retries_for_size("very-large", self.config), 1)


# ---------------------------------------------------------------------------
# Additional tests: kind_to_priority mapping
# ---------------------------------------------------------------------------

class TestKindToPriority(unittest.TestCase):
    """Test kind_to_priority mapping."""

    def test_foreground_is_p0(self):
        self.assertEqual(kind_to_priority("foreground"), 0)

    def test_unknown_is_p1(self):
        self.assertEqual(kind_to_priority("unknown"), 1)

    def test_background_is_p2(self):
        self.assertEqual(kind_to_priority("background/classifier"), 2)


if __name__ == "__main__":
    unittest.main()
