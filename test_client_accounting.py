#!/usr/bin/env python3
"""Client-accounting bounds and cooperative-limit honesty.

The per-client limits group cooperating local clients; they are NOT process
isolation, because the label is caller-supplied and a client can mint a new
identity per request. These tests pin the accounting bounds, the label validation
that replaced truncation, and the distinction between what is enforced (global and
per-model limits) and what is merely grouped.
"""

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))

from fi_gateway import (
    AdmissionController,
    ClientIdentityError,
    GatewayConfig,
    _validate_client_label,
)

MODEL = "glm-5.3-flash"


def controller(**overrides):
    settings = dict(
        max_concurrent_global=1,
        max_concurrent_per_client=8,
        max_queued_per_client=16,
        max_queue_size=64,
        max_client_history=256,
    )
    settings.update(overrides)
    return AdmissionController(GatewayConfig(**settings))


class TestAccountingReturnsToBaseline(unittest.TestCase):
    def test_2000_distinct_labels_leave_no_residual_state(self):
        c = controller()
        try:
            c.request_admission("holder", priority=1, model=MODEL)
            for i in range(2000):
                ticket = c.request_admission(f"client-{i}", priority=1, model=MODEL)
                if ticket is not None:
                    c.wait_for_admission(ticket, timeout=0.01)
            c.release("holder", priority=1, model=MODEL)
            self.assertEqual(dict(c._client_inflight), {})
            self.assertEqual(dict(c._client_queued), {})
        finally:
            c.close()

    def test_admission_check_alone_does_not_insert_a_key(self):
        c = controller()
        try:
            c._admission_failure_reason("never-allocated", 1, MODEL)
            c._admission_failure_reason("never-allocated-2", 1, MODEL)
            self.assertEqual(dict(c._client_inflight), {})
        finally:
            c.close()

    def test_release_without_admission_is_counted_not_hidden(self):
        c = controller()
        try:
            c.release("ghost", priority=1, model=MODEL)
            self.assertEqual(c._accounting_anomalies, 1)
            self.assertEqual(dict(c._client_inflight), {})
        finally:
            c.close()


class TestHistoricalTotalsAreBounded(unittest.TestCase):
    def test_2000_historical_labels_stay_bounded(self):
        c = controller(max_client_history=64)
        try:
            for i in range(2000):
                c._record_client_total(f"historical-{i}")
            self.assertLessEqual(len(c._client_total), 65)
            self.assertEqual(sum(c._client_total.values()), 2000)
        finally:
            c.close()

    def test_evicted_identities_are_aggregated(self):
        c = controller(max_client_history=4)
        try:
            for i in range(20):
                c._record_client_total(f"c-{i}")
            self.assertIn(c.OTHER_CLIENT, c._client_total)
            self.assertEqual(sum(c._client_total.values()), 20)
        finally:
            c.close()

    def test_config_default_is_positive(self):
        self.assertGreaterEqual(GatewayConfig().max_client_history, 1)


class TestLabelValidation(unittest.TestCase):
    def test_valid_labels_pass_through(self):
        for label in ("codex", "claude", "hermes", "open-code_1", "a" * 64):
            self.assertEqual(_validate_client_label(label), label)

    def test_overlong_label_is_rejected_not_truncated(self):
        with self.assertRaises(ClientIdentityError):
            _validate_client_label("a" * 65)

    def test_labels_differing_after_char_64_no_longer_collide(self):
        """The old behaviour truncated to 64 chars, merging distinct labels."""
        with self.assertRaises(ClientIdentityError):
            _validate_client_label("a" * 64 + "b")

    def test_disallowed_characters_are_rejected(self):
        for bad in ("has space", "has/slash", "-leading-hyphen", "under score!"):
            with self.assertRaises(ClientIdentityError):
                _validate_client_label(bad)


class TestCooperativeLimitsHonest(unittest.TestCase):
    def test_stable_label_is_capped(self):
        c = controller(max_queued_per_client=1)
        try:
            c.request_admission("holder", priority=1, model=MODEL)
            self.assertIsNotNone(c.request_admission("stable", priority=1, model=MODEL))
            self.assertIsNone(c.request_admission("stable", priority=1, model=MODEL))
        finally:
            c.close()

    def test_rotating_labels_cannot_exceed_the_global_queue(self):
        """The enforced protection is the global limit, not the per-client one."""
        c = controller(max_queued_per_client=1, max_queue_size=16)
        try:
            c.request_admission("holder", priority=1, model=MODEL)
            queued = sum(
                1
                for i in range(500)
                if c.request_admission(f"rotating-{i}", priority=1, model=MODEL)
                is not None
            )
            self.assertEqual(queued, 16, "rotating labels exceeded max_queue_size")
            self.assertEqual(c.get_status()["queued"], 16)
        finally:
            c.close()

    def test_rotating_labels_cannot_exceed_global_concurrency(self):
        c = controller(max_concurrent_global=1, max_concurrent_per_client=8)
        try:
            self.assertIsNotNone(c.request_admission("rotating-0", priority=1, model=MODEL))
            for i in range(1, 20):
                c.request_admission(f"rotating-{i}", priority=1, model=MODEL)
            self.assertLessEqual(c._active_count, 1)
        finally:
            c.close()


if __name__ == "__main__":
    unittest.main()
