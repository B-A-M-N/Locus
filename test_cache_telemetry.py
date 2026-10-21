#!/usr/bin/env python3
"""Cache telemetry in the gateway log.

The log entry has cached_input_tokens/cache_ratio fields, but nothing ever wrote
them, so every request logged "no cache" regardless of what the upstream reported
-- production included, where the provider demonstrably does cache. These tests
pin the two states that must stay distinguishable:

  ABSENT  the backend did not report cache at all -> unobservable, cost at full
          input rate
  0       a measured miss

Collapsing the first into the second is exactly the bug this guards.
"""

import json
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))

from fi_gateway import _cache_evidence, _cache_ratio, _provider_usage


def json_body(usage):
    return json.dumps({"id": "chatcmpl-x", "usage": usage}).encode()


def sse_event(usage):
    return b"data: " + json.dumps({"usage": usage}).encode() + b"\n\n"


class TestCacheEvidence(unittest.TestCase):
    def test_absent_fields_return_none_not_zero(self):
        """ABSENT is not a miss: returning 0 would invent a measurement."""
        self.assertEqual(_cache_evidence({"prompt_tokens": 100}), (None, ""))
        self.assertEqual(_cache_evidence({}), (None, ""))

    def test_reported_zero_is_returned_as_zero(self):
        self.assertEqual(_cache_evidence({"cached_tokens": 0}), (0, ""))

    def test_reported_value_is_returned(self):
        self.assertEqual(_cache_evidence({"cached_tokens": 768}), (768, ""))

    def test_deepseek_native_counter(self):
        """DeepSeek's own counter, which the previous parser did not know."""
        self.assertEqual(
            _cache_evidence({"prompt_cache_hit_tokens": 4096, "prompt_cache_miss_tokens": 512}),
            (4096, ""),
        )

    def test_responses_api_nested_input_details(self):
        self.assertEqual(
            _cache_evidence({"input_tokens_details": {"cached_tokens": 321}}), (321, "")
        )

    def test_every_supported_field_name(self):
        for field, value in (
            ("cached_tokens", 1),
            ("cache_read_tokens", 2),
            ("cache_read_input_tokens", 3),
            ("prompt_cache_hit_tokens", 4),
        ):
            self.assertEqual(_cache_evidence({field: value}), (value, ""), field)

    def test_disagreeing_authoritative_fields_are_flagged(self):
        """Two authoritative counters that disagree are not trustworthy evidence."""
        cached, anomaly = _cache_evidence({"cached_tokens": 768, "cache_read_tokens": 512})
        self.assertEqual(cached, 768)
        self.assertEqual(anomaly, "cache_fields_disagree")

    def test_redundant_equal_fields_are_not_an_anomaly(self):
        self.assertEqual(
            _cache_evidence({"cached_tokens": 768, "cache_read_tokens": 768}), (768, "")
        )

    def test_non_numeric_and_negative_values_are_ignored(self):
        self.assertEqual(_cache_evidence({"cached_tokens": "768"}), (None, ""))
        self.assertEqual(_cache_evidence({"cached_tokens": None}), (None, ""))
        self.assertEqual(_cache_evidence({"cached_tokens": -1}), (None, ""))
        self.assertEqual(_cache_evidence({"cached_tokens": True}), (None, ""))
        self.assertEqual(_cache_evidence({"prompt_tokens_details": "nope"}), (None, ""))


class TestCacheRatio(unittest.TestCase):
    def test_unreported_is_minus_one(self):
        self.assertEqual(_cache_ratio(None, 1000), -1.0)
        self.assertEqual(_cache_ratio(-1, 1000), -1.0)

    def test_measured_miss_is_zero(self):
        self.assertEqual(_cache_ratio(0, 1000), 0.0)

    def test_fraction_of_input(self):
        self.assertAlmostEqual(_cache_ratio(768, 1000), 0.768)

    def test_more_cached_than_total_is_unavailable_not_a_perfect_hit(self):
        """Clamping to 1.0 would fabricate a 100% hit from a broken counter."""
        self.assertEqual(_cache_ratio(1200, 1000), -1.0)

    def test_no_total_is_unavailable(self):
        self.assertEqual(_cache_ratio(768, 0), -1.0)


class TestProviderUsageCacheExtraction(unittest.TestCase):
    def test_json_body_with_cache_block(self):
        usage = _provider_usage(json_body({"prompt_tokens": 1000, "cached_tokens": 768}), False)
        self.assertEqual(usage["cached_input_tokens"], 768)
        self.assertEqual(usage["actual_input_tokens"], 1000)
        self.assertNotIn("cache_usage_anomaly", usage)

    def test_json_body_without_cache_block_omits_the_key(self):
        usage = _provider_usage(json_body({"prompt_tokens": 1000}), False)
        self.assertNotIn("cached_input_tokens", usage)
        # The log entry reads this with .get(..., -1); that -1 is what keeps the
        # two states distinct in the log instead of collapsing to one number.
        self.assertEqual(int(usage.get("cached_input_tokens", -1)), -1)

    def test_sse_terminal_event_with_cache_block(self):
        usage = _provider_usage(sse_event({"input_tokens": 900, "cached_tokens": 512}), True)
        self.assertEqual(usage["cached_input_tokens"], 512)
        self.assertEqual(usage["actual_input_tokens"], 900)

    def test_sse_event_without_cache_block_omits_the_key(self):
        usage = _provider_usage(sse_event({"input_tokens": 900}), True)
        self.assertNotIn("cached_input_tokens", usage)

    def test_deepseek_native_counter_is_captured(self):
        usage = _provider_usage(
            json_body({"prompt_tokens": 5000, "prompt_cache_hit_tokens": 4096}), False
        )
        self.assertEqual(usage["cached_input_tokens"], 4096)

    def test_disagreeing_fields_reach_the_metrics(self):
        usage = _provider_usage(
            json_body({"prompt_tokens": 1000, "cached_tokens": 768, "cache_read_tokens": 512}),
            False,
        )
        self.assertEqual(usage["cached_input_tokens"], 768)
        self.assertEqual(usage["cache_usage_anomaly"], "cache_fields_disagree")


FIELD_SHAPES = [
    {"cached_tokens": 768},
    {"cache_read_tokens": 768},
    {"cache_read_input_tokens": 768},
    {"prompt_cache_hit_tokens": 768},
    {"input_tokens_details": {"cached_tokens": 768}},
    {"prompt_tokens_details": {"cached_tokens": 768}},
]
MISSING_SHAPES = [{}, {"prompt_tokens": 1000}]
CONFLICTING_SHAPES = [{"cached_tokens": 768, "cache_read_tokens": 512}]
MALFORMED_SHAPES = [
    {"cached_tokens": "768"},
    {"cached_tokens": None},
    {"cached_tokens": -1},
    {"cached_tokens": True},
]


class TestFixturesThroughBothWireFormats(unittest.TestCase):
    """The same usage shape must yield the same evidence whether it arrives as a
    nonstreaming JSON body or as an SSE terminal event. A field the JSON path
    reads but the SSE path drops would silently under-report cache."""

    def evidence(self, usage, is_sse):
        payload = sse_event(usage) if is_sse else json_body(usage)
        return _provider_usage(payload, is_sse)

    def test_every_supported_shape_in_both_formats(self):
        for shape in FIELD_SHAPES:
            for is_sse in (False, True):
                usage = self.evidence(shape, is_sse)
                self.assertEqual(
                    usage.get("cached_input_tokens"), 768, f"{shape} sse={is_sse}"
                )

    def test_missing_fields_in_both_formats(self):
        for shape in MISSING_SHAPES:
            for is_sse in (False, True):
                usage = self.evidence(shape, is_sse)
                self.assertNotIn("cached_input_tokens", usage, f"{shape} sse={is_sse}")
                # The log entry reads this with .get(..., -1); that -1 is what
                # keeps unreported distinct from a measured miss.
                self.assertEqual(int(usage.get("cached_input_tokens", -1)), -1)

    def test_explicit_zero_in_both_formats(self):
        for is_sse in (False, True):
            usage = self.evidence({"cached_tokens": 0}, is_sse)
            self.assertEqual(usage.get("cached_input_tokens"), 0)

    def test_conflicting_values_in_both_formats(self):
        for is_sse in (False, True):
            usage = self.evidence(CONFLICTING_SHAPES[0], is_sse)
            self.assertEqual(usage.get("cache_usage_anomaly"), "cache_fields_disagree")

    def test_malformed_values_in_both_formats(self):
        for shape in MALFORMED_SHAPES:
            for is_sse in (False, True):
                usage = self.evidence(shape, is_sse)
                self.assertNotIn("cached_input_tokens", usage, f"{shape} sse={is_sse}")

    def test_valid_ratio_is_unchanged(self):
        """900/1000 must still report 0.9 -- the anomaly guard must not over-reach."""
        self.assertAlmostEqual(_cache_ratio(900, 1000), 0.9)

    def test_incompatible_ratio_is_an_anomaly_not_a_perfect_hit(self):
        self.assertEqual(_cache_ratio(1200, 1000), -1.0)


if __name__ == "__main__":
    unittest.main()
