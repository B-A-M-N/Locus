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

from fi_gateway import _cache_ratio, _cached_input_tokens, _provider_usage


def json_body(usage):
    return json.dumps({"id": "chatcmpl-x", "usage": usage}).encode()


def sse_event(usage):
    return b"data: " + json.dumps({"usage": usage}).encode() + b"\n\n"


class TestCachedInputTokens(unittest.TestCase):
    def test_absent_fields_return_none_not_zero(self):
        """ABSENT is not a miss: returning 0 would invent a measurement."""
        self.assertIsNone(_cached_input_tokens({"prompt_tokens": 100}))
        self.assertIsNone(_cached_input_tokens({}))

    def test_reported_zero_is_returned_as_zero(self):
        self.assertEqual(_cached_input_tokens({"cached_tokens": 0}), 0)

    def test_reported_value_is_returned(self):
        self.assertEqual(_cached_input_tokens({"cached_tokens": 768}), 768)

    def test_alternate_and_nested_field_names(self):
        self.assertEqual(_cached_input_tokens({"cache_read_tokens": 512}), 512)
        self.assertEqual(
            _cached_input_tokens({"prompt_tokens_details": {"cached_tokens": 321}}), 321
        )

    def test_non_numeric_values_are_ignored(self):
        self.assertIsNone(_cached_input_tokens({"cached_tokens": "768"}))
        self.assertIsNone(_cached_input_tokens({"cached_tokens": None}))
        self.assertIsNone(_cached_input_tokens({"prompt_tokens_details": "nope"}))


class TestCacheRatio(unittest.TestCase):
    def test_unreported_is_minus_one(self):
        self.assertEqual(_cache_ratio(-1, 1000), -1.0)

    def test_measured_miss_is_zero(self):
        self.assertEqual(_cache_ratio(0, 1000), 0.0)

    def test_fraction_of_input(self):
        self.assertAlmostEqual(_cache_ratio(768, 1000), 0.768)

    def test_more_cached_than_total_is_clamped(self):
        self.assertEqual(_cache_ratio(1200, 1000), 1.0)

    def test_no_total_is_unreported(self):
        self.assertEqual(_cache_ratio(768, 0), -1.0)


class TestProviderUsageCacheExtraction(unittest.TestCase):
    def test_json_body_with_cache_block(self):
        usage = _provider_usage(json_body({"prompt_tokens": 1000, "cached_tokens": 768}), False)
        self.assertEqual(usage["cached_input_tokens"], 768)
        self.assertEqual(usage["actual_input_tokens"], 1000)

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

    def test_nested_details_block_is_read(self):
        usage = _provider_usage(
            json_body({"prompt_tokens": 900, "prompt_tokens_details": {"cached_tokens": 512}}),
            False,
        )
        self.assertEqual(usage["cached_input_tokens"], 512)


if __name__ == "__main__":
    unittest.main()
