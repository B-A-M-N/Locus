"""JSONL round-trip: nonsecret token telemetry stays visible while secrets die.

P1-7 acceptance: ``estimated_tokens_basis``,
``actual_token_estimate_basis`` and ``token_estimator_calibration_samples``
(plus sibling counters/metrics) are estimator metadata, not credential
material. They must survive ``sanitize_log_record`` + ``json.dumps``
as valid single-line JSON, while secret-named fields, prompt content,
and registered secret values are still destroyed.
"""

from __future__ import annotations

import json
import unittest

from gateway.observability.redaction import (
    register_secret,
    sanitize_log_record,
)


class TelemetrySurvivesRedactionTests(unittest.TestCase):
    def test_token_telemetry_visible_secret_material_gone_jsonl(self):
        secret = "sk-ant-testsecret-0123456789abcdef"
        register_secret(secret)
        record = {
            "request_id": "r1",
            "estimated_tokens_basis": "serialized_json_bytes_conservative_estimate",
            "actual_token_estimate_basis": "reported_usage",
            "token_estimator_calibration_samples": 42,
            "seconds_per_output_token": 0.012,
            "output_token_reservations_total": 7,
            "estimated_input_tokens_total": 9000,
            "precommit_timer_token": 3,
            "input_tokens": 1200,
            "output_tokens": 300,
            "api_key": secret,
            "prompt_text": "super secret user prompt",
            "note": "saw value %s in transit" % secret,
        }
        clean = sanitize_log_record(record)
        line = json.dumps(clean)
        self.assertNotIn("\n", line)
        back = json.loads(line)
        # Telemetry metadata intact with exact values.
        self.assertEqual(
            back["estimated_tokens_basis"],
            "serialized_json_bytes_conservative_estimate")
        self.assertEqual(back["actual_token_estimate_basis"], "reported_usage")
        self.assertEqual(back["token_estimator_calibration_samples"], 42)
        self.assertEqual(back["seconds_per_output_token"], 0.012)
        self.assertEqual(back["output_token_reservations_total"], 7)
        self.assertEqual(back["estimated_input_tokens_total"], 9000)
        self.assertEqual(back["precommit_timer_token"], 3)
        self.assertEqual(back["input_tokens"], 1200)
        # Secrets destroyed: named field redacted, prompt dropped,
        # registered value scrubbed even inside free text.
        self.assertEqual(back["api_key"], "[redacted]")
        self.assertNotIn("prompt_text", back)
        self.assertNotIn(secret, line)


if __name__ == "__main__":
    unittest.main()
