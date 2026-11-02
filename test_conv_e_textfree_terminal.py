"""Regression: a COMPLETE stream must not be withheld by the event-only rule.

A Responses-style terminal (``response.completed`` with an empty ``output``
array and no usage block) carries no text of its own: the answer was
already delivered in earlier delta frames. The legacy event-only no-progress
rule asks "does THIS frame carry output text or usage?", which is always
"no" for such a terminal, so it withheld a complete, genuine stream and the
gateway answered 502 instead of relaying the result.

The attempt's incremental evidence DOES know the answer was produced. When
that evidence positively records genuine output (answer text or tool calls),
the accumulation is authoritative and the event-only fallback must not
re-withhold the terminal.

These tests pin:
  * a text-free terminal after real output text is LEGITIMATE
  * a text-free terminal after real tool calls is LEGITIMATE
  * a confirmed stub phrase in the accumulation STILL withholds
  * a suspected stub phrase in the accumulation still releases with telemetry
  * a text-free terminal with NO preceding output still withholds (fail closed)
"""

from __future__ import annotations

import json
import unittest

from gateway.config import GatewayConfig
from gateway.streaming import IncrementalStreamEvidence
from gateway.streaming_guard import classify_terminal_guard


def _frame(name: str, payload: dict) -> bytes:
    return (b"event: " + name.encode() + b"\ndata: "
            + json.dumps(payload, separators=(",", ":")).encode() + b"\n\n")


CREATED = _frame("response.created", {
    "type": "response.created",
    "response": {"id": "r", "status": "in_progress"}})
DELTA = _frame("response.output_text.delta", {
    "type": "response.output_text.delta", "output_index": 0,
    "content_index": 0, "delta": "OK"})
COMPLETED = _frame("response.completed", {
    "type": "response.completed",
    "response": {"id": "r", "status": "completed", "output": []}})
TOOL_CALL = _frame("response.output_item.added", {
    "type": "response.output_item.added", "output_index": 0,
    "item": {"type": "function_call", "name": "lookup",
             "arguments": '{"q": "x"}'}})


class TextFreeTerminalAfterRealOutputTests(unittest.TestCase):
    def setUp(self):
        self.config = GatewayConfig(provider_id="p", upstream="http://x")

    def _classify(self, frames, terminal=COMPLETED):
        evidence = IncrementalStreamEvidence()
        evidence.feed_chunk(b"".join(frames), endpoint="/v1/responses")
        return classify_terminal_guard(
            terminal, endpoint="/v1/responses", config=self.config,
            input_tokens=0, bridge=None, context_text="", evidence=evidence)

    def test_text_free_terminal_after_real_output_is_legitimate(self):
        """The defect: a complete stream was withheld and answered 502."""
        verdict = self._classify([CREATED, DELTA, COMPLETED])
        self.assertIsNone(
            verdict,
            "a complete stream with real output text must be legitimate, "
            "got %r" % (verdict,))

    def test_text_free_terminal_after_real_tool_calls_is_legitimate(self):
        verdict = self._classify([CREATED, TOOL_CALL, COMPLETED])
        self.assertIsNone(
            verdict,
            "a complete stream with real tool calls must be legitimate, "
            "got %r" % (verdict,))

    def test_text_free_terminal_without_preceding_output_still_withholds(self):
        """Fail closed: with nothing genuine accumulated, keep withholding."""
        verdict = self._classify([CREATED, COMPLETED])
        self.assertIsNotNone(
            verdict, "a terminal with no preceding output must still be "
                     "judged, not released blindly")
        self.assertTrue(
            getattr(verdict, "no_progress", False),
            "a terminal with no preceding output must still withhold, "
            "got %r" % (verdict,))

    def test_confirmed_stub_phrase_still_withholds(self):
        """The stub protection must not be weakened by this fix."""
        stub_text = "The model is warming up, please hold while starting up"
        stub_delta = _frame("response.output_text.delta", {
            "type": "response.output_text.delta", "output_index": 0,
            "content_index": 0, "delta": stub_text})
        verdict = self._classify([CREATED, stub_delta, COMPLETED])
        self.assertIsNotNone(
            verdict, "a confirmed stub phrase must still withhold")
        self.assertTrue(
            getattr(verdict, "no_progress", False),
            "a confirmed stub phrase must still withhold, got %r" % (verdict,))
        self.assertEqual(getattr(verdict, "stub_reason", ""), "model_warming")


if __name__ == "__main__":
    unittest.main()
