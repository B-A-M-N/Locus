"""F03 regression gate: the typed attempt-state adapter contract.

HTTPAttemptSession's state was a ~55-key dict; it is now four typed
sections (AttemptTiming / StreamParseState / PrecommitState /
WireCommitState) behind an adapter that must behave EXACTLY like the
old dict at every access site: ``state[k]``, ``state.get(k, default)``,
``state[k] = v``, and membership. These tests pin that contract directly
instead of relying on the live request suites to exercise it
transitively:

1. every key of the ORIGINAL dict literal is declared in a typed
   section with an IDENTICAL default value;
2. formerly dynamic keys retain lazy membership when moved into typed
   sections, and genuinely unknown keys are rejected;
3. mutation through the adapter is visible through the typed sections
   (one state, no shadow copies);
4. section values are not coerced (a dict adapter, not a validator).
"""
import threading
import unittest

from gateway.runtime.http_attempt_state import (
    AttemptTiming, HTTPAttemptState, PrecommitState, StreamParseState,
    WireCommitState,
)


def _original_defaults():
    """The pre-F03 dict literal, frozen inline (snapshot-safe).

    This was previously rebuilt from the parent commit with ``git show``,
    which made the file unusable in the frozen source snapshot the
    candidate and endurance profiles run in: a snapshot has no Git
    repository, so the test failed there and failed the release gate.
    The literal below is the SAME content, pinned in place: the contract
    under test is that the typed sections keep every key and default this
    list names.
    """
    return {
        "headers_sent": False,
        "headers_status": 0,
        "headers": {},
        "bytes_relayed": 0,
        "upstream_bytes": 0,
        # Per-attempt upstream consumption resets at each attempt's
        # headers; buffered delivery fills it when no chunk hook fired.
        "attempt_upstream_bytes": 0,
        "attempt_started_monotonic": 0.0,
        "proxy_entry_to_first_attempt_start_ms": None,
        "attempt_service_seconds": 0.0,
        "header_latency_ms": 0.0,
        "first_event_latency_ms": 0.0,
        "first_upstream_byte_latency_ms": 0.0,
        "first_reasoning_latency_ms": None,
        "first_answer_or_tool_latency_ms": None,
        "first_downstream_commit_latency_ms": None,
        "precommit_hold_ms": None,
        "first_upstream_byte_monotonic": None,
        "first_upstream_chunk_monotonic": None,
        "last_stream_chunk_monotonic": None,
        "max_upstream_chunk_gap_ms": None,
        "gateway_parse_cpu_ms": 0.0,
        "downstream_write_block_ms": 0.0,
        "downstream_write_count": 0,
        "downstream_write_attempt_bytes": 0,
        "downstream_first_write_monotonic": None,
        "downstream_last_write_monotonic": None,
        "retry_delay_ms": 0.0,
        "stream_chunk_count": 0,
        "stream_view_id": "",
        "attempt_no": 0,
        "retry_after": None,
        # Bound the precommit inspection window. Bytes remain held until
        # terminal/progress evidence releases them or the window fills.
        "upstream_is_sse": False,
        "precommit_held": bytearray(),
        "precommit_released": False,
        "precommit_window": 4096,
        "precommit_max_uncommitted_seconds": 9.0,
        "withheld_guard_verdict": None,
        # Fresh per physical attempt; the coordinator owns fuse history.
        "precommit_evidence": None,
        "precommit_scanned_frames": None,
        "precommit_scan_terminal": None,
        "precommit_scan_progress": False,
        # One-shot stall watchdog and gate transition state.
        "gate_lock": threading.Lock(),
        "precommit_timer": None,
        "precommit_timer_token": 0,
        "precommit_timer_pending": False,
        "precommit_disarmed": False,
        # Explicit wire commitment state; legacy keys remain synced shadows.
        "header_committed": False,
        "bytes_committed": 0,
        "write_failed": False,
        "downstream_disconnected": False,
        "upstream_wait_poll_mode": "unknown",
        "upstream_wait_poll_count": 0,
        "downstream_disconnect_detected_by_wait_poll": False,
        "downstream_disconnect_detected_monotonic": None,
        "downstream_disconnect_probe_failed": False,
    }


class AdapterContractTests(unittest.TestCase):
    def test_every_original_key_is_typed_with_identical_default(self):
        original = _original_defaults()
        state = HTTPAttemptState(
            window_bytes=4096, max_uncommitted_seconds=9.0)
        missing = [k for k in original if k not in state]
        self.assertEqual(missing, [],
                         "keys dropped from the typed sections")
        for key, value in original.items():
            if key == "gate_lock":
                # A fresh lock per instance by design; type is the contract.
                self.assertIsInstance(state[key], type(value))
                continue
            self.assertEqual(repr(state[key]), repr(value),
                             "default drift for %r" % key)

    def test_typed_sections_own_the_declared_keys(self):
        state = HTTPAttemptState(
            window_bytes=4096, max_uncommitted_seconds=9.0)
        self.assertIsInstance(state.timing, AttemptTiming)
        self.assertIsInstance(state.stream, StreamParseState)
        self.assertIsInstance(state.precommit, PrecommitState)
        self.assertIsInstance(state.wire, WireCommitState)
        # Representative routing: each section owns its keys.
        self.assertEqual(state["precommit_window"], 4096)
        self.assertEqual(state["precommit_max_uncommitted_seconds"], 9.0)
        self.assertEqual(state["upstream_wait_poll_mode"], "unknown")
        self.assertEqual(state["stream_view_id"], "")
        self.assertEqual(state["first_upstream_byte_monotonic"], None)

    def test_precommit_gate_identity_is_owned_by_precommit_state(self):
        state = HTTPAttemptState()
        gate = object()
        self.assertNotIn("precommit_gate", state)
        self.assertNotIn("precommit_generation", state)
        self.assertNotIn("precommit_error", state)
        self.assertNotIn("precommit_stall_reason", state)
        self.assertIsNone(state.get("precommit_gate"))
        self.assertEqual(state.get("precommit_generation", 0), 0)
        self.assertEqual(state.get("precommit_error", ""), "")
        self.assertEqual(state.get("precommit_stall_reason", ""), "")
        with self.assertRaises(KeyError):
            state["precommit_gate"]

        state["precommit_generation"] = 7
        state["precommit_gate"] = gate
        state["precommit_error"] = "guard_unavailable"
        state["precommit_stall_reason"] = "downstream_blocked"

        self.assertIs(state._owner("precommit_gate"), state.precommit)
        self.assertIs(state._owner("precommit_generation"), state.precommit)
        self.assertIs(state._owner("precommit_error"), state.precommit)
        self.assertIs(state._owner("precommit_stall_reason"), state.precommit)
        self.assertIs(state.precommit.precommit_gate, gate)
        self.assertEqual(state.precommit.precommit_generation, 7)
        self.assertEqual(state.precommit.precommit_error, "guard_unavailable")
        self.assertEqual(
            state.precommit.precommit_stall_reason, "downstream_blocked")
        self.assertIn("precommit_gate", state)
        self.assertIn("precommit_generation", state)

    def test_sse_wire_framing_state_is_wire_owned_and_lazy(self):
        state = HTTPAttemptState()
        self.assertNotIn("sse_wire_pending", state)
        self.assertNotIn("sse_wire_scan_from", state)
        self.assertIsNone(state.get("sse_wire_pending"))
        self.assertEqual(state.get("sse_wire_scan_from", 0), 0)

        pending = bytearray(b"partial")
        state["sse_wire_pending"] = pending
        state["sse_wire_scan_from"] = 3
        state["sse_wire_frame_cap_bytes"] = 4096
        state["sse_wire_frame_too_large"] = "wire_frame_too_large"

        self.assertIs(state._owner("sse_wire_pending"), state.wire)
        self.assertIs(state._owner("sse_wire_scan_from"), state.wire)
        self.assertIs(state._owner("sse_wire_frame_cap_bytes"), state.wire)
        self.assertIs(state._owner("sse_wire_frame_too_large"), state.wire)
        self.assertIs(state.wire.sse_wire_pending, pending)
        self.assertEqual(state.wire.sse_wire_scan_from, 3)
        self.assertEqual(state.wire.sse_wire_frame_cap_bytes, 4096)
        self.assertEqual(
            state.wire.sse_wire_frame_too_large, "wire_frame_too_large")

    def test_precommit_flush_failure_is_owned_and_lazy(self):
        state = HTTPAttemptState()
        self.assertNotIn("precommit_flush_failed", state)
        self.assertFalse(state.get("precommit_flush_failed", False))

        state["precommit_flush_failed"] = True

        self.assertIs(
            state._owner("precommit_flush_failed"), state.precommit)
        self.assertTrue(state.precommit.precommit_flush_failed)
        self.assertIn("precommit_flush_failed", state)

    def test_deadline_and_raw_stream_flags_are_typed_and_lazy(self):
        state = HTTPAttemptState()
        self.assertNotIn("request_deadline_exceeded", state)
        self.assertNotIn("streamed_raw", state)
        self.assertIs(state._owner("request_deadline_exceeded"), state.timing)
        self.assertIs(state._owner("streamed_raw"), state.wire)
        self.assertFalse(state.get("request_deadline_exceeded", False))
        self.assertFalse(state.get("streamed_raw", False))

        state["request_deadline_exceeded"] = True
        state["streamed_raw"] = True
        self.assertTrue(state.timing.request_deadline_exceeded)
        self.assertTrue(state.wire.streamed_raw)
        self.assertIn("request_deadline_exceeded", state)
        self.assertIn("streamed_raw", state)

    def test_tool_name_stream_translator_is_stream_owned_and_lazy(self):
        state = HTTPAttemptState()
        self.assertNotIn("_tool_name_stream_translator", state)
        self.assertIsNone(state.get("_tool_name_stream_translator"))

        translator = object()
        state["_tool_name_stream_translator"] = translator

        self.assertIs(
            state._owner("_tool_name_stream_translator"), state.stream)
        self.assertIs(state.stream._tool_name_stream_translator, translator)
        self.assertIs(state["_tool_name_stream_translator"], translator)
        self.assertIn("_tool_name_stream_translator", state)
    def test_unknown_keys_are_rejected(self):
        state = HTTPAttemptState()
        # Declared lazy fields retain normal get/membership behavior.
        self.assertNotIn("sse_wire_pending", state)
        state["sse_wire_pending"] = bytearray(b"x")
        state["sse_wire_scan_from"] = 0
        state["precommit_error"] = ""
        state["request_deadline_exceeded"] = True
        self.assertEqual(bytes(state["sse_wire_pending"]), b"x")
        self.assertEqual(state["sse_wire_scan_from"], 0)
        self.assertIn("precommit_error", state)
        # Unknown keys cannot silently create a fifth state owner.
        self.assertIs(state.get("no_such_key"), None)
        self.assertEqual(state.get("no_such_key", 7), 7)
        self.assertNotIn("no_such_key", state)
        with self.assertRaises(KeyError):
            state["no_such_key"]
        with self.assertRaises(KeyError):
            state["extension_probe"] = "extra"

    def test_owner_lookup_uses_precomputed_field_map(self):
        state = HTTPAttemptState()
        self.assertEqual(state._owner("attempt_no"), state.timing)
        self.assertEqual(state._owner("stream_chunk_count"), state.stream)
        self.assertEqual(state._owner("precommit_flush_failed"), state.precommit)
        self.assertEqual(state._owner("streamed_raw"), state.wire)

    def test_mutation_is_visible_through_the_typed_sections(self):
        state = HTTPAttemptState()
        state["first_upstream_byte_monotonic"] = 123.5
        state["precommit_held"] = bytearray(b"abc")
        state["headers_sent"] = True
        self.assertEqual(state.timing.first_upstream_byte_monotonic, 123.5)
        self.assertEqual(bytes(state.precommit.precommit_held), b"abc")
        self.assertTrue(state.wire.headers_sent)
        # And the reverse direction.
        state.timing.attempt_no = 3
        self.assertEqual(state["attempt_no"], 3)

    def test_downstream_header_commit_is_one_typed_transition(self):
        state = HTTPAttemptState()
        state.timing.attempt_started_monotonic = 10.0
        state.timing.first_upstream_byte_monotonic = 10.25

        state.record_downstream_header_commit(
            10.5, stream_view_id="request-s2")

        self.assertTrue(state.wire.headers_sent)
        self.assertTrue(state.wire.header_committed)
        self.assertEqual(state.wire.first_downstream_commit_latency_ms, 500.0)
        self.assertEqual(state.precommit.precommit_hold_ms, 250.0)
        self.assertEqual(state.stream.stream_view_id, "request-s2")

    def test_values_are_never_coerced(self):
        state = HTTPAttemptState()
        state["attempt_no"] = "3"          # a dict does not validate
        self.assertEqual(state["attempt_no"], "3")
        state["bytes_relayed"] = ["not", "an", "int"]
        self.assertEqual(state["bytes_relayed"], ["not", "an", "int"])


class RetryPolicyBindingTests(unittest.TestCase):
    def test_retry_wait_passes_the_session_pinned_config(self):
        from types import SimpleNamespace

        from gateway.runtime.http_attempt_session import HTTPAttemptSession

        calls = []
        handler = SimpleNamespace(
            _retry_delay=lambda *args, **kwargs: (
                calls.append((args, kwargs)) or 0.25))
        session = object.__new__(HTTPAttemptSession)
        session.handler = handler
        session.config = object()
        session.state = {"retry_after": "2"}

        self.assertEqual(session.retry_wait(2, None), 0.25)
        self.assertEqual(calls, [
            ((1, "2"), {"config": session.config}),
        ])


if __name__ == "__main__":
    unittest.main()
