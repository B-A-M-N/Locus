"""Regression tests for metadata-only SSE keepalive classification.

A stream made only of SSE comments and/or reserved metadata fields
(``event`` / ``id`` / ``retry``) carries no inference output, so its clean
EOF must never be reported as a completed inference (terminal_kind "done"
with incomplete=False). Per the SSE line grammar a line WITHOUT a colon is
still a field whose value is empty (the no-colon rule), so a bare reserved
field name is framing evidence just like the ``event:`` colon form.

These tests observe the terminal classification through
``PassthroughAdapter().interpret_stream`` (the real success/fabrication
path), not only through the private ``_is_heartbeat_only`` helper.
"""

import unittest

from gateway.providers.base import StreamEventKind
from gateway.providers.passthrough import (
    PassthroughAdapter,
    _is_heartbeat_only,
)


def _terminals(buffer: bytes):
    """The TERMINAL events PassthroughAdapter emits for one whole body."""
    events = list(PassthroughAdapter().interpret_stream(iter([buffer])))
    return [e for e in events if e.kind is StreamEventKind.TERMINAL]


class MetadataOnlyHeartbeatTests(unittest.TestCase):
    """Metadata-only streams are keepalive, never a completed inference."""

    #: Bare (no-colon) and colon metadata/comment keepalive bodies across
    #: all three SSE line endings. The no-colon forms are the regression.
    HEARTBEAT_BODIES = (
        b"event\n\n",
        b"id\n\n",
        b"retry\n\n",
        b"event\r\n\r\n",
        b"id\r\n\r\n",
        b"retry\r\n\r\n",
        b"event\r\r",
        b"event:\n\n",
        b"event: ping\n\n",
        b"event: start\nid: 1\n\n",
        b"id: 5\nretry: 100\n\n",
        b"event\nid\n\n",
        b":\n\n",
        b": heartbeat\n\n",
        b": heartbeat\r\n\r\n",
        b": c\nevent: x\n\n",
        # Case-insensitive reserved name matching.
        b"EVENT\n\n",
        b"Retry\n\n",
    )

    def test_metadata_only_is_heartbeat_only_and_incomplete(self):
        for body in self.HEARTBEAT_BODIES:
            with self.subTest(body=body):
                terminals = _terminals(body)
                self.assertEqual(len(terminals), 1, body)
                terminal = terminals[0]
                # A keepalive stream must never fabricate a success.
                self.assertNotEqual(terminal.terminal_kind, "done", body)
                self.assertTrue(terminal.incomplete, body)
                self.assertEqual(terminal.detail, "heartbeat_only", body)

    def test_helper_classifies_bare_metadata_fields_as_keepalive(self):
        for body in self.HEARTBEAT_BODIES:
            with self.subTest(body=body):
                self.assertTrue(_is_heartbeat_only(body), body)


class RawBodyCompletionTests(unittest.TestCase):
    """Bodies with no SSE framing still complete on a clean EOF."""

    RAW_BODIES = (
        b'{"a": 1}',
        b"plain bytes",
        b"\xff\xfe binary",
        b"not a field no matter how long it is",
    )

    def test_raw_bodies_complete_done_on_clean_eof(self):
        for body in self.RAW_BODIES:
            with self.subTest(body=body):
                terminals = _terminals(body)
                self.assertEqual(len(terminals), 1, body)
                terminal = terminals[0]
                self.assertEqual(terminal.terminal_kind, "done", body)
                self.assertFalse(terminal.incomplete, body)

    def test_helper_wont_classify_raw_bodies_as_keepalive(self):
        for body in self.RAW_BODIES + (b"\n\n",):
            with self.subTest(body=body):
                self.assertFalse(_is_heartbeat_only(body), body)


class DataFieldTests(unittest.TestCase):
    """A data field is payload: never keepalive, never a fabricated success."""

    def test_data_field_is_not_heartbeat_only(self):
        # ``data:`` and bare ``data`` both carry content.
        for body in (b"data: x\n\n", b"data\n\n", b"data\r\n\r\n", b"data\r\r"):
            with self.subTest(body=body):
                self.assertFalse(_is_heartbeat_only(body), body)

    def test_bare_data_field_is_a_success_only_with_done_marker(self):
        # A bare ``data`` field (no colon) is SSE payload framing. With no
        # terminal marker it must end incomplete -- not a completed success.
        for body in (b"data\n\n", b"data\r\n\r\n", b"data\r\r"):
            with self.subTest(body=body):
                terminals = _terminals(body)
                self.assertEqual(len(terminals), 1, body)
                terminal = terminals[0]
                self.assertNotEqual(terminal.detail, "heartbeat_only", body)
                self.assertNotEqual(terminal.terminal_kind, "done", body)
                self.assertTrue(terminal.incomplete, body)

    def test_data_frame_with_done_is_terminal_done(self):
        # A real ``data: [DONE]`` terminal must still end the stream as a
        # completed success, unchanged.
        for body in (
            b"data: x\n\n" + b"data: [DONE]\n\n",
            b"data\r\n\r\n" + b"data: [DONE]\r\n\r\n",
            b"data\r\r" + b"data: [DONE]\r\r",
            b"data\n\n" + b"data: [DONE]\n\n",  # bare data, then [DONE]
        ):
            with self.subTest(body=body):
                terminals = _terminals(body)
                self.assertEqual(len(terminals), 1, body)
                terminal = terminals[0]
                self.assertEqual(terminal.terminal_kind, "done", body)
                self.assertFalse(terminal.incomplete, body)

    def test_data_frame_without_done_is_incomplete(self):
        for body in (b"data: x\n\n", b"id: 1\ndata: x\n\n"):
            with self.subTest(body=body):
                terminals = _terminals(body)
                self.assertEqual(len(terminals), 1, body)
                terminal = terminals[0]
                self.assertNotEqual(terminal.detail, "heartbeat_only", body)
                self.assertTrue(terminal.incomplete, body)


class HeartbeatHelperTruthTableTests(unittest.TestCase):
    """The documented classification, including every reproduction input."""

    def test_reproduction_truth_table(self):
        cases = {
            b"event:\n\n": True,
            b"event\n\n": True,   # the defect: was False
            b"id\n\n": True,      # the defect: was False
            b"retry\n\n": True,   # the defect: was False
            b":\n\n": True,
            b"data: x\n\n": False,
            b"data\n\n": False,
            b'{"a": 1}': False,
            b"plain bytes": False,
        }
        for body, expected in cases.items():
            with self.subTest(body=body):
                self.assertIs(_is_heartbeat_only(body), expected, body)


if __name__ == "__main__":
    unittest.main()