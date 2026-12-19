"""A stream the gateway aborts at its own deadline must say so.

The end-to-end request deadline is enforced by a timer that, on expiry,
shuts the upstream socket down from another thread. ``shutdown(SHUT_RD)``
makes THIS process's own reads return a clean end of stream, so the relay
cannot tell a gateway-side deadline abort from a provider truncation --
unless the abort is recorded on the response and the classification
honours it.

Captured under load: the fixture's one-second deadline fired mid-stream,
the attempt classified ``stream ended without the provider terminal
marker`` against a provider that was still writing, and the lease was
released -- the whole AD load-flake class.
"""
from __future__ import annotations

import unittest

from gateway.providers.types import (
    ProviderErrorKind,
    ProviderRequest,
    ProviderResponse,
    ProviderTarget,
    StreamEvent,
    StreamEventKind,
)
from gateway.providers.response_stream import _finish_stream


class _EndsLikeARealStream:
    """A raw stream that delivers body bytes and then ends (no terminal)."""

    def __init__(self):
        self._chunks = [b'data: {"delta":{"text":"hi"}}\n\n'] * 3

    def read1(self, n=-1):
        if self._chunks:
            return self._chunks.pop(0)
        return b""


class _InterpreterAdapter:
    """Consumes the whole source, then yields the end-of-stream verdict."""

    name = "fixture"

    def interpret_stream(self, chunks):
        for _frame in chunks:
            pass
        yield StreamEvent(kind=StreamEventKind.TERMINAL, incomplete=True,
                          terminal_kind="", detail="no_terminal_event")


def _provider_request():
    return ProviderRequest(method="POST", url="http://127.0.0.1:1/v1",
                           headers={}, body=b"{}")


def _target():
    return ProviderTarget(base_url="http://127.0.0.1:1",
                          provider="freeinference", account="staging")


class DeadlineAbortClassificationTests(unittest.TestCase):
    def _run(self, response, *, deadline_aborted=False):
        if deadline_aborted:
            # What the deadline timer records, through the same escape
            # hatch it uses on the frozen response.
            object.__setattr__(response, "deadline_aborted", True)
        return _finish_stream(
            _InterpreterAdapter(), _target(), _provider_request(),
            response, execution=None,
            max_events=65536, max_bytes=64 * 1024 * 1024,
            adapter_terminal_detection=True,
        )

    def test_a_deadline_abort_is_not_reported_as_a_provider_truncation(self):
        result = self._run(ProviderResponse(
            status=200,
            headers={"content-type": "text/event-stream"},
            stream=_EndsLikeARealStream(),
        ), deadline_aborted=True)
        self.assertTrue(result.terminal_incomplete, result.error)
        self.assertIsNotNone(result.error)
        self.assertIn("the gateway aborted the stream at its end-to-end "
                      "request deadline", result.error.message,
                      result.error.message)
        # The abort is a GATEWAY-side termination, so the evidence must
        # still say the attempt is uncertain: the provider may have run.
        self.assertEqual(result.evidence.name, "UNKNOWN")

    def test_an_ended_stream_without_an_abort_still_names_the_truncation(self):
        result = self._run(ProviderResponse(
            status=200,
            headers={"content-type": "text/event-stream"},
            stream=_EndsLikeARealStream(),
        ))
        self.assertTrue(result.terminal_incomplete, result.error)
        self.assertIn("stream ended without the provider terminal marker",
                      result.error.message, result.error.message)


if __name__ == "__main__":
    unittest.main()
