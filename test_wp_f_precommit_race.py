"""WP-F: Precommit gate timing and RST handling under held-open upstreams.

Tests the precommit gate's behavior when:
- Upstream sends a complete terminal SSE event then holds the connection
- Client RSTs after seeing the terminal
- System is under CPU/timing pressure

These tests establish whether intermittent 502s are product defects or
test harness artifacts.
"""
import http.client
import json
import os
import socket
import struct
import threading
import time
import unittest
import unittest.mock as mock

# Test fixtures from the shared streaming test module.
#
# The parent test class is deliberately NOT bound at module scope. pytest
# collects every ``unittest.TestCase`` subclass reachable in a test module's
# namespace REGARDLESS of its name, so importing ``LiveStreamingTests``
# directly (even aliased with a leading underscore) makes this module collect
# the parent's ~27 tests as if they were ours -- running them twice across the
# suite and reporting their failures against this package. The class is
# reached through the module object instead, so no collection-visible name
# ever points at it.
import sys
sys.path.insert(0, os.path.dirname(__file__))
import test_gateway_runtime_streaming as _streaming

running_upstream = _streaming.running_upstream
CLIENT_SECRET = _streaming.CLIENT_SECRET


class PrecommitRaceTests(unittest.TestCase):
    """Precommit gate behavior under held-open upstream and downstream RST."""
    
    def setUp(self):
        self.parent = _streaming.LiveStreamingTests()
        self.parent.setUp()
    
    def tearDown(self):
        if hasattr(self, 'parent'):
            self.parent.tearDown()
    
    def test_terminal_immediate_then_hold_commits_200(self):
        """Upstream terminal sent immediately, then held open: headers commit 200.
        
        This is the EXPECTED behavior: when a legitimate terminal event
        arrives, the precommit gate should commit headers immediately,
        even if the upstream then holds the connection open.
        
        Failure mode: If this produces 502, there's a genuine defect.
        """
        release_upstream = threading.Event()
        
        def completed_then_hold(_hit, handler):
            events = [
                ("response.created", {"type": "response.created",
                                      "response": {"id": "r", "status": "in_progress"}}),
                ("response.output_text.delta", {
                    "type": "response.output_text.delta", "output_index": 0,
                    "content_index": 0, "delta": "OK"}),
                ("response.completed", {"type": "response.completed",
                                        "response": {"id": "r", "status": "completed",
                                                     "output": []}}),
            ]
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.end_headers()
            for name, event in events:
                handler.wfile.write(
                    b"event: " + name.encode() + b"\n"
                    b"data: " + json.dumps(event, separators=(",", ":")).encode()
                    + b"\n\n")
            handler.wfile.flush()
            # Hold connection open for 2s after sending terminal
            release_upstream.wait(timeout=2.0)
            return None
        
        with mock.patch.dict(os.environ, {"FI_GW_ALLOW_LOOPBACK_HTTP": "1"}):
            with running_upstream(completed_then_hold) as upstream:
                from gateway.providers.freeinference import FreeInferenceAdapter
                gateway = self.parent._start(
                    upstream, adapter=FreeInferenceAdapter(),
                    adapter_terminal_detection=True)
                
                conn = http.client.HTTPConnection("127.0.0.1", gateway.port, timeout=5)
                body = json.dumps({
                    "model": "MiniMax-M3.1-Flash", "input": "Reply OK.",
                    "stream": True,
                }).encode()
                
                conn.request("POST", "/v1/responses", body=body, headers={
                    "Content-Type": "application/json",
                    "Accept": "text/event-stream",
                    "X-FI-Gateway-Credential": CLIENT_SECRET,
                    "X-Request-ID": "wp-f-terminal-immediate",
                })
                
                response = conn.getresponse()
                # CRITICAL ASSERTION: Must be 200, never 502
                self.assertEqual(response.status, 200,
                                "Terminal sent immediately must commit 200, not 502")
                
                # Read the terminal event
                received = b""
                deadline = time.monotonic() + 3
                while b"event: response.completed" not in received:
                    if time.monotonic() >= deadline:
                        self.fail("Terminal SSE event not delivered")
                    chunk = response.read1(4096)
                    if not chunk:
                        break
                    received += chunk
                
                self.assertIn(b"event: response.completed", received)
                conn.close()
                release_upstream.set()
                gateway.stop()


    def test_rst_before_precommit_completes_does_not_report_success(self):
        """Downstream RST arriving before precommit commits: fail closed, not success.
        
        If the client disconnects (RST) BEFORE the precommit gate commits
        headers, the gateway must NOT report this as a successful delivery.
        It should be recorded as client_disconnected, and admission/credential
        lease must be released exactly once.
        
        This test deliberately sends NO terminal event so the gate holds,
        then RSTs before the hold expires.
        """
        client_sent_rst = threading.Event()
        
        def no_terminal_hold(_hit, handler):
            # Send only partial events, no terminal
            events = [
                ("response.created", {"type": "response.created",
                                      "response": {"id": "r", "status": "in_progress"}}),
            ]
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.end_headers()
            for name, event in events:
                handler.wfile.write(
                    b"event: " + name.encode() + b"\n"
                    b"data: " + json.dumps(event, separators=(",", ":")).encode()
                    + b"\n\n")
            handler.wfile.flush()
            # Wait for client RST
            client_sent_rst.wait(timeout=5.0)
            return None
        
        with mock.patch.dict(os.environ, {"FI_GW_ALLOW_LOOPBACK_HTTP": "1"}):
            with running_upstream(no_terminal_hold) as upstream:
                from gateway.providers.freeinference import FreeInferenceAdapter
                gateway = self.parent._start(
                    upstream, adapter=FreeInferenceAdapter(),
                    adapter_terminal_detection=True)
                
                conn = http.client.HTTPConnection("127.0.0.1", gateway.port, timeout=5)
                body = json.dumps({
                    "model": "MiniMax-M3.1-Flash", "input": "Send incomplete.",
                    "stream": True,
                }).encode()
                
                conn.request("POST", "/v1/responses", body=body, headers={
                    "Content-Type": "application/json",
                    "Accept": "text/event-stream",
                    "X-FI-Gateway-Credential": CLIENT_SECRET,
                    "X-Request-ID": "wp-f-rst-before-commit",
                })
                
                # Give the upstream a moment to send its incomplete data
                time.sleep(0.1)
                
                # RST immediately - before precommit can commit
                sock = conn.sock
                if sock:
                    sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER,
                                   struct.pack("ii", 1, 0))
                    sock.close()
                client_sent_rst.set()
                conn.close()
                
                # Check the gateway's recorded outcome
                time.sleep(0.3)
                entries = [x for x in gateway.log_entries()
                           if x.get("incoming_request_id") == "wp-f-rst-before-commit"]
                
                self.assertEqual(len(entries), 1, "Exactly one request record")
                row = entries[0]
                # Must NOT be reported as success
                outcome = row.get("final_gateway_outcome")
                self.assertNotEqual(outcome, "success",
                                   "RST before commit must not be success")
                # Valid outcomes: uncertain, incomplete, or client_disconnected
                self.assertIn(outcome,
                             {"client_disconnected", "upstream_response_incomplete",
                              "uncertain_outcome"},
                             f"RST before commit outcome: {outcome}")
                
                gateway.stop()
    
    def test_terminal_then_rst_during_read_records_terminal_evidence(self):
        """Terminal delivered, then RST during read: evidence shows terminal seen.
        
        This mirrors the original failing test scenario:
        - Upstream sends complete terminal
        - Client reads until it sees the terminal
        - Client sends RST
        
        The gateway must record that the terminal was observed, and the
        final outcome should reflect this (not falsely report as incomplete).
        """
        release_upstream = threading.Event()
        
        def completed_then_hold(_hit, handler):
            events = [
                ("response.created", {"type": "response.created",
                                      "response": {"id": "r", "status": "in_progress"}}),
                ("response.output_text.delta", {
                    "type": "response.output_text.delta", "output_index": 0,
                    "content_index": 0, "delta": "OK"}),
                ("response.completed", {"type": "response.completed",
                                        "response": {"id": "r", "status": "completed",
                                                     "output": []}}),
            ]
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.end_headers()
            for name, event in events:
                handler.wfile.write(
                    b"event: " + name.encode() + b"\n"
                    b"data: " + json.dumps(event, separators=(",", ":")).encode()
                    + b"\n\n")
            handler.wfile.flush()
            release_upstream.wait(timeout=3.0)
            return None
        
        with mock.patch.dict(os.environ, {"FI_GW_ALLOW_LOOPBACK_HTTP": "1"}):
            with running_upstream(completed_then_hold) as upstream:
                from gateway.providers.freeinference import FreeInferenceAdapter
                gateway = self.parent._start(
                    upstream, adapter=FreeInferenceAdapter(),
                    adapter_terminal_detection=True)
                
                conn = http.client.HTTPConnection("127.0.0.1", gateway.port, timeout=5)
                body = json.dumps({
                    "model": "MiniMax-M3.1-Flash", "input": "Reply OK.",
                    "stream": True,
                }).encode()
                
                conn.request("POST", "/v1/responses", body=body, headers={
                    "Content-Type": "application/json",
                    "Accept": "text/event-stream",
                    "X-FI-Gateway-Credential": CLIENT_SECRET,
                    "X-Request-ID": "wp-f-terminal-then-rst",
                })
                
                sock = conn.sock
                response = conn.getresponse()
                
                # Must get 200, never 502
                self.assertEqual(response.status, 200,
                                "Must commit 200 when terminal is present")
                
                # Read until terminal seen
                received = b""
                deadline = time.monotonic() + 5
                while b"event: response.completed" not in received:
                    if time.monotonic() >= deadline:
                        self.fail("Terminal not delivered")
                    chunk = response.read1(4096)
                    if not chunk:
                        break
                    received += chunk
                
                self.assertIn(b"event: response.completed", received)
                
                # Now RST
                if sock:
                    sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER,
                                   struct.pack("ii", 1, 0))
                    sock.close()
                conn.close()
                release_upstream.set()
                
                # Check evidence
                time.sleep(0.3)
                entries = [x for x in gateway.log_entries()
                           if x.get("incoming_request_id") == "wp-f-terminal-then-rst"]
                
                self.assertEqual(len(entries), 1)
                row = entries[0]
                self.assertTrue(row.get("terminal_event_present"),
                               "Terminal must be recorded as present")
                # Outcome can be success or client_disconnected, but never
                # upstream_response_incomplete since we saw the terminal
                self.assertIn(row.get("final_gateway_outcome"),
                             {"success", "client_disconnected"})
                if row.get("final_gateway_outcome") == "client_disconnected":
                    # If recorded as disconnect, evidence must show terminal was seen
                    self.assertEqual(row.get("delivery_evidence"),
                                   "upstream_terminal_seen_downstream_disconnected")
                
                gateway.stop()


if __name__ == "__main__":
    unittest.main()
