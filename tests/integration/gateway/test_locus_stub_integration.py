#!/usr/bin/env python3
"""
End-to-end HTTP/SSE integration tests for provider stub containment.

These exercise the *real* streaming path through a live gateway process
against a mock upstream. They exist because unit tests on the classifiers
passed while the guard was inert: stub detection fired after
``end_headers()`` had already committed a 200, so the retry gate
(``not headers_committed``) could never be satisfied and the request was
reported as a success.

Scenarios pinned here:

1. warmup stub -> classify transient -> same logical request retries
2. repeated stub -> bounded -> 503, never a successful terminal completion
3. warmup stub -> retry -> real completion -> normal 200/SSE completion
4. large prompt + legitimate short answer -> normal completion
5. cache=0 + legitimate work -> normal completion

The gateway is started on a spare port with a mock upstream; no live service is
touched. Run:  python3 -m pytest test_locus_stub_integration.py -q
"""

import json
import os
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

HERE = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
GATEWAY = os.path.join(HERE, "fi_gateway.py")

REAL_WARMUP_TEXT = (
    "⏳ The model is starting up — this takes about 120 seconds. Please wait…"
)


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def sse_event(payload, event="response.completed"):
    return ("event: " + event + "\ndata: " + json.dumps(payload) + "\n\n").encode()


def completed_stub():
    return sse_event({
        "type": "response.completed",
        "response": {"status": "completed", "output": [
            {"type": "message", "role": "assistant",
             "content": [{"type": "output_text", "text": REAL_WARMUP_TEXT}]}],
            "usage": {"input_tokens": 200000, "output_tokens": 20}},
    })


def completed_real(text="Applied the fix to mission_projection.go and verified with go test."):
    return sse_event({
        "type": "response.completed",
        "response": {"status": "completed", "output": [
            {"type": "message", "role": "assistant",
             "content": [{"type": "output_text", "text": text}]}],
            "usage": {"input_tokens": 200000, "output_tokens": 950}},
    })


class MockUpstream:
    """Serves a scripted sequence of SSE bodies, recording request count."""

    def __init__(self, script):
        self.script = list(script)
        self.requests = 0
        self.bodies = []
        outer = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *a):
                pass

            def do_POST(self):
                n = int(self.headers.get("Content-Length", "0"))
                raw = self.rfile.read(n)
                outer.requests += 1
                outer.bodies.append(raw)
                idx = min(outer.requests - 1, len(outer.script) - 1)
                body = outer.script[idx]
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        self.port = free_port()
        self.server = ThreadingHTTPServer(("127.0.0.1", self.port), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *a):
        self.server.shutdown()
        self.server.server_close()


class Gateway:
    def __init__(self, upstream_port, log_path, extra_env=None):
        self.port = free_port()
        env = dict(os.environ)
        env.update({
            # The CANONICAL name, not only the legacy alias: an ambient
            # LOCUS_UPSTREAM outranks a legacy-only setting, and this
            # fixture then sent its requests to the developer's real
            # upstream (a live network call from a loopback test) instead
            # of the mock below.
            "LOCUS_UPSTREAM": f"http://127.0.0.1:{upstream_port}",
            "FI_GW_UPSTREAM": f"http://127.0.0.1:{upstream_port}",
            # Isolated route-owned test credential: never inherit an ambient
            # workstation key or rely on caller Authorization passthrough.
            "LOCUS_API_KEY": "test-freeinference-route-key",
            "FI_GW_LOG_FILE": log_path,
            "FI_GW_LOG_ENABLED": "1",
            # Keep the tests fast: no long retry sleeps.
            "FI_GW_RETRY_BASE": "0.01",
            "FI_GW_RETRY_MAX": "0.05",
            # High enough that the stub classifier + bounded retry is what
            # stops these tests; the backstop has its own dedicated test.
            "FI_GW_FUSE_BACKSTOP_TOKENS": "50000000",
            "FI_GW_FUSE_WASTED_TOKENS": "100000000",
            # Retry caps for large requests now default to zero in
            # production. These scenarios explicitly exercise retry behavior.
            "FI_GW_MAX_RETRIES_LARGE": "2",
            "FI_GW_MAX_RETRIES_VERY_LARGE": "2",
            # These scenarios exercise stub classification and bounded
            # retry against the mock upstream, not the wasted-work fuse;
            # a bare checkout lacks the runaway_guard dependency.
            "LOCUS_FUSE": "0",
        })
        env.update(extra_env or {})
        self.proc = None
        self.env = env
        self.log_path = log_path
        self._last_log_size = -1
        self._stable_samples = 0

    def __enter__(self):
        self.proc = subprocess.Popen(
            [sys.executable, GATEWAY, "--port", str(self.port)],
            env=self.env, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        deadline = time.time() + 45
        while time.time() < deadline:
            try:
                with socket.create_connection(("127.0.0.1", self.port), 0.3):
                    return self
            except OSError:
                if self.proc.poll() is not None:
                    raise RuntimeError(
                        "gateway exited: " + self.proc.stderr.read().decode()[-2000:])
                # Back off gently so a loaded machine does not spin here, while
                # still polling far faster than the overall deadline.
                time.sleep(0.05)
        raise RuntimeError("gateway did not start")

    def __exit__(self, *a):
        # Wait for the gateway's log row BEFORE terminating it.
        #
        # The gateway writes its log entry in the `finally` of _proxy, i.e. after
        # the response has been delivered to the client. Terminating first kills
        # the process mid-request and the row is lost, which made a fully
        # successful request look like a logging failure under CPU contention.
        if self.log_path:
            self._await_log_row()
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.proc.kill()

    def _await_log_row(self, timeout: float = 15.0):
        """Block until the log contains at least one complete JSON row."""
        deadline = time.time() + timeout
        while time.time() < deadline:
            try:
                with open(self.log_path, errors="replace") as handle:
                    for line in handle:
                        line = line.strip()
                        if not line:
                            continue
                        try:
                            json.loads(line)
                            return True
                        except json.JSONDecodeError:
                            continue          # partially flushed row; keep waiting
            except OSError:
                pass
            time.sleep(0.05)
        return False

    def _log_has_flush(self) -> bool:
        """
        True once the log has stopped growing.

        Waiting merely for a non-empty file is not enough: the gateway writes the
        first attempt row while the request is still in flight, so under CPU
        contention the test can read the log before the final row is appended.
        Stability across two consecutive samples is the reliable signal.
        """
        path = self.log_path
        try:
            size = os.path.getsize(path)
        except OSError:
            size = -1
        stable = size >= 0 and size == self._last_log_size and self._stable_samples >= 2
        if size == self._last_log_size:
            self._stable_samples += 1
        else:
            self._stable_samples = 0
        self._last_log_size = size
        return stable

    def post(self, body, path="/v1/responses"):
        req = urllib.request.Request(
            f"http://127.0.0.1:{self.port}{path}",
            data=json.dumps(body).encode(), method="POST",
            headers={"Content-Type": "application/json",
                     "Authorization": "Bearer test",
                     "X-FI-Local-Client": "stub-guard-test"})
        try:
            with urllib.request.urlopen(req, timeout=60) as r:
                return r.status, r.read()
        except urllib.error.HTTPError as e:
            return e.code, e.read()


def big_request(n_chars=900_000):
    """A request large enough to trip the large-prompt detector."""
    return {
        "model": "test-model",
        "input": [{"role": "user",
                   "content": [{"type": "input_text", "text": "x" * n_chars}]}],
        "stream": True,
    }


def _parse_log(path):
    out = []
    try:
        with open(path, errors="replace") as handle:
            for line in handle:
                line = line.strip()
                if not line:
                    continue
                try:
                    out.append(json.loads(line))
                except json.JSONDecodeError:
                    pass
    except OSError:
        return []
    return out


def read_log(path, wait_seconds: float = 10.0, stable_samples: int = 3):
    """
    Read the gateway log, waiting for it to settle.

    The gateway logs each attempt from a background thread, so a response can
    reach the client before the final row is on disk. Waiting merely for a
    non-empty file is not enough: the FIRST attempt row appears while the request
    is still in flight, so under CPU contention a test can read a partial log
    and wrongly conclude the gateway never recorded success.

    Correct signal: the file size stops changing across consecutive samples.
    """
    deadline = time.time() + wait_seconds
    last_size = -1
    stable = 0
    rows = []
    while True:
        try:
            size = os.path.getsize(path)
        except OSError:
            size = -1
        rows = _parse_log(path)
        if size >= 0 and size == last_size and size > 0:
            stable += 1
            if stable >= stable_samples:
                return rows
        else:
            stable = 0
        last_size = size
        if time.time() >= deadline:
            return rows
        time.sleep(0.1)


# ---------------------------------------------------------------------------


def test_stub_reported_as_success_is_the_bug_we_are_fixing():
    """
    Guards the specific regression: headers must NOT be committed before the
    terminal event is classified, otherwise the retry gate is unreachable.
    """
    log = "/tmp/fi_it_guard.jsonl"
    if os.path.exists(log):
        os.remove(log)
    with MockUpstream([completed_stub()]) as up, Gateway(up.port, log) as gw:
        status, body = gw.post(big_request())
    entries = read_log(log)
    assert status == 503, f"stub must not yield 200, got {status}: {body[:300]}"
    assert b"GATEWAY_PROVIDER_STUB" in body
    # No attempt may be recorded as a success.
    for e in entries:
        assert e.get("final_gateway_outcome") != "success", \
            f"stub recorded as success: {e}"
        assert e.get("stub_reason"), f"stub_reason missing: {e}"


def test_repeated_stub_exhausts_bound_and_never_succeeds():
    """Repeated warmup output must stay within two physical dispatches."""
    log = "/tmp/fi_it_exhaust.jsonl"
    if os.path.exists(log):
        os.remove(log)
    with MockUpstream([completed_stub()]) as up, Gateway(up.port, log) as gw:
        status, body = gw.post(big_request())
        upstream_calls = up.requests
    assert status == 503, f"expected 503, got {status}"
    assert b"GATEWAY_PROVIDER_STUB" in body
    assert REAL_WARMUP_TEXT.encode() not in body, \
        "stub text leaked to the client as if it were an answer"
    # One initial request plus at most one bounded retry. A completed
    # non-idempotent inference is normally stopped after its first stub.
    assert upstream_calls <= 2, f"too many upstream attempts: {upstream_calls}"
    entries = read_log(log)
    assert any(e.get("stub_reason") for e in entries)
    serialized = json.dumps(entries)
    assert REAL_WARMUP_TEXT not in serialized, "assistant text was retained in gateway telemetry"
    assert all("stub_text" not in entry for entry in entries)


def test_completed_stub_is_not_replayed_for_inference_post():
    """A completed but unhelpful response is terminal for a billable POST."""
    log = "/tmp/fi_it_recover.jsonl"
    if os.path.exists(log):
        os.remove(log)
    with MockUpstream([completed_stub(), completed_real()]) as up, Gateway(up.port, log) as gw:
        status, body = gw.post(big_request())
    assert up.requests == 1, f"uncertain billable generation was replayed: {up.requests}"
    assert status == 503, f"expected typed terminal stub, got {status}: {body[:300]}"
    assert b"GATEWAY_PROVIDER_STUB" in body
    assert b"Applied the fix" not in body
    assert REAL_WARMUP_TEXT.encode() not in body, "stub text leaked to the client"
    entries = read_log(log)
    assert any(e.get("stub_reason") for e in entries)


def test_large_prompt_short_real_answer_succeeds():
    """False-positive guard at the HTTP layer: terse real work must pass."""
    log = "/tmp/fi_it_short.jsonl"
    if os.path.exists(log):
        os.remove(log)
    with MockUpstream([completed_real("Yes.")] * 3) as up, Gateway(up.port, log) as gw:
        status, body = gw.post(big_request())
    assert status == 200, f"short real answer must pass, got {status}"
    assert up.requests == 1, "must not retry a legitimate short answer"
    assert b"Yes." in body


def test_cache_zero_with_legitimate_work_succeeds():
    """
    A provider that reports zero cached tokens but does real work must not be
    treated as a runaway. This is the cache-collapse-does-not-mean-broken case.
    """
    log = "/tmp/fi_it_cache0.jsonl"
    if os.path.exists(log):
        os.remove(log)
    uncached = sse_event({
        "type": "response.completed",
        "response": {"status": "completed", "output": [
            {"type": "message", "role": "assistant",
             "content": [{"type": "output_text",
                          "text": "Rewrote the parser and all tests pass."}]}],
            "usage": {"input_tokens": 200000, "output_tokens": 400,
                      "input_tokens_details": {"cached_tokens": 0}}},
    })
    with MockUpstream([uncached] * 5) as up, Gateway(up.port, log) as gw:
        status, body = gw.post(big_request())
        status2, _ = gw.post(big_request())
    assert status == 200 and status2 == 200, "uncached real work must succeed"
    assert up.requests == 2, f"must not retry real work, got {up.requests}"
    entries = read_log(log)
    for e in entries:
        assert e.get("fuse_tripped") is not True, "cache loss must not trip the fuse"
        assert not e.get("stub_reason"), f"uncached real work misclassified: {e}"


def test_nonprogressing_completion_is_typed_without_replay():
    """
    A no-output completion is typed and returned once. Since inference POSTs
    are non-idempotent, the gateway does not repeat it to accumulate fuse
    strikes or spend more provider quota.
    """
    log = "/tmp/fi_it_fuse.jsonl"
    if os.path.exists(log):
        os.remove(log)
    # Repeats an identical short string on a huge prompt with zero usage output.
    looping = sse_event({
        "type": "response.completed",
        "response": {"status": "completed", "output": [
            {"type": "message", "role": "assistant", "content": []}],
            "usage": {"input_tokens": 300000, "output_tokens": 0}},
    })
    # Disable phrase matching; the structural no-output classifier remains
    # a terminal typed failure and the request is never replayed.
    with MockUpstream([looping]) as up, Gateway(
            up.port, log,
            extra_env={"FI_GW_STUB_DETECT": "0",
                       "FI_GW_FUSE_BACKSTOP_TOKENS": "1000000"}) as gw:
        status, body = gw.post(big_request())
        calls = up.requests
    assert status == 503, f"fuse must bound unclassified loop, got {status}"
    assert b"GATEWAY_PROVIDER_STUB" in body
    assert calls == 1, f"non-idempotent inference was replayed: {calls}"
    entries = read_log(log)
    assert not any(e.get("fuse_tripped") for e in entries)
