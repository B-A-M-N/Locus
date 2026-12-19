"""Shared machinery for the standalone FI gateway acceptance checks.

Stdlib-only by design: no pytest, no ``test_*`` imports, no network beyond
127.0.0.1. Every server binds 127.0.0.1 with port 0 (ephemeral) and is torn
down by its owner, so a check can run repeatedly without leaking ports or
hanging on leftover threads.

A check script calls :func:`run_check` with its name and a scenario callable;
the scenario records assertions via :func:`check`. Exit contract for every
``check_*.py``: EXIT 0 iff every assertion passed, EXIT 1 when any assertion
failed, EXIT 2 for a usage/environment error (import failure, miswiring, an
unexpected exception).
"""

from __future__ import annotations

import contextlib
import json
import os
import socket
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

# Repo root: the parent of the verify/ package. Put on sys.path so a check
# run as `python3 verify/check_<name>.py` imports `fi_gateway` and `gateway.*`
# exactly as deployed, without installation.
REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from gateway.config import GatewayConfig, resolve_environments  # noqa: E402
from gateway.security import PrincipalResolver  # noqa: E402

#: The gateway honours proxy environment variables; every check pins the
#: loopback exclusion for its duration so no ambient proxy intercepts the
#: mock-upstream or gateway traffic.
LOOPBACK_NO_PROXY = "127.0.0.1,localhost"
TEST_SERVER_POLL_INTERVAL_SECONDS = float(
    os.environ.get("LOCUS_TEST_SERVER_POLL_INTERVAL_SECONDS", "0.02"))
if not 0.001 <= TEST_SERVER_POLL_INTERVAL_SECONDS <= 0.1:
    raise ValueError(
        "LOCUS_TEST_SERVER_POLL_INTERVAL_SECONDS must be between 0.001 and 0.1")


def record_qualification_fixture(name, phase, duration):
    path = os.environ.get("LOCUS_QUALIFY_TIMING_FILE", "")
    if not path:
        return
    event = {
        "type": "fixture", "fixture": name, "phase": phase,
        "duration_seconds": duration,
        "nodeid": os.environ.get("LOCUS_QUALIFY_CURRENT_TEST", ""),
    }
    try:
        with open(path, "a", encoding="utf-8") as stream:
            stream.write(json.dumps(event, sort_keys=True) + "\n")
    except OSError:
        pass
PROXY_ENV_VARS = (
    "NO_PROXY", "no_proxy",
    "HTTP_PROXY", "http_proxy", "HTTPS_PROXY", "https_proxy",
    "ALL_PROXY", "all_proxy",
)


@contextlib.contextmanager
def pinned_env(updates):
    """Temporarily set (value) or remove (None) environment variables."""
    saved = {name: os.environ.get(name) for name in updates}
    try:
        for name, value in updates.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value
        yield
    finally:
        for name, old in saved.items():
            if old is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = old


def pin_loopback_env():
    """Pin NO_PROXY/no_proxy to the loopback exclusion and drop ambient proxies."""
    updates = {name: LOOPBACK_NO_PROXY for name in ("NO_PROXY", "no_proxy")}
    for name in PROXY_ENV_VARS:
        if name not in updates:
            updates[name] = None
    return pinned_env(updates)


def start_test_server(server, name):
    """Start a test-owned server with prompt, deterministic shutdown polling."""
    thread = threading.Thread(
        target=server.serve_forever,
        kwargs={"poll_interval": TEST_SERVER_POLL_INTERVAL_SECONDS},
        name=name,
        daemon=True,
    )
    thread.start()
    return thread


# ---------------------------------------------------------------------------
# Reading a log that is still being written
# ---------------------------------------------------------------------------


def complete_jsonl_lines(data: bytes):
    """Return the COMPLETE lines of a JSONL payload read as bytes.

    A record is a line that carries its terminator. The bytes after the
    last terminator are a row that is still being written, so they are
    not a record yet and are dropped.

    The gateway appends one JSON row per line while it serves, so a
    reader that catches a half-written row is racing the writer, not
    finding a defect. A malformed COMPLETE row is still a defect: the
    caller parses those and must see the failure.
    """
    return [raw for raw in data.split(b"\n")[:-1] if raw.strip()]


def read_jsonl_records(path):
    """Return the COMPLETE JSON records of a JSONL file.

    The file may still be appended to: the gateway writes one JSON
    record per line while it serves, and a reader can catch a line that
    is only half written. Only a line that carries its terminator is a
    record, so the trailing partial line is skipped; a malformed
    COMPLETE line still raises, because that is a logging defect and
    not a race.
    """
    with open(path, "rb") as stream:
        data = stream.read()
    return [json.loads(raw.decode("utf-8"))
            for raw in complete_jsonl_lines(data)]


# ---------------------------------------------------------------------------
# Assertion recording
# ---------------------------------------------------------------------------


class _CheckState:
    def __init__(self, name):
        self.name = name
        self.total = 0
        self.failures = []

    def record(self, condition, message):
        self.total += 1
        if condition:
            return True
        self.failures.append(str(message))
        print("    FAIL: %s" % (message,))
        return False

    def summary_line(self):
        if self.failures:
            return (
                "CHECK %s: FAIL (%d assertions ran, %d failed)"
                % (self.name, self.total, len(self.failures))
            )
        return "CHECK %s: PASS (%d assertions)" % (self.name, self.total)


_STATE = None


def begin(name):
    global _STATE
    _STATE = _CheckState(name)
    return _STATE


def check(condition, message):
    """Record one assertion. Returns the assertion's truthiness."""
    if _STATE is None:
        raise RuntimeError("check() called before begin()")
    return _STATE.record(condition, message)


def finish(name):
    """Print the summary line and exit 0 (all passed) or 1 (any failure)."""
    state = _STATE if _STATE is not None else _CheckState(name)
    print(state.summary_line())
    for message in state.failures:
        print("    - %s" % (message,))
    sys.exit(0 if not state.failures else 1)


def run_check(name, scenario):
    """Run one check scenario with pinned loopback env and honest exit codes."""
    begin(name)
    try:
        with pin_loopback_env():
            scenario()
    except SystemExit:
        raise
    except Exception as exc:  # environment/usage error, not a failed assertion
        print(
            "CHECK %s: FAIL (environment/usage error: %s: %s)"
            % (name, type(exc).__name__, exc)
        )
        sys.exit(2)
    finish(name)


# ---------------------------------------------------------------------------
# Mock upstream
# ---------------------------------------------------------------------------


class HitRecorder:
    """Thread-safe record of the requests a mock upstream received."""

    def __init__(self):
        self._lock = threading.Lock()
        self._hits = []

    def record(self, hit):
        with self._lock:
            hit["index"] = len(self._hits)
            self._hits.append(hit)

    def snapshot(self):
        with self._lock:
            return list(self._hits)

    def __len__(self):
        return len(self.snapshot())


DEFAULT_RESPONSE = (200, {"Content-Type": "application/json"}, b'{"ok":true}')


def _mock_handler(recorder, responder):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *_args):
            pass

        def _serve(self):
            try:
                length = int(self.headers.get("Content-Length") or "0")
            except ValueError:
                length = 0
            body = self.rfile.read(length) if length > 0 else b""
            hit = {
                "method": self.command,
                "path": self.path,
                "headers": {
                    name.lower(): value for name, value in self.headers.items()
                },
                "body": body,
            }
            recorder.record(hit)
            outcome = responder(hit, self)
            if outcome is None:
                return  # raw mode: the responder already wrote the response
            status, headers, payload = outcome
            payload = payload or b""
            self.send_response(status)
            for name, value in (headers or {}).items():
                self.send_header(name, value)
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        do_GET = _serve
        do_POST = _serve

    return Handler


class MockUpstream:
    """A 127.0.0.1 mock upstream that records requests and answers canned data.

    ``responder(hit, handler)`` returns ``(status, headers, body)`` for a
    normal response, or ``None`` after writing a fully raw response to
    ``handler.wfile`` (used for chunked/split-stream scenarios). ``hit`` is a
    dict with ``method``, ``path``, ``headers`` (lowercased names), ``body``
    and ``index`` (0-based hit counter).
    """

    def __init__(self, responder=None):
        self.hits = HitRecorder()
        self._responder = responder or (lambda hit, handler: DEFAULT_RESPONSE)
        self.server = ThreadingHTTPServer(
            ("127.0.0.1", 0), _mock_handler(self.hits, self._responder)
        )
        self.server.daemon_threads = True
        self.host = "127.0.0.1"
        self.port = self.server.server_port
        self._thread = start_test_server(self.server, "mock-upstream")

    @property
    def url(self):
        return "http://%s:%d" % (self.host, self.port)

    def hit_count(self):
        return len(self.hits)

    def close(self):
        started = time.monotonic()
        self.server.shutdown()
        self.server.server_close()
        self._thread.join(timeout=5)
        record_qualification_fixture("mock-upstream", "teardown",
                                     time.monotonic() - started)
        if self._thread.is_alive():
            raise RuntimeError("mock-upstream server thread did not stop")


@contextlib.contextmanager
def running_upstream(responder=None):
    upstream = MockUpstream(responder)
    try:
        yield upstream
    finally:
        upstream.close()


# ---------------------------------------------------------------------------
# Gateway harness
# ---------------------------------------------------------------------------

#: GatewayHandler class attributes a check must own and restore afterwards
#: (run_all runs checks as separate processes, but keep the restore anyway so
#: a single check can also be imported and run repeatedly in-process).
GATEWAY_ATTRS = (
    "admission_controller",
    "admission_controllers",
    "config",
    "environments",
    "log_file_handle",
    "principal_resolver",
)


class GatewayHarness:
    """Runs the real GatewayHandler in-process over 127.0.0.1:0.

    Wiring mirrors main() and the proven integration tests: one
    AdmissionController per configured environment, a PrincipalResolver built
    from the config's grants, and a JSONL telemetry log in a temp file.
    """

    def __init__(self, config, resolver=None, log_path=None,
                 route_credentials=None):
        from fi_gateway import GatewayHandler  # imported late: needs sys.path

        self._GatewayHandler = GatewayHandler
        self.config = config
        self.route_credentials = dict(route_credentials or {})
        self.resolver = resolver or PrincipalResolver(
            permissions_by_client=config.client_permissions,
            quotas_by_client=config.client_quotas,
        )
        self.log_path = log_path or os.path.join(
            tempfile.mkdtemp(prefix="fi-verify-log-"), "requests.jsonl"
        )
        self._log_file = None
        self._saved = None
        self._restore_route_credentials = None
        self.server = None
        self._thread = None
        self.controllers = {}

    @property
    def port(self):
        return self.server.server_port

    @property
    def url(self):
        return "http://127.0.0.1:%d" % self.port

    def start(self):
        from fi_gateway import AdmissionController, RouteContext
        from tests.contract.security.test_route_credentials import isolate_test_route_credentials

        # Normal acceptance scenarios use synthetic gateway-owned route keys.
        # Explicit caller-key compatibility scenarios may opt in through the
        # config and receive an empty route-key environment instead.
        self._restore_route_credentials = isolate_test_route_credentials(
            install=not bool(getattr(
                self.config, "allow_legacy_credential_passthrough", False)),
            route_credentials=self.route_credentials)

        # Scenario isolation for the process-global credential-health
        # registry: each independent gateway instance starts with no
        # recorded exclusions. A provider-confirmed 401/quota response
        # in one scenario must not refuse the NEXT scenario's requests
        # locally before they reach their mock upstream. (Exhaustion
        # persistence across requests of one scenario is covered by
        # dedicated unit tests, which never reset mid-scenario.)
        try:
            from gateway.credentials.health import default_registry
            default_registry().reset()
        except Exception:
            pass

        parent = os.path.dirname(self.log_path)
        if parent:
            os.makedirs(parent, exist_ok=True)
        self._log_file = open(self.log_path, "a", buffering=1)
        self._saved = {
            name: getattr(self._GatewayHandler, name) for name in GATEWAY_ATTRS
        }
        environments = resolve_environments(self.config)
        for name, upstream in environments.items():
            route = RouteContext(name, upstream, "/")
            self.controllers[name] = AdmissionController(self.config, route=route)
        handler = self._GatewayHandler
        handler.config = self.config
        handler.admission_controllers = self.controllers
        handler.admission_controller = self.controllers.get(
            self.config.provider_id
        ) or next(iter(self.controllers.values()))
        handler.environments = dict(environments)
        handler.principal_resolver = self.resolver
        handler.log_file_handle = self._log_file
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
        self.server.daemon_threads = True
        self._thread = start_test_server(self.server, "gateway-harness")
        return self

    def log_text(self):
        self._log_file.flush()
        with open(self.log_path, "r", encoding="utf-8") as stream:
            return stream.read()

    def log_entries(self):
        # The gateway is still serving, so the log can end in a row that
        # is only half written: read the COMPLETE records only.
        self._log_file.flush()
        return read_jsonl_records(self.log_path)

    def wait_for_log_entries(self, count=1, timeout=10.0, where=None, settle=0.25):
        """Wait until the completed-request log settles at the wanted count.

        The JSONL entry for a logical request is written when the request
        COMPLETES, which can lag the client response by a fraction of a
        second.  A single read therefore races the writer and the check
        fails intermittently.  Poll instead, and wait for the entry count
        to hold steady so that a second entry cannot arrive just after the
        first one was observed.

        The optional predicate is applied to each entry.  The returned list
        holds the completed-request entries, which are the ones without an
        event_type field.
        """
        deadline = time.time() + timeout
        last_count = None
        stable_since = time.time()
        entries = []
        while True:
            entries = [
                entry for entry in self.log_entries() if "event_type" not in entry
            ]
            if where is not None:
                entries = [entry for entry in entries if where(entry)]
            current = len(entries)
            if current != last_count:
                last_count = current
                stable_since = time.time()
            elif current >= count and time.time() - stable_since >= settle:
                return entries
            if time.time() >= deadline:
                return entries
            time.sleep(0.05)

    def stop(self):
        if self.server is not None:
            started = time.monotonic()
            self.server.shutdown()
            self.server.server_close()
            self._thread.join(timeout=5)
            record_qualification_fixture("gateway-harness", "teardown",
                                         time.monotonic() - started)
            if self._thread.is_alive():
                raise RuntimeError("gateway-harness server thread did not stop")
            self.server = None
        for controller in self.controllers.values():
            controller.close()
        self.controllers = {}
        if self._log_file is not None:
            self._log_file.close()
            self._log_file = None
        if self._saved is not None:
            for name, value in self._saved.items():
                setattr(self._GatewayHandler, name, value)
            self._saved = None
        if self._restore_route_credentials is not None:
            self._restore_route_credentials()
            self._restore_route_credentials = None
        try:
            os.unlink(self.log_path)
        except OSError:
            pass


@contextlib.contextmanager
def running_gateway(config, resolver=None, route_credentials=None):
    harness = GatewayHarness(config, resolver=resolver,
                             route_credentials=route_credentials)
    harness.start()
    try:
        yield harness
    finally:
        harness.stop()


# ---------------------------------------------------------------------------
# Client-side request helpers
# ---------------------------------------------------------------------------


def _lower_headers(headers):
    return {str(name).lower(): str(value) for name, value in headers.items()}


def get_header(headers, name, default=""):
    return headers.get(name.lower(), default)


def http_request(url, method="GET", body=None, headers=None, timeout=10.0):
    """One client->gateway request. Returns (status, headers{lower}, body)."""
    request_headers = dict(headers or {})
    if not any(str(name).lower() == "x-fi-local-client"
               for name in request_headers):
        request_headers["X-Locus-Local-Client"] = "test-client"
    request = urllib.request.Request(
        url, data=body, method=method, headers=request_headers
    )
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return response.status, _lower_headers(response.headers), response.read()
    except urllib.error.HTTPError as error:
        return error.code, _lower_headers(error.headers), error.read()


def read_request_body(sock, timeout=10.0):
    """Read one full HTTP/1.1 response from a raw socket.

    Returns ``(status, headers{lower}, body)``. Reads headers to CRLFCRLF,
    then exactly Content-Length bytes, or to EOF when no length is present
    (the gateway answers error paths with ``Connection: close``). Raises
    ``socket.timeout`` when the peer does not answer within ``timeout`` --
    callers turn that into a failed assertion, not an environment error.
    """
    sock.settimeout(timeout)
    buffer = b""
    while b"\r\n\r\n" not in buffer:
        chunk = sock.recv(65536)
        if not chunk:
            break
        buffer += chunk
    head, _, rest = buffer.partition(b"\r\n\r\n")
    lines = head.split(b"\r\n")
    status = 0
    if lines:
        parts = lines[0].split()
        if len(parts) >= 2:
            try:
                status = int(parts[1])
            except ValueError:
                status = 0
    headers = {}
    for line in lines[1:]:
        name, sep, value = line.partition(b":")
        if sep:
            headers[name.decode("latin-1").strip().lower()] = value.decode(
                "latin-1"
            ).strip()
    body = rest
    length = headers.get("content-length")
    if length is not None:
        try:
            remaining = int(length) - len(body)
        except ValueError:
            remaining = 0
        while remaining > 0:
            chunk = sock.recv(min(65536, remaining))
            if not chunk:
                break
            body += chunk
            remaining -= len(chunk)
    else:
        while True:
            try:
                chunk = sock.recv(65536)
            except socket.timeout:
                break
            if not chunk:
                break
            body += chunk
    return status, headers, body


def raw_request_bytes(method, path, headers, host_header):
    """Serialize a minimal HTTP/1.1 request (headers only, no body)."""
    lines = ["%s %s HTTP/1.1" % (method, path), "Host: %s" % (host_header,)]
    for name, value in headers.items():
        lines.append("%s: %s" % (name, value))
    return ("\r\n".join(lines) + "\r\n\r\n").encode("latin-1")
