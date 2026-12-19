"""P0-5 (2/2): bounded mixed-provider soak over live HTTP (loopback only).

Concurrent MiniMax-style and Kimi-style direct-model requests plus a
registered-model request: both providers progress independently, nothing
is lost or starved, and a retry rebinds the same pinned target.
"""
from __future__ import annotations
import json, sys, threading, time, unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[3]))
import tests.unit.routing.test_gateway_runtime_routing as H
from fi_gateway import GatewayHandler

MINIMAX = "minimax-direct-1"
KIMI = "kimi-direct-1"
SECRET_FI = "managed-secret-fi-003"  # inbound credential direct models use
BURST = [MINIMAX] * 4 + [KIMI] * 4 + ["route-deep"] * 2


class _Tally(BaseHTTPRequestHandler):
    lock = threading.Lock()
    hits = {}  # port -> {"count": int, "models": {}, "auth": set()}

    @classmethod
    def reset(cls):
        with cls.lock:
            cls.hits = {}

    @classmethod
    def snap(cls, port):
        with cls.lock:
            state = cls.hits.get(port, {})
            return (state.get("count", 0), dict(state.get("models", {})),
                    set(state.get("auth", set())))

    def do_POST(self):  # noqa: N802
        n = int(self.headers.get("Content-Length", 0) or 0)
        raw = self.rfile.read(n) if n else b""
        try:
            model = json.loads(raw.decode())["model"]
        except Exception:
            model = ""
        port = self.server.server_address[1]
        with type(self).lock:
            state = type(self).hits.setdefault(
                port, {"count": 0, "models": {}, "auth": set()})
            state["count"] += 1
            state["models"][model] = state["models"].get(model, 0) + 1
            state["auth"].add(self.headers.get("Authorization", ""))
        time.sleep(0.2)  # force real overlap across the burst
        body = json.dumps({"id": "m", "model": "served", "content": [
            {"type": "text", "text": "ok"}],
            "usage": {"input_tokens": 1, "output_tokens": 1}}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        try:
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def log_message(self, *a):
        pass


class MixedProviderSoak(H.LiveExecutableRoutingTests):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.tally_a = ThreadingHTTPServer(("127.0.0.1", 0), _Tally)
        cls.tally_b = ThreadingHTTPServer(("127.0.0.1", 0), _Tally)
        cls.tally_a_port = cls.tally_a.server_address[1]
        cls.tally_b_port = cls.tally_b.server_address[1]
        for srv in (cls.tally_a, cls.tally_b):
            threading.Thread(target=srv.serve_forever, daemon=True).start()

    @classmethod
    def tearDownClass(cls):
        cls.tally_a.shutdown(); cls.tally_b.shutdown()
        super().tearDownClass()

    def setUp(self):
        super().setUp()
        _Tally.reset()
        self._enable_provider_passthrough()
        self.server.shutdown()  # threaded: the burst must truly overlap
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), GatewayHandler)
        self.port = self.server.server_address[1]
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        GatewayHandler.model_router = H.make_router(H.make_registry(
            f"http://127.0.0.1:{self.tally_a_port}",
            f"http://127.0.0.1:{self.tally_b_port}"))
        GatewayHandler.config.upstream = (  # inbound passthrough target
            f"http://127.0.0.1:{self.tally_a_port}")

    def tearDown(self):
        super().tearDown()
        end = time.monotonic() + 5.0
        while True:
            try:
                r = self.manager.select("freeinference", "freeinference")
                n = self.manager.inflight_count(r.credential_id, r.version)
            except Exception:
                n = 0
            if n == 0 or time.monotonic() > end:
                break
            time.sleep(0.05)
        self.assertEqual(n, 0, "leaked freeinference in-flight lease")

    def _payload(self, model):
        return {"model": model, "messages": [
            {"role": "user", "content": "soak"}]}

    def _burst(self, models):
        gate = threading.Barrier(len(models)); out = {}

        def run(i, model):
            try:
                gate.wait(timeout=10); out[i] = self._post(self._payload(model))
            except Exception as e:  # noqa: BLE001
                out[i] = ("EXC", str(e).encode())
        ts = [threading.Thread(target=run, args=(i, m))
              for i, m in enumerate(models)]
        [t.start() for t in ts]
        [t.join(timeout=60) for t in ts]
        return out

    def test_mixed_soak_no_loss_no_starvation(self):
        out = self._burst(BURST)
        self.assertEqual(len(out), len(BURST))
        for i, (s, raw) in out.items():
            self.assertEqual(s, 200, (i, raw[:200]))  # zero loss
        a_count, a_models, a_auth = _Tally.snap(self.tally_a_port)
        b_count, b_models, b_auth = _Tally.snap(self.tally_b_port)
        self.assertGreater(a_count, 0)  # inbound provider progressed
        self.assertGreater(b_count, 0)  # registered provider progressed
        self.assertEqual(a_models, {MINIMAX: 4, KIMI: 4})
        self.assertEqual(b_models, {H.UPSTREAM_MODEL_BETA: 2})
        self.assertEqual(a_auth, {f"Bearer {SECRET_FI}"})
        self.assertEqual(b_auth, {f"Bearer {H.SECRET_BETA}"})

    def test_retry_rebinds_same_pinned_target(self):
        first = self._burst([MINIMAX, KIMI, "route-deep"])
        self.assertTrue(all(r[0] == 200 for r in first.values()), first)
        for model in (MINIMAX, KIMI, "route-deep"):  # client-level retry
            s, raw = self._post(self._payload(model))
            self.assertEqual(s, 200, (model, raw[:200]))
        a_count, a_models, _ = _Tally.snap(self.tally_a_port)
        b_count, b_models, _ = _Tally.snap(self.tally_b_port)
        self.assertEqual(a_models, {MINIMAX: 2, KIMI: 2})
        self.assertEqual(b_models, {H.UPSTREAM_MODEL_BETA: 2})
        self.assertEqual(a_count + b_count, 6)


for _n in [n for n in dir(MixedProviderSoak) if n.startswith("test_")]:
    if _n not in MixedProviderSoak.__dict__:
        setattr(MixedProviderSoak, _n, None)  # parent file owns these
del _n


if __name__ == "__main__":
    unittest.main()
