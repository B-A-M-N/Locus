"""P0-5 (1/2): live HTTP races for direct-model passthrough (loopback only).

Barrier-gated identical large requests admit one winner with typed backoff
for losers; a mid-stream republication keeps the in-flight pinned target;
a mid-flight cancel closes cleanly with accounted attempts, no leaks.
Fixture (servers, registry, _post, passthrough) is the shared live
harness; this file owns only the three race tests below.
"""
from __future__ import annotations
import dataclasses, http.client, json, sys, threading, time, unittest
from http.server import ThreadingHTTPServer
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[3]))
import tests.unit.routing.test_gateway_runtime_routing as H
from fi_gateway import GatewayHandler
from gateway.usage import estimate_tokens

LARGE = "x" * 120_000  # ~68k est tokens, far above small_threshold
BACKOFF = {"GATEWAY_QUEUE_TIMEOUT", "GATEWAY_AT_CAPACITY"}


class DirectPassthroughRaces(H.LiveReloadRaceTests):
    def _threaded(self):
        self.server.shutdown()
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), GatewayHandler)
        self.port = self.server.server_address[1]
        threading.Thread(target=self.server.serve_forever,
                         daemon=True).start()

    def tearDown(self):
        super().tearDown()
        end = time.monotonic() + 5.0  # passthrough lease the harness skips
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

    def test_barrier_burst_one_winner_typed_backoff(self):
        body = {"model": "minimax-direct-1", "messages": [
            {"role": "user", "content": LARGE}]}
        self.assertGreater(estimate_tokens(json.dumps(body).encode()), 16000)
        self._enable_provider_passthrough()
        ctl = GatewayHandler.admission_controllers["freeinference"]
        ctl.config.max_concurrent_per_model = 1  # controller owns limits
        ctl.config.max_queue_wait_seconds = 2.0
        GatewayHandler.config = dataclasses.replace(  # park winner here
            GatewayHandler.config,
            upstream=f"http://127.0.0.1:{self.blocking_port}")
        self._threaded()
        gate = threading.Barrier(4); out = {}

        def run(i):
            try:
                gate.wait(timeout=10); out[i] = self._post(body)
            except Exception as e:  # noqa: BLE001
                out[i] = ("EXC", str(e).encode())
        ts = [threading.Thread(target=run, args=(i,)) for i in range(4)]
        [t.start() for t in ts]
        time.sleep(4.5)  # losers exhaust the ~2s queue budget while parked
        H._BlockingUpstream.release.set()
        [t.join(timeout=30) for t in ts]
        self.assertEqual(len(out), 4)
        win = [i for i, r in out.items() if r[0] == 200]
        lose = [i for i, r in out.items() if r[0] != 200]
        self.assertEqual(len(win), 1, out); self.assertEqual(len(lose), 3, out)
        for i in lose:
            s, raw = out[i]
            self.assertEqual(s, 503, raw[:200])
            self.assertIn(json.loads(raw)["error_code"], BACKOFF, raw[:200])
            self.assertIn("request_fingerprint", json.loads(raw))
        self.assertEqual(H._BlockingUpstream.request_count, 1)
        H._BlockingUpstream.release.set()

    def test_generation_swap_keeps_pinned_target(self):
        self._enable_provider_passthrough()
        self._threaded()
        old = f"http://127.0.0.1:{self.blocking_port}"
        GatewayHandler.config = dataclasses.replace(  # old generation
            GatewayHandler.config, upstream=old)
        out = {}

        def run():
            try:
                out["r"] = self._post({"model": "kimi-direct-1", "messages": [
                    {"role": "user", "content": "hi"}]})
            except Exception as e:  # noqa: BLE001
                out["e"] = e
        t = threading.Thread(target=run); t.start()
        self.assertTrue(H._BlockingUpstream.entered.wait(timeout=15),
                        "upstream never got the in-flight request")
        new = f"http://127.0.0.1:{self.alpha_port}"  # republication
        GatewayHandler.config = dataclasses.replace(
            GatewayHandler.config, upstream=new)
        GatewayHandler.model_router = H.make_router(H.make_registry(new, new))
        H._BlockingUpstream.release.set(); t.join(timeout=20)
        self.assertIsNone(out.get("e"), out.get("e"))
        self.assertEqual(out["r"][0], 200, out["r"][1][:200])
        self.assertEqual(H._BlockingUpstream.request_count, 1)
        s, raw = self._post({"model": "kimi-direct-1", "messages": [
            {"role": "user", "content": "hi"}]})
        self.assertEqual(s, 200, raw[:200])
        self.assertEqual(H.UpstreamAlpha.request_count, 1)
        self.assertEqual(H._BlockingUpstream.request_count, 1)

    def test_cancel_midflight_accounted_no_leak(self):
        self._enable_provider_passthrough()
        self._threaded()
        GatewayHandler.config = dataclasses.replace(
            GatewayHandler.config,
            upstream=f"http://127.0.0.1:{self.blocking_port}")
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        data = json.dumps({"model": "kimi-direct-1", "messages": [
            {"role": "user", "content": "hi"}]}).encode()
        errs = []

        def read():
            try:
                conn.getresponse().read()
            except Exception as e:  # noqa: BLE001, the expected cancel
                errs.append(e)
        rt = threading.Thread(target=read)
        conn.request("POST", "/v1/chat/completions", body=data, headers={
            "Content-Type": "application/json", "X-FI-Local-Client": "race"})
        rt.start()
        self.assertTrue(H._BlockingUpstream.entered.wait(timeout=15),
                        "upstream never got the request")
        conn.close(); rt.join(timeout=15)
        self.assertTrue(errs, "cancel not observed client-side")
        self.assertEqual(H._BlockingUpstream.request_count, 1)
        H._BlockingUpstream.release.set()
        s, raw = self._post({"model": "kimi-direct-1", "messages": [
            {"role": "user", "content": "hi"}]})
        self.assertEqual(s, 200, raw[:200])
        self.assertEqual(H._BlockingUpstream.request_count, 2)
        st = GatewayHandler.admission_controllers[
            "freeinference"].get_status()
        # The threaded server delivers the 200 body before its handler
        # thread runs the finally-block settle (same race documented for
        # lease counts in test_gateway_runtime_leases). Poll to a
        # deadline: a genuine leak never returns to zero and still
        # fails, while scheduling jitter no longer flakes the gate.
        end = time.monotonic() + 5.0
        active = st.get("gateway_wide_active")
        while active != 0 and time.monotonic() < end:
            time.sleep(0.05)
            active = GatewayHandler.admission_controllers[
                "freeinference"].get_status().get("gateway_wide_active")
        self.assertEqual(active, 0, st)


for _n in [n for n in dir(DirectPassthroughRaces) if n.startswith("test_")]:
    if _n not in DirectPassthroughRaces.__dict__:
        setattr(DirectPassthroughRaces, _n, None)  # parent file owns these
del _n


if __name__ == "__main__":
    unittest.main()
