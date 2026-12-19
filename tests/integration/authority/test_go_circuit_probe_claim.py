"""D-2 regression: half-open circuit probes must be CLAIMED, not merely
checked, on the Go-authoritative admission path.

``provider_health_gate()`` evaluates the circuit's ``can_attempt()``,
which reports whether a half-open probe slot is AVAILABLE. It never
increments ``half_open_probes``. The actual claim happens in
``admission_reservation.py`` via ``route.begin_attempt()`` — the Python
physical reservation path. The Go-mode admission bypasses that path,
so several Go requests can pass the health-only check before any of
them owns the single half-open probe slot.

Contract: with one half-open probe slot and ten free Go permits, only
ONE request may probe that circuit. A second is refused without
upstream dispatch. Releasing or completing the first makes the
circuit's subsequent transition consistent.

The claim must be request-owned, independent of Python physical
capacity, taken atomically under the controller lock, associated with
the Go admission holder, and released or completed exactly once on
every terminal path.
"""

from __future__ import annotations

import threading
import unittest

from gateway.admission_controller import AdmissionController
from gateway.config import GatewayConfig


def _config(probe_max=1):
    return GatewayConfig(
        log_enabled=False, adaptive_capacity_mode="shadow",
        max_concurrent_global=8, max_concurrent_per_model=8,
        circuit_breaker_probe_max=probe_max)


class CircuitProbeClaimTest(unittest.TestCase):
    def setUp(self):
        self.now = [100.0]
        self.ctl = AdmissionController(_config(), clock=lambda: self.now[0])
        self.addCleanup(self.ctl.close)

    def _half_open(self, model="m", provider="p"):
        route = self.ctl._route(model, provider=provider,
                                endpoint="/v1/chat/completions",
                                account="a")
        route.state = "HALF_OPEN"
        route.next_probe_at = 50.0
        route.half_open_probes = 0
        return route

    def test_gate_alone_does_not_claim_a_probe(self):
        """The health gate is read-only: it must not consume a probe."""
        route = self._half_open()
        self.assertEqual(
            self.ctl.provider_health_gate("c", 1, "m",
                                          provider="p",
                                          endpoint="/v1/chat/completions",
                                          account="a"), "")
        self.assertEqual(route.half_open_probes, 0)

    def test_claim_takes_the_single_probe_slot(self):
        """A claim must consume the only half-open probe slot."""
        route = self._half_open()
        claim = self.ctl.claim_circuit_probe(
            "m", provider="p", endpoint="/v1/chat/completions",
            account="a")
        self.assertTrue(claim.claimed)
        self.assertIsNotNone(claim.route)
        self.assertEqual(route.half_open_probes, 1)

    def test_second_claim_is_refused_while_first_is_held(self):
        """With one slot, only one request may probe the circuit."""
        route = self._half_open()
        first = self.ctl.claim_circuit_probe(
            "m", provider="p", endpoint="/v1/chat/completions",
            account="a")
        self.assertTrue(first.claimed)
        second = self.ctl.claim_circuit_probe(
            "m", provider="p", endpoint="/v1/chat/completions",
            account="a")
        self.assertFalse(second.claimed)
        self.assertEqual(second.reason, "provider_circuit_open")
        self.assertEqual(route.half_open_probes, 1)

    def test_release_returns_the_probe_slot(self):
        """Releasing the claim frees the slot for the next request."""
        route = self._half_open()
        claim = self.ctl.claim_circuit_probe(
            "m", provider="p", endpoint="/v1/chat/completions",
            account="a")
        self.assertTrue(claim.claimed)
        self.ctl.release_circuit_probe(claim)
        self.assertEqual(route.half_open_probes, 0)
        # The next request may now probe.
        again = self.ctl.claim_circuit_probe(
            "m", provider="p", endpoint="/v1/chat/completions",
            account="a")
        self.assertTrue(again.claimed)

    def test_release_is_idempotent(self):
        """A double release must not free a slot this claim never held."""
        route = self._half_open()
        claim = self.ctl.claim_circuit_probe(
            "m", provider="p", endpoint="/v1/chat/completions",
            account="a")
        self.assertTrue(claim.claimed)
        self.ctl.release_circuit_probe(claim)
        self.ctl.release_circuit_probe(claim)
        self.assertEqual(route.half_open_probes, 0)

    def test_concurrent_claims_admit_exactly_one(self):
        """Ten concurrent claimants, one probe slot: exactly one wins."""
        route = self._half_open()
        results = []
        lock = threading.Lock()
        barrier = threading.Barrier(10)

        def _worker():
            barrier.wait()
            got = self.ctl.claim_circuit_probe(
                "m", provider="p", endpoint="/v1/chat/completions",
                account="a")
            with lock:
                results.append(got)

        threads = [threading.Thread(target=_worker) for _ in range(10)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        winners = [r for r in results if r.claimed]
        self.assertEqual(len(winners), 1)
        self.assertEqual(route.half_open_probes, 1)

    def test_health_gate_accepts_the_probe_owner(self):
        """The gate must recognise the request's OWN probe ownership.

        Once a request owns the circuit's only half-open probe slot, the
        final pre-dispatch revalidation must not refuse that same
        request: the slot is occupied BY it. The revalidation is the
        request's own last look before dispatch, and it must see its
        own claim rather than read the occupied slot as "another
        request holds the probe".
        """
        route = self._half_open()
        claim = self.ctl.claim_circuit_probe(
            "m", provider="p", endpoint="/v1/chat/completions",
            account="a")
        self.assertTrue(claim.claimed)
        # A foreign request sees the occupied slot and is refused.
        self.assertEqual(
            self.ctl.provider_health_gate(
                "c", 1, "m", provider="p",
                endpoint="/v1/chat/completions", account="a"),
            "provider_circuit_open")
        # The OWNER sees its own claim and proceeds.
        self.assertEqual(
            self.ctl.provider_health_gate(
                "c", 1, "m", provider="p",
                endpoint="/v1/chat/completions", account="a",
                probe_claim=claim), "")

    def test_health_gate_does_not_honour_a_released_probe_owner(self):
        """A released claim no longer owns the slot.

        The released request no longer owns the probe, so it must not
        be able to use the stale claim to excuse a refusal. Once
        another request takes the freed slot, the released claim's
        holder is refused like any other non-owner.
        """
        route = self._half_open()
        claim = self.ctl.claim_circuit_probe(
            "m", provider="p", endpoint="/v1/chat/completions",
            account="a")
        self.ctl.release_circuit_probe(claim)
        # The slot is free again: a fresh request may attempt.
        self.assertEqual(
            self.ctl.provider_health_gate(
                "c", 1, "m", provider="p",
                endpoint="/v1/chat/completions", account="a"), "")
        # Another request takes the freed slot.
        other = self.ctl.claim_circuit_probe(
            "m", provider="p", endpoint="/v1/chat/completions",
            account="a")
        self.assertTrue(other.claimed)
        # The released claim must NOT excuse the holder now.
        self.assertEqual(
            self.ctl.provider_health_gate(
                "c", 1, "m", provider="p",
                endpoint="/v1/chat/completions", account="a",
                probe_claim=claim), "provider_circuit_open")

    def test_closed_circuit_claim_succeeds_without_consuming_a_probe(self):
        """A healthy circuit needs no probe slot."""
        route = self.ctl._route("m2", provider="p",
                                endpoint="/v1/chat/completions",
                                account="a")
        route.state = "CLOSED"
        claim = self.ctl.claim_circuit_probe(
            "m2", provider="p", endpoint="/v1/chat/completions",
            account="a")
        self.assertTrue(claim.claimed)
        self.assertEqual(route.half_open_probes, 0)


if __name__ == "__main__":
    unittest.main()
