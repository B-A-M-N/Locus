"""The half-open circuit probe slot is released exactly once.

``AdmissionStateMixin.release_circuit_probe`` used to check
``claim.released`` OUTSIDE the controller lock and mark the claim
released AFTER the lock was dropped. Two simultaneous terminal
callbacks could both pass the check and both release the same
half-open probe slot, so a second claim could be admitted for a probe
that was never granted.

These tests use a barrier to make the race deterministic (no sleep
timing): both threads must reach the release at the same moment.
"""
from __future__ import annotations

import threading

from gateway.admission_controller import AdmissionController


def _config():
    from gateway.config import GatewayConfig
    return GatewayConfig()


def _half_open(ctl, model="m", provider="p"):
    route = ctl._route(model, provider=provider,
                        endpoint="/v1/chat/completions", account="a")
    route.state = "HALF_OPEN"
    route.next_probe_at = 50.0
    route.half_open_probes = 0
    return route


def test_simultaneous_release_frees_the_probe_slot_once():
    """Two racing releases free the slot exactly once."""
    ctl = AdmissionController(_config(), clock=lambda: 100.0)
    try:
        route = _half_open(ctl)
        claim = ctl.claim_circuit_probe(
            "m", provider="p", endpoint="/v1/chat/completions", account="a")
        assert claim.claimed
        assert route.half_open_probes == 1

        calls = []
        real_release = route.release_probe

        def _counting_release(now):
            calls.append(now)
            real_release(now)

        route.release_probe = _counting_release

        barrier = threading.Barrier(2)
        errors = []

        def _release():
            try:
                barrier.wait(timeout=5)
                ctl.release_circuit_probe(claim)
            except Exception as exc:  # pragma: no cover - defensive
                errors.append(exc)

        t1 = threading.Thread(target=_release)
        t2 = threading.Thread(target=_release)
        t1.start()
        t2.start()
        t1.join(timeout=10)
        t2.join(timeout=10)

        assert not errors
        # EXACTLY ONE release: the slot is freed once, never twice.
        assert len(calls) == 1
        assert route.half_open_probes == 0
        assert claim.released is True
    finally:
        ctl.close()


def test_release_after_release_is_a_noop():
    """Releasing an already-released claim frees nothing."""
    ctl = AdmissionController(_config(), clock=lambda: 100.0)
    try:
        route = _half_open(ctl)
        claim = ctl.claim_circuit_probe(
            "m", provider="p", endpoint="/v1/chat/completions", account="a")
        assert claim.claimed
        ctl.release_circuit_probe(claim)
        assert route.half_open_probes == 0
        # Idempotence: a second release changes nothing.
        ctl.release_circuit_probe(claim)
        assert route.half_open_probes == 0
    finally:
        ctl.close()


def test_non_probe_and_none_claims_are_noops():
    """A non-probe claim and a None claim never release a slot."""
    ctl = AdmissionController(_config(), clock=lambda: 100.0)
    try:
        route = _half_open(ctl)
        claim = ctl.claim_circuit_probe(
            "m", provider="p", endpoint="/v1/chat/completions", account="a")
        assert claim.claimed
        assert route.half_open_probes == 1

        # A claim that never consumed a probe slot.
        from gateway.admission_state import CircuitProbeClaim
        closed = CircuitProbeClaim(claimed=False, reason="", route=route,
                                   is_probe=False, released=False)
        ctl.release_circuit_probe(closed)
        assert route.half_open_probes == 1

        # A None claim.
        ctl.release_circuit_probe(None)
        assert route.half_open_probes == 1
    finally:
        ctl.close()


def test_two_distinct_claims_each_release_their_own_slot():
    """Two separate claims release independently."""
    ctl = AdmissionController(_config(), clock=lambda: 100.0)
    try:
        route = _half_open(ctl)
        first = ctl.claim_circuit_probe(
            "m", provider="p", endpoint="/v1/chat/completions", account="a")
        assert first.claimed
        assert route.half_open_probes == 1
        ctl.release_circuit_probe(first)
        assert route.half_open_probes == 0
        # A second claim on the same circuit takes a fresh slot and
        # releases it independently.
        second = ctl.claim_circuit_probe(
            "m", provider="p", endpoint="/v1/chat/completions", account="a")
        assert second.claimed
        assert route.half_open_probes == 1
        ctl.release_circuit_probe(second)
        assert route.half_open_probes == 0
    finally:
        ctl.close()


def test_probe_claim_cannot_release_another_circuits_slot():
    ctl = AdmissionController(_config(), clock=lambda: 100.0)
    try:
        first_route = _half_open(ctl, model="m", provider="p")
        other_route = _half_open(ctl, model="other", provider="other")
        claim = ctl.claim_circuit_probe(
            "m", provider="p", endpoint="/v1/chat/completions", account="a")
        assert claim.claimed and first_route.half_open_probes == 1

        # RouteCircuit exposes token-aware release for the controller adapter;
        # even a mistaken cross-route call cannot decrement another circuit.
        with ctl._condition:
            released = other_route.release_claim(claim, ctl._clock())
        assert released is False
        assert first_route.half_open_probes == 1
        assert other_route.half_open_probes == 0

        ctl.release_circuit_probe(claim)
        assert first_route.half_open_probes == 0
    finally:
        ctl.close()
