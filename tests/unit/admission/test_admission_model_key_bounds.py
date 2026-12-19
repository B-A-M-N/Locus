"""Bounds tests for the LENGTH of model identifiers used as admission state keys.

The cardinality bound (``MAX_TRACKED_MODELS``) bounds how many model keys the
admission controller tracks, not how BIG each key is. Model ids come from the
request body's ``"model"`` field and are client-supplied, so an unbounded key
lets one caller pin unbounded MEMORY in the per-model dicts, the LRU index and
the circuit ids even with a bounded count. ``MAX_MODEL_KEY_LENGTH`` plus the
prefix+hash bounded key closes that gap. These tests drive the public API only.
"""
from __future__ import annotations

import unittest

from gateway.admission import (
    AdmissionController,
    MAX_MODEL_KEY_LENGTH,
    MAX_TRACKED_MODELS,
    MODEL_KEY_PREFIX_LENGTH,
    _bounded_model_state_key,
)
from gateway.config import GatewayConfig


def _config(**overrides) -> GatewayConfig:
    defaults = dict(log_enabled=False)
    defaults.update(overrides)
    return GatewayConfig(**defaults)


class TestModelKeyLengthBounds(unittest.TestCase):
    def test_long_model_identities_do_not_pin_unbounded_memory(self):
        controller = AdmissionController(_config())
        try:
            id_length = 256 * 1024
            distinct = 400
            for i in range(distinct):
                model = (f"long-{i}-" + "x" * id_length)[:id_length + 16]
                controller.record_token_usage(model, 100, 100)
                controller.report_success(model, latency_seconds=0.05)
            # The count bound must still hold.
            self.assertLessEqual(len(controller._model_lru), MAX_TRACKED_MODELS)
            # The real assertion: retained KEY BYTES stay bounded. Each
            # bounded key (<= MODEL_KEY_PREFIX_LENGTH + 1 + 32 chars) is
            # retained as at most TWO distinct strings: the key itself -- one
            # value shared by the per-model dicts, the _model_lru index and
            # RouteCircuit.model -- and the structured circuit id, a JSON
            # string embedding a second copy of the key plus short
            # provider/endpoint framing. Nothing keeps the original 256 KiB
            # id. Pre-fix this same loop retained the raw ids (~400 MiB for
            # 400 x 1 MiB ids, unbounded); the bound must stay far below that.
            max_key_bytes = 2 * MAX_MODEL_KEY_LENGTH + 96
            keyed_state = list(controller._model_lru)
            for attr in controller._MODEL_STATE_DICTS:
                keyed_state.extend(getattr(controller, attr).keys())
            keyed_state.extend(controller._circuits.keys())
            keyed_state.extend(
                route.model for route in controller._circuits.values()
            )
            total_key_bytes = sum(len(key) for key in set(keyed_state))
            self.assertLessEqual(
                total_key_bytes,
                len(controller._model_lru) * max_key_bytes,
                f"retained key bytes {total_key_bytes} exceed "
                f"{len(controller._model_lru)} keys x {max_key_bytes} "
                "(2 value copies per key: the bounded key and its "
                "circuit-id JSON embedding)",
            )
        finally:
            controller.close()

    def test_normal_model_keys_are_unchanged(self):
        controller = AdmissionController(_config())
        try:
            for model in ("glm-5.3-flash", "glm", "claude", "gpt-4o"):
                self.assertEqual(controller._model_key(model), model)
                self.assertEqual(_bounded_model_state_key(model), model)
            ticket = controller.acquire(
                client="codex", priority=1, timeout=1.0, model="glm-5.3-flash"
            )
            self.assertIsNotNone(ticket)
            status = controller.get_status()
            self.assertIn("glm-5.3-flash", status["model_capacity"])
            self.assertEqual(
                status["model_capacity"]["glm-5.3-flash"]["active"], 1
            )
            self.assertEqual(
                status["active_by_model"].get("glm-5.3-flash"), 1
            )
            controller.release("codex", priority=1, model="glm-5.3-flash")
        finally:
            controller.close()

    def test_long_model_keys_are_fixed_length_and_distinct(self):
        common_prefix = "shared-prefix-" + "a" * 200
        id_a = common_prefix + "-alpha" + "x" * 512
        id_b = common_prefix + "-beta" + "y" * 512
        key_a = _bounded_model_state_key(id_a)
        key_b = _bounded_model_state_key(id_b)
        self.assertNotEqual(key_a, key_b)
        for key in (key_a, key_b):
            self.assertLessEqual(len(key), MAX_MODEL_KEY_LENGTH)
            self.assertGreater(
                len(key), MODEL_KEY_PREFIX_LENGTH,
                "bounded key must carry the hash suffix, not just a prefix",
            )
        # Same id maps to the same key (state stability across requests).
        self.assertEqual(key_a, _bounded_model_state_key(id_a))

    def test_long_model_key_does_not_collide_with_a_short_model(self):
        from gateway.runtime.coordinator_attempt_execution import make_target_dispatch_key
        short = "glm-5.3-flash"
        long_id = "glm-5.3-flash" + "#" + "z" * 512
        controller = AdmissionController(_config())
        try:
            self.assertEqual(_bounded_model_state_key(short), short)
            long_key = _bounded_model_state_key(long_id)
            self.assertNotEqual(long_key, short)
            # State-level proof: pausing the long model must not pause the
            # short model's capacity.
            long_target = make_target_dispatch_key("provider", "account", "env", long_id, "/v1")
            short_target = make_target_dispatch_key("provider", "account", "env", short, "/v1")
            controller.report_429(
                retry_after="60", model=long_id, scope="model",
                scope_source="header", target_key=long_target,
            )
            rate_key = controller._model_rate_limit_key(long_id, long_target)
            self.assertGreater(
                controller._model_rate_limits[rate_key].not_before,
                controller._clock(),
            )
            self.assertEqual(controller.retry_readiness(
                "client", 1, short, target_key=short_target)["rejection_reason"], "")
        finally:
            controller.close()

    def test_circuit_ids_do_not_retain_the_long_model(self):
        controller = AdmissionController(_config())
        try:
            id_length = 256 * 1024
            long_id = "huge-" + "x" * id_length
            controller.report_5xx(status=503, model=long_id)
            bounded_key = controller._model_key(long_id)
            self.assertLessEqual(len(bounded_key), MAX_MODEL_KEY_LENGTH)
            for circuit_id, route in controller._circuits.items():
                self.assertNotIn(long_id, circuit_id)
                self.assertLessEqual(len(circuit_id), 1024)
                self.assertEqual(route.model, bounded_key)
                self.assertNotIn(long_id, route.model)
        finally:
            controller.close()

    def test_eviction_still_works_with_long_keys(self):
        controller = AdmissionController(_config())
        try:
            # A live reservation and an OPEN circuit must survive eviction
            # pressure even though their keys are the bounded long-key form.
            held = controller.acquire(
                client="codex", priority=1, timeout=1.0,
                model="live-" + "L" * 512,
            )
            self.assertIsNotNone(held)
            open_model = "open-" + "O" * 512
            # Opening the circuit requires crossing the failure threshold
            # (circuit_breaker_threshold failures inside the breaker window);
            # a single transport error only records one failure and leaves the
            # environment CLOSED (true for short ids too, so this is not a
            # bounded-key regression).
            for _ in range(6):
                controller.report_transport_error(
                    "connection refused", model=open_model
                )
            self.assertEqual(
                controller.get_status()["availability_state"], "OPEN"
            )
            bounded_live = controller._model_key("live-" + "L" * 512)
            bounded_open = controller._model_key(open_model)
            for i in range(3000):
                controller.record_token_usage(f"filler-{i}", 100, 100)
            self.assertLessEqual(len(controller._model_lru), MAX_TRACKED_MODELS)
            # Live reservation survives.
            self.assertEqual(
                controller._active_by_model.get(bounded_live), 1
            )
            self.assertIn(bounded_live, controller._model_limits)
            # OPEN circuit survives and keeps the bounded key.
            self.assertTrue(
                any(
                    route.state == "OPEN" and route.model == bounded_open
                    for route in controller._circuits.values()
                ),
                "OPEN circuit with a bounded long key must survive eviction",
            )
            # Eviction actually evicts: CLOSED bounded-key fillers are gone.
            self.assertNotIn(
                controller._model_key("filler-0"), controller._model_lru
            )
            controller.release("codex", priority=1, model="live-" + "L" * 512)
        finally:
            controller.close()

    def test_upstream_payload_is_untouched(self):
        controller = AdmissionController(_config())
        try:
            # gateway/admission.py never builds or rewrites the upstream
            # request body: the model id is used ONLY as state key material.
            # Prove it structurally -- no method on this controller accepts or
            # returns a serialized body, and the only body it ever sees
            # (estimate_actual_tokens / record_large_request) is used for
            # token estimation and fingerprinting, never stored or transformed
            # into a new payload.
            import inspect
            for name, method in inspect.getmembers(
                AdmissionController, inspect.isfunction
            ):
                body_params = [
                    p for p in method.__code__.co_varnames[:method.__code__.co_argcount]
                    if "body" in p or "payload" in p
                ]
                for param in body_params:
                    self.assertIn(
                        name,
                        {"estimate_actual_tokens", "record_large_request"},
                        f"{name} accepts {param}: only token estimation and "
                        "fingerprinting may see a request body",
                    )
            # The fingerprint path hashes the body with a process-keyed HMAC;
            # it never returns or stores the model string. The only diagnostic
            # that persists model identity ("last_large_request") stores the
            # BOUNDED model key, not the raw id, and the request-level
            # admission diagnostic carries no model identity at all. So the
            # bounded key exists only as internal state and never leaks into
            # anything the controller exposes.
            long_id = "leak-" + "x" * 4096
            result = controller.record_large_request(
                "POST", "/v1/chat/completions", long_id, b'{"messages": []}',
                estimated_tokens=20_000,
            )
            self.assertNotIn(long_id, str(result))
            diagnostic = controller.get_status()["last_large_request"]
            self.assertEqual(diagnostic["model"], controller._model_key(long_id))
            self.assertLessEqual(len(diagnostic["model"]), MAX_MODEL_KEY_LENGTH)
            self.assertNotIn(long_id, str(diagnostic))
            admission_diag = controller.admission_diagnostic("codex", 1, long_id)
            self.assertNotIn(long_id, str(admission_diag))
        finally:
            controller.close()


if __name__ == "__main__":
    unittest.main()
