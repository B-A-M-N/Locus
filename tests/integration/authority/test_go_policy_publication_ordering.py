"""Pin the publication-ordering contract between the install path and
the operator Go-override lifecycle.

``GenerationPublicationCoordinator``'s Go-policy effect and
``GoOverrideLifecycle._publish_locked`` both read-merge-publish the SAME
override record (in-memory record plus durable intent). They must
serialize on the runtime's mirrored publication lock: without that lock,
an install publishing a policy built from a pre-merge snapshot can land
AFTER an operator publication and silently drop the override its record
and receipt still claim is enforced -- and reconciliation of a pending
(RECONCILE_REQUIRED) transaction can be reordered against the very
publication that settled it.

Lock ordering is one-way (the install holds ``Runtime._lock`` and then
this lock; the lifecycle holds only this lock), so the serialization
introduces no deadlock.
"""
import threading
import time
import types
import unittest
from unittest import mock

from gateway.runtime.generation_publication import (
    GenerationPublicationCoordinator,
)
from gateway.runtime.publication_plan import GenerationPublicationPlan
from gateway.runtime.go_override_lifecycle import (
    COMMITTED,
    GoOverrideLifecycle,
    RECONCILE_REQUIRED,
)


class _GenerationObj:
    def __init__(self):
        self.generation = 1
        self.config = object()


class _Published:
    def __init__(self):
        self.generation = 1
        self.config = object()
        self.credential_manager = None


class _RouteState:
    def __init__(self):
        self._routes = frozenset({"A"})

    def sync_known_environments(self, routes):
        self._routes = frozenset(routes)
        return {"known": sorted(routes)}

    def known_environments(self):
        return set(self._routes)


class _RuntimeDouble:
    def __init__(self, lock):
        self._publication_lock = lock
        self.generation = _GenerationObj()
        self._go_target_overrides = {}
        self.go_capacity_client = object()
        self.go_operator_client = object()
        self._go_policy_receipt = None


def _effect_plan():
    return GenerationPublicationPlan(
        go_policy_required=True,
        previous_controllers={},
        external_credentials={},
        activate_health=lambda: (None, None, "ok"),
        route_state=_RouteState(),
        known_routes=frozenset({"A"}),
        batch_provider_profiles={},
    )


def _lifecycle(runtime, lock):
    handler = types.SimpleNamespace(runtime=runtime)
    return GoOverrideLifecycle(
        handler,
        check_generation=lambda expected: None,
        target_controller=lambda key: types.SimpleNamespace(
            set_target_capacity_override=lambda *a, **k: None,
            clear_target_capacity_override=lambda *a, **k: None),
        durable_audit=lambda *a, **k: True,
        active_generation=lambda: 1,
        publication_lock=lock)


class GoPolicyPublicationOrderingTests(unittest.TestCase):
    """Install vs operator publication: one record, one lock."""

    def test_untyped_plan_is_rejected_before_publication_effects(self):
        runtime = _RuntimeDouble(threading.RLock())
        with self.assertRaisesRegex(TypeError, "validated plan"):
            GenerationPublicationCoordinator(runtime).publish_generation_effects(
                _Published(), {})
        self.assertIsNone(runtime._go_policy_receipt)

    def test_install_effect_publishes_under_the_operator_lock(self):
        # The coordinator's Go effect must hold the SAME lock the
        # operator lifecycle uses for its read-merge-publish, or the
        # two publishers can interleave.
        lock = threading.RLock()
        runtime = _RuntimeDouble(lock)
        probe_held = {}

        def fake_publish(config, generation, target_overrides=None,
                         client=None, operator_client=None):
            def probe():
                # RLock.acquire(blocking=False) fails while another
                # thread holds the lock: prove the coordinator holds it.
                probe_held["held"] = not lock.acquire(blocking=False)
                if not probe_held["held"]:
                    lock.release()
            t = threading.Thread(target=probe)
            t.start()
            t.join(timeout=5.0)
            return {"ok": True}

        with mock.patch(
                "gateway.runtime.generation_publication."
                "publish_go_policy_for_generation", fake_publish):
            GenerationPublicationCoordinator(runtime).publish_generation_effects(
                _Published(), _effect_plan())
        self.assertTrue(probe_held.get("held"),
                        "install Go effect published WITHOUT the operator "
                        "publication lock: a concurrent operator set could "
                        "be lost or reordered")

    def test_operator_publish_cannot_interleave_install_publication(self):
        # While the install's Go publication is in flight, the operator
        # lifecycle's publication must WAIT on the same lock -- never
        # interleave. This is the race that dropped an override when the
        # install's policy was built from a pre-merge snapshot.
        lock = threading.RLock()
        runtime = _RuntimeDouble(lock)
        lifecycle = _lifecycle(runtime, lock)
        events = []
        install_gate = threading.Event()
        install_release = threading.Event()

        def fake_install_publish(config, generation, target_overrides=None,
                                 client=None, operator_client=None):
            events.append("install:start")
            runtime._go_target_overrides["from-install"] = {
                "v": 1, "expires_at": time.time() + 60.0}
            install_gate.set()
            self.assertTrue(install_release.wait(timeout=5.0))
            events.append("install:end")
            return {"ok": True}

        def fake_operator_publish(config, generation, target_overrides=None,
                                  client=None, operator_client=None):
            events.append("operator:start")
            events.append("operator:end")
            return {"ok": True}

        install_done = []

        def install_thread():
            with mock.patch(
                    "gateway.runtime.generation_publication."
                    "publish_go_policy_for_generation",
                    fake_install_publish):
                GenerationPublicationCoordinator(runtime) \
                    .publish_generation_effects(_Published(), _effect_plan())
            install_done.append(True)

        worker = threading.Thread(target=install_thread)
        worker.start()
        self.assertTrue(install_gate.wait(timeout=5.0),
                        "install publication never started")

        with mock.patch(
                "gateway.runtime.go_override_lifecycle."
                "publish_go_policy_for_generation", fake_operator_publish), \
             mock.patch(
                "gateway.runtime.go_override_lifecycle."
                "operator_override_store_configured", lambda: False), \
             mock.patch(
                "gateway.runtime.go_override_lifecycle._authority_client",
                lambda handler, **_kwargs: object()), \
             mock.patch(
                "gateway.runtime.go_override_lifecycle."
                "_operator_authority_client",
                lambda handler, **_kwargs: object()):
            operator_done = []

            def operator_thread():
                # set_override merges the NEW entry into the CURRENT record
                # under the lock, then publishes that merged record (the
                # locked section). Model the real caller: by the time the
                # operator takes the lock, the install's writeback (if any)
                # is already in the record, so it cannot be lost.
                with lock:
                    merged = dict(runtime._go_target_overrides)
                    merged["operator-x"] = {"limit": 3}
                    lifecycle._publish_locked(merged)
                operator_done.append(True)

            t_operator = threading.Thread(target=operator_thread)
            t_operator.start()
            # The operator publication must BLOCK while the install
            # publication is still in flight.
            t_operator.join(timeout=0.3)
            self.assertFalse(operator_done,
                             "operator publication interleaved the in-flight "
                             "install publication: lock serialization broken")
            install_release.set()
            t_operator.join(timeout=5.0)
            worker.join(timeout=5.0)
            self.assertTrue(operator_done and install_done)

        self.assertEqual(
            events,
            ["install:start", "install:end",
             "operator:start", "operator:end"],
            "publication events reordered: %r" % (events,))
        # No lost update: the install's record writeback and the
        # operator's published entry must BOTH survive.
        self.assertIn("from-install", runtime._go_target_overrides)
        self.assertIn("operator-x", runtime._go_target_overrides)

    def test_reconcile_pending_waits_for_install_publication(self):
        # Retiring a RECONCILE_REQUIRED marker must not interleave the
        # install's Go publication: the marker names intent whose
        # reconciliation is proven by a VERIFIED publication, so the
        # retirement serializes on the same publication lock.
        lock = threading.RLock()
        runtime = _RuntimeDouble(lock)
        lifecycle = _lifecycle(runtime, lock)
        lifecycle._mark("tgt", RECONCILE_REQUIRED, target_id="tgt", limit=3)
        events = []
        install_gate = threading.Event()
        install_release = threading.Event()

        def fake_install_publish(config, generation, target_overrides=None,
                                 client=None, operator_client=None):
            events.append("install:start")
            install_gate.set()
            self.assertTrue(install_release.wait(timeout=5.0))
            events.append("install:end")
            return {"ok": True}

        def install_thread():
            with mock.patch(
                    "gateway.runtime.generation_publication."
                    "publish_go_policy_for_generation",
                    fake_install_publish):
                GenerationPublicationCoordinator(runtime) \
                    .publish_generation_effects(_Published(), _effect_plan())

        worker = threading.Thread(target=install_thread)
        worker.start()
        self.assertTrue(install_gate.wait(timeout=5.0))

        reconcile_done = []

        def reconcile_thread():
            report = lifecycle.reconcile_pending()
            reconcile_done.append(report)

        t_reconcile = threading.Thread(target=reconcile_thread)
        t_reconcile.start()
        t_reconcile.join(timeout=0.3)
        self.assertFalse(reconcile_done,
                         "reconcile_pending retired markers while the install "
                         "publication was still in flight: serialization broken")
        install_release.set()
        t_reconcile.join(timeout=5.0)
        worker.join(timeout=5.0)
        self.assertTrue(reconcile_done)
        self.assertEqual(
            events, ["install:start", "install:end"],
            "install publication interrupted: %r" % (events,))
        # The marker is retired only after the publication completed.
        self.assertEqual(
            reconcile_done[0]["reconciled"]["tgt"]["state"],
            RECONCILE_REQUIRED)
        self.assertEqual(lifecycle.snapshot()["pending"], {})

    def test_install_merges_operator_record_into_its_policy(self):
        # An install racing a pending override must publish the merged
        # record (in-memory wins, durable supplies the rest): the
        # operator override is visible to the install's publication.
        lock = threading.RLock()
        runtime = _RuntimeDouble(lock)
        runtime._go_target_overrides = {"operator-x": {"limit": 3}}
        seen = {}

        def fake_publish(config, generation, target_overrides=None,
                         client=None, operator_client=None):
            seen["overrides"] = dict(target_overrides or {})
            return {"ok": True}

        with mock.patch(
                "gateway.runtime.generation_publication."
                "publish_go_policy_for_generation", fake_publish), \
             mock.patch(
                "gateway.runtime.capacity_overrides.load_operator_overrides",
                lambda: {"operator-x": {"limit": 3}}):
            GenerationPublicationCoordinator(runtime).publish_generation_effects(
                _Published(), _effect_plan())
        self.assertEqual(seen["overrides"].get("operator-x"), {"limit": 3},
                         "install published a policy WITHOUT the operator "
                         "override its record carries")

    # -- Section Y resolved: the install publication IS the settle event --

    def test_verified_install_publication_retires_pending_markers(self):
        # The wiring decision (ledger section Y): a successful install
        # Go publication (verified readback) settles every pending
        # override ambiguity, so the coordinator must retire the
        # RECONCILE_REQUIRED markers through the runtime-registered
        # lifecycle owner, under the same publication lock.
        lock = threading.RLock()
        runtime = _RuntimeDouble(lock)
        lifecycle = _lifecycle(runtime, lock)
        runtime._go_override_lifecycle = lifecycle
        lifecycle._mark("tgt", RECONCILE_REQUIRED, target_id="tgt", limit=3)
        lifecycle._mark("other", COMMITTED, target_id="other")

        with mock.patch(
                "gateway.runtime.generation_publication."
                "publish_go_policy_for_generation", lambda *a, **k: {"ok": 1}):
            GenerationPublicationCoordinator(runtime).publish_generation_effects(
                _Published(), _effect_plan())
        report = lifecycle.snapshot()
        self.assertEqual(report["pending"], {},
                         "a VERIFIED install publication did not retire the "
                         "RECONCILE_REQUIRED marker")

    def test_failed_install_publication_keeps_pending_markers(self):
        # A FAILED publication proves nothing: the marker's ambiguity is
        # unresolved and must stay pending (and the failure latches).
        lock = threading.RLock()
        runtime = _RuntimeDouble(lock)
        lifecycle = _lifecycle(runtime, lock)
        runtime._go_override_lifecycle = lifecycle
        lifecycle._mark("tgt", RECONCILE_REQUIRED, target_id="tgt", limit=3)

        def boom(config, generation, target_overrides=None,
                 client=None, operator_client=None):
            raise RuntimeError("sidecar down")

        with mock.patch(
                "gateway.runtime.generation_publication."
                "publish_go_policy_for_generation", boom):
            with self.assertRaises(Exception) as caught:
                GenerationPublicationCoordinator(runtime) \
                    .publish_generation_effects(_Published(), _effect_plan())
        self.assertIn("go_policy_publication", str(caught.exception))
        self.assertIn("tgt", lifecycle.snapshot()["pending"],
                      "a FAILED publication retired the pending marker: it "
                      "invented an outcome the sidecar never verified")


if __name__ == "__main__":
    unittest.main()
