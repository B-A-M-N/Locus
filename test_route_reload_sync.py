"""P1-9: route administration follows hot reload.

Reloading the runtime generation must publish the administrable route
set with the transition: added environments become administrable and
dispatchable, removed ones are refused (no stale binding stays
executable), and operator disables carry forward for retained routes.
Removal clears an operator disable by definition; a re-added route
starts enabled with monotonic version history.
"""
import threading
import unittest

from gateway.credentials import route_state


class RouteReloadSyncTests(unittest.TestCase):
    def setUp(self):
        self._previous = route_state.known_environments()
        route_state.register_known_environments(set())

    def tearDown(self):
        for env in ("rel-a", "rel-b", "rel-c"):
            try:
                route_state.enable_route(env)
            except Exception:
                pass
        route_state.register_known_environments(self._previous)

    def test_reload_add_makes_route_administrable(self):
        route_state.sync_known_environments({"rel-a"})
        result = route_state.disable_route("rel-a", "hold")
        self.assertTrue(result["changed"])
        # Dispatch authorization sees the newly added route.
        self.assertRaises(route_state.RouteDisabledError,
                          route_state.require_route_enabled, "rel-a")

    def test_reload_remove_retires_route(self):
        route_state.sync_known_environments({"rel-a", "rel-b"})
        out = route_state.sync_known_environments({"rel-a"})
        self.assertEqual(out["removed"], ["rel-b"])
        self.assertRaises(route_state.RouteDisabledError,
                          route_state.require_route_enabled, "rel-b")
        with self.assertRaises(route_state.UnknownRouteError):
            route_state.disable_route("rel-b", "late hold")

    def test_disabled_state_carried_forward_for_retained(self):
        route_state.sync_known_environments({"rel-a", "rel-b"})
        route_state.disable_route("rel-a", "operator hold")
        out = route_state.sync_known_environments({"rel-a", "rel-c"})
        self.assertEqual(out["retained_disabled"], ["rel-a"])
        self.assertRaises(route_state.RouteDisabledError,
                          route_state.require_route_enabled, "rel-a")
        # Generation passes but the dispatch record is unchanged.
        record = route_state.route_disabled("rel-a")
        self.assertTrue(record[0])
        self.assertEqual(record[1], "operator hold")

    def test_removed_then_recreated_starts_enabled(self):
        route_state.sync_known_environments({"rel-a"})
        first = route_state.disable_route("rel-a", "hold")
        route_state.sync_known_environments(set())
        route_state.sync_known_environments({"rel-a"})
        # Removal cleared the disable; the route dispatches again.
        route_state.require_route_enabled("rel-a")
        # Version history is monotonic, never restarted.
        second = route_state.disable_route("rel-a", "hold again")
        self.assertGreater(second["version"], first["version"])

    def test_rejected_reload_leaves_registry_unchanged(self):
        route_state.sync_known_environments({"rel-a"})
        route_state.disable_route("rel-a", "hold")
        before = route_state.disabled_snapshot()
        # A rejected candidate never reaches sync: simulate by syncing
        # the identical set a failed reload would have kept.
        route_state.sync_known_environments({"rel-a"})
        self.assertEqual(route_state.disabled_snapshot(), before)

    def test_concurrent_disable_sync_dispatch(self):
        route_state.sync_known_environments({"rel-a", "rel-b"})
        errors = []

        def disabler():
            try:
                for _ in range(50):
                    route_state.disable_route("rel-a", "race")
                    route_state.enable_route("rel-a")
            except Exception as exc:  # pragma: no cover
                errors.append(exc)

        def syncer():
            try:
                for _ in range(50):
                    route_state.sync_known_environments(
                        {"rel-a", "rel-b"})
            except Exception as exc:  # pragma: no cover
                errors.append(exc)

        def dispatcher():
            try:
                for _ in range(200):
                    try:
                        route_state.require_route_enabled("rel-a")
                    except route_state.RouteDisabledError:
                        pass
            except Exception as exc:  # pragma: no cover
                errors.append(exc)

        threads = ([threading.Thread(target=disabler) for _ in range(2)]
                   + [threading.Thread(target=syncer) for _ in range(2)]
                   + [threading.Thread(target=dispatcher)
                      for _ in range(4)])
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=60)
        self.assertFalse([t for t in threads if t.is_alive()])
        self.assertEqual(errors, [])


if __name__ == "__main__":
    unittest.main()
