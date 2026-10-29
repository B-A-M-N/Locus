"""Bounds tests for gateway.security.auth identity-keyed state.

Why: in cooperative identity mode the client label is caller-controlled
(`X-FI-Local-Client` or a path-derived default), so `PrincipalResolver`'s
per-identity audit and rate-window maps were previously unbounded — the same
defect class as the P1 finding about model-state dictionaries in
`gateway/admission.py`. These tests lock in the LRU bound
(`MAX_TRACKED_IDENTITIES`, matching `MAX_TRACKED_CLIENTS`), the consistency
of the two maps under eviction, the recency-refresh semantics, and — most
importantly — that the bounded state did not change the rate limiter's
contract (exactly N requests per sliding 60-second window, no
double-counting).
"""

from __future__ import annotations

import threading
import unittest

from gateway.security import QuotaExceeded, PrincipalResolver
from gateway.security.auth import MAX_TRACKED_IDENTITIES


class FakeClock:
    """Deterministic clock for rate-window tests."""

    def __init__(self, start: float = 1000.0) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class TestIdentityStateBounds(unittest.TestCase):
    def test_unbounded_identities_do_not_grow_state(self) -> None:
        resolver = PrincipalResolver()
        for i in range(4 * MAX_TRACKED_IDENTITIES):
            principal = resolver.resolve_cooperative(f"attacker-label-{i}")
            resolver.check_rate_limit(principal)
        # Slack exists because eviction is deferred until the cap is EXCEEDED
        # (the house pattern in gateway/admission.py), so the maps may sit at
        # exactly the cap; they must never exceed it by more than the single
        # entry that triggers the eviction check.
        slack = 2
        self.assertLessEqual(len(resolver._audit), MAX_TRACKED_IDENTITIES + slack)
        self.assertLessEqual(
            len(resolver._rate_windows), MAX_TRACKED_IDENTITIES + slack
        )

    def test_audit_and_rate_windows_stay_consistent(self) -> None:
        resolver = PrincipalResolver()
        for i in range(2 * MAX_TRACKED_IDENTITIES):
            resolver.resolve_cooperative(f"label-{i}")
            resolver.check_rate_limit(resolver.resolve_cooperative(f"label-{i}"))
        self.assertEqual(set(resolver._audit), set(resolver._rate_windows))

    def test_recency_is_refreshed_on_use(self) -> None:
        resolver = PrincipalResolver()
        hot = "hot-identity"
        hot_touched = 0
        # Interleave uses of `hot` with the filler flood: each touch re-inserts
        # the identity at the MRU end, so it survives while untouched fillers
        # scroll out through the LRU head.
        for i in range(MAX_TRACKED_IDENTITIES + 50):
            resolver.resolve_cooperative(f"filler-{i}")
            if i % 50 == 0:
                resolver.resolve_cooperative(hot)
                hot_touched += 1
        self.assertIn(hot, resolver._audit)
        self.assertIn(hot, resolver._rate_windows)
        self.assertNotIn("filler-0", resolver._audit)
        self.assertNotIn("filler-0", resolver._rate_windows)
        # The hot identity kept the SAME audit object, still accumulating.
        self.assertEqual(resolver._audit[hot].request_count, hot_touched)

    def test_rate_limit_semantics_are_unchanged(self) -> None:
        clock = FakeClock()
        resolver = PrincipalResolver(
            default_quotas={"max_requests_per_minute": 4}, now=clock
        )
        allowed = 0
        for _ in range(4):
            principal = resolver.resolve_authenticated("u", "cred")
            resolver.check_rate_limit(principal)
            allowed += 1
        self.assertEqual(allowed, 4)
        self.assertEqual(len(resolver._rate_windows["u"]), 4)
        with self.assertRaises(QuotaExceeded):
            resolver.check_rate_limit(resolver.resolve_authenticated("u", "cred"))

        # Limit of 1: first succeeds, second raises.
        one = PrincipalResolver(
            default_quotas={"max_requests_per_minute": 1}, now=clock
        )
        one.check_rate_limit(one.resolve_cooperative("x"))
        with self.assertRaises(QuotaExceeded):
            one.check_rate_limit(one.resolve_cooperative("x"))

        # The window slides after 60 seconds: requests permitted again.
        clock.advance(61.0)
        resolver.check_rate_limit(resolver.resolve_authenticated("u", "cred"))
        self.assertEqual(len(resolver._rate_windows["u"]), 1)

    def test_audit_request_count_accumulates_for_a_live_identity(self) -> None:
        resolver = PrincipalResolver()
        first = resolver.resolve_cooperative("steady")
        for _ in range(99):
            audit = resolver.resolve_cooperative("steady").audit
        self.assertIs(audit, first.audit)
        self.assertEqual(audit.request_count, 100)

    def test_evicted_identity_starts_fresh(self) -> None:
        resolver = PrincipalResolver()
        before = resolver.resolve_cooperative("ephemeral")
        self.assertEqual(before.audit.request_count, 1)
        # Push enough distinct identities through to evict "ephemeral".
        for i in range(MAX_TRACKED_IDENTITIES + 10):
            resolver.resolve_cooperative(f"pressure-{i}")
        self.assertNotIn("ephemeral", resolver._audit)
        # Returning after eviction neither raises nor reuses the old entry.
        again = resolver.resolve_cooperative("ephemeral")
        self.assertEqual(again.audit.request_count, 1)
        self.assertGreater(again.audit.first_seen, 0.0)
        self.assertIsNot(again.audit, before.audit)

    def test_concurrent_use_is_safe(self) -> None:
        resolver = PrincipalResolver()
        errors = []

        def worker(worker_id: int) -> None:
            try:
                for i in range(300):
                    identity = f"w{worker_id}-client-{i}"
                    principal = resolver.resolve_cooperative(identity)
                    resolver.check_rate_limit(principal)
            except Exception as exc:  # pragma: no cover - failure reporting
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=(w,)) for w in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(errors, [])
        slack = 4
        self.assertLessEqual(len(resolver._audit), MAX_TRACKED_IDENTITIES + slack)
        self.assertLessEqual(
            len(resolver._rate_windows), MAX_TRACKED_IDENTITIES + slack
        )
        self.assertEqual(set(resolver._audit), set(resolver._rate_windows))

    def test_authenticated_mode_is_unaffected(self) -> None:
        resolver = PrincipalResolver(
            permissions_by_client={"alice": ("traffic:use",)},
            quotas_by_client={"alice": {"max_requests_per_minute": 0}},
        )
        for _ in range(50):
            principal = resolver.resolve_authenticated("alice", "cred-1")
            resolver.check_rate_limit(principal)
        self.assertEqual(len(resolver._audit), 1)
        self.assertEqual(len(resolver._rate_windows), 1)
        self.assertEqual(resolver._audit["alice"].request_count, 50)


if __name__ == "__main__":
    unittest.main()
