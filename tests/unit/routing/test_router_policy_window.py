"""Policy-window direction: the request need is rejected only when it
exceeds the policy window — failing-first.

evaluate_candidate's second context check compared the operands
backwards (policy window against request need), rejecting small
requests under a large policy window while passing oversized ones.
The rejection detail message already describes the intended
direction; the code must match it.
"""

from __future__ import annotations

import sys
from pathlib import Path
from types import SimpleNamespace
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[3]))

from gateway.models.capabilities import ModelCapabilities
from gateway.router.candidate_evaluation import evaluate_candidate
from gateway.router.rejections import REJECT_BUDGET, REJECT_CONTEXT
def _call(request_need, policy_window):
    spec = SimpleNamespace(
        model_id="m",
        provider="p",
        account="a",
        capabilities=ModelCapabilities(
            features=frozenset(), context_window=1_000_000),
    )
    policy = SimpleNamespace(
        required_features=(),
        context_tokens=policy_window,
        max_cost_budget=None,
        is_healthy=lambda _target: True,
    )
    return evaluate_candidate(
        spec=spec,
        target=SimpleNamespace(),
        policy=policy,
        permissions=None,
        permissions_allow=lambda _p, _s: True,
        required_features=(),
        context_tokens=request_need,
        max_cost=None,
    )


class PolicyWindowDirectionTests(unittest.TestCase):
    def test_small_request_under_large_policy_window_passes(self):
        self.assertIsNone(_call(1_000, 128_000))

    def test_request_over_policy_window_rejects(self):
        rejection = _call(200_000, 128_000)
        self.assertIsNotNone(rejection)
        self.assertEqual(rejection.reason, REJECT_CONTEXT)
        self.assertIn("policy window", rejection.detail)

    def test_unknown_request_need_passes(self):
        self.assertIsNone(_call(None, 128_000))

    def test_unset_policy_window_passes(self):
        self.assertIsNone(_call(200_000, None))


if __name__ == "__main__":
    unittest.main()


class HardCostCapTests(unittest.TestCase):
    """LOC-R35 finding 09: hard policy caps use the strictest applicable limit."""

    def _eligibility(self, policy_cap, metadata):
        from types import SimpleNamespace

        return evaluate_candidate(
            spec=SimpleNamespace(
                model_id="m", provider="p", account="a",
                capabilities=SimpleNamespace(
                    metadata=metadata,
                    supports_context=lambda _need: True),
            ),
            target=SimpleNamespace(),
            policy=SimpleNamespace(
                required_features=(), context_tokens=None,
                max_cost_budget=policy_cap,
                is_healthy=lambda _target: True),
            permissions=None,
            permissions_allow=lambda _p, _s: True,
            required_features=(), context_tokens=None, max_cost=None,
        )

    def test_metadata_cap_cannot_relax_hard_policy_cap(self):
        # cost 2 exceeds policy cap 1 even though metadata claims a cap of 3.
        rejection = self._eligibility(
            1.0, {"cost": 2, "max_cost_budget": 3})
        self.assertIsNotNone(rejection)
        assert rejection is not None
        self.assertEqual(rejection.reason, REJECT_BUDGET)

    def test_cost_within_strictest_cap_is_eligible(self):
        self.assertIsNone(self._eligibility(
            1.0, {"cost": 0.5, "max_cost_budget": 3}))
        # Effective cap is min(policy, metadata): 3 vs 5 -> 3.
        self.assertIsNone(self._eligibility(
            5.0, {"cost": 2.5, "max_cost_budget": 3}))
        self.assertIsNotNone(self._eligibility(
            5.0, {"cost": 3.5, "max_cost_budget": 3}))

    def test_malformed_and_missing_costs_ineligible_under_hard_cap(self):
        from gateway.router.rejections import REJECT_BUDGET

        for metadata in ({"cost": "nan"}, {"cost": "bad"}, {"cost": float("nan")},
                         {"cost": -1}, {"cost": True}, {}):
            with self.subTest(metadata=metadata):
                rejection = self._eligibility(1.0, dict(metadata))
                self.assertIsNotNone(rejection)
                self.assertEqual(rejection.reason, REJECT_BUDGET)

    def test_advisory_metadata_without_policy_cap_keeps_prior_behavior(self):
        # No policy cap: malformed or absent estimates stay advisory.
        self.assertIsNone(self._eligibility(None, {"cost": "bad"}))
        self.assertIsNone(self._eligibility(None, {"cost": 2.0}))
        self.assertIsNone(self._eligibility(None, {}))

    def test_exact_boundary_is_eligible(self):
        self.assertIsNone(self._eligibility(1.0, {"cost": 1.0}))


if __name__ == "__main__":
    unittest.main()
