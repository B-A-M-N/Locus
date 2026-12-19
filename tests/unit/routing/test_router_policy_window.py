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
from gateway.router.rejections import REJECT_CONTEXT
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
