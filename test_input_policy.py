from types import SimpleNamespace
import unittest

from gateway.config import GatewayConfig
from gateway.input_policy import evaluate_input_policy
from gateway.security.principal import PrincipalQuota


class InputPolicyTests(unittest.TestCase):
    def test_global_observe_records_exceeded_limit_without_rejecting(self):
        decision = evaluate_input_policy(
            config=GatewayConfig(
                input_guard_mode="observe", input_warn_tokens=64,
                input_hard_limit_tokens=128),
            principal=SimpleNamespace(authenticated=False,
                                      quotas=PrincipalQuota()),
            model_metadata={}, estimated_tokens=200,
        )
        self.assertTrue(decision.warning_exceeded)
        self.assertTrue(decision.hard_limit_exceeded)
        self.assertFalse(decision.reject)
        self.assertEqual(decision.limit_source, "global")

    def test_authenticated_client_limit_overrides_model_and_global(self):
        decision = evaluate_input_policy(
            config=GatewayConfig(input_guard_mode="enforce",
                                 input_hard_limit_tokens=1000),
            principal=SimpleNamespace(authenticated=True,
                quotas=PrincipalQuota(max_input_tokens_per_request=50)),
            model_metadata={"input_token_hard_limit": 500},
            estimated_tokens=51,
        )
        self.assertTrue(decision.reject)
        self.assertEqual(decision.hard_limit, 50)
        self.assertEqual(decision.limit_source, "authenticated_client")

    def test_model_limit_precedes_global_when_client_has_none(self):
        decision = evaluate_input_policy(
            config=GatewayConfig(input_guard_mode="enforce",
                                 input_hard_limit_tokens=1000),
            principal=SimpleNamespace(authenticated=True,
                                      quotas=PrincipalQuota()),
            model_metadata={"input_token_hard_limit": 500},
            estimated_tokens=501,
        )
        self.assertTrue(decision.reject)
        self.assertEqual(decision.hard_limit, 500)
        self.assertEqual(decision.limit_source, "model_capability")


if __name__ == "__main__":
    unittest.main()
