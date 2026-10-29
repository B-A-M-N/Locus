"""Synthetic contract tests for Meta Model API routing metadata."""

from __future__ import annotations

import json
import unittest

from gateway.providers import create, provider_names
from gateway.providers.base import (
    AuthScheme,
    CanonicalRequest,
    ProviderCredential,
    ProviderTarget,
)
from gateway.providers.meta_model_api import MetaModelApiAdapter


class TestMetaModelApiAdapter(unittest.TestCase):
    def test_distinct_registry_identity(self):
        self.assertIsInstance(create("meta_model_api"), MetaModelApiAdapter)
        self.assertIsInstance(create("meta-model-api"), MetaModelApiAdapter)
        self.assertIn("meta_model_api", provider_names())

    def test_native_responses_endpoint_and_bearer_key(self):
        adapter = MetaModelApiAdapter()
        request = CanonicalRequest(
            endpoint="responses",
            model="muse-spark-1.3-contributor",
            stream=True,
            payload={
                "model": "muse-spark-1.3-contributor",
                "input": [{"role": "user", "content": "synthetic"}],
                "stream": True,
            },
        )
        outbound = adapter.build_request(
            request,
            ProviderTarget(base_url="https://api.meta.ai"),
            ProviderCredential(secret="test-meta-key"),
        )

        self.assertEqual(outbound.url, "https://api.meta.ai/v1/responses")
        self.assertEqual(
            outbound.headers["Authorization"], "Bearer test-meta-key"
        )
        self.assertEqual(
            json.loads(outbound.body)["model"], "muse-spark-1.3-contributor"
        )
        self.assertEqual(adapter.capabilities().auth_scheme, AuthScheme.BEARER)
        self.assertFalse(adapter.capabilities().features.__contains__("reasoning"))


if __name__ == "__main__":
    unittest.main()
