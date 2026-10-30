import json
import unittest

from gateway.providers.base import AdapterCapabilitiesError, CanonicalRequest, ProviderCredential, ProviderTarget
from gateway.providers.registry import create, resolve_name
from gateway.providers.typesafe import TypeSafeAdapter


class TestTypeSafeDecisions(unittest.TestCase):
    def setUp(self):
        self.adapter = TypeSafeAdapter()
        self.credential = ProviderCredential(secret="typesafe-secret")

    def test_registry_exposes_typesafe_provider(self):
        self.assertEqual(resolve_name("typesafe"), "typesafe")
        self.assertIsInstance(create("typesafe"), TypeSafeAdapter)

    def test_decisions_forward_to_native_systemone_and_preserve_question_id(self):
        request = self.adapter.build_request(
            CanonicalRequest(endpoint="decisions", payload={
                "model": "typesafe/jev-1.14",
                "state": {"objective": "done"},
                "questions": [{"id": "closure", "type": "choice", "instructions": "done?", "criteria": {"COMPLETE": None, "INCOMPLETE": None}}],
            }),
            ProviderTarget(base_url="https://api.typesafe.ai"),
            self.credential,
        )
        self.assertEqual(request.method, "POST")
        self.assertEqual(request.url, "https://api.typesafe.ai/v1/systemone")
        self.assertEqual(request.headers["Authorization"], "Bearer typesafe-secret")
        self.assertEqual(json.loads(request.body), {
            "model": "jev-1.14.0",
            "state": {"objective": "done"},
            "questions": {"closure": {"type": "choice", "instructions": "done?", "criteria": {"COMPLETE": None, "INCOMPLETE": None}}},
        })

    def test_rejects_duplicate_ids_and_non_jev_models_before_dispatch(self):
        base = {"state": {"x": 1}, "questions": [{"id": "q", "type": "noul"}, {"id": "q", "type": "noul"}]}
        for payload in (
            {"model": "typesafe/jev-1.14", **base},
            {"model": "other/model", "state": {"x": 1}, "questions": [{"id": "q", "type": "noul"}]},
        ):
            with self.subTest(payload=payload), self.assertRaises(AdapterCapabilitiesError):
                self.adapter.build_request(
                    CanonicalRequest(endpoint="decisions", payload=payload),
                    ProviderTarget(base_url="https://api.typesafe.ai"),
                    self.credential,
                )

    def test_preserves_official_state_shapes_assets_and_box_questions(self):
        payload = {
            "model": "typesafe/jev-1.14",
            "state": "photo placeholder",
            "questions": {"locate": {"type": "box", "instructions": "Find the object"}},
            "assets": {"photo": {"type": "image", "format": "png", "data_base64": "aW1hZ2U="}},
        }
        request = self.adapter.build_request(
            CanonicalRequest(endpoint="decisions", payload=payload),
            ProviderTarget(base_url="https://api.typesafe.ai"),
            self.credential,
        )
        self.assertEqual(request.headers["TypeSafe-Danger-Zone-Images"], "true")
        self.assertEqual(json.loads(request.body), {
            "model": "jev-1.14.0",
            "state": "photo placeholder",
            "questions": payload["questions"],
            "assets": payload["assets"],
        })

    def test_accepts_sequence_state_and_preserves_model_alias(self):
        request = self.adapter.build_request(
            CanonicalRequest(endpoint="decisions", payload={
                "model": "jev-latest", "state": [{"x": 1}],
                "questions": {"q": {"type": "noul", "instructions": "yes?"}},
            }),
            ProviderTarget(base_url="https://api.typesafe.ai"),
            self.credential,
        )
        self.assertEqual(json.loads(request.body)["model"], "jev-latest")

    def test_forwards_client_typesafe_bearer_when_no_managed_key_is_configured(self):
        request = self.adapter.build_request(
            CanonicalRequest(endpoint="decisions", payload={
                "model": "jev-latest", "state": "hello",
                "questions": {"q": {"type": "noul", "instructions": "yes?"}},
            }, client_headers={"Authorization": "Bearer client-typesafe-key"}),
            ProviderTarget(base_url="https://api.typesafe.ai"),
            ProviderCredential(secret=""),
        )
        self.assertEqual(
            request.headers["Authorization"], "Bearer client-typesafe-key"
        )


if __name__ == "__main__":
    unittest.main()
