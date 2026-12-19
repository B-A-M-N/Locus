"""Unit tests for tool-name translation (gateway/providers/tool_names.py)."""
from __future__ import annotations

import unittest
import json
import threading

from gateway.providers.base import AdapterCapabilitiesError
from gateway.providers.tool_names import (
    ToolNameTranslator,
    canonical_to_alias,
    is_provider_legal_name,
)


class ToolNameTranslatorTests(unittest.TestCase):
    def test_legal_names_pass_through_unchanged(self):
        translator = ToolNameTranslator()
        legal_names = [
            "write_file",
            "read-file",
            "tool123",
            "a",
            "tool_with_underscores",
            "tool-with-dashes",
        ]
        for name in legal_names:
            alias = translator.add_canonical(name)
            self.assertEqual(alias, name)
            self.assertEqual(translator.get_alias(name), name)
            self.assertEqual(translator.get_canonical(name), name)
    
    def test_dotted_names_become_underscored(self):
        translator = ToolNameTranslator()
        alias = translator.add_canonical("muse.write_file")
        self.assertEqual(alias, "muse_write_file")
        self.assertEqual(translator.get_alias("muse.write_file"), "muse_write_file")
        self.assertEqual(translator.get_canonical("muse_write_file"), "muse.write_file")
        # Translation IS needed (canonical != alias)
        self.assertTrue(translator.has_translations())
    
    def test_multiple_dots_all_replaced(self):
        translator = ToolNameTranslator()
        alias = translator.add_canonical("outer.inner.tool")
        self.assertEqual(alias, "outer_inner_tool")
        self.assertEqual(translator.get_canonical("outer_inner_tool"), "outer.inner.tool")
    
    def test_collision_is_refused(self):
        translator = ToolNameTranslator()
        translator.add_canonical("muse.write_file")  # -> muse_write_file
        # Trying to add "muse_write_file" directly would collide
        with self.assertRaises(AdapterCapabilitiesError) as ctx:
            translator.add_canonical("muse_write_file")
        self.assertIn("muse_write_file", str(ctx.exception))
        self.assertIn("collide", str(ctx.exception).lower())
    
    def test_overlength_name_is_refused(self):
        translator = ToolNameTranslator()
        long_name = "a" * 70  # Over 64-char limit
        with self.assertRaises(AdapterCapabilitiesError) as ctx:
            translator.add_canonical(long_name)
        self.assertIn("64", str(ctx.exception))
    
    def test_illegal_chars_are_rewritten_to_legal_alias(self):
        translator = ToolNameTranslator()
        # Dots and other illegal characters are rewritten, so this now
        # translates instead of refusing.
        self.assertEqual(
            translator.add_canonical("tool.name@domain"), "tool_name_domain")
        self.assertEqual(
            translator.get_canonical("tool_name_domain"), "tool.name@domain")

    def test_invalid_leading_characters_are_prefixed(self):
        cases = {
            "9tool": "t_9tool",
            "_tool": "t__tool",
            "-tool": "t_-tool",
            "123": "t_123",
            "9a.b": "t_9a_b",
            ".tool": "t__tool",
        }
        for canonical, expected in cases.items():
            translator = ToolNameTranslator()
            alias = translator.add_canonical(canonical)
            self.assertEqual(alias, expected, canonical)
            self.assertTrue(is_provider_legal_name(alias), alias)
            self.assertEqual(translator.get_canonical(alias), canonical)
            self.assertTrue(translator.has_translations())

    def test_leading_prefix_collision_is_refused(self):
        translator = ToolNameTranslator()
        translator.add_canonical("9tool")  # -> t_9tool
        with self.assertRaises(AdapterCapabilitiesError) as ctx:
            translator.add_canonical("t_9tool")
        self.assertIn("collide", str(ctx.exception).lower())
    
    def test_empty_name_is_refused(self):
        translator = ToolNameTranslator()
        with self.assertRaises(AdapterCapabilitiesError):
            translator.add_canonical("")
    
    def test_has_translations_detects_changes(self):
        translator = ToolNameTranslator()
        self.assertFalse(translator.has_translations())
        translator.add_canonical("legal_name")
        self.assertFalse(translator.has_translations())  # No change
        translator.add_canonical("muse.write_file")
        self.assertTrue(translator.has_translations())  # Changed
    
    def test_get_mapping(self):
        translator = ToolNameTranslator()
        translator.add_canonical("legal")
        translator.add_canonical("muse.write_file")
        mapping = translator.get_mapping()
        self.assertEqual(mapping, {
            "legal": "legal",
            "muse.write_file": "muse_write_file",
        })

    def test_adapter_translation_is_opt_in_and_request_local(self):
        from gateway.providers.freeinference import FIConfig, FreeInferenceAdapter
        from gateway.providers.base import CanonicalRequest, ProviderCredential, ProviderTarget

        adapter = FreeInferenceAdapter(FIConfig(translate_tool_names=True))
        barrier = threading.Barrier(2)
        results = []

        def build(canonical):
            request = CanonicalRequest(
                endpoint="chat", payload={"model": "m", "tools": [{
                    "type": "function", "name": canonical,
                }]},
            )
            provider_request = adapter.build_request(
                request, ProviderTarget("https://upstream.example"),
                ProviderCredential(secret="test"),
            )
            barrier.wait()
            translator = adapter.current_tool_name_translator()
            results.append((json.loads(provider_request.body)["tools"][0]["name"],
                            translator.get_canonical(
                                json.loads(provider_request.body)["tools"][0]["name"])))

        threads = [threading.Thread(target=build, args=(name,)) for name in (
            "muse.write_file", "metis.read_file")]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertCountEqual(results, [
            ("muse_write_file", "muse.write_file"),
            ("metis_read_file", "metis.read_file"),
        ])

    def test_disabled_adapter_keeps_canonical_name(self):
        from gateway.providers.freeinference import FreeInferenceAdapter
        from gateway.providers.base import CanonicalRequest, ProviderCredential, ProviderTarget
        adapter = FreeInferenceAdapter()
        request = CanonicalRequest(endpoint="chat", payload={
            "model": "m", "tools": [{
                "type": "function", "name": "muse.write_file",
            }],
        })
        provider_request = adapter.build_request(
            request, ProviderTarget("https://upstream.example"),
            ProviderCredential(secret="test"),
        )
        self.assertEqual(
            json.loads(provider_request.body)["tools"][0]["name"],
            "muse.write_file",
        )
        self.assertIsNone(adapter.current_tool_name_translator())

    def test_request_history_and_tool_choice_use_the_same_alias(self):
        from gateway.providers.freeinference import FIConfig, FreeInferenceAdapter
        from gateway.providers.base import CanonicalRequest, ProviderCredential, ProviderTarget

        adapter = FreeInferenceAdapter(FIConfig(translate_tool_names=True))
        payload = {
            "model": "m",
            "tools": [{"type": "function", "name": "muse.write_file"}],
            "tool_choice": {"type": "function", "name": "muse.write_file"},
            "messages": [
                {"role": "assistant", "tool_calls": [{"id": "c1",
                 "type": "function", "function": {
                     "name": "muse.write_file", "arguments": "{}"}}]},
                {"role": "tool", "tool_call_id": "c1",
                 "name": "muse.write_file", "content": "ok"},
            ],
        }
        request = adapter.build_request(
            CanonicalRequest(endpoint="chat", payload=payload),
            ProviderTarget("https://upstream.example"),
            ProviderCredential(secret="test"),
        )
        translated = json.loads(request.body)
        self.assertEqual(translated["tool_choice"]["name"], "muse_write_file")
        self.assertEqual(
            translated["messages"][0]["tool_calls"][0]["function"]["name"],
            "muse_write_file",
        )
        self.assertEqual(translated["messages"][1]["name"], "muse_write_file")


class ProviderLegalNameTests(unittest.TestCase):
    def test_valid_names(self):
        valid = [
            "write_file",
            "read-file",
            "a",
            "Z",
            "tool123",
            "UPPER_CASE",
            "with-dashes",
            "a" * 64,  # Max length
        ]
        for name in valid:
            self.assertTrue(is_provider_legal_name(name), f"{name!r} should be legal")
    
    def test_invalid_names(self):
        invalid = [
            "",  # Empty
            "tool.name",  # Dot
            "tool name",  # Space
            "tool@domain",  # Special char
            "tool/path",  # Slash
            "a" * 65,  # Too long
            "tool.nested.name",  # Multiple dots
            "123",  # Leading digit
            "9tool",  # Leading digit
            "_tool",  # Leading underscore
            "-tool",  # Leading hyphen
            "9a.b",  # Leading digit with dot
        ]
        for name in invalid:
            self.assertFalse(is_provider_legal_name(name), f"{name!r} should be illegal")


class AliasGenerationTests(unittest.TestCase):
    def test_canonical_to_alias_simple(self):
        self.assertEqual(canonical_to_alias("muse.write_file"), "muse_write_file")
        self.assertEqual(canonical_to_alias("already_legal"), "already_legal")
        self.assertEqual(canonical_to_alias("outer.inner.tool"), "outer_inner_tool")
        self.assertEqual(canonical_to_alias(""), "")
        self.assertEqual(canonical_to_alias("9tool"), "t_9tool")
        self.assertEqual(canonical_to_alias("_tool"), "t__tool")
        self.assertEqual(canonical_to_alias("-tool"), "t_-tool")
        self.assertEqual(canonical_to_alias("tool.name@domain"), "tool_name_domain")


if __name__ == "__main__":
    unittest.main()
