"""Buffered tool-name translation for non-streaming responses.

Only the tool-name string token is rewritten; the body's original JSON
formatting, escape style, key ordering, and non-ASCII bytes are preserved
because the replacement is spliced into the original buffer rather than
re-serialized. See gateway/providers/tool_name_bytes.py.
"""
from __future__ import annotations

from gateway.providers.tool_name_bytes import translate_json_bytes
from gateway.providers.tool_names import ToolNameTranslator


def translate_buffered_body(
    body: bytes,
    name_translator: ToolNameTranslator,
) -> bytes:
    """Translate tool names in a buffered JSON response body.

    Returns the body byte-identically if no translation is needed, the body
    is not valid JSON, or the JSON structure holds no tool-call names.
    """
    if not body or not name_translator.has_translations():
        return body
    return translate_json_bytes(body, name_translator)


__all__ = ["translate_buffered_body"]
