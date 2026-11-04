"""Buffered tool-name translation for non-streaming responses."""
from __future__ import annotations

import json
from typing import Any, Dict

from gateway.providers.tool_names import ToolNameTranslator


def translate_buffered_body(
    body: bytes,
    name_translator: ToolNameTranslator,
) -> bytes:
    """Translate tool names in a buffered JSON response body.
    
    Returns the body unchanged if:
    - No translations are needed
    - The body is not valid JSON
    - The JSON structure doesn't contain tool calls
    """
    if not body or not name_translator.has_translations():
        return body
    
    # Parse JSON
    try:
        data = json.loads(body)
    except (json.JSONDecodeError, ValueError):
        return body
    
    if not isinstance(data, dict):
        return body
    
    # Translate tool names
    translated = _translate_json_data(data, name_translator)
    if translated is data:
        # No changes
        return body
    
    # Re-serialize
    return json.dumps(translated, separators=(',', ':')).encode('utf-8')


def _translate_json_data(data: dict, translator: ToolNameTranslator) -> dict:
    """Translate tool names in JSON data (OpenAI/Anthropic structures).
    
    Returns the same object if no translations were made.
    """
    changed = False
    result = dict(data)
    
    # OpenAI chat.completions: choices[].message.tool_calls[].function.name
    if "choices" in result:
        choices = result["choices"]
        if isinstance(choices, list):
            new_choices = []
            for choice in choices:
                if isinstance(choice, dict):
                    new_choice = dict(choice)
                    if "message" in new_choice:
                        message = new_choice["message"]
                        if isinstance(message, dict) and "tool_calls" in message:
                            tool_calls = message["tool_calls"]
                            if isinstance(tool_calls, list):
                                new_calls = []
                                for call in tool_calls:
                                    if isinstance(call, dict):
                                        new_call = dict(call)
                                        if "function" in new_call:
                                            func = new_call["function"]
                                            if isinstance(func, dict) and "name" in func:
                                                alias = func["name"]
                                                canonical = translator.get_canonical(alias)
                                                if canonical != alias:
                                                    new_func = dict(func)
                                                    new_func["name"] = canonical
                                                    new_call["function"] = new_func
                                                    changed = True
                                        new_calls.append(new_call)
                                    else:
                                        new_calls.append(call)
                                if changed:
                                    new_message = dict(message)
                                    new_message["tool_calls"] = new_calls
                                    new_choice["message"] = new_message
                    new_choices.append(new_choice)
                else:
                    new_choices.append(choice)
            if changed:
                result["choices"] = new_choices
    
    # OpenAI Responses: output[].name (function_call)
    if "output" in result:
        output = result["output"]
        if isinstance(output, list):
            new_output = []
            for item in output:
                if isinstance(item, dict):
                    new_item = dict(item)
                    # Translate if name exists
                    if "name" in new_item:
                        alias = new_item["name"]
                        if isinstance(alias, str):
                            canonical = translator.get_canonical(alias)
                            if canonical != alias:
                                new_item["name"] = canonical
                                changed = True
                    new_output.append(new_item)
                else:
                    new_output.append(item)
            if changed:
                result["output"] = new_output
    
    # Anthropic messages: content[].name (tool_use)
    if "content" in result:
        content = result["content"]
        if isinstance(content, list):
            new_content = []
            for block in content:
                if isinstance(block, dict):
                    new_block = dict(block)
                    # Translate if name exists
                    if "name" in new_block:
                        alias = new_block["name"]
                        if isinstance(alias, str):
                            canonical = translator.get_canonical(alias)
                            if canonical != alias:
                                new_block["name"] = canonical
                                changed = True
                    new_content.append(new_block)
                else:
                    new_content.append(block)
            if changed:
                result["content"] = new_content
    
    return result if changed else data
