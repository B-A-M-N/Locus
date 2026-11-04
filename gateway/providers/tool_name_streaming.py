"""Streaming tool-name translation for SSE responses.

Tool names can be split across SSE chunk boundaries. This module provides
incremental translation that handles partial frames correctly, mirroring the
sliding-window approach of gateway/security/secrets.py::StreamingRedactor.
"""
from __future__ import annotations

import json
from typing import Optional

from gateway.streaming_sse import _find_sse_boundary, _parse_sse_event
from gateway.providers.tool_names import ToolNameTranslator


class StreamingToolNameTranslator:
    """Incremental tool-name translation for chunked SSE streams.
    
    Usage (mirrors StreamingRedactor):
        translator = StreamingToolNameTranslator(name_map)
        for chunk in upstream_chunks:
            translated = translator.feed(chunk)
            write_downstream(translated)
        trailing = translator.flush()
        write_downstream(trailing)
    
    The translator buffers incomplete SSE events and translates tool names
    in the data field when complete events are available.
    """
    
    def __init__(self, name_translator: ToolNameTranslator) -> None:
        self.name_translator = name_translator
        self._carry = b""
    
    def feed(self, chunk: bytes) -> bytes:
        """Process one chunk and return translated complete SSE events.
        
        Incomplete events are buffered until the next feed() call.
        """
        if not chunk:
            return b""
        
        # Append to carry from previous chunk
        buffered = self._carry + chunk
        
        # Drain every complete event. A chunk can contain several frames; the
        # SSE boundary helper returns the first boundary, so a single call
        # would leave later complete events in carry until another read (or
        # flush them untranslated at EOF).
        output = bytearray()
        pos = 0
        while pos < len(buffered):
            boundary_result = _find_sse_boundary(buffered, start=pos)
            if boundary_result is None:
                break
            event_end, sep_len = boundary_result
            boundary = event_end + sep_len
            output.extend(self._translate_sse_bytes(buffered[pos:boundary]))
            pos = boundary
        self._carry = buffered[pos:]
        return bytes(output)
    
    def flush(self) -> bytes:
        """Return any buffered trailing bytes without translation.
        
        Called at end of stream. Trailing incomplete events are passed
        through as-is (best effort for malformed streams).
        """
        trailing = self._carry
        self._carry = b""
        return trailing
    
    def _translate_sse_bytes(self, sse_bytes: bytes) -> bytes:
        """Translate tool names in complete SSE events."""
        if not sse_bytes or not self.name_translator.has_translations():
            return sse_bytes
        
        # Process all complete events
        output = bytearray()
        pos = 0
        
        while pos < len(sse_bytes):
            # Find next event boundary from current position
            boundary_result = _find_sse_boundary(sse_bytes, start=pos)
            if boundary_result is None:
                # No more complete events
                output.extend(sse_bytes[pos:])
                break
            
            # boundary_result gives positions from the START of sse_bytes, not from pos
            event_end, sep_len = boundary_result
            # The frame starts at pos and ends at event_end + sep_len
            frame = sse_bytes[pos:event_end + sep_len]
            
            # Try to parse and translate
            try:
                translated = self._translate_sse_frame(frame)
                output.extend(translated)
            except Exception:
                # Parse/translate failure: pass through unchanged
                output.extend(frame)
            
            pos = event_end + sep_len
        
        return bytes(output)
    
    def _translate_sse_frame(self, frame: bytes) -> bytes:
        """Translate tool names in one SSE frame."""
        # Parse the event
        parsed = _parse_sse_event(frame)
        event_type = parsed.get("event", "")
        data_text = parsed.get("data", "")
        
        # Only translate data events with JSON payloads
        if not data_text:
            return frame
        
        # Parse JSON data
        try:
            data = json.loads(data_text)
        except (json.JSONDecodeError, ValueError):
            return frame
        
        # Translate tool names in the data
        if not isinstance(data, dict):
            return frame
        
        translated = self._translate_json_data(data)
        if translated is data:
            # No changes
            return frame
        
        # Rebuild the SSE frame with translated data
        return self._rebuild_sse_frame(event_type, translated)
    
    def _translate_json_data(self, data: dict) -> dict:
        """Translate tool names in JSON data (OpenAI/Anthropic structures)."""
        changed = False
        result = dict(data)
        
        # OpenAI chat.completions streaming: delta.tool_calls[].function.name
        if "delta" in result:
            delta = result["delta"]
            if isinstance(delta, dict) and "tool_calls" in delta:
                tool_calls = delta["tool_calls"]
                if isinstance(tool_calls, list):
                    new_calls = []
                    for call in tool_calls:
                        if isinstance(call, dict):
                            new_call = dict(call)
                            if "function" in new_call:
                                func = new_call["function"]
                                if isinstance(func, dict) and "name" in func:
                                    alias = func["name"]
                                    canonical = self.name_translator.get_canonical(alias)
                                    if canonical != alias:
                                        new_func = dict(func)
                                        new_func["name"] = canonical
                                        new_call["function"] = new_func
                                        changed = True
                            new_calls.append(new_call)
                        else:
                            new_calls.append(call)
                    if changed:
                        new_delta = dict(delta)
                        new_delta["tool_calls"] = new_calls
                        result["delta"] = new_delta
        
        # OpenAI chat.completions non-streaming: choices[].message.tool_calls[].function.name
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
                                                    canonical = self.name_translator.get_canonical(alias)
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
                        # Translate if name exists (regardless of type field)
                        if "name" in new_item:
                            alias = new_item["name"]
                            if isinstance(alias, str):
                                canonical = self.name_translator.get_canonical(alias)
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
                        # Translate if name exists (regardless of type field)
                        if "name" in new_block:
                            alias = new_block["name"]
                            if isinstance(alias, str):
                                canonical = self.name_translator.get_canonical(alias)
                                if canonical != alias:
                                    new_block["name"] = canonical
                                    changed = True
                        new_content.append(new_block)
                    else:
                        new_content.append(block)
                if changed:
                    result["content"] = new_content
        
        # Anthropic streaming delta: content_block.name (tool_use)
        if "content_block" in result:
            block = result["content_block"]
            if isinstance(block, dict) and "name" in block:
                alias = block["name"]
                if isinstance(alias, str):
                    canonical = self.name_translator.get_canonical(alias)
                    if canonical != alias:
                        new_block = dict(block)
                        new_block["name"] = canonical
                        result["content_block"] = new_block
                        changed = True
        
        return result if changed else data
    
    def _rebuild_sse_frame(self, event_type: Optional[str], data: dict) -> bytes:
        """Rebuild an SSE frame with translated data."""
        lines = []
        if event_type:
            lines.append(f"event: {event_type}")
        lines.append(f"data: {json.dumps(data, separators=(',', ':'))}")
        return ('\n'.join(lines) + '\n\n').encode('utf-8')
