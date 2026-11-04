"""Tests for streaming tool-name translation (SSE chunked)."""
from __future__ import annotations

import json
import unittest

from gateway.providers.tool_names import ToolNameTranslator
from gateway.providers.tool_name_streaming import StreamingToolNameTranslator


class StreamingToolNameTranslatorTests(unittest.TestCase):
    def test_complete_sse_frame_translated(self):
        translator = ToolNameTranslator()
        translator.add_canonical("muse.write_file")
        stream_trans = StreamingToolNameTranslator(translator)
        
        # Upstream sends aliased name
        chunk = b'data: {"output":[{"type":"function_call","name":"muse_write_file"}]}\n\n'
        result = stream_trans.feed(chunk)
        
        # Client receives canonical name
        self.assertIn(b'"name":"muse.write_file"', result)
        self.assertNotIn(b'"name":"muse_write_file"', result)
    
    def test_incomplete_frame_buffered(self):
        translator = ToolNameTranslator()
        translator.add_canonical("muse.write_file")
        stream_trans = StreamingToolNameTranslator(translator)
        
        # Send incomplete frame
        chunk1 = b'data: {"output":[{"type":"function_call",'
        result1 = stream_trans.feed(chunk1)
        self.assertEqual(result1, b"")  # Buffered
        
        # Complete the frame
        chunk2 = b'"name":"muse_write_file"}]}\n\n'
        result2 = stream_trans.feed(chunk2)
        self.assertIn(b'"name":"muse.write_file"', result2)
    
    def test_name_split_across_chunks(self):
        translator = ToolNameTranslator()
        translator.add_canonical("muse.write_file")
        stream_trans = StreamingToolNameTranslator(translator)
        
        # Name split mid-word across chunks
        chunk1 = b'data: {"output":[{"name":"muse_wri'
        result1 = stream_trans.feed(chunk1)
        self.assertEqual(result1, b"")  # Incomplete event buffered
        
        chunk2 = b'te_file"}]}\n\n'
        result2 = stream_trans.feed(chunk2)
        self.assertIn(b'"name":"muse.write_file"', result2)
    
    def test_multiple_events_in_one_chunk(self):
        translator = ToolNameTranslator()
        translator.add_canonical("muse.write_file")
        translator.add_canonical("muse.read_file")
        stream_trans = StreamingToolNameTranslator(translator)
        
        chunk = (
            b'data: {"output":[{"name":"muse_write_file"}]}\n\n'
            b'data: {"output":[{"name":"muse_read_file"}]}\n\n'
        )
        result = stream_trans.feed(chunk)
        self.assertIn(b'"name":"muse.write_file"', result)
        self.assertIn(b'"name":"muse.read_file"', result)
    
    def test_no_translation_needed_passthrough(self):
        translator = ToolNameTranslator()
        translator.add_canonical("legal_name")
        stream_trans = StreamingToolNameTranslator(translator)
        
        chunk = b'data: {"output":[{"name":"legal_name"}]}\n\n'
        result = stream_trans.feed(chunk)
        # No has_translations, so passthrough
        self.assertEqual(result, chunk)
    
    def test_flush_returns_trailing_bytes(self):
        translator = ToolNameTranslator()
        stream_trans = StreamingToolNameTranslator(translator)
        
        # Send incomplete frame
        chunk = b'data: {"incomplete'
        result = stream_trans.feed(chunk)
        self.assertEqual(result, b"")
        
        # Flush returns buffered bytes
        trailing = stream_trans.flush()
        self.assertEqual(trailing, chunk)
    
    def test_openai_streaming_delta_tool_calls(self):
        translator = ToolNameTranslator()
        translator.add_canonical("muse.write_file")
        stream_trans = StreamingToolNameTranslator(translator)
        
        # OpenAI chat.completions streaming format
        chunk = b'data: {"delta":{"tool_calls":[{"function":{"name":"muse_write_file"}}]}}\n\n'
        result = stream_trans.feed(chunk)
        
        # Verify translation
        data = json.loads(result.decode('utf-8').split('data: ')[1].split('\n\n')[0])
        self.assertEqual(data["delta"]["tool_calls"][0]["function"]["name"], "muse.write_file")
    
    def test_openai_responses_output_format(self):
        translator = ToolNameTranslator()
        translator.add_canonical("muse.write_file")
        stream_trans = StreamingToolNameTranslator(translator)
        
        chunk = b'data: {"output":[{"type":"function_call","name":"muse_write_file"}]}\n\n'
        result = stream_trans.feed(chunk)
        
        data = json.loads(result.decode('utf-8').split('data: ')[1].split('\n\n')[0])
        self.assertEqual(data["output"][0]["name"], "muse.write_file")
    
    def test_anthropic_content_block_format(self):
        translator = ToolNameTranslator()
        translator.add_canonical("muse.write_file")
        stream_trans = StreamingToolNameTranslator(translator)
        
        chunk = b'data: {"content_block":{"type":"tool_use","name":"muse_write_file"}}\n\n'
        result = stream_trans.feed(chunk)
        
        data = json.loads(result.decode('utf-8').split('data: ')[1].split('\n\n')[0])
        self.assertEqual(data["content_block"]["name"], "muse.write_file")
    
    def test_malformed_json_passthrough(self):
        translator = ToolNameTranslator()
        translator.add_canonical("muse.write_file")
        stream_trans = StreamingToolNameTranslator(translator)
        
        # Invalid JSON
        chunk = b'data: {invalid json}\n\n'
        result = stream_trans.feed(chunk)
        # Passed through unchanged
        self.assertEqual(result, chunk)
    
    def test_event_type_preserved(self):
        translator = ToolNameTranslator()
        translator.add_canonical("muse.write_file")
        stream_trans = StreamingToolNameTranslator(translator)
        
        chunk = b'event: message\ndata: {"output":[{"name":"muse_write_file"}]}\n\n'
        result = stream_trans.feed(chunk)
        
        # Event type preserved
        self.assertIn(b'event: message', result)
        self.assertIn(b'"name":"muse.write_file"', result)


if __name__ == "__main__":
    unittest.main()
