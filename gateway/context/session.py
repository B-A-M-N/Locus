"""Operational cooperative client context session lifecycle (LOC-R30-008, R30-009).

Connects ``ImmutablePrefixContextBuilder``, ``ClientArtifactStore``,
``compress_tool_output``, ``deduplicate_file_read``, and
``evaluate_compaction_advice`` into a single runnable multi-turn agent loop.
"""
from __future__ import annotations

from decimal import Decimal
import hashlib
from typing import Any, Mapping

from gateway.context.client_contract import (
    ClientArtifactStore,
    ClientContextMetadata,
    CompressedToolOutput,
    ContextEventKind,
    ImmutablePrefixContextBuilder,
    compress_tool_output,
    deduplicate_file_read,
)
from gateway.context.compaction_advice import (
    CompactionAction,
    CompactionAdvice,
    ContextForecast,
    evaluate_compaction_advice,
)
from gateway.router.cache_economics import CachePricingRates


class CooperativeContextSession:
    """Client-side multi-turn context manager with immutable prefixes and recovery."""

    def __init__(
        self,
        *,
        session_id: str,
        principal_id: str,
        workspace_id: str,
        system_prompt: str,
        tools_schema: str = "",
        artifact_store: ClientArtifactStore | None = None,
    ) -> None:
        self.session_id = str(session_id)
        self.principal_id = str(principal_id)
        self.workspace_id = str(workspace_id)
        self.artifact_store = artifact_store or ClientArtifactStore()
        self.builder = ImmutablePrefixContextBuilder()
        self.context_generation = 1
        self.turn_number = 0
        self.active_context_min_turn = 1
        self.compaction_count = 0
        self._last_event = ContextEventKind.APPEND
        self._prior_reads: dict[tuple[str, str, int, int], tuple[str, int, str]] = {}
        self.messages: list[dict[str, str]] = []
        self.total_compression_tokens_saved = 0

        self._system_seg = self.builder.append_segment(
            segment_id="system", kind="system", content=system_prompt, seal=True
        )
        self.messages.append({"role": "system", "content": system_prompt})
        self._tools_seg = None
        if tools_schema:
            self._tools_seg = self.builder.append_segment(
                segment_id="tools", kind="tools", content=tools_schema, seal=True
            )

    @property
    def current_tokens(self) -> int:
        return sum(seg.token_count for seg in self.builder.segments)

    def append_user_turn(self, content: str) -> None:
        self.turn_number += 1
        self._last_event = ContextEventKind.APPEND
        self.builder.append_segment(
            segment_id=f"user-{self.turn_number}", kind="history", content=content, seal=True
        )
        self.messages.append({"role": "user", "content": content})

    def append_assistant_turn(self, content: str) -> None:
        self._last_event = ContextEventKind.APPEND
        self.builder.append_segment(
            segment_id=f"assistant-{self.turn_number}", kind="history", content=content, seal=True
        )
        self.messages.append({"role": "assistant", "content": content})

    def record_tool_result(
        self,
        tool_name: str,
        raw_output: str,
        *,
        exit_code: int | None = None,
        max_retained_lines: int = 40,
    ) -> CompressedToolOutput:
        """Store original tool output, compress deterministically, then seal into history."""
        compressed = compress_tool_output(
            raw_output,
            store=self.artifact_store,
            principal_id=self.principal_id,
            workspace_id=self.workspace_id,
            exit_code=exit_code,
            max_retained_lines=max_retained_lines,
        )
        self.total_compression_tokens_saved += max(
            0, compressed.original_tokens - compressed.retained_tokens
        )
        self._last_event = ContextEventKind.APPEND
        self.builder.append_segment(
            segment_id=f"tool-{self.turn_number}-{tool_name}",
            kind="history",
            content=compressed.representation,
            seal=True,
        )
        self.messages.append({"role": "tool", "content": compressed.representation})
        return compressed

    def record_file_read(
        self,
        file_path: str,
        content: str,
        *,
        start_line: int = 1,
        end_line: int | None = None,
    ) -> tuple[str, bool, str]:
        """Deduplicate unchanged file reads when prior turn is still in active context."""
        lines = content.splitlines()
        end_l = len(lines) if end_line is None else int(end_line)
        rep, deduped, ref = deduplicate_file_read(
            file_path=file_path,
            content=content,
            start_line=start_line,
            end_line=end_l,
            turn_number=max(1, self.turn_number),
            prior_reads=self._prior_reads,
            active_context_min_turn=self.active_context_min_turn,
            store=self.artifact_store,
            principal_id=self.principal_id,
            workspace_id=self.workspace_id,
        )
        if not deduped:
            digest = hashlib.sha256(content.encode("utf-8", errors="replace")).hexdigest()
            self._prior_reads[(self.workspace_id, file_path, start_line, end_l)] = (
                digest, max(1, self.turn_number), ref
            )
        else:
            orig_tok = max(1, len(content) // 4)
            new_tok = max(1, len(rep) // 4)
            self.total_compression_tokens_saved += max(0, orig_tok - new_tok)

        self._last_event = ContextEventKind.APPEND
        self.builder.append_segment(
            segment_id=f"file-{self.turn_number}-{file_path}",
            kind="history",
            content=rep,
            seal=True,
        )
        self.messages.append({"role": "tool", "content": rep})
        return rep, deduped, ref

    def evaluate_compaction(
        self,
        *,
        context_limit: int,
        expected_next_turn_growth: float,
        expected_remaining_turns: float,
        expected_cache_survival: float,
        estimated_compacted_tokens: int,
        rates: CachePricingRates | None = None,
        compaction_operation_cost_usd: Decimal = Decimal("0"),
        reserved_output_tokens: int = 2048,
    ) -> CompactionAdvice:
        """Evaluate predictive compaction advice using live session context state (R30-009)."""
        return evaluate_compaction_advice(
            ContextForecast(
                current_tokens=self.current_tokens,
                context_limit=context_limit,
                expected_next_turn_growth=expected_next_turn_growth,
                expected_remaining_turns=expected_remaining_turns,
                expected_cache_survival=expected_cache_survival,
                estimated_compacted_tokens=estimated_compacted_tokens,
                reserved_output_tokens=reserved_output_tokens,
            ),
            rates=rates,
            compaction_operation_cost_usd=compaction_operation_cost_usd,
        )

    def apply_compaction(self, summary_text: str) -> ClientContextMetadata:
        """Compact historical turns, increment context_generation, and advance min turn."""
        self.context_generation += 1
        self.compaction_count += 1
        self.active_context_min_turn = self.turn_number + 1
        self._last_event = ContextEventKind.COMPACT
        sys_msg = self.messages[0]["content"]
        self.builder = ImmutablePrefixContextBuilder()
        self.builder.append_segment(segment_id="system", kind="system", content=sys_msg, seal=True)
        self.builder.append_segment(
            segment_id=f"compacted-gen-{self.context_generation}",
            kind="history",
            content=summary_text,
            seal=True,
        )
        self.messages = [
            {"role": "system", "content": sys_msg},
            {"role": "user", "content": summary_text},
        ]
        return self.metadata()

    def recover_artifact(self, reference: str, start_line: int = 1, end_line: int = 200) -> str | None:
        return self.artifact_store.recover_artifact(
            reference, start_line, end_line,
            principal_id=self.principal_id,
            workspace_id=self.workspace_id,
        )

    def metadata(self) -> ClientContextMetadata:
        return ClientContextMetadata(
            session_id=self.session_id,
            context_generation=self.context_generation,
            stable_prefix_digest=self._system_seg.content_digest,
            compaction_occurred=(self.compaction_count > 0),
            event_kind=self._last_event,
        )

    def build_request_payload(self, *, model: str) -> dict[str, Any]:
        return {
            "model": model,
            "session_id": self.session_id,
            "messages": list(self.messages),
        }


__all__ = ["CooperativeContextSession"]
