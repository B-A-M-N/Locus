"""Optional cooperative client context management library (LOC-R29-D).

Provides PGM-inspired client-side context construction, deterministic
tool-output shrinking, repeated-file-read deduplication, and bounded
principal/workspace-isolated artifact recovery.

Ownership boundary:
- Cooperative clients own prompt construction and compression.
- The transparent Locus gateway NEVER silently rewrites arbitrary prompts
  and NEVER stores raw source code or tool outputs centrally.
"""
from __future__ import annotations

from collections import OrderedDict
from dataclasses import dataclass
from enum import Enum
import hashlib
import re
import threading
import time
from typing import Any, Callable, Mapping, Sequence


class ContextEventKind(str, Enum):
    APPEND = "APPEND"
    TRUNCATE = "TRUNCATE"
    COMPACT = "COMPACT"
    FORK = "FORK"
    RESET = "RESET"


@dataclass(frozen=True)
class ClientContextMetadata:
    """Optional opaque metadata reported by a cooperative client."""

    session_id: str
    context_generation: int
    parent_context_digest: str | None = None
    stable_prefix_digest: str | None = None
    compaction_occurred: bool = False
    event_kind: ContextEventKind = ContextEventKind.APPEND


@dataclass(frozen=True)
class ContextSegment:
    """One immutable or mutable segment in a client-constructed context."""

    segment_id: str
    kind: str  # "system" | "tools" | "history" | "new_turn" | "volatile"
    content_digest: str
    token_count: int
    sealed: bool
    revision: int = 1


@dataclass(frozen=True)
class PrefixBreakDiagnostic:
    """Content-free diagnostic describing a cache-breaking prefix change."""

    segment: str
    reason: str
    affected_prefix_tokens: int


@dataclass(frozen=True)
class CompressedToolOutput:
    """Deterministic reduction of a newly produced tool output before sealing."""

    representation: str
    original_digest: str
    artifact_reference: str
    original_tokens: int
    retained_tokens: int
    strategy_id: str
    strategy_version: str
    omitted_ranges: tuple[tuple[int, int], ...]


class ArtifactAccessDeniedError(PermissionError):
    """Raised when a caller attempts to recover an artifact outside its scope."""


@dataclass(frozen=True)
class _StoredArtifact:
    reference: str
    principal_id: str
    workspace_id: str
    content: str
    digest: str
    expires_at: float


class ClientArtifactStore:
    """Bounded, principal- and workspace-isolated local artifact store (R29-D05)."""

    def __init__(
        self,
        *,
        max_artifacts: int = 256,
        max_artifact_bytes: int = 2 * 1024 * 1024,
        ttl_seconds: float = 3600.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._max_artifacts = max(1, int(max_artifacts))
        self._max_bytes = max(1024, int(max_artifact_bytes))
        self._ttl = max(1.0, float(ttl_seconds))
        self._clock = clock
        self._lock = threading.Lock()
        self._items: OrderedDict[str, _StoredArtifact] = OrderedDict()

    def store(self, *, content: str, principal_id: str, workspace_id: str) -> tuple[str, str]:
        raw = content.encode("utf-8", errors="replace")
        if len(raw) > self._max_bytes:
            content = raw[: self._max_bytes].decode("utf-8", errors="replace")
            raw = content.encode("utf-8", errors="replace")
        digest = hashlib.sha256(raw).hexdigest()
        ref = f"artifact:{digest[:16]}"
        now = self._clock()
        with self._lock:
            while len(self._items) >= self._max_artifacts and ref not in self._items:
                self._items.popitem(last=False)
            self._items[ref] = _StoredArtifact(
                reference=ref,
                principal_id=str(principal_id),
                workspace_id=str(workspace_id),
                content=content,
                digest=digest,
                expires_at=now + self._ttl,
            )
            self._items.move_to_end(ref)
        return ref, digest

    def recover_original_tool_result(
        self,
        reference: str,
        *,
        principal_id: str,
        workspace_id: str,
    ) -> str | None:
        now = self._clock()
        with self._lock:
            item = self._items.get(reference)
            if item is None:
                return None
            if now >= item.expires_at:
                self._items.pop(reference, None)
                return None
            if item.principal_id != str(principal_id) or item.workspace_id != str(workspace_id):
                raise ArtifactAccessDeniedError(
                    f"artifact {reference!r} is not accessible to principal/workspace scope"
                )
            return item.content

    def recover_artifact(
        self,
        reference: str,
        start_line: int,
        end_line: int,
        *,
        principal_id: str,
        workspace_id: str,
    ) -> str | None:
        content = self.recover_original_tool_result(
            reference, principal_id=principal_id, workspace_id=workspace_id
        )
        if content is None:
            return None
        lines = content.splitlines()
        s = max(1, int(start_line)) - 1
        e = min(len(lines), max(s, int(end_line)))
        return "\n".join(lines[s:e])


def _est_tokens(text: str) -> int:
    return max(1, len(text) // 4) if text else 0


class ImmutablePrefixContextBuilder:
    """Maintains sealed historical segments and detects cache-breaking mutations."""

    def __init__(self) -> None:
        self._segments: list[ContextSegment] = []

    @property
    def segments(self) -> tuple[ContextSegment, ...]:
        return tuple(self._segments)

    def append_segment(self, *, segment_id: str, kind: str, content: str, seal: bool = True) -> ContextSegment:
        digest = hashlib.sha256(content.encode("utf-8", errors="replace")).hexdigest()[:24]
        seg = ContextSegment(
            segment_id=segment_id,
            kind=kind,
            content_digest=digest,
            token_count=_est_tokens(content),
            sealed=seal,
            revision=1,
        )
        self._segments.append(seg)
        return seg

    def detect_prefix_break(self, updated_segments: Sequence[ContextSegment]) -> PrefixBreakDiagnostic | None:
        """Detect the earliest mutation affecting sealed prefix segments."""
        total_tokens = sum(s.token_count for s in self._segments)
        prefix_before = 0
        for old, new in zip(self._segments, updated_segments):
            if old.sealed and (old.content_digest != new.content_digest or old.kind != new.kind):
                affected = max(0, total_tokens - prefix_before)
                reason = (
                    "sealed_segment_kind_changed"
                    if old.kind != new.kind
                    else "sealed_segment_content_mutated"
                )
                return PrefixBreakDiagnostic(
                    segment=old.segment_id,
                    reason=reason,
                    affected_prefix_tokens=affected,
                )
            prefix_before += old.token_count
        return None


_DIAG_LINE_RE = re.compile(
    r"(error|warning|failed|failure|traceback|exception|assertionerror|exit code|exit status|FAIL|ERROR)",
    re.IGNORECASE,
)


def compress_tool_output(
    raw_output: str,
    *,
    store: ClientArtifactStore,
    principal_id: str,
    workspace_id: str,
    exit_code: int | None = None,
    max_retained_lines: int = 40,
) -> CompressedToolOutput:
    """Deterministically shrink large tool/build/test output while preserving errors & recovery."""
    ref, digest = store.store(content=raw_output, principal_id=principal_id, workspace_id=workspace_id)
    lines = raw_output.splitlines()
    orig_tokens = _est_tokens(raw_output)

    if len(lines) <= max_retained_lines:
        return CompressedToolOutput(
            representation=raw_output,
            original_digest=digest,
            artifact_reference=ref,
            original_tokens=orig_tokens,
            retained_tokens=orig_tokens,
            strategy_id="passthrough_small",
            strategy_version="v1",
            omitted_ranges=(),
        )

    keep_indices: set[int] = set()
    head_n = min(10, max_retained_lines // 4)
    tail_n = min(10, max_retained_lines // 4)
    for i in range(head_n):
        keep_indices.add(i)
    for i in range(max(0, len(lines) - tail_n), len(lines)):
        keep_indices.add(i)

    # Always preserve compiler diagnostics, test failures, tracebacks, and surrounding context.
    for idx, line in enumerate(lines):
        if _DIAG_LINE_RE.search(line):
            for ctx_i in range(max(0, idx - 1), min(len(lines), idx + 2)):
                keep_indices.add(ctx_i)

    sorted_kept = sorted(keep_indices)
    out_lines: list[str] = []
    omitted: list[tuple[int, int]] = []
    prev = -1
    for idx in sorted_kept:
        if idx > prev + 1:
            start_om = prev + 2  # 1-based inclusive
            end_om = idx         # 1-based inclusive
            omitted.append((start_om, end_om))
            out_lines.append(f"... [omitted lines {start_om}-{end_om}; recover via {ref}] ...")
        out_lines.append(lines[idx])
        prev = idx
    if exit_code is not None:
        out_lines.append(f"[exit_status={exit_code} artifact={ref}]")

    rep = "\n".join(out_lines)
    return CompressedToolOutput(
        representation=rep,
        original_digest=digest,
        artifact_reference=ref,
        original_tokens=orig_tokens,
        retained_tokens=_est_tokens(rep),
        strategy_id="deterministic_diagnostic_fold",
        strategy_version="v1",
        omitted_ranges=tuple(omitted),
    )


def deduplicate_file_read(
    *,
    file_path: str,
    content: str,
    start_line: int,
    end_line: int,
    turn_number: int,
    prior_reads: Mapping[tuple[str, str, int, int], tuple[str, int, str]],
    active_context_min_turn: int,
    store: ClientArtifactStore,
    principal_id: str,
    workspace_id: str,
) -> tuple[str, bool, str]:
    """Deduplicate unchanged file reads ONLY when prior content is still in active context (R29-D04).

    ``prior_reads`` maps ``(workspace_id, canonical_path, start_line, end_line)``
    to ``(digest, prior_turn_number, artifact_reference)``.
    Returns ``(representation, was_deduplicated, artifact_reference)``.
    """
    ref, digest = store.store(content=content, principal_id=principal_id, workspace_id=workspace_id)
    key = (str(workspace_id), str(file_path), int(start_line), int(end_line))
    prior = prior_reads.get(key)
    if prior is not None:
        prior_digest, prior_turn, prior_ref = prior
        # Critical R29-D04 invariant: do NOT deduplicate if prior_turn was compacted away!
        if prior_digest == digest and prior_turn >= active_context_min_turn:
            summary = (
                f"File: {file_path} (lines {start_line}-{end_line})\n"
                f"Content unchanged since turn {prior_turn}.\n"
                f"Digest: {digest[:16]}\n"
                f"Recovery reference: {prior_ref}"
            )
            return summary, True, prior_ref
    return content, False, ref


__all__ = [
    "ArtifactAccessDeniedError",
    "ClientArtifactStore",
    "ClientContextMetadata",
    "CompressedToolOutput",
    "ContextEventKind",
    "ContextSegment",
    "ImmutablePrefixContextBuilder",
    "PrefixBreakDiagnostic",
    "compress_tool_output",
    "deduplicate_file_read",
]
