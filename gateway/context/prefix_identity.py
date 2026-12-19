"""Protected incremental HMAC-SHA256 prefix fingerprinting (LOC-R29-A02).

Constructs an incremental prefix chain:

    H_i = HMAC_K(H_{i-1} || domain || len(kind) || kind || len(seg) || seg)

so that appended conversation turns retain identical historical checkpoints
H_1..H_k without storing raw prompts, source code, or tool outputs.
"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import hmac
import secrets
import struct
import threading
from typing import Sequence

_KEY_LOCK = threading.Lock()
_PROCESS_PREFIX_KEY = secrets.token_bytes(32)
_LEN_STRUCT = struct.Struct("!I")
_DOMAIN_TAG = b"locus.prefix.v1\x00"


def _prefix_key() -> bytes:
    with _KEY_LOCK:
        return _PROCESS_PREFIX_KEY


@dataclass(frozen=True)
class PrefixCheckpoint:
    """One immutable, content-free checkpoint in an incremental prefix chain."""

    index: int
    kind: str  # "system" | "tools" | "message" | "context"
    digest: str
    segment_tokens: int
    cumulative_tokens: int


@dataclass(frozen=True)
class PrefixCharacterization:
    """Protected structural characterization of a request's cacheable prefix."""

    session_digest: str | None
    prefix_checkpoints: tuple[PrefixCheckpoint, ...]
    estimated_input_tokens: int
    context_generation: int | None
    protocol: str
    serialization_version: str

    @property
    def leaf_digest(self) -> str:
        if not self.prefix_checkpoints:
            return ""
        return self.prefix_checkpoints[-1].digest

    @property
    def checkpoint_digests(self) -> tuple[str, ...]:
        return tuple(cp.digest for cp in self.prefix_checkpoints)


def _scope_key(principal_id: str, protocol: str, serialization_version: str) -> bytes:
    """Derive a per-principal, per-protocol domain-separated HMAC key."""
    msg = (
        _DOMAIN_TAG
        + _LEN_STRUCT.pack(len(principal_id.encode("utf-8")))
        + principal_id.encode("utf-8")
        + _LEN_STRUCT.pack(len(protocol.encode("utf-8")))
        + protocol.encode("utf-8")
        + _LEN_STRUCT.pack(len(serialization_version.encode("utf-8")))
        + serialization_version.encode("utf-8")
    )
    return hmac.new(_prefix_key(), msg, hashlib.sha256).digest()


def compute_incremental_prefix_chain(
    segments: Sequence[tuple[str, bytes, int]],
    *,
    principal_id: str,
    protocol: str = "chat_completions",
    serialization_version: str = "v1",
    max_checkpoints: int = 32,
) -> tuple[PrefixCheckpoint, ...]:
    """Compute bounded incremental HMAC prefix checkpoints over ordered segments.

    Each segment is ``(kind, canonical_bytes, estimated_tokens)``.
    The local fingerprint is a protected compatibility indicator, NOT a claim
    of exact provider tokenizer-level KV equivalence.
    """
    if max_checkpoints < 1:
        raise ValueError("max_checkpoints must be >= 1")
    key = _scope_key(str(principal_id or ""), str(protocol or ""), str(serialization_version or "v1"))
    prev_digest = b"\x00" * 32
    checkpoints: list[PrefixCheckpoint] = []
    cumulative = 0
    limit = min(len(segments), int(max_checkpoints))

    for idx in range(limit):
        kind, payload, est_tokens = segments[idx]
        kind_bytes = str(kind).encode("utf-8")
        seg_tokens = max(0, int(est_tokens))
        cumulative += seg_tokens
        mac = hmac.new(key, prev_digest, hashlib.sha256)
        mac.update(_LEN_STRUCT.pack(len(kind_bytes)))
        mac.update(kind_bytes)
        mac.update(_LEN_STRUCT.pack(len(payload)))
        mac.update(payload)
        prev_digest = mac.digest()
        checkpoints.append(
            PrefixCheckpoint(
                index=idx,
                kind=str(kind),
                digest=prev_digest.hex()[:32],
                segment_tokens=seg_tokens,
                cumulative_tokens=cumulative,
            )
        )
    return tuple(checkpoints)


def longest_common_prefix_checkpoint(
    a: PrefixCharacterization,
    b: PrefixCharacterization,
) -> PrefixCheckpoint | None:
    """Return the deepest matching checkpoint shared by two characterizations."""
    if a.protocol != b.protocol or a.serialization_version != b.serialization_version:
        return None
    matched: PrefixCheckpoint | None = None
    for cp_a, cp_b in zip(a.prefix_checkpoints, b.prefix_checkpoints):
        if cp_a.digest == cp_b.digest and cp_a.kind == cp_b.kind:
            matched = cp_a
        else:
            break
    return matched


__all__ = [
    "PrefixCharacterization",
    "PrefixCheckpoint",
    "compute_incremental_prefix_chain",
    "longest_common_prefix_checkpoint",
]
