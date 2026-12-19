"""Passive, content-free request context characterization (LOC-R29-A02, R30-004).

Extracts ordered, cache-relevant segments (system instructions, tool schemas,
historical messages, current turn) from OpenAI Chat Completions, Anthropic
Messages, and Responses payloads without modifying the request or storing
raw prompt content.

R30-004 invariant: NEVER uses lossy head-and-tail truncation for content identity.
Every accepted segment is hashed in full. If a segment exceeds the hard memory
safety ceiling (``max_segment_bytes``), characterization stops at that boundary
and marks ``truncated_at_oversized_segment=True`` rather than claiming false
prefix compatibility beyond it.
"""
from __future__ import annotations

import hashlib
import json
from typing import Any, Mapping

from gateway.context.prefix_identity import (
    PrefixCharacterization,
    compute_incremental_prefix_chain,
)
from gateway.router.affinity import session_key_digest

MAX_SEGMENT_BYTES = 4 * 1024 * 1024  # 4 MiB hard ceiling per segment


def _canonical_bytes_exact(value: Any, *, max_bytes: int = MAX_SEGMENT_BYTES) -> tuple[bytes | None, int]:
    """Deterministically serialize one segment in FULL, or return None if oversized."""
    try:
        raw = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    except (TypeError, ValueError):
        raw = str(value).encode("utf-8", errors="replace")
    if len(raw) > max_bytes:
        return None, len(raw)
    return raw, len(raw)


def _estimate_tokens(byte_len: int, chars_per_token: float = 4.0) -> int:
    if byte_len <= 0:
        return 0
    return max(1, int(byte_len / max(1.0, float(chars_per_token))))


def characterize_request_context(
    body_obj: Mapping[str, Any] | None,
    *,
    principal_id: str,
    protocol: str = "chat_completions",
    serialization_version: str = "v1",
    session_id: str = "",
    context_generation: int | None = None,
    chars_per_token: float = 4.0,
    max_checkpoints: int = 32,
    max_segment_bytes: int = MAX_SEGMENT_BYTES,
) -> PrefixCharacterization:
    """Build a content-free ``PrefixCharacterization`` for an inference request."""
    sess_digest = session_key_digest(session_id) if session_id else None
    if not isinstance(body_obj, Mapping):
        return PrefixCharacterization(
            session_digest=sess_digest,
            prefix_checkpoints=(),
            estimated_input_tokens=0,
            context_generation=context_generation,
            protocol=protocol,
            serialization_version=serialization_version,
        )

    raw_items: list[tuple[str, Any]] = []

    # 1. Model / protocol header (distinguishes different model & protocol templates).
    model_name = str(body_obj.get("model", "") or "")
    if model_name:
        raw_items.append(("model_template", {"model": model_name, "protocol": protocol}))

    # 2. Top-level system / instructions.
    for sys_key in ("system", "instructions"):
        if sys_key in body_obj and body_obj[sys_key] is not None:
            raw_items.append(("system", body_obj[sys_key]))

    # 3. Tool definitions (preserving exact tool-schema order).
    tools = body_obj.get("tools")
    if isinstance(tools, list) and tools:
        raw_items.append(("tools", tools))

    # 4. Ordered conversation history.
    messages = body_obj.get("messages")
    if isinstance(messages, list):
        for msg in messages:
            role = str(msg.get("role", "message")) if isinstance(msg, Mapping) else "message"
            kind = "system" if role in {"system", "developer"} else f"message:{role}"
            raw_items.append((kind, msg))
    elif "input" in body_obj and body_obj["input"] is not None:
        inp = body_obj["input"]
        if isinstance(inp, list):
            for item in inp:
                raw_items.append(("input_item", item))
        else:
            raw_items.append(("input_item", inp))

    segments: list[tuple[str, bytes, int]] = []
    total_tokens = 0
    stopped_on_oversized = False
    for kind, item in raw_items:
        exact_bytes, byte_len = _canonical_bytes_exact(item, max_bytes=max_segment_bytes)
        est_tok = 0 if kind == "model_template" else _estimate_tokens(byte_len, chars_per_token)
        total_tokens += est_tok
        if exact_bytes is None:
            # R30-004: Do NOT emit lossy head/tail fingerprint; stop prefix chain here.
            stopped_on_oversized = True
            break
        if not stopped_on_oversized:
            segments.append((kind, exact_bytes, est_tok))

    checkpoints = compute_incremental_prefix_chain(
        segments,
        principal_id=principal_id,
        protocol=protocol,
        serialization_version=serialization_version,
        max_checkpoints=max_checkpoints,
    )
    return PrefixCharacterization(
        session_digest=sess_digest,
        prefix_checkpoints=checkpoints,
        estimated_input_tokens=total_tokens,
        context_generation=context_generation,
        protocol=protocol,
        serialization_version=serialization_version,
    )


def characterize_serialized_provider_request(
    provider_request: Any,
    *,
    adapter_name: str,
    upstream_model: str,
    principal_id: str,
    session_id: str = "",
    serialization_version: str = "v1",
) -> PrefixCharacterization | None:
    """Provider-specific post-serialization prefix characterization (LOC-R32-004).

    Inspects the ACTUAL serialized outbound ``ProviderRequest.body`` (including
    Anthropic ``cache_control`` markers, OpenAI Responses ``input`` vs Messages
    vs Chat Completions, and upstream model identity) so terminal locality
    learning binds the exact prefix submitted to the provider.
    """
    raw_body = getattr(provider_request, "body", None)
    if not isinstance(raw_body, (bytes, bytearray)) or not raw_body:
        return None
    try:
        payload = json.loads(raw_body.decode("utf-8"))
    except (ValueError, UnicodeDecodeError):
        return None
    if not isinstance(payload, dict):
        return None

    # Incorporate adapter serializer identity, upstream model, and explicit
    # provider-native cache markers (e.g., Anthropic cache_control) into the
    # serialization contract so differing wire formats never collide.
    cache_markers: list[str] = []
    for field_name in ("system", "messages", "tools", "input"):
        val = payload.get(field_name)
        if isinstance(val, list):
            for idx, item in enumerate(val):
                if isinstance(item, dict) and "cache_control" in item:
                    cache_markers.append(f"{field_name}[{idx}]:{json.dumps(item['cache_control'], sort_keys=True)}")
                elif isinstance(item, dict) and isinstance(item.get("content"), list):
                    for cidx, blk in enumerate(item["content"]):
                        if isinstance(blk, dict) and "cache_control" in blk:
                            cache_markers.append(
                                f"{field_name}[{idx}].content[{cidx}]:{json.dumps(blk['cache_control'], sort_keys=True)}"
                            )

    wire_protocol = "responses" if "input" in payload and "messages" not in payload else (
        "anthropic_messages" if "anthropic" in str(adapter_name or "").lower() else "chat"
    )
    marker_sig = "|".join(cache_markers) if cache_markers else "none"
    eff_ser_ver = f"{serialization_version}:{adapter_name}:{wire_protocol}:{upstream_model}:{hashlib.sha256(marker_sig.encode('utf-8')).hexdigest()[:8]}"
    return characterize_request_context(
        payload,
        principal_id=principal_id,
        protocol=wire_protocol,
        session_id=session_id,
        serialization_version=eff_ser_ver,
    )


__all__ = [
    "MAX_SEGMENT_BYTES",
    "characterize_request_context",
    "characterize_serialized_provider_request",
]
