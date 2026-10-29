"""Token accounting and cache normalization.

First pure-function module of the gateway/ decomposition. These helpers are
self-contained (stdlib only) and carry no scheduling or transport authority,
so they unit-test in isolation and are reused by the admission and telemetry
layers. Kept byte-for-byte identical to the fi_gateway.py originals, which
re-import them for backward compatibility.
"""  # noqa: F401  (re-export surface intentionally small)
from __future__ import annotations

import json
from dataclasses import dataclass
from typing import List, Optional, Tuple


def estimate_tokens(body: bytes, chars_per_token: float = 3.5) -> int:
    """Conservatively estimate request tokens from the full serialized body.

    Tool schemas and Responses API items add substantial syntax that a
    hand-picked ``system``/``messages`` traversal omits. Retry admission must
    be based on the actual wire payload, so retain the content estimate only
    as a floor and apply a 2x safety margin to serialized JSON size.
    """
    chars_per_token = max(0.5, float(chars_per_token))
    serialized_estimate = int(len(body) / (chars_per_token / 2.0))
    try:
        req = json.loads(body)
    except (json.JSONDecodeError, UnicodeDecodeError):
        return max(1, serialized_estimate)
    if not isinstance(req, dict):
        return max(1, serialized_estimate)

    total_chars = 0
    system = req.get("system")
    if isinstance(system, str):
        total_chars += len(system)
    elif isinstance(system, list):
        for block in system:
            if isinstance(block, dict) and "text" in block:
                total_chars += len(block["text"])

    messages = req.get("messages", [])
    if isinstance(messages, list):
        for msg in messages:
            if not isinstance(msg, dict):
                continue
            content = msg.get("content")
            if isinstance(content, str):
                total_chars += len(content)
            elif isinstance(content, list):
                for block in content:
                    if isinstance(block, dict) and "text" in block:
                        total_chars += len(block["text"])
    input_items = req.get("input", [])
    if isinstance(input_items, list):
        for item in input_items:
            if isinstance(item, str):
                total_chars += len(item)
            elif isinstance(item, dict):
                content = item.get("content")
                if isinstance(content, str):
                    total_chars += len(content)
                elif isinstance(content, list):
                    for block in content:
                        if isinstance(block, dict) and "text" in block:
                            total_chars += len(block["text"])

    content_estimate = int(total_chars / chars_per_token)
    return max(1, content_estimate, serialized_estimate)


def estimate_serialized_input_tokens(body: bytes, chars_per_token: float = 3.5) -> int:
    """Uncalibrated actual-input estimate; distinct from the 2x admission cost."""
    if not body:
        return 0
    chars_per_token = max(0.5, float(chars_per_token))
    return max(1, int(len(body) / chars_per_token))


#: Cache-token field names in descending order of authority. ``cached_tokens`` is
#: the OpenAI/Anthropic flat form, ``prompt_cache_hit_tokens`` is DeepSeek's native
#: counter, and the nested ``*_tokens_details.cached_tokens`` forms are what the
#: Responses API emits. A parser that knows only one of these records a real cache
#: hit as "unobservable".
CACHE_TOKEN_FIELDS: Tuple[str, ...] = (
    "cached_tokens",
    "cache_read_tokens",
    "cache_read_input_tokens",
    "prompt_cache_hit_tokens",
    "input_tokens_details.cached_tokens",
    "prompt_tokens_details.cached_tokens",
)


@dataclass(frozen=True)
class CacheEvidence:
    """Cache-token evidence extracted from one upstream usage block.

    ``authoritative`` is ``None`` when nothing may be published as a cache count:
    either the backend reported no measurement, or the reported counters
    contradict each other. ``raw`` preserves whichever count was reported first
    so a contradiction stays diagnosable instead of being silently resolved by
    whichever field happened to come first.

    ``reported`` distinguishes the two ``authoritative is None`` cases so a
    consumer that must preserve the UNKNOWN / MISS / HIT contract can:

    - UNKNOWN (``reported=False, authoritative=None``): the backend reported
      no cache measurement at all. Never a miss.
    - MISS   (``reported=True,  authoritative=0``): the backend explicitly
      measured zero cache reuse.
    - HIT    (``reported=True,  authoritative=N``): measured positive reuse.
    - Contradictory counters collapse to UNKNOWN-like unobservability, with
      ``anomaly`` naming the contradiction; ``reported=True`` because the
      backend did measure *something* it could not reconcile.
    """

    authoritative: Optional[int]
    anomaly: str = ""
    raw: Optional[int] = None
    reported: bool = False


def _cache_evidence(usage: dict) -> CacheEvidence:
    """Cached-token evidence from an upstream usage block.

    ``authoritative`` is the first reported count, unless two authoritative
    fields disagree -- then no count is authoritative, because publishing either
    one would present contradictory evidence as a clean cache hit. ``raw`` keeps
    the first count for diagnostics either way.

    An absent measurement is ``CacheEvidence(None)``, deliberately distinct from
    a measured miss ``CacheEvidence(0)``: collapsing the two would make a backend
    that cannot be observed look like one that measured nothing.

    Field names, in descending order of authority: ``cached_tokens`` is the
    OpenAI/Anthropic flat form, ``prompt_cache_hit_tokens`` is DeepSeek's native
    counter, and the nested ``*_tokens_details.cached_tokens`` forms are what the
    Responses API emits. Knowing only one of these records a real cache hit as
    "unobservable".
    """
    # HybridInference's Responses surface ships an explicit state flag for the
    # same contract. When present it is authoritative over field-presence
    # inference, because the *chat* surface can omit cache fields entirely
    # while the Responses translator serializes cached_tokens: 0 for SDK
    # compatibility — exactly the ambiguity this flag exists to resolve.
    explicit = usage.get("cache_read_reported")
    if isinstance(explicit, bool):
        if not explicit:
            # The producer asserts nothing was measured. Even if a numeric
            # field leaked through, honor the assertion: it is the one state
            # that must not be read as a miss.
            return CacheEvidence(authoritative=None, reported=False)
        reported_flag = True
    else:
        reported_flag = False

    reported: List[int] = []
    for field in CACHE_TOKEN_FIELDS:
        if "." in field:
            parent, _, child = field.partition(".")
            node = usage.get(parent)
            value = node.get(child) if isinstance(node, dict) else None
        else:
            value = usage.get(field)
        if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
            reported.append(value)
    if not reported:
        return CacheEvidence(authoritative=None, reported=reported_flag)
    if len(set(reported)) > 1:
        # Contradictory counters: keep the first for diagnostics, publish nothing.
        return CacheEvidence(authoritative=None, anomaly="cache_fields_disagree",
                             raw=reported[0], reported=True)
    return CacheEvidence(authoritative=reported[0], reported=True)


def _cache_usage_anomaly(cached_tokens: int, total_tokens: int) -> str:
    """Anomaly reason for a cached/total pair, or ``""`` when the counts are usable.

    ``cached_tokens`` is the persisted count (-1 when unreported). Only the
    relationship between the two is checked here; field disagreement is detected
    during extraction.

    Some providers account cache reads separately from uncached input, so the raw
    input counter is not always a total-input denominator. That is a documented
    provider semantic, not a gateway guess -- callers that know the provider's
    accounting should pass its total.
    """
    if cached_tokens < 0:
        return ""
    if total_tokens <= 0:
        return "total_input_unavailable"
    if cached_tokens > total_tokens:
        return "cached_exceeds_total_input"
    return ""


def _cache_ratio(cached_tokens: Optional[int], total_tokens: int) -> float:
    """Fraction of the input served from cache, or -1.0 when unavailable.

    -1.0 covers both "the backend reported no cache tokens" and "the reported
    counters are not usable" -- for example more cached tokens than total input.
    Clamping an incompatible pair to 1.0 would record a fabricated 100% hit, so
    it is reported as unavailable instead and the caller records the anomaly.
    """
    if (
        cached_tokens is None
        or cached_tokens < 0
        or total_tokens <= 0
        or cached_tokens > total_tokens
    ):
        return -1.0
    return cached_tokens / total_tokens
