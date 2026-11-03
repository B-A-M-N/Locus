"""Token accounting and cache normalization.

First pure-function module of the gateway/ decomposition. These helpers are
self-contained (stdlib only) and carry no scheduling or transport authority,
so they unit-test in isolation and are reused by the admission and telemetry
layers. These helpers remain compatible with the original gateway behavior
and are re-exported by both top-level launch modules.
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

# Narrow diagnostic allowlist persisted beside normalized cache telemetry.
# Values from this set may be shown as provider evidence; arbitrary usage
# payload fields (which can contain prompt or response material) never are.
CACHE_WRITE_FIELDS: Tuple[str, ...] = (
    "cache_write_tokens",
    "cache_creation_input_tokens",
    "cache_creation.ephemeral_5m_input_tokens",
    "cache_creation.ephemeral_1h_input_tokens",
)
CACHE_TELEMETRY_FIELDS: Tuple[str, ...] = (
    *CACHE_TOKEN_FIELDS, *CACHE_WRITE_FIELDS, "prompt_cache_miss_tokens",
    "cache_read_reported",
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
    write_authoritative: Optional[int] = None
    write_anomaly: str = ""
    raw_write: Optional[int] = None
    eligible_input_tokens: Optional[int] = None
    eligible_input_provenance: str = "absent"
    accounting_basis: str = "unknown"


def _cache_evidence(usage: dict, *, provider: str = "") -> CacheEvidence:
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
    suppress_read_fields = False
    if isinstance(explicit, bool):
        if not explicit:
            # The producer asserts nothing was measured. Even if a numeric
            # field leaked through, honor the assertion: it is the one state
            # that must not be read as a miss.
            suppress_read_fields = True
        reported_flag = explicit
    else:
        reported_flag = False

    reported: List[int] = []
    for field in (() if suppress_read_fields else CACHE_TOKEN_FIELDS):
        if "." in field:
            parent, _, child = field.partition(".")
            node = usage.get(parent)
            value = node.get(child) if isinstance(node, dict) else None
        else:
            value = usage.get(field)
        if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
            reported.append(value)
    read_anomaly = ""
    raw_read = reported[0] if reported else None
    if len(set(reported)) > 1:
        # Contradictory counters: keep the first for diagnostics, publish nothing.
        read_anomaly = "cache_fields_disagree"
    read_count = (None if read_anomaly or not reported else reported[0])
    read_reported = bool(reported) or reported_flag

    # Cache writes have separate provider fields. Anthropic may report a flat
    # aggregate or both TTL buckets; only sum the detailed form when every
    # documented bucket is present, and flag disagreement instead of choosing.
    write_values: List[int] = []
    for field in ("cache_write_tokens", "cache_creation_input_tokens"):
        value = usage.get(field)
        if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
            write_values.append(value)
    creation = usage.get("cache_creation")
    if isinstance(creation, dict):
        short = creation.get("ephemeral_5m_input_tokens")
        long = creation.get("ephemeral_1h_input_tokens")
        if (isinstance(short, int) and not isinstance(short, bool) and short >= 0
                and isinstance(long, int) and not isinstance(long, bool) and long >= 0):
            write_values.append(short + long)
    write_anomaly = ""
    raw_write = write_values[0] if write_values else None
    if len(set(write_values)) > 1:
        write_anomaly = "cache_write_fields_disagree"
    write_count = None if write_anomaly or not write_values else write_values[0]

    anthropic_shape = (
        "anthropic" in str(provider or "").lower()
        or "cache_read_input_tokens" in usage
        or "cache_creation_input_tokens" in usage
        or isinstance(creation, dict)
    )
    if anthropic_shape:
        input_count = usage.get("input_tokens")
        # Anthropic reports uncached input separately from the cache buckets.
        # A ratio is valid only when all three terms are explicitly measured.
        if (isinstance(input_count, int) and not isinstance(input_count, bool)
                and input_count >= 0 and read_count is not None
                and write_count is not None and not read_anomaly
                and not write_anomaly):
            eligible = input_count + read_count + write_count
            eligible_source = "reported"
        else:
            eligible, eligible_source = None, "absent"
        basis = "anthropic_input_plus_cache_read_plus_cache_write"
    else:
        input_count = usage.get("prompt_tokens", usage.get("input_tokens"))
        if isinstance(input_count, int) and not isinstance(input_count, bool) and input_count >= 0:
            eligible, eligible_source = input_count, "reported"
        else:
            eligible, eligible_source = None, "absent"
        basis = "reported_input_includes_cache_read"
        # DeepSeek's native contract gives an exact identity: prompt tokens
        # are the sum of cache hits and misses. A contradictory total is not
        # a usable cache observation (keep the raw hit for diagnostics).
        prompt_total = usage.get("prompt_tokens")
        deepseek_hit = usage.get("prompt_cache_hit_tokens")
        deepseek_miss = usage.get("prompt_cache_miss_tokens")
        if (isinstance(prompt_total, int) and not isinstance(prompt_total, bool)
                and isinstance(deepseek_hit, int)
                and not isinstance(deepseek_hit, bool) and deepseek_hit >= 0
                and isinstance(deepseek_miss, int)
                and not isinstance(deepseek_miss, bool) and deepseek_miss >= 0
                and prompt_total != deepseek_hit + deepseek_miss):
            read_anomaly = "deepseek_prompt_cache_total_disagrees"
            read_count = None

    return CacheEvidence(
        authoritative=read_count,
        anomaly=read_anomaly,
        raw=raw_read,
        reported=read_reported,
        write_authoritative=write_count,
        write_anomaly=write_anomaly,
        raw_write=raw_write,
        eligible_input_tokens=eligible,
        eligible_input_provenance=eligible_source,
        accounting_basis=basis,
    )


def normalize_cache_telemetry(
    usage: dict, *, provider: str = "", read_supported: Optional[bool] = None,
):
    """Normalize provider cache fields once, at the adapter boundary.

    Downstream accounting/logging consumes this typed result and never reparses
    provider raw usage. ``read_supported`` is adapter-owned knowledge; absence
    of response fields alone is never treated as unsupported.
    """
    from gateway.providers.types import (
        CacheTelemetry, TokenCount, UsageProvenance,
    )

    if not isinstance(usage, dict):
        return CacheTelemetry.from_tokens(read_supported=read_supported)
    evidence = _cache_evidence(usage, provider=provider)
    read = (
        TokenCount(evidence.authoritative, UsageProvenance.REPORTED)
        if evidence.authoritative is not None else None
    )
    write = (
        TokenCount(evidence.write_authoritative, UsageProvenance.REPORTED)
        if evidence.write_authoritative is not None else None
    )
    eligible = (
        TokenCount(evidence.eligible_input_tokens, UsageProvenance.REPORTED)
        if evidence.eligible_input_tokens is not None else None
    )
    anomaly = evidence.anomaly or evidence.write_anomaly or None
    # The input-token denominator is invalid if the read count exceeds it.
    if (read is not None and eligible is not None
            and read.value > eligible.value):
        anomaly = "cache_read_exceeds_eligible_input"
    if evidence.reported and evidence.authoritative is None and evidence.anomaly:
        anomaly = evidence.anomaly
    elif evidence.write_anomaly:
        anomaly = evidence.write_anomaly
    return CacheTelemetry.from_tokens(
        read=read, write=write, eligible_input=eligible,
        read_supported=read_supported, anomaly=anomaly,
        accounting_basis=evidence.accounting_basis,
        raw_read_tokens=evidence.raw,
        raw_write_tokens=evidence.raw_write,
    )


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
