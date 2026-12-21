"""Capability-specific qualification test cases and synthetic harness (LOC-R24-02)."""
from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
import json
import threading
import time
from typing import Any, Callable, Mapping, Protocol
import urllib.error
import urllib.request
import uuid

from ops.qualification.provider_budget import (
    InvariantViolationError,
    QualificationBudgetGuard,
    estimate_payload_input_tokens,
)
from ops.qualification.provider_evidence import (
    VALID_CACHE_STATES,
    CapabilityQualification,
    CapabilityResult,
    QualificationObservation,
    classify_http_failure_origin,
)

ALL_CAPABILITIES: tuple[str, ...] = (
    "non_streaming_completion",
    "streaming",
    "tool_calling",
    "reasoning",
    "structured_output",
    "cancellation",
    "concurrency",
    "provider_rejection",
    "retry",
    "native_batching",
    "cache_telemetry",
    "credential_isolation",
)


@dataclass(frozen=True)
class ProbeResponse:
    """Normalized response returned by a qualification transport."""

    status_code: int
    headers: Mapping[str, str]
    body_bytes: bytes
    latency_ms: float
    source_component: str
    transport_backend: str = "python"
    stream_events: tuple[str, ...] = ()
    cancelled: bool = False
    uncertain: bool = False
    dispatch_count: int = 1
    active_permits_after: int = 0
    observed_provider: str | None = None
    observed_account: str | None = None
    observed_model: str | None = None
    cache_status: str = "UNKNOWN"
    settled: bool = True

    def json_body(self) -> dict[str, Any] | None:
        if not self.body_bytes:
            return None
        try:
            data = json.loads(self.body_bytes.decode("utf-8", errors="replace"))
            return data if isinstance(data, dict) else None
        except ValueError:
            return None


@dataclass(frozen=True)
class CapacityObservation:
    """Typed capacity observation; unknown capacity is NEVER reported as 0 (R30-015)."""

    known: bool
    active_permits: int | None
    generation: int | None = None
    observed_at: float = 0.0
    error: str | None = None


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise urllib.error.HTTPError(req.full_url, code, f"redirect refused ({code})", headers, fp)


class ProbeTransport(Protocol):
    """Transport abstraction for qualification probes (synthetic or HTTP gateway)."""

    def send_probe(
        self,
        *,
        capability: str,
        path: str,
        method: str,
        payload: Mapping[str, Any] | None,
        headers: Mapping[str, str],
        stream: bool = False,
        cancel_after_first_chunk: bool = False,
        timeout_seconds: float = 15.0,
    ) -> ProbeResponse:
        ...

    def query_capacity(self) -> CapacityObservation:
        ...


class HTTPProbeTransport:
    """Real HTTP transport targeting a running Locus gateway."""

    def __init__(
        self,
        *,
        gateway_url: str,
        auth_headers: Mapping[str, str] | None = None,
        status_headers: Mapping[str, str] | None = None,
        transport_backend: str = "python",
        source_component: str = "locus",
    ) -> None:
        self.gateway_url = gateway_url.rstrip("/")
        self.auth_headers = dict(auth_headers or {})
        self.status_headers = dict(status_headers or {})
        self.transport_backend = transport_backend
        self.source_component = source_component
        self._occ_lock = threading.Lock()
        self.max_observed_active: int | None = None
        self.observed_generation: int | None = None

    def send_probe(
        self,
        *,
        capability: str,
        path: str,
        method: str,
        payload: Mapping[str, Any] | None,
        headers: Mapping[str, str],
        stream: bool = False,
        cancel_after_first_chunk: bool = False,
        timeout_seconds: float = 15.0,
    ) -> ProbeResponse:
        url = f"{self.gateway_url}{path}"
        req_headers = {"Content-Type": "application/json", **self.auth_headers, **headers}
        data = json.dumps(payload).encode("utf-8") if payload is not None else None
        req = urllib.request.Request(url, data=data, headers=req_headers, method=method)
        t0 = time.monotonic()
        opener = urllib.request.build_opener(_NoRedirectHandler())
        try:
            with opener.open(req, timeout=timeout_seconds) as resp:
                resp_headers = {k.lower(): v for k, v in resp.headers.items()}
                if stream:
                    events: list[str] = []
                    chunks: list[bytes] = []
                    # Bounded reads (review round 2, item 6): a slow-drip or
                    # over-limit upstream can never accumulate unbounded
                    # bytes, lines or events, and every read consumes the
                    # REMAINING request deadline rather than a fresh
                    # timeout per line.
                    MAX_STREAM_TOTAL_BYTES = 1 << 20
                    MAX_STREAM_EVENTS = 4096
                    MAX_STREAM_LINE_BYTES = 1 << 16
                    deadline = t0 + timeout_seconds
                    total_bytes = 0
                    for raw_line in resp:
                        if time.monotonic() > deadline:
                            raise TimeoutError(
                                "stream read exceeded the request deadline"
                            )
                        if len(raw_line) > MAX_STREAM_LINE_BYTES:
                            raise ValueError(
                                f"stream line exceeds {MAX_STREAM_LINE_BYTES} bytes"
                            )
                        total_bytes += len(raw_line)
                        if total_bytes > MAX_STREAM_TOTAL_BYTES:
                            raise ValueError(
                                f"stream body exceeds {MAX_STREAM_TOTAL_BYTES} bytes"
                            )
                        chunks.append(raw_line)
                        line = raw_line.decode("utf-8", errors="replace").strip()
                        if line.startswith("data:"):
                            if len(events) >= MAX_STREAM_EVENTS:
                                raise ValueError(
                                    f"stream carries more than {MAX_STREAM_EVENTS} events"
                                )
                            events.append(line[5:].strip())
                            if cancel_after_first_chunk:
                                resp.close()
                                elapsed = (time.monotonic() - t0) * 1000.0
                                return ProbeResponse(
                                    status_code=resp.status,
                                    headers=resp_headers,
                                    body_bytes=b"".join(chunks),
                                    latency_ms=elapsed,
                                    source_component=self.source_component,
                                    transport_backend=resp_headers.get("x-locus-transport", self.transport_backend),
                                    stream_events=tuple(events),
                                    cancelled=True,
                                    observed_provider=resp_headers.get("x-locus-provider"),
                                    observed_account=resp_headers.get("x-locus-account"),
                                    observed_model=resp_headers.get("x-locus-model"),
                                    cache_status=_normalize_cache(resp_headers.get("x-locus-cache-status")),
                                    active_permits_after=self.query_active_permits(),
                                )
                    body = b"".join(chunks)
                    elapsed = (time.monotonic() - t0) * 1000.0
                    return ProbeResponse(
                        status_code=resp.status,
                        headers=resp_headers,
                        body_bytes=body,
                        latency_ms=elapsed,
                        source_component=self.source_component,
                        transport_backend=resp_headers.get("x-locus-transport", self.transport_backend),
                        stream_events=tuple(events),
                        observed_provider=resp_headers.get("x-locus-provider"),
                        observed_account=resp_headers.get("x-locus-account"),
                        observed_model=resp_headers.get("x-locus-model"),
                        cache_status=_normalize_cache(resp_headers.get("x-locus-cache-status")),
                        active_permits_after=self.query_active_permits(),
                    )
                # Bounded non-stream body (review round 2, item 6): the
                # success body is read with a hard byte cap; an over-limit
                # body is a transport anomaly, not a larger context window.
                MAX_BODY_BYTES = 1 << 20
                body = resp.read(MAX_BODY_BYTES + 1)
                if len(body) > MAX_BODY_BYTES:
                    raise ValueError(
                        f"response body exceeds {MAX_BODY_BYTES} bytes"
                    )
                elapsed = (time.monotonic() - t0) * 1000.0
                return ProbeResponse(
                    status_code=resp.status,
                    headers=resp_headers,
                    body_bytes=body,
                    latency_ms=elapsed,
                    source_component=self.source_component,
                    transport_backend=resp_headers.get("x-locus-transport", self.transport_backend),
                    observed_provider=resp_headers.get("x-locus-provider"),
                    observed_account=resp_headers.get("x-locus-account"),
                    observed_model=resp_headers.get("x-locus-model"),
                    cache_status=_normalize_cache(resp_headers.get("x-locus-cache-status")),
                    active_permits_after=self.query_active_permits(),
                )
        except urllib.error.HTTPError as exc:
            elapsed = (time.monotonic() - t0) * 1000.0
            # Error bodies are bounded identically (review round 2, item 6).
            body = exc.read(MAX_BODY_BYTES + 1) if exc.fp is not None else b""
            if len(body) > MAX_BODY_BYTES:
                body = body[:MAX_BODY_BYTES]
            resp_headers = {k.lower(): v for k, v in (exc.headers.items() if exc.headers else [])}
            return ProbeResponse(
                status_code=exc.code,
                headers=resp_headers,
                body_bytes=body,
                latency_ms=elapsed,
                source_component=self.source_component,
                transport_backend=resp_headers.get("x-locus-transport", self.transport_backend),
                observed_provider=resp_headers.get("x-locus-provider"),
                observed_account=resp_headers.get("x-locus-account"),
                observed_model=resp_headers.get("x-locus-model"),
                settled=False,
            )
        except OSError as exc:
            elapsed = (time.monotonic() - t0) * 1000.0
            return ProbeResponse(
                status_code=0,
                headers={},
                body_bytes=str(exc).encode("utf-8"),
                latency_ms=elapsed,
                source_component=self.source_component,
                transport_backend=self.transport_backend,
                uncertain=True,
                settled=False,
            )

    def query_capacity(self) -> CapacityObservation:
        """Return typed CapacityObservation; absent/failed status is unknown, NEVER 0 (R30-015)."""
        now = time.time()
        if not self.status_headers:
            return CapacityObservation(
                known=False, active_permits=None, generation=None, observed_at=now,
                error="status credentials not configured",
            )
        url = f"{self.gateway_url}/__locus_gateway_status"
        req = urllib.request.Request(url, headers=self.status_headers, method="GET")
        opener = urllib.request.build_opener(_NoRedirectHandler())
        try:
            with opener.open(req, timeout=5.0) as resp:
                data = json.loads(resp.read(262_144).decode("utf-8"))
                cap = data.get("runtime_capacity") or {}
                gen = data.get("generation")
                # LOC-R35-005: read the CANONICAL aggregate. An absent or
                # incomplete admission snapshot is UNKNOWN, never zero.
                # A snapshot without an exact integer generation cannot be
                # tied to the pinned serving generation and is never known
                # (LOC-R35 finding 07).
                raw_active = cap.get("admitted_inflight_streams")
                snapshot_available = cap.get("admission_snapshot_available")
                gen_valid = isinstance(gen, int) and not isinstance(gen, bool)
                if (isinstance(raw_active, bool)
                        or not isinstance(raw_active, int)
                        or raw_active < 0
                        or snapshot_available is not True
                        or not gen_valid):
                    with self._occ_lock:
                        if gen_valid:
                            self.observed_generation = gen
                    return CapacityObservation(
                        known=False, active_permits=None,
                        generation=gen if gen_valid else None,
                        observed_at=now,
                        error="admission_snapshot_unavailable",
                    )
                active = raw_active
                gen_int = gen
                with self._occ_lock:
                    if self.max_observed_active is None or active > self.max_observed_active:
                        self.max_observed_active = active
                    if gen_int is not None:
                        self.observed_generation = gen_int
                return CapacityObservation(
                    known=True,
                    active_permits=active,
                    generation=gen_int,
                    observed_at=now,
                    error=None,
                )
        except Exception as exc:
            return CapacityObservation(
                known=False, active_permits=None, generation=None, observed_at=now,
                error=type(exc).__name__,
            )

    def query_active_permits(self) -> int:
        obs = self.query_capacity()
        return obs.active_permits if (obs.known and obs.active_permits is not None) else -1

    def query_target_status(self) -> dict[str, Any] | None:
        """Query authenticated gateway status for serving-target preflight (LOC-R31-011)."""
        if not self.status_headers:
            return None
        url = f"{self.gateway_url}/__locus_gateway_status"
        req = urllib.request.Request(url, headers=self.status_headers, method="GET")
        opener = urllib.request.build_opener(_NoRedirectHandler())
        try:
            with opener.open(req, timeout=5.0) as resp:
                data = json.loads(resp.read(262_144).decode("utf-8"))
                return data if isinstance(data, dict) else None
        except Exception:
            return None


class SyntheticProviderHarness:
    """Deterministic synthetic provider for R24 qualification tests and dry runs."""

    def __init__(
        self,
        *,
        provider: str,
        account: str,
        model: str,
        supported_capabilities: set[str] | frozenset[str] | None = None,
        concurrency_ceiling: int = 2,
        cache_status: str = "HIT",
        transport_backend: str = "python",
        inject_identity_drift: bool = False,
        inject_duplicate_dispatch: bool = False,
        inject_leaked_capacity: bool = False,
        inject_interrupt_on: str | None = None,
        release_id: str | None = None,
        runtime_generation: int | None = None,
        environment: str | None = None,
    ) -> None:
        self.provider = provider
        self.account = account
        self.model = model
        self.release_id = release_id
        self.runtime_generation = runtime_generation
        self.environment = environment
        self.supported_capabilities = (
            set(supported_capabilities)
            if supported_capabilities is not None
            else set(ALL_CAPABILITIES)
        )
        self.concurrency_ceiling = max(1, int(concurrency_ceiling))
        self.cache_status = _normalize_cache(cache_status)
        self.transport_backend = transport_backend
        self.inject_identity_drift = inject_identity_drift
        self.inject_duplicate_dispatch = inject_duplicate_dispatch
        self.inject_leaked_capacity = inject_leaked_capacity
        self.inject_interrupt_on = inject_interrupt_on
        self._lock = threading.Lock()
        self._active = 0
        self.max_observed_active = 0
        self.total_probes = 0

    def query_capacity(self) -> CapacityObservation:
        with self._lock:
            return CapacityObservation(
                known=True,
                active_permits=self._active + (1 if self.inject_leaked_capacity else 0),
                generation=1,
                observed_at=time.time(),
                error=None,
            )

    def query_active_permits(self) -> int:
        obs = self.query_capacity()
        return int(obs.active_permits or 0)

    def query_target_status(self) -> dict[str, Any] | None:
        if self.release_id is None or self.runtime_generation is None:
            return None
        env = self.environment or self.provider
        return {
            "release_id": self.release_id,
            "runtime_generation": self.runtime_generation,
            "environments": {
                env: {
                    "provider_id": self.provider,
                    "account": self.account,
                    "models": [self.model],
                }
            },
        }

    def send_probe(
        self,
        *,
        capability: str,
        path: str,
        method: str,
        payload: Mapping[str, Any] | None,
        headers: Mapping[str, str],
        stream: bool = False,
        cancel_after_first_chunk: bool = False,
        timeout_seconds: float = 15.0,
    ) -> ProbeResponse:
        if self.inject_interrupt_on and capability == self.inject_interrupt_on:
            raise KeyboardInterrupt(f"synthetic interrupt on {capability}")

        with self._lock:
            self.total_probes += 1
            if capability == "concurrency":
                if self._active >= self.concurrency_ceiling:
                    err = {"error": {"type": "admission_rejected", "source": "locus", "message": "concurrency ceiling reached"}}
                    return ProbeResponse(
                        status_code=429,
                        headers={"x-locus-origin": "admission", "x-locus-admission-rejected": "1"},
                        body_bytes=json.dumps(err).encode("utf-8"),
                        latency_ms=1.2,
                        source_component="locus",
                        transport_backend=self.transport_backend,
                        settled=False,
                    )
                self._active += 1
                if self._active > self.max_observed_active:
                    self.max_observed_active = self._active

        try:
            if capability == "concurrency":
                time.sleep(0.03)

            obs_provider = "drifted-provider" if self.inject_identity_drift else self.provider
            obs_account = "drifted-account" if self.inject_identity_drift else self.account

            if capability not in self.supported_capabilities:
                err = {"error": {"type": "unsupported_capability", "message": f"{capability} not supported"}}
                return ProbeResponse(
                    status_code=400,
                    headers={"x-locus-provider": obs_provider, "x-locus-account": obs_account},
                    body_bytes=json.dumps(err).encode("utf-8"),
                    latency_ms=2.0,
                    source_component="synthetic_provider",
                    transport_backend=self.transport_backend,
                    observed_provider=obs_provider,
                    observed_account=obs_account,
                    observed_model=self.model,
                    settled=False,
                )

            if capability == "provider_rejection":
                err = {"error": {"type": "rate_limit_error", "message": "upstream provider 429"}}
                return ProbeResponse(
                    status_code=429,
                    headers={"x-locus-provider": obs_provider, "x-locus-account": obs_account},
                    body_bytes=json.dumps(err).encode("utf-8"),
                    latency_ms=3.0,
                    source_component="synthetic_provider",
                    transport_backend=self.transport_backend,
                    observed_provider=obs_provider,
                    observed_account=obs_account,
                    observed_model=self.model,
                    settled=False,
                )

            if capability == "retry":
                return ProbeResponse(
                    status_code=502,
                    headers={"x-locus-provider": obs_provider, "x-locus-account": obs_account},
                    body_bytes=json.dumps({"error": {"type": "upstream_uncertain"}}).encode("utf-8"),
                    latency_ms=4.0,
                    source_component="synthetic_provider",
                    transport_backend=self.transport_backend,
                    uncertain=True,
                    dispatch_count=2 if self.inject_duplicate_dispatch else 1,
                    observed_provider=obs_provider,
                    observed_account=obs_account,
                    observed_model=self.model,
                    settled=False,
                )

            if capability == "cancellation" and cancel_after_first_chunk:
                return ProbeResponse(
                    status_code=200,
                    headers={"content-type": "text/event-stream", "x-locus-provider": obs_provider, "x-locus-account": obs_account},
                    body_bytes=b'data: {"choices":[{"delta":{"content":"hi"}}]}\n\n',
                    latency_ms=2.5,
                    source_component="synthetic_provider",
                    transport_backend=self.transport_backend,
                    stream_events=('{"choices":[{"delta":{"content":"hi"}}]}',),
                    cancelled=True,
                    active_permits_after=1 if self.inject_leaked_capacity else 0,
                    observed_provider=obs_provider,
                    observed_account=obs_account,
                    observed_model=self.model,
                    settled=True,
                )

            if capability == "streaming" or stream:
                events = (
                    '{"id":"chatcmpl-syn-1","choices":[{"delta":{"content":"ok"}}]}',
                    '{"id":"chatcmpl-syn-1","choices":[{"delta":{},"finish_reason":"stop"}],"usage":{"prompt_tokens":8,"completion_tokens":4}}',
                    "[DONE]",
                )
                body = "\n\n".join(f"data: {e}" for e in events).encode("utf-8")
                return ProbeResponse(
                    status_code=200,
                    headers={"content-type": "text/event-stream", "x-locus-provider": obs_provider, "x-locus-account": obs_account},
                    body_bytes=body,
                    latency_ms=5.0,
                    source_component="synthetic_provider",
                    transport_backend=self.transport_backend,
                    stream_events=events,
                    observed_provider=obs_provider,
                    observed_account=obs_account,
                    observed_model=self.model,
                    cache_status=self.cache_status,
                )

            if capability == "tool_calling":
                body_obj = {
                    "id": "chatcmpl-tool-1",
                    "model": self.model,
                    "choices": [{
                        "message": {
                            "role": "assistant",
                            "tool_calls": [{
                                "id": "call_qual_1",
                                "type": "function",
                                "function": {"name": "get_status", "arguments": '{"target":"locus"}'},
                            }],
                        },
                        "finish_reason": "tool_calls",
                    }],
                    "usage": {"prompt_tokens": 16, "completion_tokens": 12},
                }
            elif capability == "reasoning":
                body_obj = {
                    "id": "chatcmpl-reason-1",
                    "model": self.model,
                    "choices": [{
                        "message": {
                            "role": "assistant",
                            "reasoning_content": "2 + 2 = 4",
                            "content": "4",
                        },
                        "finish_reason": "stop",
                    }],
                    "usage": {"prompt_tokens": 12, "completion_tokens": 10},
                }
            elif capability == "structured_output":
                body_obj = {
                    "id": "chatcmpl-struct-1",
                    "model": self.model,
                    "choices": [{
                        "message": {
                            "role": "assistant",
                            "content": json.dumps({"ok": True, "status": "verified"}),
                        },
                        "finish_reason": "stop",
                    }],
                    "usage": {"prompt_tokens": 14, "completion_tokens": 8},
                }
            elif capability == "native_batching":
                if method == "POST" and path.endswith("/cancel"):
                    body_obj = {"id": "batch_syn_1", "status": "cancelled", "settled": True}
                elif method == "GET":
                    body_obj = {"id": "batch_syn_1", "status": "completed", "settled": True, "usage": {"prompt_tokens": 10, "completion_tokens": 5}}
                else:
                    body_obj = {"id": "batch_syn_1", "status": "queued"}
            else:
                body_obj = {
                    "id": "chatcmpl-syn-1",
                    "model": self.model,
                    "choices": [{
                        "message": {"role": "assistant", "content": "ok"},
                        "finish_reason": "stop",
                    }],
                    "usage": {
                        "prompt_tokens": 10,
                        "completion_tokens": 4,
                        "prompt_tokens_details": {"cached_tokens": 5 if self.cache_status == "HIT" else 0},
                    },
                }

            return ProbeResponse(
                status_code=200,
                headers={
                    "content-type": "application/json",
                    "x-locus-provider": obs_provider,
                    "x-locus-account": obs_account,
                    "x-locus-model": self.model,
                    "x-locus-cache-status": self.cache_status,
                },
                body_bytes=json.dumps(body_obj).encode("utf-8"),
                latency_ms=3.5,
                source_component="synthetic_provider",
                transport_backend=self.transport_backend,
                observed_provider=obs_provider,
                observed_account=obs_account,
                observed_model=self.model,
                cache_status=self.cache_status,
            )
        finally:
            if capability == "concurrency":
                with self._lock:
                    self._active = max(0, self._active - 1)


def _normalize_cache(raw: str | None) -> str:
    val = str(raw or "UNKNOWN").strip().upper()
    return val if val in VALID_CACHE_STATES else "UNKNOWN"


def _extract_tokens(body: Mapping[str, Any] | None) -> tuple[int, int]:
    in_tok, out_tok, _ = _extract_tokens_with_presence(body)
    return in_tok, out_tok


def _extract_tokens_with_presence(
    body: Mapping[str, Any] | None,
    stream_events: tuple[str, ...] = (),
) -> tuple[int, int, bool]:
    """Return ``(input_tokens, output_tokens, usage_present)``."""
    if isinstance(body, Mapping):
        usage = body.get("usage")
        if isinstance(usage, Mapping):
            in_tok = int(usage.get("prompt_tokens", usage.get("input_tokens", 0)) or 0)
            out_tok = int(usage.get("completion_tokens", usage.get("output_tokens", 0)) or 0)
            return max(0, in_tok), max(0, out_tok), True
    for ev in reversed(stream_events):
        if not ev or ev == "[DONE]":
            continue
        try:
            parsed = json.loads(ev)
        except ValueError:
            continue
        if isinstance(parsed, Mapping):
            usage = parsed.get("usage")
            if isinstance(usage, Mapping):
                in_tok = int(usage.get("prompt_tokens", usage.get("input_tokens", 0)) or 0)
                out_tok = int(usage.get("completion_tokens", usage.get("output_tokens", 0)) or 0)
                return max(0, in_tok), max(0, out_tok), True
    return 0, 0, False


class IdentityCheckStatus(str, Enum):
    """Explicit 4-state identity observation classification (LOC-R32-009)."""

    OBSERVED_MATCH = "OBSERVED_MATCH"
    OBSERVED_MISMATCH = "OBSERVED_MISMATCH"
    NOT_OBSERVED = "NOT_OBSERVED"
    NOT_APPLICABLE = "NOT_APPLICABLE"


def classify_identity_observation(
    resp: ProbeResponse,
    expected_provider: str,
    expected_account: str,
    expected_model: str | None = None,
) -> dict[str, IdentityCheckStatus]:
    """Classify observed vs expected provider, account, and model (LOC-R32-009)."""
    def _one(obs: str | None, exp: str | None) -> IdentityCheckStatus:
        if not exp:
            return IdentityCheckStatus.NOT_APPLICABLE
        if not obs:
            return IdentityCheckStatus.NOT_OBSERVED
        return (
            IdentityCheckStatus.OBSERVED_MATCH
            if obs == exp
            else IdentityCheckStatus.OBSERVED_MISMATCH
        )

    return {
        "provider": _one(resp.observed_provider, expected_provider),
        "account": _one(resp.observed_account, expected_account),
        "model": _one(resp.observed_model, expected_model),
    }


def _check_identity_drift(
    resp: ProbeResponse,
    expected_provider: str,
    expected_account: str,
    expected_model: str | None = None,
) -> dict[str, IdentityCheckStatus]:
    checks = classify_identity_observation(
        resp, expected_provider, expected_account, expected_model
    )
    if checks["provider"] == IdentityCheckStatus.OBSERVED_MISMATCH:
        raise InvariantViolationError(
            f"provider identity drift: expected {expected_provider!r}, observed {resp.observed_provider!r}"
        )
    if checks["account"] == IdentityCheckStatus.OBSERVED_MISMATCH:
        raise InvariantViolationError(
            f"account identity drift: expected {expected_account!r}, observed {resp.observed_account!r}"
        )
    if checks["model"] == IdentityCheckStatus.OBSERVED_MISMATCH:
        raise InvariantViolationError(
            f"model identity drift: expected {expected_model!r}, observed {resp.observed_model!r}"
        )
    return checks


def _make_obs(
    *,
    correlation_id: str,
    logical_request_id: str,
    attempt_id: str,
    resp: ProbeResponse,
    provider: str,
    account: str,
    model: str,
    outcome: str,
    failure_origin: str | None = None,
    input_tokens: int = 0,
    output_tokens: int = 0,
    detail: str = "",
) -> QualificationObservation:
    return QualificationObservation(
        correlation_id=correlation_id,
        logical_request_id=logical_request_id,
        attempt_id=attempt_id,
        source_component=resp.source_component,
        transport_backend=resp.transport_backend,
        provider=provider,
        account=account,
        model=model,
        outcome=outcome,
        failure_origin=failure_origin,
        http_status=resp.status_code,
        latency_ms=round(resp.latency_ms, 3),
        input_tokens=input_tokens,
        output_tokens=output_tokens,
        cache_status=_normalize_cache(resp.cache_status),
        detail=detail,
    )


def run_capability_case(
    *,
    capability: str,
    provider: str,
    environment: str,
    account: str,
    model: str,
    declared_capabilities: Mapping[str, bool] | None,
    transport: ProbeTransport,
    budget: QualificationBudgetGuard,
    concurrency_ceiling: int = 2,
    correlation_prefix: str = "qual",
    runtime_generation: int | None = None,
) -> CapabilityResult:
    """Execute one bounded capability qualification case and return typed evidence."""
    if capability not in ALL_CAPABILITIES:
        raise ValueError(f"unknown qualification capability: {capability!r}")

    # Respect explicit declared-unsupported metadata without wasting probes.
    if declared_capabilities is not None and declared_capabilities.get(capability) is False:
        return CapabilityResult(
            capability=capability,
            status=CapabilityQualification.UNSUPPORTED,
            reason="explicitly declared unsupported by target capability metadata",
            evidence={"declared_supported": False},
        )

    corr_id = f"{correlation_prefix}-{capability}-{uuid.uuid4().hex[:8]}"
    req_id = f"req-{uuid.uuid4().hex[:8]}"
    att_id = f"att-{uuid.uuid4().hex[:8]}"
    route_prefix = f"/{environment}" if environment and environment != "primary" else ""
    chat_path = f"{route_prefix}/v1/chat/completions"
    base_headers = {
        "X-Locus-Correlation-Id": corr_id,
        "X-Locus-Request-Id": req_id,
        "X-Locus-No-Fallback": "1",
    }
    # Generation-bound evidence (review round 2): every capability case
    # pins the expected serving generation into the request so the gateway
    # can reject dispatch bound to a different generation, and the
    # observation can carry the generation it was measured against.
    if runtime_generation is not None:
        base_headers["X-Locus-Runtime-Generation"] = str(int(runtime_generation))

    if capability == "concurrency":
        return _run_concurrency_case(
            provider=provider,
            account=account,
            model=model,
            chat_path=chat_path,
            base_headers=base_headers,
            transport=transport,
            budget=budget,
            concurrency_ceiling=concurrency_ceiling,
            corr_id=corr_id,
            runtime_generation=runtime_generation,
        )

    if capability == "native_batching":
        return _run_native_batch_case(
            provider=provider,
            account=account,
            model=model,
            route_prefix=route_prefix,
            base_headers=base_headers,
            transport=transport,
            budget=budget,
            corr_id=corr_id,
            req_id=req_id,
            att_id=att_id,
        )

    # Standard single-probe capabilities: construct payload FIRST so token
    # reservation is derived conservatively from the actual serialized payload (R30-013).
    payload: dict[str, Any] = {
        "model": model,
        "messages": [{"role": "user", "content": "Reply with ok."}],
        "max_tokens": 32,
        "stream": capability in {"streaming", "cancellation"},
    }
    if capability == "tool_calling":
        payload["tools"] = [{
            "type": "function",
            "function": {
                "name": "get_status",
                "description": "Return gateway status",
                "parameters": {"type": "object", "properties": {"target": {"type": "string"}}, "required": ["target"]},
            },
        }]
    elif capability == "reasoning":
        payload["reasoning_effort"] = "low"
        payload["messages"] = [{"role": "user", "content": "What is 2+2?"}]
    elif capability == "structured_output":
        payload["response_format"] = {
            "type": "json_schema",
            "json_schema": {
                "name": "qual_check",
                "schema": {
                    "type": "object",
                    "properties": {"ok": {"type": "boolean"}, "status": {"type": "string"}},
                    "required": ["ok", "status"],
                },
            },
        }
    elif capability == "provider_rejection":
        payload["max_tokens"] = -1  # Deliberate invalid request / synthetic rejection trigger.

    est_in = estimate_payload_input_tokens(payload)
    est_out = max(32, int(payload.get("max_tokens", 32) or 32))
    res = budget.reserve(estimated_input_tokens=est_in, estimated_output_tokens=est_out)

    try:
        resp = transport.send_probe(
            capability=capability,
            path=chat_path,
            method="POST",
            payload=payload,
            headers=base_headers,
            stream=capability in {"streaming", "cancellation"},
            cancel_after_first_chunk=(capability == "cancellation"),
        )
    except BaseException:
        # LOC-R31-012: Once send_probe is invoked, dispatch may have occurred;
        # retain uncertain liability conservatively instead of releasing it.
        budget.retain_uncertain(res)
        raise

    try:
        identity_checks = _check_identity_drift(resp, provider, account, expected_model=model)
    except BaseException:
        budget.retain_uncertain(res)
        raise

    body = resp.json_body()
    in_tok, out_tok, usage_present = _extract_tokens_with_presence(body, resp.stream_events)
    _, failure_origin = (
        classify_http_failure_origin(resp.status_code, resp.headers, body)
        if resp.status_code >= 400
        else ("", "")
    )
    proven_non_billable_error = (
        resp.status_code >= 400
        and not resp.uncertain
        and (
            failure_origin == "local_admission"
            or resp.status_code in {400, 401, 403, 404, 422, 429}
        )
    )
    if (
        resp.uncertain
        or resp.status_code == 0
        or resp.cancelled
        or (resp.status_code == 200 and not usage_present)
        or (resp.status_code >= 400 and not usage_present and not proven_non_billable_error)
    ):
        budget.retain_uncertain(res)
    else:
        budget.settle(res, actual_input_tokens=in_tok, actual_output_tokens=out_tok)

    # Check explicit provider-reported unsupported capability.
    if resp.status_code == 400 and isinstance(body, dict):
        err_type = str((body.get("error") or {}).get("type", "")).lower()
        if "unsupported" in err_type:
            obs = _make_obs(
                correlation_id=corr_id,
                logical_request_id=req_id,
                attempt_id=att_id,
                resp=resp,
                provider=provider,
                account=account,
                model=model,
                outcome="unsupported",
                failure_origin="provider_unsupported",
                detail=err_type,
            )
            return CapabilityResult(
                capability=capability,
                status=CapabilityQualification.UNSUPPORTED,
                observations=(obs,),
                reason=f"provider reported unsupported capability ({err_type})",
            )

    if capability == "non_streaming_completion":
        ok = resp.status_code == 200 and isinstance(body, dict) and bool(body.get("choices")) and resp.settled
        obs = _make_obs(
            correlation_id=corr_id, logical_request_id=req_id, attempt_id=att_id,
            resp=resp, provider=provider, account=account, model=model,
            outcome="verified" if ok else "failed",
            failure_origin=None if ok else classify_http_failure_origin(resp.status_code, resp.headers, body)[1],
            input_tokens=in_tok, output_tokens=out_tok,
        )
        return CapabilityResult(
            capability=capability,
            status=CapabilityQualification.VERIFIED if ok else CapabilityQualification.FAILED,
            observations=(obs,),
            reason="valid non-streaming completion and settlement" if ok else f"status={resp.status_code}",
            evidence={"settled": resp.settled, "input_tokens": in_tok, "output_tokens": out_tok},
        )

    if capability == "streaming":
        has_terminal = any(
            ev == "[DONE]" or "message_stop" in ev or "response.completed" in ev
            for ev in resp.stream_events
        )
        ok = resp.status_code == 200 and len(resp.stream_events) >= 2 and has_terminal
        obs = _make_obs(
            correlation_id=corr_id, logical_request_id=req_id, attempt_id=att_id,
            resp=resp, provider=provider, account=account, model=model,
            outcome="verified" if ok else "failed",
            failure_origin=None if ok else "incomplete_stream",
            input_tokens=in_tok, output_tokens=out_tok,
        )
        return CapabilityResult(
            capability=capability,
            status=CapabilityQualification.VERIFIED if ok else CapabilityQualification.FAILED,
            observations=(obs,),
            reason="valid SSE framing and terminal marker" if ok else "missing SSE frames or terminal marker",
            evidence={"event_count": len(resp.stream_events), "terminal_seen": has_terminal},
        )

    if capability == "tool_calling":
        tool_ok = False
        if resp.status_code == 200 and isinstance(body, dict):
            choices = body.get("choices") or []
            if choices and isinstance(choices[0], dict):
                tcalls = (choices[0].get("message") or {}).get("tool_calls") or []
                if tcalls and isinstance(tcalls[0], dict):
                    fn = tcalls[0].get("function") or {}
                    try:
                        parsed_args = json.loads(fn.get("arguments", ""))
                        tool_ok = bool(tcalls[0].get("id")) and fn.get("name") == "get_status" and isinstance(parsed_args, dict)
                    except ValueError:
                        tool_ok = False
        obs = _make_obs(
            correlation_id=corr_id, logical_request_id=req_id, attempt_id=att_id,
            resp=resp, provider=provider, account=account, model=model,
            outcome="verified" if tool_ok else "failed",
            failure_origin=None if tool_ok else "tool_contract_mismatch",
            input_tokens=in_tok, output_tokens=out_tok,
        )
        return CapabilityResult(
            capability=capability,
            status=CapabilityQualification.VERIFIED if tool_ok else CapabilityQualification.FAILED,
            observations=(obs,),
            reason="tool name, arguments, and ID preserved" if tool_ok else "tool call fields missing or malformed",
        )

    if capability == "reasoning":
        reason_ok = False
        if resp.status_code == 200 and isinstance(body, dict):
            choices = body.get("choices") or []
            if choices and isinstance(choices[0], dict):
                msg = choices[0].get("message") or {}
                reason_ok = bool(msg.get("reasoning_content") or msg.get("reasoning"))
        obs = _make_obs(
            correlation_id=corr_id, logical_request_id=req_id, attempt_id=att_id,
            resp=resp, provider=provider, account=account, model=model,
            outcome="verified" if reason_ok else "failed",
            failure_origin=None if reason_ok else "reasoning_missing",
            input_tokens=in_tok, output_tokens=out_tok,
        )
        return CapabilityResult(
            capability=capability,
            status=CapabilityQualification.VERIFIED if reason_ok else CapabilityQualification.FAILED,
            observations=(obs,),
            reason="reasoning semantics preserved" if reason_ok else "reasoning content absent",
        )

    if capability == "structured_output":
        struct_ok = False
        if resp.status_code == 200 and isinstance(body, dict):
            choices = body.get("choices") or []
            if choices and isinstance(choices[0], dict):
                content = (choices[0].get("message") or {}).get("content", "")
                try:
                    parsed = json.loads(content)
                    struct_ok = isinstance(parsed, dict) and isinstance(parsed.get("ok"), bool) and isinstance(parsed.get("status"), str)
                except ValueError:
                    struct_ok = False
        obs = _make_obs(
            correlation_id=corr_id, logical_request_id=req_id, attempt_id=att_id,
            resp=resp, provider=provider, account=account, model=model,
            outcome="verified" if struct_ok else "failed",
            failure_origin=None if struct_ok else "schema_violation",
            input_tokens=in_tok, output_tokens=out_tok,
        )
        return CapabilityResult(
            capability=capability,
            status=CapabilityQualification.VERIFIED if struct_ok else CapabilityQualification.FAILED,
            observations=(obs,),
            reason="structured JSON output contract maintained" if struct_ok else "response did not satisfy schema",
        )

    if capability == "cancellation":
        cap_obs = transport.query_capacity()
        if not cap_obs.known or cap_obs.active_permits is None:
            obs = _make_obs(
                correlation_id=corr_id, logical_request_id=req_id, attempt_id=att_id,
                resp=resp, provider=provider, account=account, model=model,
                outcome="blocked",
                failure_origin="capacity_status_unknown",
                detail=str(cap_obs.error or "unknown"),
            )
            return CapabilityResult(
                capability=capability,
                status=CapabilityQualification.BLOCKED,
                observations=(obs,),
                reason=f"cannot verify cancellation cleanup: capacity status unknown ({cap_obs.error})",
                evidence={"cancelled": resp.cancelled, "capacity_known": False},
            )
        active_after = max(resp.active_permits_after, cap_obs.active_permits)
        if active_after > 0:
            raise InvariantViolationError(
                f"leaked capacity after cancellation: {active_after} active permit(s) remain"
            )
        ok = resp.cancelled and active_after == 0
        obs = _make_obs(
            correlation_id=corr_id, logical_request_id=req_id, attempt_id=att_id,
            resp=resp, provider=provider, account=account, model=model,
            outcome="verified" if ok else "failed",
            failure_origin=None if ok else "cancellation_unreconciled",
        )
        return CapabilityResult(
            capability=capability,
            status=CapabilityQualification.VERIFIED if ok else CapabilityQualification.FAILED,
            observations=(obs,),
            reason="cancellation reconciled admission and credential reservations" if ok else "cancellation failed",
            evidence={"cancelled": resp.cancelled, "active_permits_after": active_after, "capacity_known": True},
        )

    if capability == "provider_rejection":
        src, origin = classify_http_failure_origin(resp.status_code, resp.headers, body)
        ok = resp.status_code >= 400 and origin.startswith("provider_")
        obs = QualificationObservation(
            correlation_id=corr_id,
            logical_request_id=req_id,
            attempt_id=att_id,
            source_component=resp.source_component,
            transport_backend=resp.transport_backend,
            provider=provider,
            account=account,
            model=model,
            outcome="verified" if ok else "failed",
            failure_origin=origin,
            http_status=resp.status_code,
            latency_ms=round(resp.latency_ms, 3),
            detail=f"classified_source={src}",
        )
        return CapabilityResult(
            capability=capability,
            status=CapabilityQualification.VERIFIED if ok else CapabilityQualification.FAILED,
            observations=(obs,),
            reason=f"provider rejection classified as {origin}" if ok else f"unexpected classification {origin}",
            evidence={"http_status": resp.status_code, "failure_origin": origin},
        )

    if capability == "retry":
        if resp.dispatch_count > 1:
            raise InvariantViolationError(
                f"duplicate dispatch after uncertain outcome: dispatch_count={resp.dispatch_count}"
            )
        ok = resp.uncertain and resp.dispatch_count == 1
        obs = _make_obs(
            correlation_id=corr_id, logical_request_id=req_id, attempt_id=att_id,
            resp=resp, provider=provider, account=account, model=model,
            outcome="verified" if ok else "failed",
            failure_origin="upstream_uncertain" if resp.uncertain else "unexpected_retry_state",
        )
        return CapabilityResult(
            capability=capability,
            status=CapabilityQualification.VERIFIED if ok else CapabilityQualification.FAILED,
            observations=(obs,),
            reason="no duplicate execution after uncertain outcome" if ok else "uncertain outcome not preserved",
            evidence={"dispatch_count": resp.dispatch_count, "uncertain": resp.uncertain},
        )

    if capability == "cache_telemetry":
        cache_state = _normalize_cache(resp.cache_status)
        ok = resp.status_code == 200 and cache_state in VALID_CACHE_STATES
        obs = _make_obs(
            correlation_id=corr_id, logical_request_id=req_id, attempt_id=att_id,
            resp=resp, provider=provider, account=account, model=model,
            outcome="verified" if ok else "failed",
            input_tokens=in_tok, output_tokens=out_tok,
        )
        return CapabilityResult(
            capability=capability,
            status=CapabilityQualification.VERIFIED if ok else CapabilityQualification.FAILED,
            observations=(obs,),
            reason=f"truthful cache telemetry reported ({cache_state})" if ok else "cache telemetry failed",
            evidence={"cache_status": cache_state},
        )

    if capability == "credential_isolation":
        body_text = resp.body_bytes.decode("utf-8", errors="replace").lower()
        secret_leak = "sk-" in body_text or "bearer " in body_text or "locus_" in body_text
        if secret_leak:
            raise InvariantViolationError("secret-like material detected in qualification response body")
        # LOC-R32-009: Missing observed provider, account, OR model identity is BLOCKED (NOT_OBSERVED), never VERIFIED!
        identity_map = {k: v.value for k, v in identity_checks.items()}
        if any(v == IdentityCheckStatus.NOT_OBSERVED for v in identity_checks.values()):
            obs = _make_obs(
                correlation_id=corr_id, logical_request_id=req_id, attempt_id=att_id,
                resp=resp, provider=provider, account=account, model=model,
                outcome="blocked",
                failure_origin="missing_identity_evidence",
                input_tokens=in_tok, output_tokens=out_tok,
            )
            return CapabilityResult(
                capability=capability,
                status=CapabilityQualification.BLOCKED,
                observations=(obs,),
                reason="missing observed provider/account/model identity evidence; cannot verify isolation",
                evidence={
                    "observed_provider": resp.observed_provider,
                    "observed_account": resp.observed_account,
                    "observed_model": resp.observed_model,
                    "identity_checks": identity_map,
                },
            )
        ok = (
            resp.status_code == 200
            and identity_checks["provider"] == IdentityCheckStatus.OBSERVED_MATCH
            and identity_checks["account"] == IdentityCheckStatus.OBSERVED_MATCH
            and identity_checks["model"] == IdentityCheckStatus.OBSERVED_MATCH
        )
        obs = _make_obs(
            correlation_id=corr_id, logical_request_id=req_id, attempt_id=att_id,
            resp=resp, provider=provider, account=account, model=model,
            outcome="verified" if ok else "failed",
            input_tokens=in_tok, output_tokens=out_tok,
        )
        return CapabilityResult(
            capability=capability,
            status=CapabilityQualification.VERIFIED if ok else CapabilityQualification.FAILED,
            observations=(obs,),
            reason="provider/account/model identity isolated with zero secret leakage" if ok else "identity mismatch",
            evidence={
                "observed_provider": resp.observed_provider,
                "observed_account": resp.observed_account,
                "observed_model": resp.observed_model,
                "identity_checks": identity_map,
            },
        )

    raise ValueError(f"unhandled capability: {capability}")


def _run_concurrency_case(
    *,
    provider: str,
    account: str,
    model: str,
    chat_path: str,
    base_headers: Mapping[str, str],
    transport: ProbeTransport,
    budget: QualificationBudgetGuard,
    concurrency_ceiling: int,
    corr_id: str,
    runtime_generation: int | None = None,
) -> CapabilityResult:
    probe_count = min(concurrency_ceiling + 1, max(1, budget.max_requests - budget.reserved_requests))
    # LOC-R35 finding 07: the case only proves the ceiling when the budget can
    # admit at least ceiling+1 simultaneous attempts. A smaller budget would
    # serialize dispatch and can never evidence respect of the ceiling, so the
    # case is BLOCKED before anything is dispatched or reserved.
    if probe_count < concurrency_ceiling + 1:
        return CapabilityResult(
            capability="concurrency",
            status=CapabilityQualification.BLOCKED,
            observations=(),
            reason=(
                f"insufficient request budget headroom: concurrency verification requires "
                f"capacity for at least {concurrency_ceiling + 1} concurrent attempts "
                f"(ceiling {concurrency_ceiling} + 1), but the request budget admits only "
                f"{max(0, budget.max_requests - budget.reserved_requests)}; nothing dispatched"
            ),
            evidence={
                "ceiling": concurrency_ceiling,
                "required_attempts": concurrency_ceiling + 1,
                "available_requests": max(
                    0, budget.max_requests - budget.reserved_requests),
                "max_observed_active": getattr(transport, "max_observed_active", None),
            },
        )
    reservations = budget.reserve_group(
        probe_count, estimated_input_tokens=16, estimated_output_tokens=16)
    responses: list[ProbeResponse | None] = [None] * probe_count
    errors: list[Exception] = []
    # Synchronized release (review round 2): a start() loop lets the first
    # thread finish before the last one starts, which serializes the case
    # and starves the pressure evidence. Every worker blocks on a barrier
    # that opens only when ALL threads are ready, then all dispatch
    # together.
    start_barrier = threading.Barrier(probe_count, timeout=10.0)

    def _worker(idx: int) -> None:
        try:
            start_barrier.wait()
            responses[idx] = transport.send_probe(
                capability="concurrency",
                path=chat_path,
                method="POST",
                payload={"model": model, "messages": [{"role": "user", "content": "ping"}], "max_tokens": 16},
                headers={**base_headers, "X-Locus-Attempt-Index": str(idx)},
            )
        except Exception as exc:
            errors.append(exc)

    threads = [threading.Thread(target=_worker, args=(i,)) for i in range(probe_count)]
    for t in threads:
        t.start()
    # One monotonic deadline (finding 08): every worker waits against the
    # SAME absolute deadline, never a fresh 15s join per thread that could
    # add up to probe_count x 15s of unobserved waiting.
    join_deadline = time.monotonic() + 15.0
    for t in threads:
        remaining = max(0.0, join_deadline - time.monotonic())
        t.join(timeout=remaining)
    # Cancellation verification (review round 2, item 6): after the shared
    # deadline, workers still alive are recorded explicitly. A live worker
    # holds a reservation whose side effects are unknown — its outcome can
    # never be counted as a success and its hold stays retained.
    live_workers = sum(1 for t in threads if t.is_alive())

    if errors:
        for res in reservations:
            budget.retain_uncertain(res)
        raise errors[0]

    observations: list[QualificationObservation] = []
    local_rejections = 0
    succeeded = 0
    uncertain_count = 0
    for idx, (res, resp) in enumerate(zip(reservations, responses)):
        if resp is None:
            budget.retain_uncertain(res)
            continue
        try:
            _check_identity_drift(resp, provider, account, expected_model=model)
        except BaseException:
            budget.retain_uncertain(res)
            raise
        body = resp.json_body()
        in_tok, out_tok, usage_present = _extract_tokens_with_presence(body, resp.stream_events)
        if resp.uncertain or resp.status_code == 0 or (resp.status_code == 200 and not usage_present):
            budget.retain_uncertain(res)
            uncertain_count += 1
        else:
            budget.settle(res, actual_input_tokens=in_tok, actual_output_tokens=out_tok)
        if resp.status_code == 200:
            succeeded += 1
            origin = None
            outcome = "ok"
        else:
            src, origin = classify_http_failure_origin(resp.status_code, resp.headers, body)
            if origin == "local_admission":
                local_rejections += 1
            outcome = "rejected"
        observations.append(
            _make_obs(
                correlation_id=corr_id,
                logical_request_id=f"conc-req-{idx}",
                attempt_id=f"conc-att-{idx}",
                resp=resp,
                provider=provider,
                account=account,
                model=model,
                outcome=outcome,
                failure_origin=origin,
                input_tokens=in_tok,
                output_tokens=out_tok,
            )
        )

    # LOC-R31-013/014: Measure authoritative simultaneous occupancy only.
    # Never fall back to counting completed responses (queued completions
    # legitimately exceed concurrency_ceiling while respecting simultaneous ceiling).
    max_observed = getattr(transport, "max_observed_active", None)
    if max_observed is None:
        return CapabilityResult(
            capability="concurrency",
            status=CapabilityQualification.BLOCKED,
            observations=tuple(observations),
            reason="authoritative simultaneous occupancy unavailable; cannot verify concurrency ceiling",
            evidence={
                "ceiling": concurrency_ceiling,
                "max_observed_active": None,
                "succeeded": succeeded,
                "local_rejections": local_rejections,
            },
        )
    # Missing responses (deadline hit) are UNKNOWN outcomes, never successes:
    # each is retained as uncertain and suppresses the verified verdict.
    # Workers still alive at the deadline are named explicitly: their holds
    # are retained (never released as unsent) because their dispatch side
    # effects are unknown, and a still-live worker is itself failure
    # evidence for the cancellation contract.
    missing = sum(1 for resp in responses if resp is None)
    if missing or live_workers:
        for res in reservations:
            budget.retain_uncertain(res)
        return CapabilityResult(
            capability="concurrency",
            status=CapabilityQualification.BLOCKED,
            observations=tuple(observations),
            reason=(
                f"{missing} of {probe_count} concurrency probes produced no "
                "response before the shared deadline "
                f"({live_workers} worker(s) still alive); outcomes are "
                "unknown, not successes"
            ),
            evidence={
                "ceiling": concurrency_ceiling,
                "max_observed_active": max_observed,
                "succeeded": succeeded,
                "local_rejections": local_rejections,
                "missing_responses": missing,
                "live_workers_after_deadline": live_workers,
            },
        )
    # Retained uncertainty (finding 08): a case whose responses are flagged
    # uncertain can NEVER return verified. The uncertainty was accepted
    # above (retain_uncertain); the verdict must reflect it.
    if uncertain_count:
        return CapabilityResult(
            capability="concurrency",
            status=CapabilityQualification.BLOCKED,
            observations=tuple(observations),
            reason=(
                f"{uncertain_count} of {probe_count} concurrency outcomes "
                "are uncertain; ambiguity cannot count toward a verified "
                "ceiling result"
            ),
            evidence={
                "ceiling": concurrency_ceiling,
                "max_observed_active": max_observed,
                "succeeded": succeeded,
                "local_rejections": local_rejections,
                "uncertain_outcomes": uncertain_count,
            },
        )
    # Pressure evidence (finding 08, round 2): the required peak depends on
    # the ceiling being qualified. A ceiling of ONE is respected exactly
    # when probes are forced to serialize — the peak MUST be 1 and the
    # dispatch must have overlapped (more probes than permits), so the
    # serialization itself is the evidence. For ceilings above one the
    # case must observe AT LEAST TWO probes genuinely in flight: a peak of
    # 1 never exercised the multi-permit path. In both cases the observed
    # peak must never EXCEED the ceiling.
    if concurrency_ceiling <= 1:
        offered_pressure = int(max_observed) == 1 and probe_count > 1
        pressure_reason = (
            f"ceiling-1 serialization observed: peak={max_observed} with "
            f"{probe_count} synchronized probes"
            if offered_pressure
            else f"ceiling-1 contract violated: peak={max_observed} "
                 f"(expected exactly 1 with {probe_count} probes)"
        )
    else:
        offered_pressure = int(max_observed) >= 2
        pressure_reason = (
            f"overlap observed: peak={max_observed} against ceiling "
            f"{concurrency_ceiling}"
            if offered_pressure
            else f"no overlap evidence: peak={max_observed}; a serialized "
                 f"dispatch never exercised the multi-permit ceiling "
                 f"({concurrency_ceiling})"
        )
    ceiling_respected = (
        int(max_observed) <= concurrency_ceiling
        and (succeeded > 0 or local_rejections > 0)
        and offered_pressure
    )
    if not offered_pressure:
        return CapabilityResult(
            capability="concurrency",
            status=CapabilityQualification.BLOCKED,
            observations=tuple(observations),
            reason=pressure_reason,
            evidence={
                "ceiling": concurrency_ceiling,
                "max_observed_active": max_observed,
                "succeeded": succeeded,
                "local_rejections": local_rejections,
                "offered_pressure": offered_pressure,
            },
        )
    return CapabilityResult(
        capability="concurrency",
        status=CapabilityQualification.VERIFIED if ceiling_respected else CapabilityQualification.FAILED,
        observations=tuple(observations),
        reason=(
            f"authority ceiling ({concurrency_ceiling}) respected: max_simultaneous={max_observed}, "
            f"{succeeded} succeeded, {local_rejections} local rejections"
            if ceiling_respected
            else f"ceiling violation: max_simultaneous={max_observed} (ceiling={concurrency_ceiling})"
        ),
        evidence={
            "ceiling": concurrency_ceiling,
            "max_observed_active": max_observed,
            "succeeded": succeeded,
            "local_rejections": local_rejections,
            # The generation every probe was dispatched against: pressure
            # measured across a generation change is not target evidence
            # (review round 2, item 3).
            "runtime_generation": runtime_generation,
        },
    )


def _run_native_batch_case(
    *,
    provider: str,
    account: str,
    model: str,
    route_prefix: str,
    base_headers: Mapping[str, str],
    transport: ProbeTransport,
    budget: QualificationBudgetGuard,
    corr_id: str,
    req_id: str,
    att_id: str,
) -> CapabilityResult:
    res = budget.reserve(estimated_input_tokens=16, estimated_output_tokens=16)
    batch_path = f"{route_prefix}/v1/batches"
    try:
        submit_resp = transport.send_probe(
            capability="native_batching",
            path=batch_path,
            method="POST",
            payload={"model": model, "items": [{"custom_id": "qual-1", "messages": [{"role": "user", "content": "ok"}]}]},
            headers=base_headers,
        )
    except BaseException:
        budget.retain_uncertain(res)
        raise

    try:
        _check_identity_drift(submit_resp, provider, account, expected_model=model)
    except BaseException:
        budget.retain_uncertain(res)
        raise

    body = submit_resp.json_body()
    if submit_resp.status_code in {400, 404, 405, 501}:
        budget.settle(res, actual_input_tokens=0, actual_output_tokens=0)
        obs = _make_obs(
            correlation_id=corr_id, logical_request_id=req_id, attempt_id=att_id,
            resp=submit_resp, provider=provider, account=account, model=model,
            outcome="unsupported", failure_origin="provider_unsupported",
        )
        return CapabilityResult(
            capability="native_batching",
            status=CapabilityQualification.UNSUPPORTED,
            observations=(obs,),
            reason=f"native batching unsupported (HTTP {submit_resp.status_code})",
        )

    batch_id = str((body or {}).get("id", "") or "")
    if submit_resp.status_code not in {200, 201, 202} or not batch_id:
        if submit_resp.uncertain or submit_resp.status_code == 0:
            budget.retain_uncertain(res)
        else:
            budget.settle(res, actual_input_tokens=0, actual_output_tokens=0)
        obs = _make_obs(
            correlation_id=corr_id, logical_request_id=req_id, attempt_id=att_id,
            resp=submit_resp, provider=provider, account=account, model=model,
            outcome="failed", failure_origin="batch_submit_failed",
        )
        return CapabilityResult(
            capability="native_batching",
            status=CapabilityQualification.FAILED,
            observations=(obs,),
            reason="native batch submission did not return a valid batch id",
        )

    # LOC-R32-012: Bounded polling loop with absolute deadline; retains uncertain
    # liability if deadline expires while batch remains active.
    poll_deadline = time.monotonic() + min(float(budget.deadline_seconds), 30.0)
    max_polls = 5
    poll_attempts = 0
    poll_resp = None
    poll_body: dict[str, Any] | None = None
    poll_status = ""
    while poll_attempts < max_polls:
        poll_attempts += 1
        try:
            poll_resp = transport.send_probe(
                capability="native_batching",
                path=f"{batch_path}/{batch_id}",
                method="GET",
                payload=None,
                headers=base_headers,
            )
        except BaseException:
            budget.retain_uncertain(res)
            raise
        try:
            _check_identity_drift(poll_resp, provider, account, expected_model=model)
        except BaseException:
            budget.retain_uncertain(res)
            raise
        poll_body = poll_resp.json_body()
        poll_status = str((poll_body or {}).get("status", "")).lower()
        if poll_status in {"completed", "cancelled", "failed", "expired"} or poll_resp.status_code != 200:
            break
        if time.monotonic() >= poll_deadline:
            break
        time.sleep(0.05)

    assert poll_resp is not None
    in_tok, out_tok, usage_present = _extract_tokens_with_presence(poll_body, poll_resp.stream_events)
    terminal_reached = poll_status in {"completed", "cancelled"}
    settled = bool((poll_body or {}).get("settled", False)) and terminal_reached
    if (
        not terminal_reached
        or not settled
        or poll_resp.uncertain
        or poll_resp.status_code == 0
        or (poll_resp.status_code == 200 and not usage_present)
    ):
        budget.retain_uncertain(res)
    else:
        budget.settle(res, actual_input_tokens=in_tok, actual_output_tokens=out_tok)
    ok = poll_resp.status_code == 200 and terminal_reached and settled and usage_present
    obs = _make_obs(
        correlation_id=corr_id, logical_request_id=req_id, attempt_id=att_id,
        resp=poll_resp, provider=provider, account=account, model=model,
        outcome="verified" if ok else "failed",
        input_tokens=in_tok, output_tokens=out_tok,
        detail=f"batch_id={batch_id} status={poll_status} polls={poll_attempts}",
    )
    return CapabilityResult(
        capability="native_batching",
        status=CapabilityQualification.VERIFIED if ok else CapabilityQualification.FAILED,
        observations=(obs,),
        reason="native batch submit, bounded poll, and terminal settlement verified" if ok else f"batch_status={poll_status}",
        evidence={
            "batch_id": batch_id,
            "status": poll_status,
            "settled": settled,
            "usage_present": usage_present,
            "poll_attempts": poll_attempts,
        },
    )
