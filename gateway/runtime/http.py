"""gateway.runtime.http — HTTP translation for control and proxy endpoints.

Translates HTTP input into coordinator requests and serializes results.
Owns no model router, spend ledger, or admission policy.
"""

from __future__ import annotations

import json
import os
import threading
import time
from enum import Enum
from typing import Any, Dict, Optional, Tuple

#: Administrative control-plane body ceiling. Deliberately far below the
#: (potentially large) inference body limit.
CONTROL_BODY_MAX_BYTES = 64 * 1024

#: Precommit stall grace: a held SSE prefix that sees no decisive
#: classification within this long is FAILED CLOSED -- never released
#: live. Fast-complete bodies (stubs included) classify in
#: milliseconds, so this only affects genuinely stalled slow-start
#: streams. Trade-off (acknowledged, enforced): no finite inspection
#: period can guarantee classification of arbitrarily delayed or
#: adversarially fragmented content while also guaranteeing immediate
#: live forwarding. The gate therefore withholds headers until
#: progress or a classified terminal, and a stall without sufficient
#: progress evidence terminates with a typed upstream-incomplete /
#: gateway-timeout outcome BEFORE headers commit. The fuse, guard
#: telemetry, and spend-uncertainty accounting still apply, and
#: execution evidence stays EXECUTED (a stall never proves the
#: provider never ran).
#:
#: Legitimate slow streams remain supported through an explicit
#: opt-in: ``FI_GW_PRECOMMIT_BEST_EFFORT=1`` restores best-effort
#: early forwarding after the grace (documented as NOT guaranteeing
#: stub suppression). The default (unset/``0``) is fail-closed.
PRECOMMIT_HOLD_GRACE_S = 15.0

# Long-context Responses streams may emit large setup/reasoning frames before
# the first answer delta. Keep the fail-closed inspection buffer bounded while
# accommodating those real provider streams.
PRECOMMIT_WINDOW_BYTES = 1 << 20


class PrecommitPolicy(str, Enum):
    """Explicit, typed precommit gate policy (P0-01)."""

    HOLDING = "holding"
    PROGRESS_CONFIRMED = "progress_confirmed"
    STUB_REJECTED = "stub_rejected"
    STALLED_UNCLASSIFIED = "stalled_unclassified"
    COMMITTED = "committed"
    CLOSED = "closed"


def _precommit_best_effort_enabled() -> bool:
    """Whether best-effort early forwarding is explicitly opted in.

    Read live so tests can pin/unpin per case. Default fail-closed.
    """
    try:
        return os.environ.get("FI_GW_PRECOMMIT_BEST_EFFORT", "0") == "1"
    except Exception:
        return False


class PrecommitGate:
    """Request-scoped precommit gate with synchronized state (P0-02).

    The request's delivery executor is the SOLE owner of ``H.wfile``
    and HTTP header writes. The watchdog thread NEVER writes: it only
    transitions this gate to :data:`PrecommitPolicy.STALLED_UNCLASSIFIED`
    and sets :attr:`stalled`. All buffer mutation, snapshot, verdict
    publication, and terminal transitions happen under :attr:`lock`;
    exactly one actor may transition into ``COMMITTED`` via
    :meth:`try_commit`. The gate lock is NEVER held during a network
    read or a downstream write: commit byte-copies are snapshotted
    under the lock, then written outside it.

    ``generation`` invalidates stale watchdog events: a fire carrying
    an older generation is a no-op and can never touch a newer
    attempt's window.
    """

    def __init__(self, *, window: int = PRECOMMIT_WINDOW_BYTES, generation: int = 0):
        self.lock = threading.Lock()
        self._created_monotonic = time.monotonic()
        self.transitions = []
        self.policy = PrecommitPolicy.HOLDING
        self.buffer = bytearray()
        self.window = int(window or PRECOMMIT_WINDOW_BYTES)
        self.generation = int(generation or 0)
        self.stalled = threading.Event()
        self.stall_reason = ""
        self.overflow = False
        self.verdict: Any = None
        self.classification_error = ""
        self.committed = False
        self.closed = False
        self.deadline = time.monotonic() + PRECOMMIT_HOLD_GRACE_S
        self.best_effort = _precommit_best_effort_enabled()

    @property
    def policy(self) -> PrecommitPolicy:
        return self._policy

    @policy.setter
    def policy(self, value: PrecommitPolicy) -> None:
        if getattr(self, "_policy", None) != value:
            self.transitions.append({
                "policy": value.value,
                "elapsed_ms": max(0.0, time.monotonic() - self._created_monotonic) * 1000,
            })
            del self.transitions[:-16]
        self._policy = value

    def arm_deadline(self, grace_s: float = PRECOMMIT_HOLD_GRACE_S) -> None:
        with self.lock:
            if self.closed or self.committed:
                return
            self.deadline = time.monotonic() + max(
                0.05, float(grace_s))

    def signal_stall(
        self, generation: int, reason: str = "precommit_stall_timeout"
    ) -> bool:
        """Watchdog-only transition: HOLDING -> STALLED_UNCLASSIFIED.

        Never writes. Returns True when this call stalled the gate.
        """
        with self.lock:
            if generation != self.generation:
                return False
            if self.closed or self.committed:
                return False
            if self.policy is not PrecommitPolicy.HOLDING:
                return False
            if time.monotonic() < self.deadline:
                # A cancelled watchdog may already be running when a fresh
                # chunk rearms the deadline. Recheck under the gate lock.
                return False
            if not self.buffer:
                # Nothing withheld: no commit exists to protect, and an
                # idle upstream with zero bytes is the transport's
                # first-byte timeout domain, not the gate's.
                return False
            if self.best_effort:
                # Explicit opt-in: caller (request thread) may forward
                # early; the watchdog itself still writes nothing.
                return False
            self.policy = PrecommitPolicy.STALLED_UNCLASSIFIED
            self.stall_reason = reason
            self.stalled.set()
            return True

    def signal_overflow(self) -> bool:
        """Window-exhaustion without trustworthy classification.

        Best-effort opt-in lets the request thread forward; otherwise
        the gate stalls fail-closed with an explicit overflow reason.
        Watchdog/thread-safe; never writes.
        """
        with self.lock:
            if self.closed or self.committed:
                return False
            if self.policy is not PrecommitPolicy.HOLDING:
                return False
            if self.best_effort:
                return False
            self.policy = PrecommitPolicy.STALLED_UNCLASSIFIED
            self.stall_reason = "precommit_window_overflow"
            self.overflow = True
            self.stalled.set()
            return True

    def append(self, chunk: bytes, *, grace_s: Optional[float] = None) -> Tuple[bytes, bool, str]:
        """Publish bytes and optional liveness renewal in one lock transaction."""
        with self.lock:
            if chunk:
                self.buffer.extend(chunk)
                if (grace_s is not None and not self.closed
                        and not self.committed
                        and self.policy is PrecommitPolicy.HOLDING):
                    self.deadline = time.monotonic() + max(0.05, float(grace_s))
            return (
                bytes(self.buffer),
                self.stalled.is_set(),
                self.stall_reason,
            )

    def snapshot(self) -> bytes:
        with self.lock:
            return bytes(self.buffer)

    def take_held(self) -> bytes:
        """Drain the withheld window under lock (settle path only)."""
        with self.lock:
            held = bytes(self.buffer)
            self.buffer.clear()
            return held

    def publish_verdict(self, verdict: Any) -> None:
        with self.lock:
            self.verdict = verdict

    def try_commit(self, generation: int) -> bool:
        """Exactly-once COMMITTED transition for the owning thread."""
        with self.lock:
            if generation != self.generation:
                return False
            if self.closed or self.committed:
                return False
            if self.policy is PrecommitPolicy.STALLED_UNCLASSIFIED:
                return False
            if self.policy is PrecommitPolicy.STUB_REJECTED:
                return False
            self.committed = True
            self.policy = PrecommitPolicy.COMMITTED
            return True

    def rollback_commit(self, generation: int) -> None:
        """Undo a try_commit whose downstream write failed (request thread).

        Only the committing request thread calls this, synchronously
        after its own failed commit, so no other actor can have
        legitimately committed meanwhile. Restores HOLDING (or the
        prior terminal state) so settle observes uncommitted truth.
        """
        with self.lock:
            if generation != self.generation:
                return
            if not self.committed:
                return
            self.committed = False
            if self.policy is PrecommitPolicy.COMMITTED:
                self.policy = PrecommitPolicy.HOLDING

    def mark_progress(self) -> None:
        with self.lock:
            if (
                self.policy is PrecommitPolicy.HOLDING
                and not self.committed
                and not self.closed
            ):
                self.policy = PrecommitPolicy.PROGRESS_CONFIRMED

    def mark_stub_rejected(self) -> None:
        with self.lock:
            if not self.committed and not self.closed:
                self.policy = PrecommitPolicy.STUB_REJECTED

    def close(self) -> None:
        with self.lock:
            self.closed = True
            if (
                self.policy is not PrecommitPolicy.COMMITTED
                and self.policy is not PrecommitPolicy.STUB_REJECTED
                and self.policy
                is not PrecommitPolicy.STALLED_UNCLASSIFIED
            ):
                self.policy = PrecommitPolicy.CLOSED
            self.stalled.set()

    def is_stalled(self) -> bool:
        return self.stalled.is_set()


class PrecommitWatchdog:
    """Single-schedule precommit stall watchdog with owner-token fencing.

    Exactly one live timer per request. Every schedule mints a new
    owner token under ``state["gate_lock"]`` and reserves the slot
    (pending) BEFORE ``Timer.start()`` runs, so a concurrent arm can
    never observe a published-but-unstarted timer via ``is_alive()``
    and schedule a duplicate. A firing callback proves ownership --
    token match under the same lock -- before it may clear or
    reschedule the slot; stale generations and disarmed gates no-op.
    The callback never writes downstream output; it only signals the
    gate, exactly like the previous implementation.
    """

    def __init__(self, state: Any, gate_fn: Any) -> None:
        self._state = state
        self._gate_fn = gate_fn

    def _gate(self) -> Any:
        try:
            return self._gate_fn()
        except Exception:
            return None

    def schedule(self, delay_s: float) -> bool:
        """Reserve, start, and publish one watchdog. Returns True if live."""
        state = self._state
        try:
            gate = self._gate()
            try:
                generation = int(
                    state.get("precommit_generation", 0) or 0)
            except Exception:
                generation = 0
            try:
                delay = max(0.05, float(delay_s))
            except Exception:
                delay = PRECOMMIT_HOLD_GRACE_S
            with state["gate_lock"]:
                if state.get("precommit_disarmed"):
                    return False
                if state.get("precommit_timer_pending"):
                    # Another thread reserved a schedule that is
                    # starting now; exactly one watchdog is on its way.
                    return True
                existing = state.get("precommit_timer")
                if existing is not None:
                    try:
                        if bool(existing.is_alive()):
                            return True
                    except Exception:
                        return True
                    state["precommit_timer"] = None
                try:
                    token = int(state.get("precommit_timer_token", 0) or 0) + 1
                except Exception:
                    token = 1
                state["precommit_timer_token"] = token
                state["precommit_timer"] = None
                state["precommit_timer_pending"] = True
            timer = threading.Timer(
                delay,
                self.fire,
                args=(generation, gate, token))
            timer.daemon = True
            try:
                timer.start()
            except Exception:
                with state["gate_lock"]:
                    if state.get("precommit_timer_token") == token:
                        state["precommit_timer_pending"] = False
                return False
            with state["gate_lock"]:
                if state.get("precommit_disarmed") or (
                        state.get("precommit_timer_token") != token):
                    # Superseded or disarmed while starting: cancel the
                    # orphan; its fire (if it ever runs) carries a
                    # stale token and no-ops.
                    state["precommit_timer_pending"] = False
                    orphan = timer
                else:
                    state["precommit_timer"] = timer
                    state["precommit_timer_pending"] = False
                    return True
            try:
                orphan.cancel()
            except Exception:
                pass
            return False
        except Exception:
            return False

    def arm(self) -> None:
        """Ensure one watchdog exists for the remaining hold interval.

        The exactly-once guarantee lives in schedule()'s atomic
        reserve: concurrent arms serialize there, so this only
        computes the remaining interval.
        """
        state = self._state
        try:
            gate = self._gate()
            if gate is not None:
                try:
                    remaining = float(getattr(
                        gate, "deadline", 0.0) or 0.0) - time.monotonic()
                except Exception:
                    remaining = PRECOMMIT_HOLD_GRACE_S
            else:
                remaining = PRECOMMIT_HOLD_GRACE_S
            if remaining <= 0:
                remaining = PRECOMMIT_HOLD_GRACE_S
            self.schedule(remaining)
        except Exception:
            pass

    def rearm(self) -> None:
        """Liveness is proven by deadline renewal in the gate; never
        recreate the timer here. Ensures one watchdog is live."""
        self.arm()

    def disarm(self) -> None:
        """Pin the gate: invalidate every outstanding schedule."""
        state = self._state
        try:
            with state["gate_lock"]:
                state["precommit_disarmed"] = True
                try:
                    token = int(state.get("precommit_timer_token", 0) or 0) + 1
                except Exception:
                    token = 1
                state["precommit_timer_token"] = token
                state["precommit_timer_pending"] = False
                timer = state.get("precommit_timer")
                state["precommit_timer"] = None
            if timer is not None:
                try:
                    timer.cancel()
                except Exception:
                    pass
        except Exception:
            pass

    def reset_for_new_attempt(self) -> Any:
        """Invalidate the prior attempt's schedule; returns its timer."""
        state = self._state
        try:
            with state["gate_lock"]:
                try:
                    token = int(state.get("precommit_timer_token", 0) or 0) + 1
                except Exception:
                    token = 1
                state["precommit_timer_token"] = token
                state["precommit_timer_pending"] = False
                old_timer = state.get("precommit_timer")
                state["precommit_timer"] = None
                state["precommit_disarmed"] = False
            if old_timer is not None:
                try:
                    old_timer.cancel()
                except Exception:
                    pass
        except Exception:
            pass
        return None

    def fire(
        self,
        _generation: int = 0,
        _gate: Any = None,
        _token: int = 0,
    ) -> None:
        """Watchdog thread: signal-only. Proves schedule ownership
        before touching the slot; reschedules when the monotonic
        deadline was extended, stalls fail-closed otherwise."""
        state = self._state
        reschedule_delay: float = 0.0
        try:
            gate = _gate if _gate is not None else self._gate()
            if gate is None:
                return
            try:
                generation = int(_generation or 0)
            except Exception:
                generation = 0
            if not generation:
                try:
                    generation = int(getattr(
                        gate, "generation", 0) or 0)
                except Exception:
                    return
            try:
                token = int(_token or 0)
            except Exception:
                return
            with state["gate_lock"]:
                if state.get("precommit_disarmed"):
                    return
                if int(state.get("precommit_timer_token", 0) or 0) != token:
                    # Stale schedule: a newer arm/disarm owns the slot.
                    return
                if state.get("precommit_timer") is None and not bool(
                        state.get("precommit_timer_pending")):
                    # Slot already consumed and nothing pending: a
                    # duplicate fire. Never stall twice.
                    return
                state["precommit_timer"] = None
                state["precommit_timer_pending"] = False
            try:
                if int(getattr(gate, "generation", generation)
                        or 0) != int(generation or 0):
                    return
            except Exception:
                pass
            try:
                if bool(getattr(gate, "committed", False)) or bool(
                        getattr(gate, "closed", False)):
                    return
            except Exception:
                pass
            try:
                if getattr(gate, "policy", None) is not PrecommitPolicy.HOLDING:
                    return
            except Exception:
                pass
            try:
                remaining = float(getattr(
                    gate, "deadline", 0.0) or 0.0) - time.monotonic()
            except Exception:
                remaining = 0.0
            if remaining > 0.05:
                reschedule_delay = remaining
            else:
                try:
                    gate.signal_stall(generation)
                except Exception:
                    pass
                try:
                    with state["gate_lock"]:
                        if gate.is_stalled():
                            state["precommit_stall_reason"] = str(
                                getattr(gate, "stall_reason", "") or (
                                    "precommit_stall_timeout"))
                except Exception:
                    pass
                return
        except Exception:
            return
        if reschedule_delay > 0:
            self.schedule(reschedule_delay)


class ControlBodyError(ValueError):
    """Typed control-body failure with an HTTP status and code."""

    def __init__(self, status: int, code: str, message: str):
        super().__init__(message)
        self.status = status
        self.code = code


def _has_content_length(headers: Any) -> bool:
    """Case-insensitive Content-Length presence check (no body read)."""
    if headers is None:
        return False
    get = getattr(headers, "get", None)
    if callable(get):
        for key in ("Content-Length", "content-length", "CONTENT-LENGTH"):
            try:
                if get(key) is not None:
                    return True
            except Exception:
                continue
        try:
            items = headers.items()
        except Exception:
            return False
        for k, _v in items:
            try:
                if isinstance(k, str) and k.lower() == "content-length":
                    return True
            except Exception:
                continue
        return False
    try:
        return "Content-Length" in headers
    except Exception:
        return False


def read_control_body(handler: Any, *, max_bytes: int = CONTROL_BODY_MAX_BYTES,
                      timeout: float = 10.0) -> bytes:
    """Bounded control-plane body reader (HTTP translation layer).

    The authoritative byte discipline lives in
    :func:`gateway.transport.read_control_body`; this wrapper only
    adapts handler-shaped input and translates its typed failures into
    the HTTP-layer :class:`ControlBodyError` (status + code + message)
    the endpoints serialize. Kept here so control endpoints never
    touch ``rfile`` directly.

    - Missing Content-Length -> b"" (no body): an absent reload body
      means "rebuild from the current environment", a long-standing
      tolerance preserved here.
    - Invalid or negative length -> 400; above the administrative
      ceiling -> 413 without buffering; contradictory framing -> 400;
      stalled/truncated upload -> 408/400 after the bounded deadline.
    """
    headers = getattr(handler, "headers", {}) or {}
    if not _has_content_length(headers):
        return b""
    from gateway.transport import (
        ControlBodyError as _TransportBodyError,
    )
    from gateway.transport import read_control_body as _read_bounded

    deadline = time.monotonic() + max(0.1, float(timeout))
    try:
        return _read_bounded(
            handler.rfile, headers,
            max_bytes=max_bytes, deadline=deadline)
    except _TransportBodyError as exc:
        status = getattr(exc, "status", 400)
        if status == 408:
            code = "control_body_timeout"
        elif status == 413:
            code = "control_body_too_large"
        else:
            code = "invalid_control_body"
            status = 400
        raise ControlBodyError(status, code, str(exc))


def parse_reload_envelope(raw: bytes) -> Tuple[Dict[str, Any], Any]:
    """Parse an admin-reload body into (config kwargs, expected gen).

    Returns ``({}, None)`` for an empty body. Raises
    :class:`ControlBodyError` (400) for non-JSON payloads, non-object
    envelopes, non-object ``config`` members, or a malformed
    ``expected_generation`` -- all before any installation is attempted.
    """
    if not raw.strip():
        return {}, None
    try:
        parsed = json.loads(raw.decode("utf-8"))
    except (ValueError, UnicodeDecodeError) as exc:
        raise ControlBodyError(400, "invalid_reload_payload", str(exc))
    if not isinstance(parsed, dict):
        raise ControlBodyError(400, "invalid_reload_payload",
                               "reload body must be a JSON object")
    candidate_kwargs = parsed.get("config") or {}
    if not isinstance(candidate_kwargs, dict):
        raise ControlBodyError(400, "invalid_reload_payload",
                               "'config' must be a JSON object")
    expected_generation = parsed.get("expected_generation")
    if expected_generation is not None:
        if (isinstance(expected_generation, bool)
                or not isinstance(expected_generation, int)
                or expected_generation < 1):
            raise ControlBodyError(
                400, "invalid_reload_payload",
                "'expected_generation' must be a positive integer")
    return candidate_kwargs, expected_generation


def parse_reload_body(raw: bytes) -> Dict[str, Any]:
    """Parse an admin-reload body into candidate config kwargs."""
    candidate_kwargs, _expected = parse_reload_envelope(raw)
    return candidate_kwargs


def liveness_payload(health_service: Any) -> Tuple[int, bytes]:
    payload = health_service.liveness() if health_service is not None else {
        "status": "healthy", "process_alive": True}
    body = str(payload.get("status", "healthy")).encode("ascii")
    status = 200 if payload.get("process_alive", True) else 503
    return status, body


def readiness_payload(health_service: Any) -> Tuple[int, bytes]:
    if health_service is not None:
        payload = health_service.readiness()
    else:
        payload = {"status": "unknown", "ready": False,
                   "core_usable": [], "degraded_providers": []}
    body = json.dumps(payload, indent=2).encode("utf-8")
    return (200 if payload.get("ready") else 503), body


def error_payload(status: int, code: str, message: str) -> bytes:
    """Build a gateway JSON error body."""
    return json.dumps(
        {"error": {"code": code, "message": message, "status": status}}
    ).encode("utf-8")


# -- coordinator-executed proxy path (FI_GW_COORDINATOR_EXECUTE) --------

#: Upstream 429 error bodies relayed downstream are capped, mirroring the
#: legacy loop's 64 KiB diagnostic cap on retryable-429 bodies.
_ERROR_BODY_RELAY_CAP = 65 * 536

#: Raw SSE error event appended to an already-committed downstream stream
#: whose upstream ended without its terminal event. Byte-identical
#: payload to the legacy relay's interruption marker (which sent it
#: chunk-framed; the coordinator relay writes raw bytes, so the frame
#: goes out unframed).
UPSTREAM_STREAM_INTERRUPTED_EVENT = (
    b"event: error\ndata: "
    b'{"error":{"message":"upstream_stream_interrupted",'
    b'"type":"server_error","code":"upstream_stream_interrupted"}}\n\n'
)


def downstream_may_emit_status(state: Any) -> bool:
    """Whether a fresh downstream status line may still be emitted.

    The negation of the coordinator's commitment reading: once any
    header or byte is committed, a second status line can never go
    out -- the error path closes the connection instead. Every emit
    site consults this, never the legacy ``headers_sent`` shadow
    alone.
    """
    from gateway.runtime.coordinator import downstream_output_committed
    return not downstream_output_committed(state)


def _terminal_event_present(result: Any) -> bool:
    """Whether an adapter reported a real provider terminal frame.

    ``terminal_incomplete`` describes inference success, not whether a
    terminal frame was present. Responses ``response.incomplete`` is a
    present terminal with an unsuccessful inference outcome.
    """
    for event in getattr(result, "events", None) or ():
        if (getattr(getattr(event, "kind", None), "name", "") == "TERMINAL"
                and bool(getattr(event, "terminal_kind", ""))):
            return True
    return False


def _upstream_body_finished(result: Any) -> bool:
    """Whether the upstream body reached EOF or an explicit terminal frame."""
    if not int(getattr(result, "status", 0) or 0):
        return False
    return (not bool(getattr(result, "terminal_incomplete", False))
            or _terminal_event_present(result))


def _observe(report: Any, *args: Any, **kwargs: Any) -> None:
    """Emit one telemetry observation, best-effort.

    An observation failure (a views/health sink raising) must never
    fail the request it observes: telemetry is lossy by design,
    delivery is not.
    """
    try:
        report(*args, **kwargs)
    except Exception:
        pass


def _output_cap_with_provenance(
    payload: Any,
    *,
    model_max: Any = None,
    default_max: Any = None,
) -> Any:
    """Output-token ceiling plus where the bound is enforced.

    Returns ``(cap, source)`` where source is one of ``"declared"``
    (the client's own in-payload cap, provider-enforced on forward),
    ``"model"`` (the adapter-declared model/provider maximum,
    provider-enforced by nature), ``"default"`` (the operator's
    assumption, enforced NOWHERE unless the caller propagates it), or
    ``(None, None)`` for unbounded exposure. Resolution order matches
    ``_output_exposure_tokens``: largest valid declaration first, then
    the model maximum, then the operator default. P1-04: a caller that
    prices an operator-default cap without propagating it into the
    provider request is under-reserved -- the provider can generate
    past it -- so the provenance tells the caller whether the priced
    number is a real bound or must still be made real.
    """
    declared = None
    if isinstance(payload, dict):
        for key in ("max_tokens", "max_completion_tokens",
                    "max_output_tokens"):
            raw = payload.get(key)
            if (isinstance(raw, int) and not isinstance(raw, bool)
                    and raw > 0
                    and (declared is None or raw > declared)):
                declared = raw
    if declared is not None:
        return declared, "declared"
    for candidate, source in ((model_max, "model"),
                              (default_max, "default")):
        if (isinstance(candidate, int) and not isinstance(candidate, bool)
                and candidate > 0):
            return candidate, source
    return None, None


def _output_exposure_tokens(
    payload: Any,
    *,
    model_max: Any = None,
    default_max: Any = None,
) -> Any:
    """Conservative output-token ceiling for budget preflight, or None.

    C1-04: the spend estimate must cover a BOUNDED output exposure --
    the input estimate is not a conservative upper bound for generated
    output. Resolution order: the final routed request's declared cap
    (``max_tokens`` / ``max_completion_tokens`` /
    ``max_output_tokens``) is authoritative -- the largest valid
    declaration wins, so conflicting aliases reserve conservatively;
    then the adapter-declared model/provider maximum; then the
    operator-configured default maximum. All three absent means the
    exposure is UNBOUNDED (None): under enforced spending the caller
    denies before dispatch; in observation-only mode the caller keeps
    its legacy input-estimate fallback. Malformed declarations
    (non-int, bool, non-positive) are ignored -- a bad field must
    neither shrink the reservation nor invent a ceiling.
    """
    cap, _source = _output_cap_with_provenance(
        payload, model_max=model_max, default_max=default_max)
    return cap


def _gateway_shutdown_set(handler: Any) -> bool:
    """True when the installed runtime carries a set shutdown signal.

    The operator stop transaction sets this event; request
    retry/backoff waits observe it so parked waits abort promptly.
    Only a real ``threading.Event`` counts: mock/fake runtimes in
    tests (whose attributes auto-materialize) must never read as a
    shutdown in progress. Never raises.
    """
    try:
        runtime = getattr(handler, "runtime", None)
        signal = getattr(runtime, "shutdown_signal", None)
    except Exception:
        return False
    return (isinstance(signal, threading.Event)
            and signal.is_set())


def execute_coordinator_request(
    handler: Any,
    coordinator: Any,
    plan: Any,
    resources: Any,
    binding: Any,
    *,
    method: str,
    body: bytes,
    route_model: str,
    route_model_resolved: str,
    downstream_secrets: Any,
    log_entry: Any,
    request_id: str,
    client: str,
    est_tokens: int,
    size_bucket: str,
    admission_holder: Any = None,
    idempotent: bool = False,
) -> Any:
    """Run one logical request through the coordinator (HTTP effects here).

    Owns the coordinator-driven attempt loop's HTTP side: adapter-bound
    attempt construction, budget preflight/denial, per-attempt telemetry
    (headers phase at header time, exactly one terminal report after
    the body is consumed), incremental redacted relay, controller
    reports, terminal error serialization, and request-log fields.

    Returns ``True`` when the request was fully handled. Requests
    outside the adapter-owned endpoint set (unmapped path, empty
    body, unparseable payload, no bound adapter) run verbatim
    through the passthrough adapter -- never forced through an
    adapter that cannot preserve them, and never declined. P0-08:
    the verbatim selection preserves the route's TLS/destination
    policy anyway -- the destination is join-validated, the isolated
    transport enforces the adapter policy plus the
    credential-plaintext opt-in, and serialization checks origin and
    credential binding -- so the fallback cannot weaken them.

    Relay rule: only 2xx bodies relay during the loop (incrementally
    for streams); a relayed 2xx is always terminal-success in the
    coordinator, so no second status can follow. Non-2xx bodies relay
    post-loop from the terminal result; when downstream headers were
    already committed (truncated 2xx) the connection closes instead.
    The coordinator owns attempts/decisions/settlement; this function
    never implements routing, credential, pricing, or retry policy.

    Passthrough (P0-4): every non-translatable shape runs verbatim
    through :class:`gateway.providers.passthrough.PassthroughAdapter`
    instead of falling back to the legacy loop:

    1. unmapped endpoint/method (``intent_for`` is None, e.g. POST
       ``/v1/embeddings``).
    2. empty body (GET ``/v1/models``, bodiless POST).
    3. unparsable payload (bad JSON/encoding).
    4. non-dict JSON payload (a bare array).
    5. no bound adapter for the environment/target.

    P0-08: this selection preserves TLS/destination policy -- the
    URL is join-validated, ``send`` enforces the transport policy
    plus the credential-plaintext opt-in, and ``build_request``
    checks origin and credential binding -- so an unavailable
    adapter never weakens them even though the shape stays
    verbatim.

    URL construction, header hygiene, credential selection, retry,
    admission re-entry, telemetry, accounting and the request log are
    identical to translated traffic; only serialization is verbatim.
    One deliberate transport difference: the shared isolated opener
    never inherits proxy handling from the process environment (the
    legacy opener did).
    """
    import datetime

    from gateway.accounting import BudgetExceededError
    from gateway.accounting.usage import UsageObservation
    from gateway.providers import (
        CanonicalRequest,
        ProviderCredential,
        ProviderTarget,
        TokenCount,
        UsageProvenance,
    )
    from gateway.providers.execution import (
        execute_attempt,
        intent_for,
        response_is_sse,
    )
    from gateway.providers.passthrough import (
        PassthroughAdapter,
        passthrough_request,
    )
    from gateway.retries import max_retries_for_size
    from gateway.routing import join_upstream_url, safe_rate_limit_metadata
    from gateway.router.execution import request_requirements
    from gateway.runtime.coordinator import (
        _attempt_category, downstream_output_committed,
        physical_attempt_id)
    from gateway.security.secrets import (
        StreamingRedactor,
        redact_bytes,
        redact_header_values,
    )
    from gateway.transport import _iter_bytes

    H = handler
    generation = plan.generation
    route = getattr(plan, "route", None)
    env = getattr(route, "environment", "") or ""
    target = getattr(plan, "target", None)

    effective_path = (
        (getattr(target, "forwarded_path", "") or "")
        or getattr(route, "forwarded_path", "")
        or H.path
    )
    intent = intent_for(method, effective_path)
    try:
        payload = json.loads(body.decode("utf-8")) if body else None
    except (ValueError, UnicodeDecodeError):
        payload = None
    # Catalog requests have no JSON body, but their provider adapters own
    # the correct upstream catalog path (which may differ from the gateway
    # route prefix). Keep GET /v1/models on the translated adapter path.
    if intent == "models" and method == "GET" and not body:
        payload = {}
    if not isinstance(payload, dict):
        payload = None

    provider_adapters = (
        getattr(generation, "provider_adapters", None) or {})
    environment_adapters = (
        getattr(generation, "environment_adapters", None) or {})
    adapter = None
    target_provider = getattr(target, "provider", "") or ""
    if target_provider and target_provider in provider_adapters:
        adapter = provider_adapters[target_provider]
    elif env in environment_adapters:
        adapter = environment_adapters[env]
    if adapter is None:
        # Same precedence as the legacy outbound scheme: per-environment
        # table first, then the single global FI_GW_PROVIDER_ADAPTER
        # binding.
        adapter = getattr(generation, "provider_adapter", None)

    upstream_root = (
        (getattr(target, "upstream_root", "") or "")
        or getattr(route, "upstream_root", ""))
    # The target carries the upstream ROOT only: translating adapters
    # append their own endpoint path from the canonical intent (their
    # contract documents base_url as the root). Joining the effective
    # path here would make every translating adapter send
    # <path><adapter-path> (a doubled upstream path).
    base_url = upstream_root
    model = route_model_resolved or route_model
    # Same stream detection the legacy path uses: only an explicit
    # `"stream": true` member selects SSE; anything else is buffered.
    wants_stream = (payload or {}).get("stream") is True
    # P1-04: verbatim requests cannot carry a propagated output cap
    # (their bytes go out untouched), so only provider-enforced bounds
    # may price them; translated generation requests get the priced
    # ceiling injected below so the provider enforces it.
    provider_headers = (
        adapter.outbound_extra_headers() if adapter is not None else {}
    )
    verbatim = False
    if intent is None or adapter is None or payload is None:
        # P0-4: every non-translatable shape -- unmapped endpoint,
        # missing adapter, empty body, unparsable or non-dict payload
        # -- runs verbatim through the passthrough adapter on the
        # shared isolated transport (previously `"fallback"` to the
        # legacy loop). Same URL, same header hygiene, same credential
        # rule, same retry/accounting/telemetry pipeline as translated
        # traffic; only the serialization step is verbatim.
        verbatim = True
        adapter = PassthroughAdapter()
        canonical = passthrough_request(
            method=method,
            url=join_upstream_url(upstream_root, effective_path),
            client_headers=dict(H.headers.items()),
            body=body,
            stream=wants_stream,
            provider_headers=provider_headers,
        )
    else:
        canonical = CanonicalRequest(
            endpoint=intent,
            model=model,
            stream=wants_stream,
            payload=payload,
            client_headers=dict(H.headers.items()),
        )
    # P0-08: the credential is bound to the validated executable
    # identity so serialization refuses a secret selected for another
    # provider/account. An empty secret stays unbound pass-through.
    # Managed-only environments (Jev) additionally forbid
    # client-credential passthrough at the header boundary, so an
    # absent managed credential can never forward the caller's
    # gateway credential upstream.
    try:
        from gateway.credentials.resolution import MANAGED_ONLY_ENVIRONMENTS
        _managed_route = env in MANAGED_ONLY_ENVIRONMENTS
    except Exception:
        _managed_route = False
    credential = ProviderCredential(
        secret=binding.secret,
        provider=target_provider,
        account=getattr(target, "account", "") or "",
        managed_route=_managed_route,
    )
    # P0-1: the health identity travels on the resolved binding, set by
    # resolve_credential_binding from the managed lease record (or the
    # env-var identity for env mode). Re-deriving from the lease
    # record is a fallback for bindings constructed before the field
    # existed. There is deliberately NO fallback to the plan
    # principal: a client label is not an upstream credential
    # identity, and tracking health under it would conflate unrelated
    # upstream keys (passthrough) or test fixture labels. Empty
    # identity means "no bound upstream identity": the coordinator
    # skips both the pre-dispatch recheck and result-side marking.
    credential_health_identity = (
        getattr(binding, "credential_health_identity", "") or "")
    lease = getattr(binding, "lease", None)
    record = getattr(lease, "record", None) if lease is not None else None
    if credential_health_identity:
        credential_id = credential_health_identity
        credential_version = (
            str(getattr(record, "version", "")) if record is not None
            else "")
    elif record is not None:
        credential_id = getattr(record, "credential_id", "")
        credential_version = str(getattr(record, "version", ""))
    else:
        credential_id = ""
        credential_version = ""
    # Spend estimation keeps the historical principal-derived label
    # when no upstream identity is bound (accounting continuity for
    # legacy/test bindings); health enforcement above uses "".
    spend_credential_id = credential_id or getattr(
        getattr(plan, "principal", None), "credential_id", "")
    try:
        req_features, _ = request_requirements(body)
    except Exception:
        req_features = ()

    timeout = min(
        H.config.connect_timeout,
        H.config.response_header_timeout,
        H.config.upstream_timeout,
    )
    max_attempts = max(
        1, max_retries_for_size(size_bucket, H.config) + 1)

    # Budget preflight before any dispatch: a denial here produces a
    # gateway 429 with zero upstream contact. The legacy loop never
    # enforced spend; this is the intended P0-4 behavior change (deny
    # before dispatch, never silently).
    service = getattr(generation, "accounting_service", None)
    reservation = None
    if service is not None:
        # C1-04: bound the output exposure before pricing it. The
        # adapter-declared model/provider maximum (capabilities
        # extras) outranks the operator default; the request's own
        # declared cap outranks both. Unbounded (None) prices to an
        # unpriced estimate, which strict enforcement denies before
        # dispatch with zero upstream contact.
        model_max = None
        if adapter is not None:
            try:
                capabilities = adapter.capabilities()
            except Exception:
                capabilities = None
            if capabilities is not None:
                model_max = (
                    getattr(capabilities, "extras", None) or {}).get(
                        "max_output_tokens")
        output_cap, cap_source = _output_cap_with_provenance(
            payload,
            model_max=model_max,
            default_max=getattr(
                H.config, "default_max_output_tokens", 0) or None,
        )
        if (
            not verbatim
            and cap_source in ("model", "default")
            and isinstance(payload, dict)
        ):
            # P1-04: the priced ceiling is not yet provider-enforced
            # (no client declaration). Propagate it into the canonical
            # payload under the intent's protocol field so execution
            # cannot exceed what accounting reserved. Translators
            # forward the payload, so the provider enforces the same
            # number that priced the reservation. Non-generation
            # intents have no cap field and are left untouched.
            from gateway.providers.execution import (
                output_cap_field_for_intent,
            )
            cap_field = output_cap_field_for_intent(intent)
            if cap_field is not None and cap_field not in payload:
                # ``canonical.payload`` IS this dict (same reference),
                # so the injected ceiling is what the adapter
                # serializes. A present client declaration always wins:
                # never overwrite it with a larger priced number.
                payload[cap_field] = output_cap
        elif verbatim and cap_source == "default":
            # P1-04: verbatim bytes cannot carry a propagated cap, so
            # an operator-default assumption is not a bound -- the
            # provider may generate past it. Price the real exposure:
            # unbounded. Strict enforcement denies before dispatch;
            # observation-only keeps its legacy fallback. Declared and
            # model-maximum caps stay: both are provider-enforced
            # (verbatim forward, provider's own maximum).
            output_cap, cap_source = None, None
        now = datetime.datetime.now(datetime.timezone.utc)
        estimate = service.estimate_for(UsageObservation(
            provider=target_provider,
            account=getattr(target, "account", "") or "",
            model=model,
            route_id=env,
            client_identity=client,
            credential_id=spend_credential_id,
            credential_version=credential_version,
            attempt=0,
            wasted=False,
            timestamp=now,
            input_tokens=TokenCount(
                value=est_tokens, provenance=UsageProvenance.ESTIMATED),
            output_tokens=(TokenCount(
                value=output_cap, provenance=UsageProvenance.ESTIMATED)
                if output_cap is not None else None),
        ))
        try:
            _checked, reservation = coordinator.check_budget(
                plan, estimate, attempt_id=request_id)
        except BudgetExceededError as exc:
            message = str(exc) or "budget exceeded"
            log_entry.http_status = 429
            log_entry.downstream_status = 429
            log_entry.logical_status = 429
            log_entry.gateway_error_code = "GATEWAY_BUDGET_EXCEEDED"
            log_entry.error = message
            log_entry.failure_category = "gateway_capacity"
            log_entry.final_gateway_outcome = "budget_exceeded"
            H._send_client_error(
                429, "GATEWAY_BUDGET_EXCEEDED", message)
            return True

    # P0-03: the preflight hold is owned from the moment it exists.
    # Anything that raises before the coordinator takes over
    # (redactor, callbacks, handoff) settles through the ownership
    # handle at scope exit instead of leaking the hold; the
    # coordinator drives it to DISPATCH_POSSIBLE/SETTLED below.
    budget_ownership = None
    if reservation is not None:
        budget_ownership = resources.register_budget_ownership(
            reservation, service)

    views = getattr(H, "operational_views", None)
    state = {
        "headers_sent": False,
        "headers_status": 0,
        "headers": {},
        "bytes_relayed": 0,
        "upstream_bytes": 0,
        # Per-attempt upstream consumption, reset at each attempt's
        # headers: streamed chunks accumulate here as they arrive;
        # _deliver fills in the buffered body when no chunk hook
        # fired, so every attempt reports its own byte count and the
        # cumulative counter covers both relay styles.
        "attempt_upstream_bytes": 0,
        "attempt_started_monotonic": 0.0,
        "attempt_service_seconds": 0.0,
        "header_latency_ms": 0.0,
        "first_event_latency_ms": 0.0,
        "stream_chunk_count": 0,
        "stream_view_id": "",
        "attempt_no": 0,
        "retry_after": None,
        # P0-01 bounded precommit inspection window: 2xx SSE bytes
        # are held (never relayed, headers never committed) until a
        # terminal event is fully buffered and classified, progress
        # evidence releases the stream, or the window fills (genuine
        # long streams release and relay live). A withheld stub sets
        # "withheld_guard_verdict" and cancels the pump; delivery
        # then amends the result so the coordinator can retry.
        "upstream_is_sse": False,
        "precommit_held": bytearray(),
        "precommit_released": False,
        "precommit_window": PRECOMMIT_WINDOW_BYTES,
        "withheld_guard_verdict": None,
        # Attempt-scoped incremental stream evidence (P1/P2): created
        # fresh for every physical attempt in _report_headers, reset
        # never within an attempt. Fuse history lives in the
        # coordinator, never here.
        "precommit_evidence": None,
        # Incremental precommit scan cache: the whole-window scan
        # runs only when new complete frame(s) arrived since the
        # last scan. The window only grows by appending frames, so
        # a cached (terminal, progress) pair stays valid while the
        # evidence frame count is unchanged.
        "precommit_scanned_frames": None,
        "precommit_scan_terminal": None,
        "precommit_scan_progress": False,
        # P0-01 stall watchdog: one-shot timer releasing a held
        # prefix when the upstream stalls. All gate transitions
        # (sync or watchdog) run under gate_lock and are idempotent
        # via precommit_released; precommit_disarmed pins the gate
        # once delivery starts settling. Post-release live writes
        # need no lock: whoever set released did all its writes
        # inside its locked section, and the one-shot watchdog can
        # never write after released.
        "gate_lock": threading.Lock(),
        "precommit_timer": None,
        "precommit_timer_token": 0,
        "precommit_timer_pending": False,
        "precommit_disarmed": False,
        # P1-01a explicit commit state: header_committed flips with
        # the status line, bytes_committed counts body bytes on the
        # wire, write_failed marks a raised downstream write, and
        # downstream_disconnected marks a client observed gone. The
        # legacy headers_sent/bytes_relayed keys stay as synced
        # shadows until their readers migrate.
        "header_committed": False,
        "bytes_committed": 0,
        "write_failed": False,
        "downstream_disconnected": False,
    }
    redactor = StreamingRedactor(downstream_secrets)

    def _attempt_start() -> None:
        state["attempt_started_monotonic"] = time.monotonic()
        state["header_latency_ms"] = 0.0
        state["first_event_latency_ms"] = 0.0
        state["stream_chunk_count"] = 0
        state["last_stream_chunk_monotonic"] = 0.0

    def _report_headers(status: int, headers: Any) -> None:
        state["headers_status"] = status
        state["headers"] = dict(headers or {})
        started = float(state.get("attempt_started_monotonic", 0.0) or 0.0)
        state["header_latency_ms"] = (
            max(0.0, time.monotonic() - started) * 1000
            if started else 0.0
        )
        # A new physical attempt starts its own byte count here, ahead
        # of any body byte (buffered bodies are filled in at _deliver).
        state["attempt_upstream_bytes"] = 0
        # A new physical attempt re-arms the precommit window: held
        # bytes from a previous attempt must never leak into this
        # one's gate (and a previous verdict stays on its own
        # attempt record, never on this one).
        state["upstream_is_sse"] = any(
            str(key).lower() == "content-type"
            and "text/event-stream" in str(value).lower()
            for key, value in state["headers"].items())
        state["precommit_held"] = bytearray()
        state["precommit_scanned_frames"] = None
        state["precommit_scan_terminal"] = None
        state["precommit_scan_progress"] = False
        # A stale watchdog from a prior attempt must never touch this
        # one's fresh window: the generation token invalidates it.
        # Cancel the old timer; a fire already past the check carries
        # the old generation and no-ops on the new gate.
        # A stale watchdog from a prior attempt must never touch this
        # one's fresh window: the owner token is invalidated (a fire
        # already past its check carries the old token and no-ops on
        # the new gate), exactly like the generation token.
        try:
            with state["gate_lock"]:
                old_timer = state.get("precommit_timer")
                state["precommit_timer"] = None
                try:
                    state["precommit_timer_token"] = int(
                        state.get("precommit_timer_token", 0) or 0) + 1
                except Exception:
                    state["precommit_timer_token"] = 1
                state["precommit_timer_pending"] = False
                state["precommit_disarmed"] = False
                state["precommit_released"] = False
                state["withheld_guard_verdict"] = None
                state["precommit_error"] = ""
                state["precommit_stall_reason"] = ""
            if old_timer is not None:
                try:
                    old_timer.cancel()
                except Exception:
                    pass
        except Exception:
            state["precommit_released"] = False
            state["withheld_guard_verdict"] = None
        try:
            new_generation = int(state.get("precommit_generation", 0) or 0) + 1
        except Exception:
            new_generation = 1
        state["precommit_generation"] = new_generation
        try:
            state["precommit_gate"] = PrecommitGate(
                window=int(state.get("precommit_window") or PRECOMMIT_WINDOW_BYTES),
                generation=new_generation)
        except Exception:
            state["precommit_gate"] = None
        # A new physical attempt starts with empty semantic evidence:
        # an earlier attempt's text buffer must never leak into this
        # one's gate (and a previous verdict stays on its own attempt
        # record, never on this one).
        try:
            from gateway.streaming import IncrementalStreamEvidence
            state["precommit_evidence"] = IncrementalStreamEvidence()
        except Exception:
            state["precommit_evidence"] = None
        if views is not None:
            ok = 200 <= status < 300
            _observe(
                views.record_provider_result,
                env,
                ok=ok,
                error=(None if ok else "upstream_error"),
                attempt_id=physical_attempt_id(
                    request_id, state["attempt_no"] + 1),
                phase="headers",
            )

    def _send_downstream_headers(status: int) -> None:
        if not downstream_may_emit_status(state):
            # Committed output already owns the wire: a second status
            # line can never be emitted.
            return
        filtered = {
            key: value for key, value in state["headers"].items()
            if key.lower() not in (
                "set-cookie", "set-cookie2", "content-length",
                "transfer-encoding", "connection")
        }
        filtered.update(H._gateway_response_headers(
            route_model, state["attempt_no"]))
        redacted_headers = redact_header_values(
            filtered, downstream_secrets)
        H.send_response(status)
        for key, value in redacted_headers.items():
            H.send_header(key, str(value))
        H.end_headers()
        state["headers_sent"] = True
        state["header_committed"] = True
        if views is not None:
            state["stream_view_id"] = "%s-s%d" % (
                request_id, state["attempt_no"])
            _observe(
                views.record_stream_opened,
                state["stream_view_id"], client, env)

    def _classify_terminal_event(event: bytes,
                                   input_tokens: Any,
                                   held: bytes = b"",
                                   evidence: Any = "__unset__") -> Any:
        # Coordinator-path terminal classifier (P0-01/P0-03/P1-01/P2):
        # the shared runaway-guard bridge when present, else the legacy
        # inline fallback. Never raises. ``None`` means positively
        # LEGITIMATE genuine progress; a verdict with
        # ``classification_error`` means the classifier itself is
        # unavailable (fail-closed); ``no_progress`` means STUB or
        # INCOMPLETE; an explicit non-no-progress verdict with
        # ``suspect_reason`` records SUSPECTED evidence as telemetry
        # while staying legitimate. Use ``guard_outcome_of`` at
        # consumption sites. ``held`` carries the withheld window and
        # ``evidence`` the attempt's incremental observation, so a
        # warmup placeholder split across independent SSE events --
        # at any padding -- is still judged on its accumulated text.
        try:
            from gateway.streaming import (
                accumulated_output_text,
                classify_terminal_guard,
            )
            try:
                context = accumulated_output_text(bytes(held or b""))
            except Exception:
                context = ""
            if evidence == "__unset__":
                evidence = state.get("precommit_evidence")
            return classify_terminal_guard(
                event, endpoint=(intent or ""),
                config=getattr(H, "config", None),
                input_tokens=input_tokens,
                bridge=getattr(H, "guard_bridge", None),
                context_text=context,
                evidence=evidence)
        except Exception as exc:
            try:
                from gateway.streaming import TerminalGuardVerdict
                return TerminalGuardVerdict(
                    no_progress=True,
                    classification_error=True,
                    classification_error_reason=(
                        "http_gate: %s: %s"
                        % (type(exc).__name__, exc)),
                    detector="http_gate",
                    guard_reason="classifier failure")
            except Exception:
                return None

    def _gate_input_tokens() -> Any:
        # Prompt size for the guard: the request body's own estimate.
        # (Response usage is not parsed yet mid-stream.)
        try:
            from gateway.usage import estimate_tokens
            return int(estimate_tokens(bytes(body or b"")) or 0)
        except Exception:
            return 0

    def _gate_endpoint() -> str:
        # Legacy endpoint family for terminal rules (mirrors the
        # execution intake mapping): adapter-family markers
        # ([DONE] / finish_reason / message_stop) only count on
        # their own families. The generic "completed" rule fires
        # on any endpoint.
        if (intent or "") == "messages":
            return "/v1/messages"
        if (intent or "") in ("chat", "completion"):
            return "/v1/chat/completions"
        return ""

    def _gate() -> Any:
        gate = state.get("precommit_gate")
        if gate is None:
            try:
                gate = PrecommitGate(
                    window=int(state.get("precommit_window") or PRECOMMIT_WINDOW_BYTES),
                    generation=int(
                        state.get("precommit_generation", 0) or 0))
            except Exception:
                return None
            state["precommit_gate"] = gate
        return gate

    def _evidence() -> Any:
        evidence = state.get("precommit_evidence")
        if evidence is None:
            try:
                from gateway.streaming import (
                    IncrementalStreamEvidence,
                )
                evidence = IncrementalStreamEvidence()
            except Exception:
                return None
            state["precommit_evidence"] = evidence
        return evidence

    # Single-schedule watchdog owned by this request. All schedule
    # ownership lives in PrecommitWatchdog (owner-token fenced); the
    # closures below are thin delegates so every existing call site
    # keeps working unchanged.
    _watchdog = PrecommitWatchdog(state, _gate)

    def _take_and_redact_held() -> bytes:
        # Request-thread only, phase 1 of the commit: snapshot held
        # bytes under the gate lock, then redact OUTSIDE the lock
        # (never hold the gate lock during a downstream write --
        # redaction is pure compute with no wire IO). A redactor
        # failure is a typed terminal failure: the gate closes, the
        # error is recorded, and the caller must fail the attempt --
        # bytes are never silently dropped while keeping a success
        # outcome. Runs BEFORE headers commit so a redactor failure
        # keeps pre-commit truth (5xx) instead of truncating a
        # committed 200 stream.
        gate = _gate()
        if gate is not None:
            held = gate.take_held()
        else:
            held = bytes(state["precommit_held"] or b"")
        state["precommit_held"] = bytearray()
        state["precommit_scanned_frames"] = None
        state["precommit_scan_terminal"] = None
        state["precommit_scan_progress"] = False
        if not held:
            return b""
        try:
            out = redactor.feed(held)
        except Exception as exc:
            state["precommit_error"] = "redactor: %s: %s" % (
                type(exc).__name__, exc)
            if gate is not None:
                try:
                    gate.classification_error = str(
                        state["precommit_error"])
                except Exception:
                    pass
            raise
        return out or b""

    def _write_precommit_redacted(out: bytes) -> None:
        # Request-thread only, phase 2 of the commit: write already
        # redacted bytes to the wire (headers must already be
        # committed by the caller). Pure wire IO -- no redaction.
        if not out:
            return
        try:
            H.wfile.write(out)
        except (BrokenPipeError, ConnectionResetError,
                ConnectionAbortedError):
            state["write_failed"] = True
            state["downstream_disconnected"] = True
            return
        state["bytes_relayed"] += len(out)
        state["bytes_committed"] += len(out)
        state["streamed_raw"] = True
        try:
            if H._client_is_disconnected():
                state["downstream_disconnected"] = True
        except Exception:
            pass

    def _release_precommit_live() -> bool:
        # Request-thread only commit: exactly-once COMMITTED via the
        # gate's generation-checked try_commit, then redact (pure
        # compute, no wire IO), then headers, then the redacted-bytes
        # write -- all OUTSIDE the gate lock. The watchdog never calls
        # this. Returns True when this call performed the commit.
        # Redaction runs BEFORE headers commit so a redactor failure
        # keeps pre-commit truth (settle fails closed with a 5xx);
        # header or write errors roll the COMMITTED flag back where no
        # headers were emitted, and propagate (typed) otherwise: the
        # caller decides failover.
        gate = _gate()
        generation = int(state.get("precommit_generation", 0) or 0)
        if gate is not None:
            if not gate.try_commit(generation):
                return False
        else:
            with state["gate_lock"]:
                if state["precommit_released"]:
                    return False
                state["precommit_released"] = True
        with state["gate_lock"]:
            state["precommit_released"] = True
        try:
            redacted = _take_and_redact_held()
        except Exception:
            # No wire IO has happened: roll the COMMITTED flag back
            # so settle observes uncommitted truth and fails closed.
            if gate is not None:
                try:
                    gate.rollback_commit(generation)
                except Exception:
                    pass
            with state["gate_lock"]:
                state["precommit_released"] = bool(
                    state.get("headers_sent"))
            raise
        opened_headers = not state["headers_sent"]
        try:
            if opened_headers:
                _send_downstream_headers(state["headers_status"])
            _write_precommit_redacted(redacted)
        except Exception:
            # Roll back only when headers never went out (send
            # failure with headers_sent still False): nothing
            # committed, so settle must observe uncommitted truth
            # and fail closed. When headers ARE on the wire the
            # commit stands -- wire truth wins -- and settle
            # truncates + reports incomplete delivery.
            if not state["headers_sent"]:
                if gate is not None:
                    try:
                        gate.rollback_commit(generation)
                    except Exception:
                        pass
                with state["gate_lock"]:
                    state["precommit_released"] = False
            raise
        return True

    def _pump_wait_tick() -> bool:
        """Request-thread pump wait tick (0.25s granularity, P0-01/P0-02).

        Runs on the request thread inside the pump's idle wait -- the
        gate lock is never held across it, and all downstream writes
        it triggers stay request-owned. Deterministic ordering: a
        downstream disconnect observed here always wins over a
        coincident stall deadline (disconnect is checked first).
        Returns True to keep waiting, False to abort the pump as
        cancelled (settle maps the abort: disconnect stays
        disconnect; a pre-commit stall becomes a typed
        upstream-incomplete BEFORE headers commit).
        """
        try:
            if H._client_is_disconnected():
                state["downstream_disconnected"] = True
                state["precommit_error"] = "downstream_disconnected"
                return False
        except Exception as exc:
            state["precommit_error"] = (
                "disconnect_check: %s: %s"
                % (type(exc).__name__, exc))
            return False
        gate = state.get("precommit_gate")
        if gate is None:
            return True
        try:
            if bool(state.get("precommit_released")) or bool(
                    state.get("headers_sent")):
                return True
            if bool(getattr(gate, "committed", False)):
                return True
            held = gate.snapshot()
        except Exception:
            return True
        if not held:
            # Nothing withheld: an idle upstream with zero bytes is
            # the transport's first-byte-timeout domain, not the
            # gate's. Keep waiting.
            return True
        try:
            deadline = float(getattr(gate, "deadline", 0.0) or 0.0)
        except Exception:
            deadline = 0.0
        try:
            stalled = bool(gate.is_stalled())
        except Exception:
            stalled = False
        if not stalled and deadline and (
                time.monotonic() < deadline):
            return True
        # Deadline reached without sufficient progress evidence.
        # Best-effort opt-in alone may forward early (documented: no
        # stub-suppression guarantee); the default fails closed.
        try:
            best_effort = bool(getattr(gate, "best_effort", False))
        except Exception:
            best_effort = False
        if best_effort:
            try:
                _release_precommit_live()
            except Exception as exc:
                state["precommit_error"] = (
                    "best_effort_commit: %s: %s"
                    % (type(exc).__name__, exc))
                return False
            return True
        try:
            generation = int(
                state.get("precommit_generation", 0) or 0)
        except Exception:
            generation = 0
        try:
            gate.signal_stall(
                generation, "precommit_stall_timeout")
        except Exception:
            pass
        try:
            with state["gate_lock"]:
                state["precommit_stall_reason"] = (
                    "precommit_stall_timeout")
        except Exception:
            pass
        return False

    def _precommit_watchdog_fire(
        _generation: int = 0, _gate: Any = None, _token: int = 0,
    ) -> None:
        # Thin delegate: ownership lives in PrecommitWatchdog.
        _watchdog.fire(_generation, _gate, _token)

    def _schedule_precommit_watchdog(delay_s: float) -> None:
        # Thin delegate: reserve-start-publish with owner token.
        _watchdog.schedule(delay_s)

    def _arm_precommit_watchdog() -> None:
        # Thin delegate: ensure one watchdog for the remaining hold.
        _watchdog.arm()

    def _rearm_precommit_watchdog() -> None:
        # Liveness is proven by ``PrecommitGate.append`` renewing the
        # monotonic deadline on every held chunk. Do NOT cancel and
        # recreate the timer here: the single active watchdog
        # reschedules itself on fire when it observes an extended
        # deadline. This keeps >1,000 tiny chunks to one live timer
        # instead of ~1,000 timer threads. Silence still fails
        # closed when the deadline finally passes with no chunk.
        _watchdog.rearm()

    def _disarm_precommit_watchdog() -> None:
        # Thin delegate: invalidate every outstanding schedule.
        _watchdog.disarm()

    def _fail_gate_closed(reason: str, verdict: Any = None) -> bool:
        # Shared fail-closed terminal: record the typed reason and
        # verdict, close the gate, cancel the pump (return False).
        # Never commits headers; never relays held bytes. Delivery
        # synthesizes the typed 504/502 pre-commit.
        state["precommit_error"] = reason
        with state["gate_lock"]:
            state["precommit_stall_reason"] = reason
            if verdict is not None:
                state["withheld_guard_verdict"] = verdict
        gate = state.get("precommit_gate")
        if gate is not None:
            try:
                if verdict is not None:
                    gate.publish_verdict(verdict)
                    if bool(getattr(
                            verdict, "no_progress", False)):
                        gate.mark_stub_rejected()
            except Exception:
                pass
            try:
                if not bool(getattr(gate, "committed", False)):
                    with gate.lock:
                        if (gate.policy
                                is not PrecommitPolicy
                                .STALLED_UNCLASSIFIED):
                            if verdict is not None:
                                gate.policy = (
                                    PrecommitPolicy.STUB_REJECTED)
                            else:
                                gate.policy = (
                                    PrecommitPolicy
                                    .STALLED_UNCLASSIFIED)
                            gate.stall_reason = reason
                            gate.stalled.set()
            except Exception:
                pass
        return False

    def _on_chunk(chunk: bytes) -> Any:
        state["last_stream_chunk_monotonic"] = time.monotonic()
        state["stream_chunk_count"] = int(
            state.get("stream_chunk_count", 0) or 0) + 1
        if not state.get("first_event_latency_ms"):
            started = float(
                state.get("attempt_started_monotonic", 0.0) or 0.0)
            if started:
                state["first_event_latency_ms"] = max(
                    0.0, time.monotonic() - started) * 1000
        state["upstream_bytes"] += len(chunk)
        state["attempt_upstream_bytes"] += len(chunk)
        if not 200 <= state["headers_status"] < 300:
            # Non-2xx stream bytes are classified, never relayed here;
            # the terminal error relays (or synthesizes) post-loop.
            return True
        if (not state["precommit_released"]
                and state["upstream_is_sse"]):
            # Bounded fail-closed precommit window (P0-01/P0-02/P0-03):
            # hold 2xx SSE bytes until a terminal event is fully
            # buffered (classify before commitment) or genuine
            # progress releases the stream. A stall deadline or the
            # byte ceiling WITHOUT trustworthy classification fails
            # closed (no commit). Best-effort opt-in alone may
            # forward early, and then makes no stub-suppression claim.
            gate = _gate()
            gate_endpoint = _gate_endpoint()
            # Deterministic disconnect-vs-deadline ordering: observe
            # the client first, so a disconnect racing the deadline
            # records downstream (never a provider failure), while a
            # live client with a fired deadline fails closed below.
            try:
                if H._client_is_disconnected():
                    state["downstream_disconnected"] = True
                    return False
            except Exception as exc:
                return _fail_gate_closed(
                    "disconnect_check: %s: %s"
                    % (type(exc).__name__, exc))
            # Append under the gate lock; snapshot outside IO.
            try:
                if gate is not None:
                    held_bytes, stalled, stall_reason = gate.append(
                        chunk, grace_s=PRECOMMIT_HOLD_GRACE_S)
                    # gate.append already snapshots the window: the
                    # immutable bytes need no second copy here.
                    state["precommit_held"] = held_bytes
                else:
                    held = state["precommit_held"]
                    if not isinstance(held, bytearray):
                        held = bytearray(held or b"")
                        state["precommit_held"] = held
                    held.extend(chunk)
                    held_bytes = bytes(held)
                    stalled = False
                    stall_reason = ""
            except Exception as exc:
                return _fail_gate_closed(
                    "precommit_append: %s: %s"
                    % (type(exc).__name__, exc))
            # The upstream is provably alive (bytes just arrived):
            # restart the stall clock. Silence still fails closed.
            _rearm_precommit_watchdog()
            # A fired stall deadline observed on this chunk fails
            # closed BEFORE any classification or commit -- a timeout
            # is never evidence of successful generation. Best-effort
            # opt-in alone may still forward (documented, no stub
            # guarantee).
            if stalled:
                if gate is not None and bool(getattr(
                        gate, "best_effort", False)):
                    try:
                        _release_precommit_live()
                    except Exception as exc:
                        return _fail_gate_closed(
                            "best_effort_commit: %s: %s"
                            % (type(exc).__name__, exc))
                    return True
                return _fail_gate_closed(
                    stall_reason or "precommit_stall_timeout")
            # Bounded memory: the byte ceiling never implicitly
            # declares success. Without trustworthy classification it
            # applies the explicit overflow policy (fail-closed unless
            # best-effort opt-in).
            try:
                window = int(state["precommit_window"])
            except Exception:
                window = PRECOMMIT_WINDOW_BYTES
            if len(held_bytes) > window:
                if gate is not None and bool(getattr(
                        gate, "best_effort", False)):
                    try:
                        _release_precommit_live()
                    except Exception as exc:
                        return _fail_gate_closed(
                            "best_effort_overflow_commit: %s: %s"
                            % (type(exc).__name__, exc))
                    return True
                if gate is not None:
                    try:
                        gate.signal_overflow()
                    except Exception:
                        pass
                return _fail_gate_closed("precommit_window_overflow")
            # Fold new bytes into the attempt's incremental evidence
            # first (delta-only framing under the hood; the evidence
            # shares the scan's terminal vocabulary, so the two
            # cannot disagree on what a terminal is). The expensive
            # whole-window scan below runs only when new complete
            # frame(s) arrived since the last scan: the window only
            # grows by appending frames, so a cached (terminal,
            # progress) pair stays valid while the evidence frame
            # count is unchanged. A scan failure is
            # CLASSIFICATION_ERROR: fail closed, never release, never
            # treat as progress. Scans run OUTSIDE the gate lock
            # (bounded CPU over bounded bytes; never a network read).
            ev = _evidence()
            if ev is not None:
                try:
                    ev.feed_held(bytes(held_bytes),
                                 endpoint=gate_endpoint)
                except Exception:
                    pass
            try:
                frames_now = int(
                    getattr(ev, "complete_frame_count", 0) or 0) \
                    if ev is not None else -1
            except Exception:
                frames_now = -1
            scanned_at = state.get("precommit_scanned_frames")
            if ev is None or scanned_at is None or (
                    frames_now >= 0 and frames_now > scanned_at):
                try:
                    from gateway.streaming import (
                        scan_precommit_window,
                    )
                    terminal_event, progress, frame_count = (
                        scan_precommit_window(
                            bytes(held_bytes), endpoint=gate_endpoint))
                except Exception as exc:
                    try:
                        from gateway.streaming import TerminalGuardVerdict
                        verdict = TerminalGuardVerdict(
                            no_progress=True,
                            classification_error=True,
                            classification_error_reason=(
                                "scan: %s: %s"
                                % (type(exc).__name__, exc)),
                            detector="scan_precommit_window",
                            guard_reason="precommit scan failure")
                    except Exception:
                        verdict = None
                    return _fail_gate_closed(
                        "precommit_scan_error", verdict)
                state["precommit_scanned_frames"] = (
                    frames_now if frames_now >= 0 else frame_count)
                state["precommit_scan_terminal"] = terminal_event
                state["precommit_scan_progress"] = bool(progress)
            else:
                terminal_event = state.get("precommit_scan_terminal")
                progress = bool(
                    state.get("precommit_scan_progress", False))
            try:
                if ev is not None and bool(
                        getattr(ev, "frame_error", False)):
                    return _fail_gate_closed(
                        "precommit_frame_too_large")
            except Exception:
                pass
            try:
                if ev is not None and bool(
                        getattr(ev, "error_seen", False)):
                    return _fail_gate_closed(
                        "precommit_upstream_error")
            except Exception:
                pass
            if terminal_event is not None:
                verdict = _classify_terminal_event(
                    terminal_event, _gate_input_tokens(),
                    held=bytes(held_bytes))
                try:
                    from gateway.streaming import guard_outcome_of
                    outcome = guard_outcome_of(verdict)
                except Exception:
                    outcome = "classification_error"
                if outcome in ("stub", "incomplete",
                               "classification_error"):
                    # Withhold: nothing committed, so the coordinator
                    # may retry an uncommitted stub, while a
                    # classification error is NOT retried as a clean
                    # stub -- delivery maps it to a typed
                    # upstream-incomplete (EXECUTED evidence: headers
                    # arrived, the upstream provably ran; spend stays
                    # uncertain liability, never proven non-execution).
                    with state["gate_lock"]:
                        state["withheld_guard_verdict"] = verdict
                        gate_open = bool(
                            state["precommit_released"])
                    try:
                        if gate is not None:
                            gate.publish_verdict(verdict)
                            gate.mark_stub_rejected()
                    except Exception:
                        pass
                    if not gate_open:
                        return False
                    # Headers already committed (post-commit race):
                    # wire truth wins -- relay this chunk, keep the
                    # verdict as telemetry, close the connection and
                    # report incomplete delivery downstream. A
                    # post-commit 503 is impossible.
                    try:
                        if gate is not None and bool(getattr(
                                gate, "committed", False)):
                            pass
                    except Exception:
                        pass
                    return True
                # Legitimate terminal (positively legitimate):
                # commit exactly once.
                try:
                    if gate is not None:
                        gate.mark_progress()
                    _release_precommit_live()
                except Exception as exc:
                    return _fail_gate_closed(
                        "precommit_commit: %s: %s"
                        % (type(exc).__name__, exc))
                return True
            # Release only on positive evidence (P1-C/P2). None of
            # the following ever releases here: two complete frames,
            # heartbeats/metadata, a lone short text delta, an
            # incomplete warmup phrase, or grace expiry. Release needs
            # one of:
            # - tool-call evidence (stubs never carry tool calls);
            # - exonerated text: a quoted/code-fenced match or
            #   substantively diverse prose (strict and best-effort);
            # - best-effort opt-in: matcher-clear progress (documented
            #   as carrying no suppression guarantee).
            # A matched-but-unexonerated stream holds for the terminal
            # verdict instead of committing a placeholder as HTTP 200;
            # short genuine text holds too, and its terminal (or the
            # EOF flush, or the stall/overflow policy) resolves it.
            # The frame count alone never releases: metadata-only
            # prefixes hold until a verdict exists.
            release = False
            try:
                if ev is not None and int(
                        getattr(ev, "tool_calls", 0) or 0) > 0:
                    release = True
                elif (ev is not None
                      and bool(getattr(ev, "responses_started", False))
                      and not bool(getattr(ev, "matched", False))):
                    # A fully validated response.created (response id plus
                    # in_progress status) means the provider accepted and
                    # started this long-running generation. Commit the
                    # stream so the local precommit grace cannot turn a
                    # healthy silent generation into HTTP 504. This flag
                    # never marks completion, and a matched warmup phrase
                    # still stays withheld for terminal classification.
                    release = True
                elif progress and ev is not None and bool(
                        ev.exonerated()):
                    release = True
                elif (progress and gate is not None and bool(
                        getattr(gate, "best_effort", False))):
                    try:
                        _matched = bool(ev.matched) if ev is not None \
                            else True
                    except Exception:
                        _matched = True
                    try:
                        _partial = bool(
                            ev.partial_phrase_pending()
                        ) if ev is not None else True
                    except Exception:
                        _partial = True
                    if not _matched and not _partial:
                        release = True
            except Exception:
                release = False
            if release:
                try:
                    if gate is not None:
                        gate.mark_progress()
                    _release_precommit_live()
                except Exception as exc:
                    return _fail_gate_closed(
                        "precommit_commit: %s: %s"
                        % (type(exc).__name__, exc))
                return True
            # Hold: headers uncommitted, nothing relayed; the pump
            # still yields this chunk to the interpreter. Arm the
            # stall watchdog so a quiet upstream cannot deadlock the
            # client waiting for these headers.
            _arm_precommit_watchdog()
            return True
        if not state["headers_sent"]:
            _send_downstream_headers(state["headers_status"])
        try:
            out = redactor.feed(chunk)
            if out:
                H.wfile.write(out)
                state["bytes_relayed"] += len(out)
                state["bytes_committed"] += len(out)
                # Raw incremental relay: no Content-Length or chunk
                # framing goes out, so only connection close can
                # delimit this response (legacy closed streamed
                # responses too). Record that termination needs close.
                state["streamed_raw"] = True
        except (BrokenPipeError, ConnectionResetError,
                ConnectionAbortedError):
            state["write_failed"] = True
            state["downstream_disconnected"] = True
            return False
        if H._client_is_disconnected():
            state["downstream_disconnected"] = True
            return False
        return True

    def _observe_upstream_completion(
            attempt_id: str, result: Any) -> bool:
        """Record the UPSTREAM completion observation for one attempt.

        Distinct from downstream delivery completion below: a failed
        upstream attempt delivers nothing, so its terminal telemetry
        is final the moment the result exists. A successful upstream
        attempt claims NOTHING here -- success is reported only after
        the bytes actually land (see
        ``_observe_delivery_completion``), so a failed write or a
        mid-relay disconnect can never present as a healthy completed
        operation. Best-effort: an observation failure must never fail
        the request it observes. Returns True on upstream success.
        """
        from gateway.streaming import is_local_precommit_failure
        if is_local_precommit_failure(getattr(result, "guard_verdict", None)):
            # The inspection failed locally, so neither completed goodput
            # nor provider-health failure can be inferred from this attempt.
            return False
        status = int(result.status or 0)
        upstream_ok = (result.error is None and 200 <= status < 300
                       and not result.terminal_incomplete)
        kind = getattr(getattr(result, "error", None), "kind", None)
        kind_name = getattr(kind, "value", "") or ""
        if kind_name == "incomplete_response":
            # A provider's explicit incomplete terminal is a request outcome,
            # not evidence that the provider is unhealthy. The headers-phase
            # observation already recorded acceptance; do not add a completed
            # failure (or success) health sample here.
            return False
        if kind_name == "client_disconnected":
            # Downstream delivery outcome, not provider health: the
            # headers-phase report already stands as accepted, and no
            # terminal failure may touch the provider counters.
            _observe(H._report_provider_health, env, status)
            return False
        if not upstream_ok:
            if views is not None:
                # Legacy parity: completed-phase provider health reflects
                # the wire outcome (status), not the adapter's 2xx
                # body-shape verdict. A 2xx with a fully consumed body is
                # a success even when the body matches no known protocol
                # family (the mock/plain-200 forward path); only a
                # non-2xx status or a truncated body is a failure here.
                # The adapter's normalized error still drives retry,
                # delivery, and log taxonomy via result/upstream_ok.
                completed_ok = (200 <= status < 300
                                and not result.terminal_incomplete)
                _observe(
                    views.record_provider_result,
                    env,
                    ok=completed_ok,
                    error=(None if completed_ok
                           else (kind.name if kind is not None
                                 else "upstream_error")),
                    attempt_id=attempt_id,
                    phase="completed",
                )
            _observe(H._report_provider_health, env, status)
        return upstream_ok

    def _observe_delivery_completion(
            attempt_id: str, result: Any) -> None:
        """Record the DOWNSTREAM delivery completion observation.

        Runs only after actual delivery (the buffered relay below, or
        the incremental stream relay above): success requires BOTH a
        completed upstream result AND bytes actually landed
        downstream. A failed write or an observed disconnect is a
        downstream outcome, not provider health: the headers-phase
        accepted report already stands, and no terminal failure may
        touch the provider counters -- the downstream cancel never
        becomes a completed provider failure. The terminal request
        log still records the delivery outcome separately.
        Best-effort, like every observation.
        """
        # A downstream disconnect is a downstream outcome, not
        # provider health: the headers-phase accepted report already
        # stands, and the downstream cancel never becomes a
        # completed provider report. A failed write is different:
        # the delivery failure is observed as terminal failure
        # (never success, never a provider-healthy flip for bytes
        # the client never got).
        write_failed = bool(state["write_failed"])
        downstream_gone = bool(state["downstream_disconnected"])
        status = int(result.status or 0)
        if not write_failed and downstream_gone:
            return
        if views is not None:
            _observe(
                views.record_provider_result,
                env,
                ok=(not write_failed),
                error=(None if not write_failed
                       else "downstream_delivery_failed"),
                attempt_id=attempt_id,
                phase="completed",
            )
        if not write_failed:
            _observe(H._report_provider_health, env, status)

    def _propagate_upstream_identity(result: Any) -> None:
        """Copy upstream identity headers onto the request log.

        Legacy parity: the deleted loop recorded the upstream request
        ID, the served-backend identity (``x-fi-served-*``,
        sanitized), and the rate-limit scope taxonomy from every
        upstream response. The coordinator path dropped all of them.
        Restored per attempt (last attempt wins, exactly like the
        legacy loop's overwrite). Never raises: identity propagation
        must not fail the request it observes. Returns the
        rate-limit/identity metadata for the per-attempt record.
        """
        try:
            from gateway.routing import (
                _safe_provider_identifier,
                safe_rate_limit_metadata,
            )
            headers = dict(getattr(result, "headers", None) or {})
            lowered = {
                str(key).lower(): value
                for key, value in headers.items()
            }
            request_id = lowered.get("x-request-id", "")
            if request_id:
                log_entry.upstream_request_id = (
                    _safe_provider_identifier(request_id, 160))
            for field, header in (
                    ("served_model", "x-fi-served-model"),
                    ("served_endpoint_id", "x-fi-served-endpoint"),
                    ("served_provider", "x-fi-served-provider")):
                value = lowered.get(header, "")
                if value:
                    setattr(log_entry, field,
                            _safe_provider_identifier(value, 160))
            metadata = safe_rate_limit_metadata(
                headers, bytes(getattr(result, "body", None) or b""))
            log_entry.rate_limit_scope = str(
                metadata.get("rate_limit_scope", "unknown"))
            log_entry.rate_limit_scope_source = str(
                metadata.get("rate_limit_scope_source", "unknown"))
            return metadata
        except Exception:
            pass
        return {}

    def _controller_reports(result: Any) -> None:
        from gateway.streaming import is_local_precommit_failure
        if is_local_precommit_failure(getattr(result, "guard_verdict", None)):
            # Local inspection terminated this stream. It establishes neither
            # upstream transport failure nor a classified completed stub.
            return
        if (getattr(getattr(getattr(result, "error", None), "kind", None),
                    "value", "") == "incomplete_response"):
            # An explicit incomplete terminal is a provider response, not a
            # transport or health failure. Keep it out of circuit accounting.
            return
        status = int(result.status or 0)
        headers = dict(result.headers or {})
        if status == 429:
            try:
                metadata = safe_rate_limit_metadata(
                    headers, bytes(result.body or b""))
            except Exception:
                metadata = {}
            from gateway.routing import retry_after_from_headers
            H._ctl().report_429(
                retry_after=retry_after_from_headers(headers),
                model=route_model,
                scope=metadata.get("rate_limit_scope", "unknown"),
                scope_source=metadata.get(
                    "rate_limit_scope_source", "unknown"),
            )
        elif status in (500, 502, 503, 504):
            # Legacy rule: report 5xx whenever classify_failure maps
            # the status/detail to "upstream_5xx" (a bare 500 always
            # does). The adapter's normalized kind is NOT consulted
            # here -- legacy derived this from status + detail text.
            from gateway.routing import classify_failure
            detail = (result.error.message if result is not None
                      and result.error is not None else "")
            if classify_failure(status, detail) == "upstream_5xx":
                H._ctl().report_5xx(status=status, model=route_model)
        elif status == 0:
            H._ctl().report_transport_error(
                (result.error.message if result.error is not None
                 else "transport"),
                model=route_model)
        elif 200 <= status < 300 and (
                getattr(result, "terminal_incomplete", False)
                or getattr(result, "error", None) is not None):
            # Legacy parity: the upstream accepted the request (2xx
            # headers) but the body never arrived whole -- a truncated
            # stream or a mid-relay transport failure. That is a
            # provider-side transport error for admission health, not a
            # client disconnect (the downstream-caused case is excluded
            # below, exactly like the legacy loop). Without this, a
            # truncated first attempt that retries cleanly leaves zero
            # transport-error evidence.
            if not state.get("downstream_disconnected"):
                try:
                    client_gone = bool(H._client_is_disconnected())
                except Exception:
                    client_gone = False
                if not client_gone:
                    H._ctl().report_transport_error(
                        (result.error.message
                         if result.error is not None
                         else "truncated response body"),
                        model=route_model)

    def _relay_buffered(status: int, raw: bytes) -> None:
        if not downstream_may_emit_status(state):
            # Committed output already owns the wire: a second status
            # line can never be emitted, so close instead.
            H.close_connection = True
            return
        redacted = redact_bytes(raw, downstream_secrets)
        filtered = {
            key: value for key, value in state["headers"].items()
            if key.lower() not in (
                "set-cookie", "set-cookie2", "content-length",
                "transfer-encoding", "connection")
        }
        filtered.update(H._gateway_response_headers(
            route_model, state["attempt_no"]))
        redacted_headers = redact_header_values(
            filtered, downstream_secrets)
        metrics, stream_error, _client_gone = H._send_stream_response(
            status, redacted_headers, _iter_bytes(redacted))
        if stream_error is not None and not metrics.get(
                "headers_committed"):
            # Nothing committed downstream: surface so the outer guard
            # synthesizes a single 502 instead of reporting success
            # with zero bytes on the wire.
            raise stream_error
        # The writer returns (metrics, stream_error, disconnected);
        # terminal classification already came from the adapter result,
        # but the disconnect observation belongs on the request log:
        # a downstream RST mid-relay must record client_disconnected
        # exactly like the legacy relay did.
        if stream_error is not None:
            state["write_failed"] = True
        state["bytes_relayed"] += int(
            metrics.get("bytes_sent", 0) or 0)
        state["bytes_committed"] += int(
            metrics.get("bytes_sent", 0) or 0)
        if _client_gone or metrics.get("cancellation_cause") == (
                "client_disconnected"):
            log_entry.cancellation_cause = "client_disconnected"
            log_entry.downstream_outcome = "disconnected"
            state["downstream_disconnected"] = True
        state["headers_sent"] = bool(
            metrics.get("headers_committed", False))
        if state["headers_sent"]:
            state["header_committed"] = True
        if views is not None:
            if not state["stream_view_id"]:
                state["stream_view_id"] = "%s-s%d" % (
                    request_id, state["attempt_no"])
                _observe(
                    views.record_stream_opened,
                    state["stream_view_id"], client, env)
            _observe(
                views.record_stream_closed, state["stream_view_id"])

    def _usage_provenance_fields(result: Any) -> Dict[str, Any]:
        # Per-attempt usage numbers with their provenance (reported vs
        # estimated). Values and provenance strings only: never the raw
        # provider usage block, never headers, never bodies, never
        # secrets.
        fields: Dict[str, Any] = {}
        usage = getattr(result, "usage", None)
        if usage is None:
            return fields
        for name in ("input_tokens", "output_tokens",
                     "cached_input_tokens", "cache_write_tokens"):
            token = getattr(usage, name, None)
            value = getattr(token, "value", None)
            if value is None:
                continue
            fields[name] = value
            provenance = getattr(
                getattr(token, "provenance", None), "value", "") or ""
            if provenance:
                fields[name + "_provenance"] = provenance
        return fields

    def _apply_usage_to_log_entry(result: Any) -> None:
        # Logical-request actual/cache fields from a REPORTED usage
        # observation. Estimated counts never masquerade as actuals;
        # an attempt that measured nothing leaves the unavailable
        # defaults (-1 / -1.0) untouched, so a later retry's real
        # observation is never clobbered by an earlier empty one (and
        # the final attempt wins because attempts settle in order).
        from gateway.providers.base import UsageProvenance
        from gateway.usage import (
            _cache_evidence,
            _cache_ratio,
            _cache_usage_anomaly,
        )
        usage = getattr(result, "usage", None)
        if usage is None:
            return

        def _reported(name: str) -> Any:
            token = getattr(usage, name, None)
            if (getattr(token, "provenance", None)
                    is UsageProvenance.REPORTED):
                value = getattr(token, "value", None)
                if (isinstance(value, int)
                        and not isinstance(value, bool) and value >= 0):
                    return value
            return None

        input_count = _reported("input_tokens")
        if input_count is not None:
            log_entry.actual_input_tokens = input_count
        output_count = _reported("output_tokens")
        if output_count is not None:
            log_entry.actual_output_tokens = output_count
        raw = getattr(usage, "raw", None)
        block = dict(raw) if isinstance(raw, dict) else {}
        evidence = _cache_evidence(block)
        if evidence.anomaly:
            log_entry.cache_usage_anomaly = evidence.anomaly
        if not evidence.reported and evidence.raw is None:
            return
        if (evidence.raw is not None
                and evidence.raw != evidence.authoritative):
            log_entry.raw_cached_input_tokens = evidence.raw
        if evidence.authoritative is not None:
            log_entry.cached_input_tokens = evidence.authoritative
        total = (input_count if input_count is not None else -1)
        log_entry.cache_ratio = _cache_ratio(
            (evidence.authoritative
             if evidence.authoritative is not None else -1),
            total,
        )
        if evidence.authoritative is not None:
            anomaly = _cache_usage_anomaly(
                evidence.authoritative, total)
            if anomaly:
                log_entry.cache_usage_anomaly = anomaly

    def _record_request_views() -> None:
        # OPT-IN operational views: one per-request usage record and one
        # route-capacity observation per logical request. Legacy parity:
        # the deleted loop recorded both at settle from the admission
        # controller status. Never raises: view recording must not fail
        # the request it observes.
        # Every terminal branch sets log_entry.downstream_status before
        # calling here, so this is also where the final attempt record
        # learns the downstream outcome (retried attempts keep None,
        # exactly like the legacy loop's per-attempt logs).
        try:
            attempts = getattr(log_entry, "physical_attempts", None) or []
            if attempts:
                last = attempts[-1]
                if last.get("downstream_status") is None:
                    last["downstream_status"] = (
                        log_entry.downstream_status)
                if not last.get("gateway_error_code"):
                    code = log_entry.gateway_error_code or ""
                    if code:
                        last["gateway_error_code"] = code
                if last.get("downstream_bytes") is None:
                    last["downstream_bytes"] = (
                        log_entry.downstream_bytes)
        except Exception:
            pass
        if views is None:
            return
        try:
            views.record_client_request(
                client,
                tokens=max(0, int(log_entry.actual_output_tokens or 0)),
            )
        except Exception:
            pass
        try:
            status_snapshot = H._ctl().get_status()
            views.set_route_capacity(
                env,
                int(status_snapshot.get("active_upstream", 0)),
                int(status_snapshot.get("active_upstream", 0)),
                int(status_snapshot.get("max_concurrent_global", 0)),
            )
        except Exception:
            pass

    def _deliver(*, attempt_id: str, attempt_number: int,
                 result: Any) -> Any:
        state["attempt_no"] = attempt_number
        # The pump is done: pin the gate before settling. A racing
        # watchdog fire either fully precedes (settle sees the stall
        # event) or fully follows (disarmed: the fire is a no-op).
        _disarm_precommit_watchdog()
        attempt_started = float(
            state.get("attempt_started_monotonic", 0.0) or 0.0)
        service_seconds = (
            max(0.0, time.monotonic() - attempt_started)
            if attempt_started else 0.0
        )
        state["attempt_service_seconds"] = service_seconds
        # Fail-closed stall settle (P0-01): a fired deadline or an
        # overflow/classifier/redactor failure observed pre-commit
        # terminates with a typed upstream-incomplete outcome BEFORE
        # headers commit -- never as success. Execution evidence stays
        # EXECUTED (headers arrived, so the upstream provably ran);
        # spend stays uncertain liability, never proven non-execution.
        # Retry sees an uncommitted, explicitly rejected attempt (never
        # an ambiguous possibly-executed one) via the attached verdict.
        try:
            _gate_obj = state.get("precommit_gate")
            _stalled = bool(
                getattr(_gate_obj, "stalled", None) is not None
                and _gate_obj.is_stalled()) if _gate_obj is not None \
                else False
            _gate_reason = str(getattr(
                _gate_obj, "stall_reason", "") or "") \
                if _gate_obj is not None else ""
            _merr = str(state.get("precommit_error") or "")
            _withheld = state.get("withheld_guard_verdict")
            _uncommitted = not bool(state.get("headers_sent"))
            # Deterministic disconnect-vs-deadline ordering (P0-02.10):
            # a downstream disconnect observed live always wins over a
            # coincident stall signal. The disconnect path owns the
            # outcome (no 504 synthesis, no stub amendment of a gone
            # client); the stall signal stays as gate telemetry only.
            # The live check runs here -- not just the cached flag --
            # so a disconnect racing the deadline is still observed.
            try:
                _gone = bool(state.get("downstream_disconnected"))
                if not _gone:
                    _gone = bool(H._client_is_disconnected())
            except Exception:
                _gone = bool(state.get("downstream_disconnected"))
            if _gone:
                state["downstream_disconnected"] = True
            if (not _gone) and (_stalled or _merr or (
                    _withheld is not None and bool(getattr(
                        _withheld, "classification_error",
                        False)))) and _uncommitted:
                if _withheld is None:
                    try:
                        from gateway.streaming import (
                            TerminalGuardVerdict as _TGV,
                        )
                        _reason = (_merr or _gate_reason
                                   or "precommit_stall_timeout")
                        _withheld = _TGV(
                            no_progress=True,
                            classification_error=bool(_merr),
                            classification_error_reason=_reason,
                            detector="precommit_gate",
                            guard_reason=_reason)
                        state["withheld_guard_verdict"] = _withheld
                    except Exception:
                        _withheld = None
                try:
                    import dataclasses as _dc_stall
                    from gateway.providers.base import (
                        ProviderError, ProviderErrorKind,
                    )
                    from gateway.transport import OutcomeEvidence
                    _msg = (_merr or _gate_reason
                            or "precommit stall: upstream incomplete")
                    # Sanitized: reason token only -- no prompt text,
                    # secrets, or bodies.
                    _safe_reason = "".join(
                        ch for ch in str(_msg or "")
                        if ch.isalnum() or ch in " _:.-")[:160]
                    result = _dc_stall.replace(
                        result,
                        guard_verdict=(_withheld if _withheld
                                      is not None else getattr(
                                          result, "guard_verdict",
                                          None)),
                        error=ProviderError(
                            kind=ProviderErrorKind.UPSTREAM_OUTAGE,
                            message=(
                                "upstream incomplete before commit "
                                "(%s)" % (_safe_reason or
                                          "precommit_stall")),
                            status=int(
                                getattr(result, "status", 0) or 0),
                        ),
                        evidence=OutcomeEvidence.EXECUTED,
                    )
                except Exception:
                    pass
        except Exception:
            pass
        try:
            from gateway.routing import retry_after_from_headers
            state["retry_after"] = retry_after_from_headers(
                dict(getattr(result, "headers", None) or {}))
        except Exception:
            state["retry_after"] = None
        # P0-01: the precommit gate withholds stub bodies (nothing
        # committed downstream). Attach the withheld verdict -- and,
        # when the gate's scan missed a terminal the adapter found,
        # classify the complete held body now, still pre-commit --
        # so the coordinator retries instead of delivering a
        # placeholder as success. Evidence is EXECUTED (headers
        # arrived: the upstream provably ran, spend stays uncertain
        # liability, never proven non-execution).
        try:
            verdict = state.get("withheld_guard_verdict")
            held = bytes(state.get("precommit_held") or b"")
            if verdict is None and held and (
                    getattr(result, "error", None) is None
                    and 200 <= int(result.status or 0) < 300
                    and not bool(getattr(
                        result, "terminal_incomplete", False))):
                from gateway.streaming import scan_precommit_window
                try:
                    terminal_event, _progress, _frames = (
                        scan_precommit_window(
                            held, endpoint=(intent or "")))
                except Exception as exc:
                    # Settle-time scan failure is CLASSIFICATION_ERROR:
                    # fail closed (never commit held bytes as success).
                    try:
                        from gateway.streaming import (
                            TerminalGuardVerdict as _TGV2,
                        )
                        verdict = _TGV2(
                            no_progress=True,
                            classification_error=True,
                            classification_error_reason=(
                                "scan: %s: %s"
                                % (type(exc).__name__, exc)),
                            detector="scan_precommit_window",
                            guard_reason="precommit scan failure")
                        state["withheld_guard_verdict"] = verdict
                    except Exception:
                        pass
                    terminal_event = None
                if terminal_event is not None:
                    input_tokens = _gate_input_tokens()
                    try:
                        usage_now = getattr(result, "usage", None)
                        token = getattr(usage_now, "input_tokens",
                                        None)
                        value = getattr(token, "value", None)
                        if (isinstance(value, int)
                                and not isinstance(value, bool)
                                and value >= 0):
                            input_tokens = value
                    except Exception:
                        pass
                    verdict = _classify_terminal_event(
                        terminal_event, input_tokens,
                        held=bytes(held))
            try:
                _gone2 = bool(state.get("downstream_disconnected"))
                if not _gone2:
                    _gone2 = bool(H._client_is_disconnected())
            except Exception:
                _gone2 = bool(state.get("downstream_disconnected"))
            if _gone2:
                state["downstream_disconnected"] = True
            if (verdict is not None and not _gone2 and bool(
                    getattr(verdict, "no_progress", False))):
                # AttemptResult is frozen: amend by copy. The
                # coordinator consumes the returned object.
                try:
                    import dataclasses as _dataclasses
                    from gateway.providers.base import (
                        ProviderError, ProviderErrorKind,
                    )
                    from gateway.transport import OutcomeEvidence
                    result = _dataclasses.replace(
                        result,
                        guard_verdict=verdict,
                        error=ProviderError(
                            kind=ProviderErrorKind.UPSTREAM_OUTAGE,
                            message=(
                                "upstream returned non-progressing "
                                "completion (%s)" % (
                                    getattr(verdict, "stub_reason",
                                            "")
                                    or "no_progress")),
                            status=int(result.status or 0),
                        ),
                        evidence=OutcomeEvidence.EXECUTED,
                    )
                except Exception:
                    pass
        except Exception:
            pass
        # P0-01 EOF-held flush: the gate never released (no terminal,
        # no multi-event progress) and the pump drained cleanly. With
        # nothing committed downstream, the fully withheld bytes are
        # the legacy observable of a complete response -- commit them
        # once here instead of stranding an empty body. A clean
        # marker error (exact literal, read-error free by
        # construction) is amended to success: the bytes are complete
        # and undamaged, only the terminal vocabulary went
        # unrecognized. Anything else (read error, truncation,
        # no-progress verdict, or a gate withhold) keeps its failure
        # and falls through to the terminal error branch.
        try:
            withheld_now = state.get("withheld_guard_verdict")
            held_now = bytes(state.get("precommit_held") or b"")
            err_now = getattr(result, "error", None)
            err_message = getattr(err_now, "message", None)
            if err_message is None:
                err_message = str(err_now or "")
            uncommitted = held_now and not state["headers_sent"]
            two_xx = (result.status is not None
                      and 200 <= int(result.status or 0) < 300)
            clean_marker = (
                uncommitted and two_xx and withheld_now is None
                and bool(getattr(
                    result, "terminal_incomplete", False))
                and str(err_message or "") == (
                    "stream ended without the provider "
                    "terminal marker"))
            terminated_marker = False
            if clean_marker:
                # Terminated-with-marker vs unterminated: the pump
                # cannot tell a complete-but-unrecognized stream
                # (clean server close after a proper terminal frame)
                # from a truncation (connection died mid-stream with
                # no terminal) -- both drain cleanly with no terminal
                # the adapter credits. Scan the withheld bytes under
                # every recognized family: a proper terminal marker
                # means the provider finished the stream even though
                # the serving adapter has no vocabulary for it
                # (cross-family serving), so relaying it as the
                # complete response is faithful. No marker anywhere
                # means genuinely unterminated: still emit the
                # legacy 200-with-prefix wire observable below, but
                # keep the failure so telemetry, accounting, and
                # retry policy see an incomplete stream, never a
                # recorded success.
                try:
                    from gateway.streaming import (
                        scan_precommit_window as _scan_held,
                    )
                    for _ep in ("/v1/messages",
                                "/v1/chat/completions", ""):
                        _term, _, _ = _scan_held(
                            held, endpoint=_ep)
                        if _term is not None:
                            terminated_marker = True
                            break
                except Exception:
                    terminated_marker = False
            legitimate = (
                uncommitted and two_xx and withheld_now is None
                and err_now is None
                and not bool(getattr(
                    result, "terminal_incomplete", False)))
            # P1/P2: consult the attempt evidence before flushing held
            # bytes at EOF. A CONFIRMED stub that never produced a
            # scan-classified terminal (clean close, adapter/gateway
            # terminal-vocabulary gap) must withhold here, never flush
            # as a verified success; a frame error fails closed the
            # same way. SUSPECTED stays releasable (terminal policy).
            try:
                _ev = state.get("precommit_evidence")
                _ev_level = ""
                _ev_frame_error = False
                if _ev is not None and int(
                        getattr(_ev, "events_seen", 0) or 0) > 0:
                    _ev_frame_error = bool(
                        getattr(_ev, "frame_error", False))
                    try:
                        _ev_level = str(_ev.stub_evidence() or "")
                    except Exception:
                        _ev_level = ""
                if withheld_now is None and (
                        _ev_frame_error or _ev_level == "confirmed"):
                    from gateway.streaming import (
                        TerminalGuardVerdict as _TGV3,
                    )
                    withheld_now = _TGV3(
                        no_progress=True,
                        classification_error=bool(_ev_frame_error),
                        classification_error_reason=(
                            "precommit_evidence_frame_error"
                            if _ev_frame_error else ""),
                        stub_reason=(
                            "" if _ev_frame_error else "model_warming"),
                        detector="stream_evidence",
                        guard_reason=(
                            "precommit evidence frame error"
                            if _ev_frame_error
                            else "held bytes match stub phrase"))
                    state["withheld_guard_verdict"] = withheld_now
                    # Amend the attempt result like the scan-classify
                    # path does: EXECUTED evidence (the upstream
                    # provably ran), a typed non-progressing error, and
                    # the verdict for the coordinator's stub-budget and
                    # fuse logic. Without this the withheld bytes would
                    # settle as a verified success.
                    try:
                        import dataclasses as _dataclasses_eof
                        from gateway.providers.base import (
                            ProviderError as _PEOF,
                            ProviderErrorKind as _PEKOF,
                        )
                        from gateway.transport import (
                            OutcomeEvidence as _OEOF,
                        )
                        result = _dataclasses_eof.replace(
                            result,
                            guard_verdict=withheld_now,
                            error=_PEOF(
                                kind=_PEKOF.UPSTREAM_OUTAGE,
                                message=(
                                    "upstream returned non-progressing "
                                    "completion (%s)" % (
                                        getattr(withheld_now,
                                                "stub_reason", "")
                                        or "no_progress")),
                                status=int(result.status or 0),
                            ),
                            evidence=_OEOF.EXECUTED,
                        )
                    except Exception:
                        pass
            except Exception:
                pass
            # Interrupted-stream prefix flush (legacy parity): the
            # upstream died (error or truncation) while matcher-clear,
            # non-partial bytes were held. A dead stream cannot
            # complete a stub phrase, and the held bytes contain none,
            # so relaying them is not a stub release -- it preserves
            # the legacy observable (200 + genuine prefix + explicit
            # truncation marker; the outcome stays failed and the
            # marker, appended by the committed-wire paths below,
            # keeps it from presenting as a verified success).
            # Matcher/partial/frame-error holds stay withheld.
            def _flush_precommit_settle() -> bool:
                # Settle-time commit that never lets a redactor/header
                # failure masquerade as success: True only when bytes
                # are committed to the wire. Pre-commit failures record
                # the typed error, amend the attempt result to a typed
                # upstream-incomplete (EXECUTED: the upstream provably
                # ran), publish a fail-closed verdict so no later
                # branch can commit the drained window as success, and
                # return False; when headers already went out, wire
                # truth stands and True is returned.
                nonlocal result
                try:
                    return bool(_release_precommit_live())
                except Exception as _flush_exc:
                    try:
                        if state.get("headers_sent"):
                            return True
                        _flush_reason = (
                            "settle_commit: %s: %s"
                            % (type(_flush_exc).__name__, _flush_exc))
                        state["precommit_error"] = _flush_reason
                        state["precommit_flush_failed"] = True
                    except Exception:
                        pass
                    try:
                        from gateway.streaming import (
                            TerminalGuardVerdict as _TGVflush,
                        )
                        from gateway.providers.base import (
                            ProviderError as _PEFlush,
                            ProviderErrorKind as _PEKFlush,
                        )
                        from gateway.transport import (
                            OutcomeEvidence as _OEFlush,
                        )
                        import dataclasses as _dc_flush
                        _flush_verdict = _TGVflush(
                            no_progress=True,
                            classification_error=True,
                            classification_error_reason=_flush_reason,
                            detector="precommit_gate",
                            guard_reason=_flush_reason)
                        state["withheld_guard_verdict"] = _flush_verdict
                        _safe_flush_reason = "".join(
                            ch for ch in str(_flush_reason or "")
                            if ch.isalnum() or ch in " _:.-")[:160]
                        result = _dc_flush.replace(
                            result,
                            guard_verdict=_flush_verdict,
                            error=_PEFlush(
                                kind=_PEKFlush.UPSTREAM_OUTAGE,
                                message=(
                                    "upstream incomplete before commit "
                                    "(%s)" % (_safe_flush_reason or
                                              "settle_commit")),
                                status=int(
                                    getattr(result, "status", 0) or 0),
                            ),
                            evidence=_OEFlush.EXECUTED,
                            terminal_incomplete=True,
                        )
                    except Exception:
                        pass
                    return False

            try:
                _interrupted = (
                    withheld_now is None
                    and state.get("withheld_guard_verdict") is None
                    and not bool(state.get("precommit_released"))
                    and not bool(state.get("headers_sent")))
                _held_now = bytes(state.get("precommit_held") or b"")
                _err_now = getattr(result, "error", None)
                _truncated = bool(getattr(
                    result, "terminal_incomplete", False))
                _ev2 = state.get("precommit_evidence")
                _ev_ok = False
                if _ev2 is not None and int(
                        getattr(_ev2, "events_seen", 0) or 0) > 0:
                    try:
                        _ev_ok = (
                            not bool(getattr(
                                _ev2, "frame_error", False))
                            and not bool(getattr(
                                _ev2, "error_seen", False))
                            and not bool(_ev2.matched)
                            and not bool(
                                _ev2.partial_phrase_pending()))
                    except Exception:
                        _ev_ok = False
                try:
                    _down_alive = (
                        not bool(state.get("downstream_disconnected"))
                        and not bool(H._client_is_disconnected()))
                except Exception:
                    _down_alive = not bool(
                        state.get("downstream_disconnected"))
                if (_interrupted and _held_now and _ev_ok and _down_alive
                        and (_err_now is not None or _truncated)
                        and 200 <= int(result.status or 0) < 300):
                    if _flush_precommit_settle():
                        import dataclasses as _dataclasses_intr
                        result = _dataclasses_intr.replace(
                            result, body=b"")
            except Exception:
                pass
            if ((clean_marker or legitimate)
                    and withheld_now is None
                    and state.get("withheld_guard_verdict") is None
                    and not state.get("precommit_flush_failed")):
                import dataclasses as _dataclasses_flush
                if _flush_precommit_settle():
                    # result.body already carries these bytes:
                    # blank it so the relay branch below cannot
                    # send them twice.
                    result = _dataclasses_flush.replace(
                        result, body=b"")
                    if clean_marker and terminated_marker:
                        result = _dataclasses_flush.replace(
                            result, error=None,
                            terminal_incomplete=False)
        except Exception:
            pass
        # Upstream completion is observed first: a failed attempt
        # delivers nothing, so its terminal telemetry is final now. A
        # successful attempt claims nothing yet -- the delivery
        # observation below runs only after the bytes actually land.
        upstream_ok = _observe_upstream_completion(attempt_id, result)
        _controller_reports(result)
        identity_metadata = _propagate_upstream_identity(result)
        status = int(result.status or 0)
        # One record per physical attempt under the stable physical
        # attempt ID shared by headers-phase and terminal telemetry
        # (no secrets, no headers, no bodies -- only statuses, the
        # error summary, and usage numbers with provenance). The final
        # downstream outcome is filled in at settle, when the terminal
        # branch reports its views.
        try:
            # Buffered responses never fire the chunk hook, so their
            # body would otherwise count zero upstream bytes. A stream
            # already accumulated its chunks above; only fill the gap
            # when the hooks saw nothing, never double-counting.
            attempt_bytes = state["attempt_upstream_bytes"]
            if attempt_bytes == 0:
                attempt_bytes = len(bytes(result.body or b""))
                state["upstream_bytes"] += attempt_bytes
            record: Dict[str, Any] = {
                "attempt": attempt_number,
                "request_id": attempt_id,
                "upstream_status": status,
                "upstream_bytes": attempt_bytes,
                "upstream_service_ms": service_seconds * 1000,
                "header_latency_ms": float(
                    state.get("header_latency_ms", 0.0) or 0.0),
                "first_event_latency_ms": float(
                    state.get("first_event_latency_ms", 0.0) or 0.0),
                "stream_chunk_count": int(
                    state.get("stream_chunk_count", 0) or 0),
                "terminal_event_present": (
                    _terminal_event_present(result)
                    if state.get("upstream_is_sse") else None
                ),
                "body_finished": _upstream_body_finished(result),
                "downstream_status": None,
                "downstream_bytes": None,
                "error": (result.error.message
                          if result is not None
                          and result.error is not None else ""),
                "gateway_error_code": "",
                "retry_decision": "",
                "upstream_request_id": str(
                    identity_metadata.get(
                        "upstream_request_id", "")),
                "route_disable_generation": int(
                    getattr(result, "route_disable_generation", 0)
                    or 0),
            }
            transport_diagnostic = getattr(
                result, "transport_diagnostic", None)
            if isinstance(transport_diagnostic, dict):
                # The execution boundary already allowlists these values;
                # validate again before persistence so no exception detail
                # can enter request logs through a custom adapter.
                phase = str(transport_diagnostic.get("phase", "unknown"))
                if phase not in {
                        "connect_tls", "response_headers", "mid_body",
                        "unknown"}:
                    phase = "unknown"
                category = str(
                    transport_diagnostic.get("category", "unknown"))
                if category not in {
                        "dns", "refused", "timeout", "tls",
                        "transport_reset", "http_protocol", "unknown"}:
                    category = "unknown"
                record["transport_diagnostic"] = {
                    "phase": phase,
                    "category": category,
                    "reused": bool(
                        transport_diagnostic.get("reused", False)),
                }
                if category == "timeout":
                    log_entry.timeout_phase = phase
            record.update(_usage_provenance_fields(result))
            try:
                guard_verdict = getattr(result, "guard_verdict", None)
                if guard_verdict is not None:
                    record["stub_reason"] = str(
                        getattr(guard_verdict, "stub_reason", "")
                        or "")
                    record["guard_disposition"] = str(
                        getattr(guard_verdict, "disposition", "")
                        or "")
                    record["guard_detector"] = str(
                        getattr(guard_verdict, "detector", "") or "")
                    record["guard_fingerprint"] = str(
                        getattr(guard_verdict, "fingerprint", "")
                        or "")
            except Exception:
                pass
            _apply_usage_to_log_entry(result)
            log_entry.physical_attempts.append(record)
            log_entry.physical_attempt_count = len(
                log_entry.physical_attempts)
        except Exception:
            pass
        # Relay only terminal-certain 2xx bodies here: the coordinator
        # always completes on success, so no second status can follow.
        # (Streams already relayed incrementally via _on_chunk.) A 2xx
        # carrying an error or a terminal-incomplete flag (truncated
        # body) must never commit downstream as success -- it falls
        # through to the terminal error branch below.
        if (200 <= status < 300 and not state["headers_sent"]
                and not wants_stream
                and getattr(result, "error", None) is None
                and not getattr(result, "terminal_incomplete", False)):
            _relay_buffered(status, bytes(result.body or b""))
        if views is not None and state["stream_view_id"]:
            _observe(
                views.record_stream_closed, state["stream_view_id"])
            state["stream_view_id"] = ""
        tail = redactor.flush()
        if tail and state["headers_sent"]:
            try:
                H.wfile.write(tail)
                state["bytes_relayed"] += len(tail)
                state["bytes_committed"] += len(tail)
            except (BrokenPipeError, ConnectionResetError,
                    ConnectionAbortedError):
                state["write_failed"] = True
                state["downstream_disconnected"] = True
                pass
        if upstream_ok:
            _observe_delivery_completion(attempt_id, result)
        log_entry.upstream_service_ms = service_seconds * 1000
        log_entry.header_latency_ms = float(
            state.get("header_latency_ms", 0.0) or 0.0)
        log_entry.first_event_latency_ms = float(
            state.get("first_event_latency_ms", 0.0) or 0.0)
        log_entry.terminal_event_present = (
            _terminal_event_present(result)
            if state.get("upstream_is_sse") else None
        )
        log_entry.body_finished = _upstream_body_finished(result)
        log_entry.stream_diagnostics = {
            "chunk_count": int(state.get("stream_chunk_count", 0) or 0),
            "upstream_bytes": int(state.get("attempt_upstream_bytes", 0) or 0),
            "terminal_event_present": log_entry.terminal_event_present,
            "body_finished": log_entry.body_finished,
        }
        evidence = state.get("precommit_evidence")
        log_entry.stream_diagnostics["event_type_counts"] = dict(
            getattr(evidence, "event_type_counts", {}) or {})
        log_entry.stream_diagnostics["semantic_event_count"] = int(
            getattr(evidence, "events_seen", 0) or 0)
        log_entry.stream_diagnostics["tool_event_count"] = int(
            getattr(evidence, "tool_calls", 0) or 0)
        # Record only the validated-start predicate, never the provider's
        # response ID or event payload. This distinguishes a start event
        # that actually released precommit from a similarly named but
        # malformed event when diagnosing upstream-200/precommit failures.
        log_entry.stream_diagnostics["response_start_validated"] = bool(
            getattr(evidence, "responses_started", False))
        last_chunk = float(state.get("last_stream_chunk_monotonic", 0.0) or 0.0)
        log_entry.stream_diagnostics["last_chunk_age_ms"] = (
            max(0.0, time.monotonic() - last_chunk) * 1000 if last_chunk else None)
        gate = state.get("precommit_gate")
        if gate is not None:
            with gate.lock:
                log_entry.stream_diagnostics["gate_transitions"] = list(gate.transitions)
                log_entry.stream_diagnostics["gate_policy"] = gate.policy.value
        return result

    def _request_deadline_expired() -> None:
        # Called by the execution timer when an active upstream body crosses
        # the same absolute budget enforced by coordinator admission/retries.
        state["request_deadline_exceeded"] = True

    import functools

    bound_execute = functools.partial(
        execute_attempt,
        on_attempt_start=_attempt_start,
        on_headers=_report_headers,
        on_stream_chunk=_on_chunk,
        on_wait_tick=_pump_wait_tick,
        max_body_bytes=H.config.max_body_size,
        # P0-01: buffered 2xx SSE bodies are classified pre-commit
        # (streamed bodies go through the _on_chunk precommit gate
        # above); a non-progressing verdict fails the attempt with
        # the typed verdict attached for the coordinator.
        terminal_classifier=_classify_terminal_event,
        on_deadline=_request_deadline_expired,
    )
    # P1-02: pin the generation-owned transport policy for the whole
    # physical attempt sequence. The snapshot is frozen here (from the
    # request's own generation when present, else the environment),
    # so unrelated environment changes cannot silently alter plaintext
    # permissions for in-flight requests. Unpinned at settle/exit.
    _transport_pin_token = None
    try:
        from gateway.providers.base import (
            TransportPolicySnapshot as _TPS,
            pin_transport_policy as _pin_tp,
        )
        _gen_loop = bool(getattr(
            generation, "transport_allow_loopback_plaintext", False))
        _gen_insec = bool(getattr(
            generation, "transport_allow_insecure_auth", False))
        _gen_reuse = bool(getattr(
            generation, "transport_allow_connection_reuse", False))
        _has_gen_tp = (
            hasattr(generation, "transport_allow_loopback_plaintext")
            or hasattr(generation, "transport_allow_insecure_auth")
            or hasattr(generation, "transport_allow_connection_reuse"))
        if _has_gen_tp:
            _transport_pin_token = _pin_tp(_TPS(
                allow_loopback_plaintext=_gen_loop,
                allow_insecure_upstream_auth=_gen_insec,
                allow_upstream_connection_reuse=_gen_reuse))
        else:
            _transport_pin_token = _pin_tp()
    except Exception:
        _transport_pin_token = None
    def _cancel_requested() -> bool:
        # Downstream disconnect aborts the attempt exactly as before
        # (including its exception behavior -- untouched here). An
        # operator stop additionally aborts parked retry/backoff
        # waits through the gateway-wide shutdown signal.
        if H._client_is_disconnected():
            return True
        return _gateway_shutdown_set(H)
    outcome = None
    try:
        outcome = coordinator.execute_logical_request(
            plan,
            resources,
            request=canonical,
            credential=credential,
            adapter=adapter,
            target=ProviderTarget(
                base_url=base_url,
                provider=target_provider,
                account=getattr(target, "account", "") or "",
            ),
            reservation=reservation,
            budget_ownership=budget_ownership,
            # P0-1: the managed credential identity computed above
            # (lease.record.credential_id, else the principal's) must
            # travel into the attempt loop so provider-confirmed
            # quota/auth failures are recorded against the exact
            # credential whose health gates future dispatches -- never
            # the coordinator's env-var fallback guess.
            credential_id=credential_id,
            credential_version=credential_version,
            max_attempts=max_attempts,
            # The attempt socket timeout: connect/header/upstream
            # bound computed above. Without this the coordinator
            # default (60s) governs and an idle upstream outlasts
            # the downstream client instead of failing closed fast.
            timeout=timeout,
            cancel_check=_cancel_requested,
            policy="default",
            # Inference POSTs are billable and non-idempotent. They may be
            # replayed only when transport/provider evidence proves the
            # previous attempt was not sent or not executed.
            idempotent=bool(idempotent),
            provider_supports_retry=True,
            execute=bound_execute,
            # Legacy passes the 0-based attempt index and the failed
            # attempt's own Retry-After; physical.number is 1-based.
            retry_wait=lambda number, _decision: H._retry_delay(
                max(0, number - 1), state.get("retry_after")),
            deliver=_deliver,
            # The wire owns commitment truth: header_committed flips
            # only in _send_downstream_headers after the status line
            # goes out (bytes_committed counts body bytes), so a later
            # attempt can never replay committed bytes.
            output_committed=lambda: downstream_output_committed(
                state),
            admission=admission_holder,
            retry_total_seconds=float(
                getattr(H.config, "retry_total_seconds", 0) or 0),
            log_entry=log_entry,
            adapter_terminal_detection=bool(
                getattr(H, "adapter_terminal_detection", False)),
            lifecycle_v2=bool(getattr(H, "lifecycle_v2", True)),
            guard_fuse_enabled=bool(
                getattr(H.config, "fuse_enabled", True)),
            stub_retry_budget=max(
                0, int(getattr(
                    H.config, "stub_retry_budget", 2) or 0)),
        )
    except Exception:
        try:
            from gateway.providers.base import (
                unpin_transport_policy as _unpin_tp,
            )
            if _transport_pin_token is not None:
                _unpin_tp(_transport_pin_token)
                _transport_pin_token = None
        except Exception:
            pass
        # Mirror the legacy guard: only synthesize a 502 when nothing
        # was committed downstream; otherwise just close.
        if downstream_may_emit_status(state):
            H.send_error(502)
            started = True
        log_entry.http_status = (
            502 if downstream_may_emit_status(state) else (
                state["headers_status"] or 502))
        log_entry.downstream_status = log_entry.http_status
        log_entry.logical_status = log_entry.http_status
        log_entry.upstream_status = state["headers_status"]
        log_entry.error = "coordinator failure"
        log_entry.failure_category = "gateway_error"
        log_entry.downstream_bytes = state["bytes_relayed"]
        log_entry.upstream_bytes = state["upstream_bytes"]
        log_entry.final_gateway_outcome = "gateway_error"
        raise

    try:
        from gateway.providers.base import (
            unpin_transport_policy as _unpin_tp2,
        )
        if _transport_pin_token is not None:
            _unpin_tp2(_transport_pin_token)
            _transport_pin_token = None
    except Exception:
        pass
    result = outcome.result if outcome is not None else None
    status = int(getattr(result, "status", 0) or 0)
    category = _attempt_category(result) if result is not None else (
        "gateway_error")

    if outcome is not None and outcome.status == "abandoned":
        # Retry abandoned (re-admission failed): typed gateway error,
        # never the stale attempt's body. The reason carries
        # "CODE: message [retry_decision=...]"; the wire status follows
        # the legacy send_retry_failure mapping (429 only for
        # cooldown/budget exhaustion on the 429 path, else 503).
        reason_text = outcome.reason or ""
        code = reason_text.split(":", 1)[0].strip()
        message = reason_text.split(":", 1)[1].strip() if ":" in (
            reason_text) else reason_text
        # The coordinator reason carries an internal
        # "[retry_decision=...]" marker; it is parsed below and must
        # never reach the client-facing message.
        marker = "[retry_decision="
        if marker in message:
            message = message.split(marker, 1)[0].strip()
        wire_status = 429 if code in (
            "GATEWAY_RETRY_BLOCKED_BY_COOLDOWN",
            "GATEWAY_RETRY_BUDGET_EXHAUSTED",
        ) else 503
        # Legacy parity: a synthesized 429 names the rate-limit scope
        # taxonomy ("unknown" when the upstream sent nothing usable),
        # exactly like the deleted loop's send_retry_failure payload.
        # The scope comes from the refused attempt's own response, so
        # cooldown/budget refusals stay attributable after the retry
        # state that produced them is gone.
        try:
            from gateway.routing import safe_rate_limit_metadata
            scope_metadata = safe_rate_limit_metadata(
                dict(getattr(result, "headers", None) or {}),
                bytes(getattr(result, "body", None) or b""))
        except Exception:
            scope_metadata = {}
        log_entry.rate_limit_scope = str(
            scope_metadata.get("rate_limit_scope", "unknown"))
        log_entry.rate_limit_scope_source = str(
            scope_metadata.get("rate_limit_scope_source", "unknown"))
        # Legacy parity: the synthesized body carries the refused
        # attempt's own allowlisted provider error identity, exactly
        # like the deleted loop's send_retry_failure payload.
        provider_error_code = str(
            scope_metadata.get("provider_error_code", ""))
        provider_error_type = str(
            scope_metadata.get("provider_error_type", ""))
        upstream_request_id = str(
            scope_metadata.get("upstream_request_id", ""))
        # The coordinator reason carries "[retry_decision=...]"; the
        # per-attempt record and the logical log mirror the deleted
        # loop's own retry_decision fields.
        retry_decision = ""
        if marker in reason_text:
            retry_decision = reason_text.split(marker, 1)[1].split(
                "]", 1)[0].strip()
        # Legacy parity: the synthesized 429 carries the upstream
        # Retry-After under its canonical name. The adapter
        # lowercases upstream header names, so re-canonicalize here
        # (and drop the lowercase alias to avoid a doubled header).
        try:
            retry_after_raw = state.get("retry_after")
            retry_after_seconds = max(
                1, int(float(retry_after_raw or 0) + 0.999))
        except (TypeError, ValueError):
            retry_after_seconds = 1
        state["headers"] = {
            key: value for key, value in dict(
                state.get("headers") or {}).items()
            if key.lower() != "retry-after"
        }
        state["headers"]["Retry-After"] = str(retry_after_seconds)
        error_body = json.dumps({
            "error": message,
            "error_code": code,
            "gateway_error_code": code,
            "upstream_status": status,
            "downstream_status": wire_status,
            "upstream_failure_category": (
                "rate_limited" if wire_status == 429
                else "gateway_capacity"),
            "rate_limit_scope": log_entry.rate_limit_scope,
            "rate_limit_scope_source": (
                log_entry.rate_limit_scope_source),
            "provider_error_code": provider_error_code,
            "provider_error_type": provider_error_type,
            "upstream_request_id": upstream_request_id,
            "retry_after_seconds": retry_after_seconds,
            "model": route_model,
            "physical_attempt_count": (
                int(outcome.attempts) if outcome is not None else 0),
        }).encode("utf-8")
        _relay_buffered(wire_status, error_body)
        try:
            attempts = getattr(log_entry, "physical_attempts", None) or []
            if attempts and retry_decision:
                last = attempts[-1]
                if not last.get("retry_decision"):
                    last["retry_decision"] = retry_decision
                if not last.get("upstream_request_id"):
                    last["upstream_request_id"] = upstream_request_id
        except Exception:
            pass
        log_entry.retry_decision = retry_decision
        log_entry.http_status = wire_status
        log_entry.downstream_status = wire_status
        log_entry.logical_status = wire_status
        log_entry.upstream_status = status
        log_entry.error = message
        log_entry.gateway_error_code = code
        log_entry.failure_category = (
            "rate_limited" if wire_status == 429 else "gateway_capacity")
        log_entry.physical_attempt_count = (
            int(outcome.attempts) if outcome is not None else 0)
        log_entry.final_gateway_outcome = code.lower()
        _record_request_views()
        return True
    try:
        terminal_reason = str(
            getattr(outcome, "reason", "") or "")
    except Exception:
        terminal_reason = ""
    if (outcome is not None
            and getattr(outcome, "status", "") == "failed"
            and (terminal_reason.startswith("GATEWAY_PROVIDER_STUB:")
                 or terminal_reason.startswith(
                     "GATEWAY_RUNAWAY_NO_PROGRESS:"))
            and downstream_may_emit_status(state)):
        # P0-01: the coordinator contained a non-progressing
        # completion (stub budget exhausted or runaway fuse
        # tripped). Nothing was committed downstream on the
        # precommit path, so synthesize the legacy 503 loudly
        # instead of the generic 502 below.
        stub_code = terminal_reason.split(":", 1)[0].strip()
        stub_message = terminal_reason.split(":", 1)[1].strip() if (
            ":" in terminal_reason) else terminal_reason
        wire_status = 503
        if stub_code == "GATEWAY_RUNAWAY_NO_PROGRESS":
            wasted_tokens = 0
            try:
                wasted_tokens = int(
                    getattr(log_entry, "fuse_wasted_tokens", 0) or 0)
            except Exception:
                wasted_tokens = 0
            error_body = json.dumps({
                "error": stub_message,
                "error_code": stub_code,
                "gateway_error_code": stub_code,
                "model": route_model,
                "upstream_status": status,
                "downstream_status": wire_status,
                "wasted_input_tokens": wasted_tokens,
            }).encode("utf-8")
        else:
            stub_reason_value = ""
            try:
                stub_reason_value = str(
                    getattr(log_entry, "stub_reason", "") or "")
            except Exception:
                stub_reason_value = ""
            error_body = json.dumps({
                "error": stub_message,
                "error_code": stub_code,
                "gateway_error_code": stub_code,
                "model": route_model,
                "upstream_status": status,
                "downstream_status": wire_status,
                "stub_reason": stub_reason_value,
            }).encode("utf-8")
        _relay_buffered(wire_status, error_body)
        log_entry.http_status = wire_status
        log_entry.downstream_status = wire_status
        log_entry.logical_status = wire_status
        log_entry.gateway_error_code = stub_code
        if not log_entry.error:
            log_entry.error = stub_message
        _record_request_views()
        return True
    if terminal_reason.startswith("GATEWAY_PRECOMMIT_FAILED:"):
        message = "gateway precommit inspection could not establish a safe response; upstream completion is unknown and the request was not replayed"
        code = "GATEWAY_PRECOMMIT_FAILED"
        _relay_buffered(504, json.dumps({
            "error": message, "error_code": code,
            "gateway_error_code": code, "model": route_model,
            "upstream_status": status, "downstream_status": 504,
        }).encode("utf-8"))
        log_entry.http_status = log_entry.downstream_status = 504
        log_entry.logical_status = 504
        log_entry.gateway_error_code = code
        log_entry.error = message
        log_entry.failure_category = "gateway_precommit"
        log_entry.upstream_status = status
        log_entry.upstream_outcome = "unknown"
        log_entry.downstream_outcome = "rejected_precommit"
        log_entry.final_gateway_outcome = "precommit_failed"
        log_entry.physical_attempt_count = int(getattr(outcome, "attempts", 0) or 0)
        log_entry.retry_decision = "precommit_unknown_no_replay"
        _record_request_views()
        return True
    log_entry.http_status = 0
    log_entry.upstream_status = status
    log_entry.upstream_bytes = state["upstream_bytes"]
    log_entry.error = (
        result.error.message if result is not None
        and result.error is not None else "")
    log_entry.failure_category = category
    log_entry.physical_attempt_count = (
        int(outcome.attempts) if outcome is not None else 0)

    # P1-03: upstream success and downstream delivery are separate
    # facts. A 200 the client never received is not end-to-end
    # success. This holds both when the coordinator saw the delivery
    # callback raise (outcome "failed" on an upstream-OK result) and
    # when the wire itself recorded a failed write or disconnect under
    # a coordinator "completed" (partial relay swallows BrokenPipe
    # internally instead of raising). Provider truth is untouched:
    # usage/spend were already persisted and provider-health observed
    # exactly once upstream, so nothing here re-reports the provider.
    upstream_ok_result = (
        result is not None and result.error is None
        and 200 <= int(result.status or 0) < 300
        and not getattr(result, "terminal_incomplete", False))
    delivery_failed = (
        outcome is not None and upstream_ok_result and (
            outcome.status == "failed" or (
                outcome.status == "completed" and (
                    state["write_failed"]
                    or state["downstream_disconnected"]))))
    if delivery_failed:
        log_entry.upstream_outcome = "success"
        log_entry.error = (
            outcome.reason or "downstream delivery failed")
        log_entry.failure_category = "delivery"
        if state["downstream_disconnected"] or H._client_is_disconnected():
            # The client is gone: the disconnect branch below owns the
            # wire (499/close contract); keep the delivery markers so
            # the log still shows upstream success versus downstream
            # loss.
            log_entry.downstream_outcome = "disconnected"
        elif not downstream_may_emit_status(state):
            # Committed output owns the wire: no second status, close.
            log_entry.downstream_outcome = "delivery_failed"
            log_entry.final_gateway_outcome = "delivery_failed"
            H.close_connection = True
            _record_request_views()
            return True
        else:
            # Nothing committed: fall through so the generic relay
            # below gets one delivery chance; the final outcome is
            # left for the relay truth, not preset here.
            log_entry.downstream_outcome = "delivery_failed"

    def _append_sse_truncation_marker() -> bool:
        """Append the legacy interruption marker to truncated SSE.

        Shared by the uncertain-outcome branch and the committed-close
        path: when the wire already carries a truncated SSE body, the
        stream must never present as a clean completion. SSE-ness
        follows the upstream response (legacy parity), not the
        request's stream flag. Returns True when the marker went out.
        """
        truncated = (
            result is not None
            and (getattr(result, "terminal_incomplete", False)
                 or getattr(result, "error", None) is not None)
            and not any(
                getattr(event, "error", None) is not None
                for event in (
                    getattr(result, "events", None) or ())))
        if not ((wants_stream
                 or (result is not None
                     and response_is_sse(result)))
                and truncated):
            return False
        try:
            H.wfile.write(UPSTREAM_STREAM_INTERRUPTED_EVENT)
            H.wfile.flush()
            state["bytes_relayed"] += len(
                UPSTREAM_STREAM_INTERRUPTED_EVENT)
            state["bytes_committed"] += len(
                UPSTREAM_STREAM_INTERRUPTED_EVENT)
            return True
        except (BrokenPipeError, ConnectionResetError,
                ConnectionAbortedError):
            state["write_failed"] = True
            state["downstream_disconnected"] = True
            return False

    if outcome is not None and outcome.status == "uncertain":
        # The dispatch may have executed but its outcome was never
        # observed: never replay, answer 504 with the legacy
        # UPSTREAM_OUTCOME_UNCERTAIN contract (mirrors the deleted
        # loop's _lifecycle_finalize_uncertain log fields + body).
        committed = not downstream_may_emit_status(state)
        wire_status = (
            int(state.get("headers_status", 0) or 0)
            if committed else 504)
        error_body = json.dumps({
            "error": (
                "the upstream connection failed after the request was "
                "sent; whether the provider executed it is unknown, so "
                "the gateway will not replay it automatically"
            ),
            "error_code": "UPSTREAM_OUTCOME_UNCERTAIN",
            "model": route_model,
            "upstream_status": status,
            "downstream_status": wire_status,
        }).encode("utf-8")
        if committed:
            # The wire already carries its committed status. Finish it as
            # an incomplete stream; a synthetic second 504 is impossible.
            _append_sse_truncation_marker()
            H.close_connection = True
        else:
            _relay_buffered(wire_status, error_body)
        log_entry.http_status = wire_status
        log_entry.downstream_status = wire_status
        log_entry.logical_status = wire_status
        log_entry.upstream_status = status
        log_entry.gateway_error_code = "UPSTREAM_OUTCOME_UNCERTAIN"
        log_entry.error = (
            result.error.message if result is not None
            and result.error is not None else "upstream outcome uncertain")
        log_entry.retry_decision = "uncertain_outcome"
        log_entry.failure_category = "transport"
        log_entry.upstream_outcome = "unknown"
        log_entry.final_gateway_outcome = "uncertain_outcome"
        log_entry.downstream_bytes = state["bytes_relayed"]
        if committed:
            log_entry.downstream_outcome = "incomplete"
            if state.get("request_deadline_exceeded"):
                log_entry.cancellation_cause = "request_deadline"
        if state["downstream_disconnected"]:
            # The attempt went uncertain because the relay observed
            # the client go away mid-stream (not because the upstream
            # stalled on a connected client): record the observed
            # cause instead of leaving it blank.
            log_entry.cancellation_cause = "client_disconnected"
            log_entry.downstream_outcome = "disconnected"
        _record_request_views()
        return True

    if (outcome is not None and outcome.status == "completed"
            and not delivery_failed):
        # 2xx bodies were already relayed by _deliver/_on_chunk.
        # The gate above diverted every completed outcome whose wire
        # recorded a failed write or disconnect, so reaching here
        # means the bytes actually landed.
        log_entry.http_status = status
        log_entry.downstream_status = status
        log_entry.logical_status = status
        log_entry.downstream_bytes = state["bytes_relayed"]
        log_entry.final_gateway_outcome = "success"
        if not log_entry.cancellation_cause and H._client_is_disconnected():
            # The downstream RST after a full relay: writes succeeded
            # into a dying socket, so no write failed, but the client
            # is gone. Record it exactly like the legacy relay did.
            state["downstream_disconnected"] = True
            log_entry.cancellation_cause = "client_disconnected"
            log_entry.downstream_outcome = "disconnected"
            log_entry.final_gateway_outcome = "client_disconnected"
        # Report the final physical attempt's monotonic service duration
        # and reported output-token count. Admission queue time is
        # excluded because the attempt clock starts at dispatch.
        H._ctl().report_success(
            model=route_model,
            latency_seconds=(log_entry.upstream_service_ms / 1000.0),
            output_tokens=(
                int(log_entry.actual_output_tokens)
                if int(log_entry.actual_output_tokens or 0) > 0 else None
            ),
        )
        if state.get("streamed_raw"):
            # Incrementally relayed SSE has no length framing: delimit
            # the completed response by closing, exactly like the
            # truncated-stream path below.
            H.close_connection = True
        _record_request_views()
        return True

    if H._client_is_disconnected():
        # Client gone (cancelled): never write a second response.
        # The socket is unusable either way; close it.
        state["downstream_disconnected"] = True
        H.close_connection = True
        log_entry.http_status = status or 499
        log_entry.downstream_status = 0
        log_entry.logical_status = status or 499
        log_entry.final_gateway_outcome = "client_disconnected"
        log_entry.cancellation_cause = "client_disconnected"
        log_entry.downstream_outcome = "disconnected"
        log_entry.downstream_bytes = state["bytes_relayed"]
        _record_request_views()
        return True

    if not downstream_may_emit_status(state):
        # A truncated 2xx already committed: close without a second
        # status, exactly like the legacy stream-error path. When the
        # downstream is SSE and the stream never saw its terminal
        # event, the shared helper appends the legacy interruption
        # marker first.
        _append_sse_truncation_marker()
        log_entry.http_status = status
        log_entry.downstream_status = 0
        log_entry.logical_status = status
        log_entry.downstream_bytes = state["bytes_relayed"]
        if state["downstream_disconnected"]:
            # The relay observed the client go away (write failure or
            # disconnect probe), even though _client_is_disconnected()
            # reads clean at settle: record it like every other
            # disconnect branch instead of leaving the cause blank.
            log_entry.cancellation_cause = "client_disconnected"
            log_entry.downstream_outcome = "disconnected"
            log_entry.final_gateway_outcome = "client_disconnected"
        else:
            log_entry.final_gateway_outcome = "upstream_incomplete"
            if (result is not None and getattr(
                    getattr(getattr(result, "error", None), "kind", None),
                    "value", "") == "incomplete_response"):
                log_entry.gateway_error_code = "UPSTREAM_RESPONSE_INCOMPLETE"
                log_entry.failure_category = "incomplete_response"
                log_entry.upstream_outcome = "incomplete"
        H.close_connection = True
        _record_request_views()
        return True

    if result is not None and result.error is not None and (
            getattr(getattr(getattr(result, "error", None),
                            "kind", None), "value", "")
            == "route_disabled"):
        # Operator-disabled route refused at the dispatch boundary:
        # nothing was sent upstream and nothing committed downstream.
        # Typed 503, mirroring the pre-dispatch budget-denial refusal.
        message = (
            getattr(result.error, "message", "")
            or "Route is disabled by operator policy.")
        log_entry.http_status = 503
        log_entry.downstream_status = 503
        log_entry.logical_status = 503
        log_entry.upstream_status = 0
        log_entry.gateway_error_code = "GATEWAY_ROUTE_DISABLED"
        log_entry.error = message
        log_entry.failure_category = category
        log_entry.upstream_outcome = "not_dispatched"
        log_entry.final_gateway_outcome = "route_disabled"
        H._send_client_error(
            503, "GATEWAY_ROUTE_DISABLED", message)
        started = True
        _record_request_views()
        return True

    # A known-incomplete 2xx (truncated body) is a gateway 502, never
    # a relay of the fragment as success: the body bytes on the result
    # are a prefix the upstream never finished.
    if result is not None and result.error is not None and (
            status <= 0 or 300 <= status < 400
            or (200 <= status < 300 and getattr(
                result, "terminal_incomplete", False))):
        if 300 <= status < 400:
            error_body = json.dumps({
                "error": {
                    "type": "upstream_error",
                    "code": "upstream_redirect_rejected",
                    "message": "Upstream redirect rejected by gateway.",
                },
                "error_code": "upstream_redirect_rejected",
                "gateway_error_code": "upstream_redirect_rejected",
                "upstream_status": status,
                "downstream_status": 502,
                "upstream_failure_category": (
                    "upstream_redirect_rejected"),
            }).encode("utf-8")
            wire_status = 502
            log_entry.gateway_error_code = "upstream_redirect_rejected"
            log_entry.upstream_failure_category = (
                "upstream_redirect_rejected")
            log_entry.final_gateway_outcome = (
                "upstream_redirect_rejected")
        else:
            incomplete_response = (
                getattr(getattr(getattr(result, "error", None),
                                "kind", None), "value", "")
                == "incomplete_response")
            error_code = ("UPSTREAM_RESPONSE_INCOMPLETE"
                          if incomplete_response
                          else "UPSTREAM_TRANSPORT_ERROR")
            message = ("The upstream response was incomplete."
                       if incomplete_response
                       else "Gateway could not obtain an upstream response.")
            error_body = json.dumps({
                "error": {
                    "type": "upstream_error",
                    "code": error_code.lower(),
                    "message": message,
                },
                "error_code": error_code,
                "upstream_status": status,
                "downstream_status": 502,
                "upstream_failure_category": category,
            }).encode("utf-8")
            wire_status = 502
            log_entry.gateway_error_code = error_code
            log_entry.failure_category = category
            log_entry.upstream_outcome = (
                "incomplete" if incomplete_response else "unknown")
            log_entry.final_gateway_outcome = (
                "upstream_response_incomplete" if incomplete_response
                else "upstream_transport_error")
        _relay_buffered(wire_status, error_body)
        wire = wire_status
    elif result is not None and result.body:
        wire = status if status > 0 else 502
        relay_body = bytes(result.body or b"")
        if status == 429:
            relay_body = relay_body[:_ERROR_BODY_RELAY_CAP]
        _relay_buffered(wire, relay_body)
    else:
        wire = status if status > 0 else 502
        _relay_buffered(wire, b"")
    status = wire
    log_entry.http_status = status
    log_entry.downstream_status = status
    log_entry.logical_status = status
    log_entry.downstream_bytes = state["bytes_relayed"]
    if log_entry.final_gateway_outcome in ("", None):
        log_entry.final_gateway_outcome = (
            "upstream_error" if status >= 500
            else "client_error" if status >= 400 else "success")
    _record_request_views()
    return True
