"""Stage B shadow mirror: Go votes, Python executes.

After each Python admission decision, the coordinator emits a JSON mirror
record (RequestIdentity field names per ops/GO_CONCURRENCY_AUTHORITY.md
section 8, plus the Python verdict) to the concurrency sidecar over the
Unix socket and requests a PreviewAcquire vote. The compare log records
{sequence, python_verdict, go_verdict, match} per decision.

HARD RULES (Stage B):
  * The mirror NEVER alters the Python decision. Every socket interaction
    is wrapped so transport failures, timeouts, and version mismatches
    degrade to ``unmatched-unverified`` (go_verdict None, verified False)
    and never raise to the caller.
  * A preview ``admitted`` is advisory only — it is NOT an execution
    permit. Execution stays in Python until an explicitly authorized
    later stage.
  * Shadow-state sync (track_admitted / track_released / track_drain /
    track_generation) advances the SIDECAR's model so subsequent previews
    vote against matching state. These are best-effort and fail-open too.

Configuration (all optional, LOCUS_ prefix per repo convention):
  LOCUS_CONCURRENCY_SHADOW_SOCKET  Unix socket path. Unset/empty = disabled.
  LOCUS_CONCURRENCY_SHADOW_TIMEOUT_S  Whole-observation timeout seconds
                                      (default 0.25, maximum 2.0).
  LOCUS_CONCURRENCY_SHADOW_MAXLOG  Bounded compare-log entries (default 1024).
"""

from __future__ import annotations

import json
import math
import os
import socket
import struct
import threading
import time
import uuid
from collections import deque
from typing import Any, Deque, Dict, List, Optional

# The wire contract has ONE owner on this side of the socket:
# gateway/runtime/go_protocol.py. The manifest
# (concurrency/protocol_manifest.json) records what the Go sidecar
# speaks, and the conformance check asserts both against it.
from gateway.runtime.go_protocol import (
    ERR_STALE_GENERATION,
    MAX_FRAME_BYTES,
    OP_ACQUIRE,
    OP_CANCEL as OP_CANCEL_PENDING,
    OP_GET_CAPACITY,
    OP_GET_HEALTH,
    OP_PREVIEW,
    OP_RELEASE,
    OP_RESOLVE,
    OP_SET_DRAIN,
    OP_UPDATE_GENERATION,
    PROTOCOL_VERSION,
)

SHADOW_SOCKET_ENV = "LOCUS_CONCURRENCY_SHADOW_SOCKET"
SHADOW_TIMEOUT_ENV = "LOCUS_CONCURRENCY_SHADOW_TIMEOUT_S"
SHADOW_MAXLOG_ENV = "LOCUS_CONCURRENCY_SHADOW_MAXLOG"

DEFAULT_TIMEOUT_S = 0.25
MAX_OBSERVATION_TIMEOUT_S = 2.0
DEFAULT_MAXLOG = 1024

#: How one mirrored decision compares. The state says whether a
#: comparison happened at all; ``go_reason`` says why the authority
#: answered the way it did. A decision that could not be compared is
#: never counted as a match: an incomparable decision is reported, not
#: absorbed.
COMPARISON_COMPARED = "compared"
COMPARISON_POLICY_SKEW = "policy_skew"
COMPARISON_POLICY_REVISION_UNKNOWN = "policy_revision_unknown"
COMPARISON_NO_GO_VOTE = "no_go_vote"
COMPARISON_STATE_INCOMPARABLE = "state_incomparable"


def _mirror_environment_key() -> tuple[str, str, str]:
    return (
        os.environ.get(SHADOW_SOCKET_ENV, ""),
        os.environ.get(SHADOW_TIMEOUT_ENV, ""),
        os.environ.get(SHADOW_MAXLOG_ENV, ""),
    )

#: The reason the authority returns when a request's policy_generation is
#: not the revision it has published. The authority fences on the
#: PUBLISHED REVISION: never on the epoch, never on the runtime
#: generation.
STALE_GENERATION_REASON = ERR_STALE_GENERATION

#: RequestIdentity field names per the authority doc, section 8.
IDENTITY_FIELDS = (
    "logical_request_id",
    "attempt_id",
    "attempt_kind",
    "client_id",
    "provider_id",
    "account_id",
    "environment",
    "model_id",
    "target_id",
    "workload_class",
    "priority",
    "deadline_unix_nano",
    "runtime_generation",
    "policy_generation",
    "idempotency_key",
    "credential_id",
    "worker_id",
)


def build_mirror_record(identity: Dict[str, Any], python_verdict: str,
                        python_reason: str, sequence: int,
                        believed_epoch: int,
                        policy_revision: Optional[int] = None
                        ) -> Dict[str, Any]:
    """Build the per-decision JSON mirror record.

    Carries the named RequestIdentity fields plus the Python verdict, a
    sequence number, the authority epoch Python believes is current and
    the policy revision the authority has published (so generation skew
    is detectable). Never raises on bad input — missing identity fields
    become safe defaults.

    ``policy_revision`` is the revision the mirror SENDS: the authority
    fences a request whose policy_generation is not its published
    revision, so the mirror owns that field. ``None`` keeps the
    caller's own value (the record builder's own contract).
    """
    ident = identity or {}
    if policy_revision is None:
        stamped = ident.get("policy_generation", 1)
    else:
        stamped = policy_revision
    record: Dict[str, Any] = {
        "logical_request_id": str(ident.get("logical_request_id", "")),
        "attempt_id": str(ident.get("attempt_id", "")),
        "attempt_kind": str(ident.get("attempt_kind", "initial")),
        "client_id": str(ident.get("client_id", "")),
        "provider_id": str(ident.get("provider_id", "")),
        "account_id": str(ident.get("account_id", "")),
        "environment": str(ident.get("environment", "")),
        "model_id": str(ident.get("model_id", "")),
        "target_id": str(ident.get("target_id", "")),
        "workload_class": str(ident.get("workload_class", "foreground")),
        "priority": int(ident.get("priority", 1) or 0),
        "deadline_unix_nano": int(ident.get("deadline_unix_nano", 0) or 0),
        "runtime_generation": int(ident.get("runtime_generation", 1) or 0),
        "policy_generation": int(stamped or 0),
        "idempotency_key": str(ident.get("idempotency_key", "")),
        "credential_id": str(ident.get("credential_id", "")),
        "worker_id": str(ident.get("worker_id", "")),
        "python_verdict": str(python_verdict or ""),
        "python_reason": str(python_reason or "")[:256],
        "sequence": int(sequence or 0),
        "believed_epoch": int(believed_epoch or 0),
        "believed_policy_revision": int(stamped or 0),
    }
    return record


def classify_python_ticket(ticket: Any,
                           result_diagnostic: Optional[Dict[str, Any]] = None
                           ) -> "tuple[str, str]":
    """Classify a request_admission ticket into (verdict, reason).

    admitted: ticket set immediately, never queued.
    queued:   ticket queued (whether or not it later gets promoted).
    rejected: no ticket (None); reason from the result diagnostic.
    """
    if ticket is None:
        reason = ""
        try:
            reason = str((result_diagnostic or {}).get(
                "rejection_reason", "admission_rejected"))
        except Exception:
            reason = "admission_rejected"
        return "rejected", reason[:256]
    try:
        if bool(getattr(ticket, "_was_queued", False)):
            return "queued", "queued"
    except Exception:
        pass
    return "admitted", "admitted"


class MirrorOutcome:
    """One compared decision. verified=False means unmatched-unverified."""

    __slots__ = ("sequence", "python_verdict", "python_reason",
                 "go_verdict", "go_reason", "match", "verified",
                 "believed_epoch", "authority_epoch", "go_queue_position",
                 "comparison_state", "sent_policy_generation",
                 "policy_revision", "python_decision_context",
                 "preview_response_valid", "preview_error")

    def __init__(self, sequence: int, python_verdict: str,
                 python_reason: str = "", go_verdict: Optional[str] = None,
                 go_reason: str = "", match: bool = False,
                 verified: bool = False, believed_epoch: int = 0,
                 authority_epoch: int = 0, go_queue_position: int = -1,
                 comparison_state: str = COMPARISON_NO_GO_VOTE,
                 sent_policy_generation: int = 0,
                 policy_revision: int = 0,
                 python_decision_context: Optional[Dict[str, Any]] = None,
                 preview_response_valid: bool = False,
                 preview_error: str = "",
                 ) -> None:
        self.sequence = sequence
        self.python_verdict = python_verdict
        self.python_reason = python_reason
        self.go_verdict = go_verdict
        self.go_reason = go_reason
        self.match = match
        self.verified = verified
        self.believed_epoch = believed_epoch
        self.authority_epoch = authority_epoch
        self.go_queue_position = go_queue_position
        self.comparison_state = comparison_state
        self.sent_policy_generation = sent_policy_generation
        self.policy_revision = policy_revision
        self.python_decision_context = dict(python_decision_context or {})
        self.preview_response_valid = bool(preview_response_valid)
        self.preview_error = str(preview_error or "")[:96]

    def as_dict(self) -> Dict[str, Any]:
        return {
            "sequence": self.sequence,
            "python_verdict": self.python_verdict,
            "python_reason": self.python_reason,
            "go_verdict": self.go_verdict,
            "go_reason": self.go_reason,
            "match": self.match,
            "verified": self.verified,
            "believed_epoch": self.believed_epoch,
            "authority_epoch": self.authority_epoch,
            "go_queue_position": self.go_queue_position,
            "comparison_state": self.comparison_state,
            "sent_policy_generation": self.sent_policy_generation,
            "policy_revision": self.policy_revision,
            "python_decision_context": dict(self.python_decision_context),
            "preview_response_valid": self.preview_response_valid,
            "preview_error": self.preview_error,
        }


class ConcurrencyMirror:
    """Fail-open shadow client for the concurrency sidecar.

    All public methods never raise: on any failure they return an
    unverified outcome (or a falsy sync result) and record nothing that
    could perturb the Python decision path.
    """

    def __init__(self, socket_path: Optional[str] = None,
                 timeout_s: float = DEFAULT_TIMEOUT_S,
                 max_log: int = DEFAULT_MAXLOG) -> None:
        self._environment_configured = socket_path is None
        self._environment_key = (_mirror_environment_key()
                                 if self._environment_configured else None)
        if socket_path is None:
            socket_path = os.environ.get(SHADOW_SOCKET_ENV, "")
        self._socket_path = socket_path or ""
        try:
            configured_timeout = float(os.environ.get(
                SHADOW_TIMEOUT_ENV, timeout_s))
            if not math.isfinite(configured_timeout) or configured_timeout <= 0:
                raise ValueError("shadow timeout must be finite and positive")
            self._timeout_s = min(
                MAX_OBSERVATION_TIMEOUT_S, max(0.01, configured_timeout))
        except (TypeError, ValueError):
            self._timeout_s = DEFAULT_TIMEOUT_S
        try:
            self._max_log = max(1, int(os.environ.get(
                SHADOW_MAXLOG_ENV, max_log)))
        except (TypeError, ValueError):
            self._max_log = DEFAULT_MAXLOG
        self._lock = threading.Lock()
        self._instance_id = uuid.uuid4().hex
        self._process_id = os.getpid()
        self._started_monotonic = time.monotonic()
        self._seq = 0
        self._probe_seq = 0
        self._believed_epoch = 1
        #: The policy revision the authority has published. Zero means
        #: UNKNOWN: the mirror never derives it from the epoch, and
        #: never claims a revision the authority did not report.
        self._policy_revision = 0
        #: The gateway's runtime publication generation (opaque).
        self._runtime_generation = 0
        self._log: Deque[Dict[str, Any]] = deque(maxlen=self._max_log)
        self._comparison_counts = {
            "observed": 0, "matched": 0, "mismatched": 0,
            "unverified": 0, "policy_skew": 0,
            "state_incomparable": 0, "policy_revision_unknown": 0,
            "preview_responses": 0, "transport_failures": 0,
            "protocol_failures": 0, "comparable": 0,
            "observations_dropped": 0,
            "diagnostic_records_evicted": 0,
        }

    @property
    def enabled(self) -> bool:
        return bool(self._socket_path)

    @property
    def believed_epoch(self) -> int:
        with self._lock:
            return self._believed_epoch

    @property
    def believed_policy_revision(self) -> int:
        """The revision the authority has published, as last reported.

        Zero means UNKNOWN. The revision and the epoch are different
        counters on different events: a policy publication advances the
        revision, an authority replacement advances the epoch.
        """
        with self._lock:
            return self._policy_revision

    @property
    def believed_runtime_generation(self) -> int:
        """The runtime publication generation the gateway reported.

        The runtime generation belongs to the RUNTIME lifecycle. It is
        opaque to the authority: it is carried for correlation only and
        never gates admission.
        """
        with self._lock:
            return self._runtime_generation

    def note_runtime_generation(self, generation: int) -> int:
        """Record the runtime publication generation. Never raises.

        The gateway publishes and replaces its runtime; the generation
        moves with that lifecycle. It is NOT the authority epoch and
        NOT the policy revision, and the mirror never substitutes one
        for another.
        """
        try:
            gen = int(generation or 0)
        except (TypeError, ValueError):
            return self.believed_runtime_generation
        with self._lock:
            self._runtime_generation = max(0, gen)
        return self.believed_runtime_generation

    def _next_sequence(self) -> int:
        with self._lock:
            self._seq += 1
            return self._seq

    def _next_probe(self) -> int:
        with self._lock:
            self._probe_seq += 1
            return self._probe_seq

    # ---- the published policy revision ----

    def sync_policy_revision(self,
                            deadline_monotonic: Optional[float] = None) -> int:
        """Learn the revision the authority has published.

        The revision is the authority's own counter, so the mirror asks
        the authority instead of deriving it from the epoch: a policy
        publication advances the revision, an authority replacement
        advances the epoch, and neither implies the other.

        Returns the revision now believed, or 0 when it is unknown.
        Never raises.
        """
        if not self.enabled:
            return self.believed_policy_revision
        try:
            ok, body, _ = self._rpc(OP_GET_CAPACITY, {},
                                     "shadow-policy-%d" % self._next_probe(),
                                     deadline_monotonic=deadline_monotonic)
            if ok and isinstance(body, dict):
                try:
                    revision = int(body.get("policy_revision", 0) or 0)
                except (TypeError, ValueError):
                    revision = 0
                if revision > 0:
                    with self._lock:
                        self._policy_revision = revision
        except Exception:
            pass
        return self.believed_policy_revision

    def _resolve_policy_revision(
            self, pinned: Optional[int],
            deadline_monotonic: Optional[float] = None) -> int:
        """The revision the mirror sends on the wire.

        The mirror owns this field: the authority fences a request whose
        policy_generation is not the revision it has published, so what
        goes on the wire is the PUBLISHED revision the mirror learned —
        never the authority epoch and never the runtime generation.

        A caller that PINS a revision sends exactly that revision: a pin
        is a deliberate probe (a stale pin must reach the authority's
        fence) and the mirror never heals it.
        """
        if pinned is not None:
            try:
                return int(pinned)
            except (TypeError, ValueError):
                return 0
        revision = self.believed_policy_revision
        if not revision:
            revision = self.sync_policy_revision(deadline_monotonic)
        return revision

    def _rpc(self, op: str, body: Dict[str, Any],
             corr_id: str, *,
             deadline_monotonic: Optional[float] = None
             ) -> "tuple[bool, Optional[Dict[str, Any]], str]":
        """One request/response round trip. Returns (ok, body, error_code).

        ok=False covers transport failure, timeout, version mismatch, and
        Go-side rejection uniformly: the caller degrades to unverified.
        Never raises.
        """
        if not self._socket_path:
            return False, None, "mirror_disabled"
        if deadline_monotonic is None:
            deadline_monotonic = time.monotonic() + self._timeout_s

        def set_remaining_timeout(sock: socket.socket) -> bool:
            remaining_s = deadline_monotonic - time.monotonic()
            if remaining_s <= 0:
                return False
            sock.settimeout(min(self._timeout_s, remaining_s))
            return True

        try:
            envelope = {"v": PROTOCOL_VERSION, "op": op, "id": corr_id,
                        "body": body}
            payload = json.dumps(envelope).encode("utf-8")
            if len(payload) > MAX_FRAME_BYTES:
                return False, None, "frame_oversize"
            frame = struct.pack(">I", len(payload)) + payload
            sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            try:
                if not set_remaining_timeout(sock):
                    return False, None, "timeout"
                sock.connect(self._socket_path)
                if not set_remaining_timeout(sock):
                    return False, None, "timeout"
                sock.sendall(frame)
                hdr = _recv_exact(
                    sock, 4, deadline_monotonic=deadline_monotonic,
                    timeout_s=self._timeout_s)
                if hdr is None:
                    return False, None, (
                        "timeout" if time.monotonic() >= deadline_monotonic
                        else "short_read")
                (n,) = struct.unpack(">I", hdr)
                if n == 0 or n > MAX_FRAME_BYTES:
                    return False, None, "bad_frame"
                raw = _recv_exact(
                    sock, n, deadline_monotonic=deadline_monotonic,
                    timeout_s=self._timeout_s)
                if raw is None:
                    return False, None, (
                        "timeout" if time.monotonic() >= deadline_monotonic
                        else "short_read")
            finally:
                try:
                    sock.close()
                except Exception:
                    pass
            try:
                resp = json.loads(raw.decode("utf-8"))
            except Exception:
                return False, None, "bad_response"
            if not isinstance(resp, dict) or resp.get("v") != PROTOCOL_VERSION:
                return False, None, "version_mismatch"
            if not resp.get("ok", False):
                err = resp.get("error") or {}
                code = str(err.get("code", "go_rejected") if isinstance(
                    err, dict) else "go_rejected")
                return False, None, code
            resp_body = resp.get("body")
            if not isinstance(resp_body, dict):
                return False, None, "bad_response"
            return True, resp_body, ""
        except socket.timeout:
            return False, None, "timeout"
        except Exception:
            return False, None, "transport_failure"

    def observe(self, identity: Dict[str, Any], python_verdict: str,
                python_reason: str = "", believed_epoch: Optional[int] = None,
                sequence: Optional[int] = None,
                policy_revision: Optional[int] = None,
                state_comparable: bool = True,
                decision_context: Optional[Dict[str, Any]] = None
                ) -> MirrorOutcome:
        """Mirror one Python decision and request the Go preview vote.

        Emits the JSON mirror record, asks for PreviewAcquire, and logs
        {sequence, python_verdict, go_verdict, match} to the bounded
        compare log. Never raises; degradation is unmatched-unverified.

        ``policy_revision`` PINS the revision sent on the wire. Without a
        pin the mirror sends the revision the authority has published.
        A pin is deliberate (a stale pin must reach the authority's
        fence) and the mirror never heals it.
        """
        seq = sequence if sequence is not None else self._next_sequence()
        epoch = self.believed_epoch if believed_epoch is None else int(
            believed_epoch)
        observation_deadline = time.monotonic() + self._timeout_s
        sent_revision = self._resolve_policy_revision(
            policy_revision, observation_deadline)
        record = build_mirror_record(identity, python_verdict,
                                     python_reason, seq, epoch,
                                     sent_revision)
        # The wire body carries ONLY RequestIdentity fields: the sidecar
        # decodes with DisallowUnknownFields and rejects anything else.
        # The full record (verdict, sequence, epoch) is the log artifact.
        wire = {k: record[k] for k in IDENTITY_FIELDS}
        go_verdict: Optional[str] = None
        go_reason = ""
        authority_epoch = 0
        go_queue_position = -1
        verified = False
        match = False
        preview_response_valid = False
        preview_error = ""
        transport_failures = 0
        protocol_failures = 0
        comparison_state = COMPARISON_NO_GO_VOTE
        if self.enabled:
            ok, resp_body, err_code = self._rpc(
                OP_PREVIEW, wire, "shadow-%d" % seq,
                deadline_monotonic=observation_deadline)
            if ok and resp_body is not None:
                go_verdict = str(resp_body.get("decision", ""))
                go_reason = str(resp_body.get("reason", ""))[:256]
                try:
                    authority_epoch = int(resp_body.get("epoch", 0) or 0)
                except (TypeError, ValueError):
                    authority_epoch = 0
                try:
                    authority_revision = int(
                        resp_body.get("policy_revision", 0) or 0)
                except (TypeError, ValueError):
                    authority_revision = 0
                try:
                    go_queue_position = int(resp_body.get(
                        "queue_position", -1))
                except (TypeError, ValueError):
                    go_queue_position = -1
                valid_decision = go_verdict in {
                    "admitted", "queued", "rejected"}
                valid_queue_position = (
                    go_verdict != "queued" or go_queue_position >= 0)
                if (not valid_decision or authority_epoch <= 0
                        or authority_revision <= 0 or not valid_queue_position):
                    preview_error = "invalid_preview_body"
                    go_reason = preview_error
                    go_verdict = None
                    protocol_failures += 1
                    comparison_state = COMPARISON_NO_GO_VOTE
                else:
                    preview_response_valid = True
                if preview_response_valid and authority_epoch > epoch:
                    # The authority reports a newer epoch than the mirror
                    # believed. The authority owns its epoch, so the
                    # mirror adopts it — the belief and the report stay
                    # visible in this observation, and the next one
                    # starts from the truth.
                    with self._lock:
                        if authority_epoch > self._believed_epoch:
                            self._believed_epoch = authority_epoch
                if preview_response_valid:
                    with self._lock:
                        self._policy_revision = authority_revision
                    if authority_epoch < epoch:
                        preview_response_valid = False
                        preview_error = "stale_authority_epoch"
                        protocol_failures += 1
                        comparison_state = COMPARISON_NO_GO_VOTE
                    elif authority_revision != sent_revision:
                        # A successful socket exchange is useful preview
                        # transport evidence, while a different published
                        # policy revision cannot establish decision parity.
                        comparison_state = COMPARISON_POLICY_SKEW
                    elif _is_stale_generation(go_verdict, go_reason):
                        # The authority reports the same revision the caller
                        # sent but rejects it as stale: the wire evidence is
                        # internally inconsistent, so do not compare it.
                        preview_response_valid = False
                        preview_error = "inconsistent_policy_revision"
                        protocol_failures += 1
                        comparison_state = COMPARISON_NO_GO_VOTE
                    else:
                        comparison_state = COMPARISON_COMPARED
                        verified = True
                        match = (go_verdict == python_verdict)
            else:
                go_reason = err_code
                preview_error = str(err_code or "preview_failed")[:96]
                if err_code in {"transport_failure", "timeout", "short_read",
                                "connect_failure"}:
                    transport_failures += 1
                else:
                    protocol_failures += 1
                comparison_state = (
                    COMPARISON_POLICY_REVISION_UNKNOWN
                    if not sent_revision else COMPARISON_NO_GO_VOTE)
        if (not state_comparable and go_verdict is not None
                and comparison_state == COMPARISON_COMPARED):
            comparison_state = COMPARISON_STATE_INCOMPARABLE
            verified = False
            match = False
        outcome = MirrorOutcome(
            sequence=seq, python_verdict=python_verdict,
            python_reason=python_reason, go_verdict=go_verdict,
            go_reason=go_reason, match=match, verified=verified,
            believed_epoch=epoch, authority_epoch=authority_epoch,
            go_queue_position=go_queue_position,
            comparison_state=comparison_state,
            sent_policy_generation=sent_revision,
            policy_revision=self.believed_policy_revision,
            python_decision_context=decision_context,
            preview_response_valid=preview_response_valid,
            preview_error=preview_error)
        try:
            with self._lock:
                if len(self._log) == self._log.maxlen:
                    self._comparison_counts[
                        "diagnostic_records_evicted"] += 1
                self._log.append(outcome.as_dict())
                counts = self._comparison_counts
                counts["observed"] += 1
                counts["preview_responses"] += int(preview_response_valid)
                counts["transport_failures"] += transport_failures
                counts["protocol_failures"] += protocol_failures
                counts["comparable"] += int(
                    outcome.verified and state_comparable
                    and outcome.comparison_state == COMPARISON_COMPARED)
                if not outcome.verified:
                    counts["unverified"] += 1
                elif outcome.match:
                    counts["matched"] += 1
                else:
                    counts["mismatched"] += 1
                if outcome.comparison_state == COMPARISON_POLICY_SKEW:
                    counts["policy_skew"] += 1
                elif (outcome.comparison_state
                      == COMPARISON_STATE_INCOMPARABLE):
                    counts["state_incomparable"] += 1
                elif (outcome.comparison_state
                      == COMPARISON_POLICY_REVISION_UNKNOWN):
                    counts["policy_revision_unknown"] += 1
        except Exception:
            # The observation ran synchronously and did not enter a bounded
            # queue. If the evidence owner itself fails, count that dropped
            # observation where possible and keep admission fail-open.
            try:
                with self._lock:
                    self._comparison_counts["observations_dropped"] += 1
            except Exception:
                pass
        return outcome

    # ---- shadow-state sync (sidecar model follows Python reality) ----

    def track_admitted(self, identity: Dict[str, Any],
                       lease_ttl_ms: int = 60000,
                       policy_revision: Optional[int] = None
                       ) -> Optional[str]:
        """Advance the sidecar for a Python-admitted request.

        Issues a real Acquire so subsequent previews vote against matching
        state. The Acquire carries the PUBLISHED policy revision: the
        authority fences a request whose policy_generation is not the
        revision it has published, and a shadow grant sent under another
        revision would be refused and leave the sidecar's model behind
        Python's. Returns the sidecar reservation id, or queue token when
        the sidecar queues, or None on any failure. Never raises.
        """
        if not self.enabled:
            return None
        seq = self._next_sequence()
        sent_revision = self._resolve_policy_revision(policy_revision)
        record = build_mirror_record(identity, "admitted", "track", seq,
                                     self.believed_epoch, sent_revision)
        wire = {k: record[k] for k in IDENTITY_FIELDS}
        wire["lease_ttl_ms"] = int(lease_ttl_ms or 60000)
        try:
            ok, resp_body, _ = self._rpc(
                OP_ACQUIRE, wire, "shadow-track-%d" % seq)
            if not ok or resp_body is None:
                return None
            return str(resp_body.get("reservation_id")
                       or resp_body.get("queue_token") or "") or None
        except Exception:
            return None

    def track_released(self, reservation_id: str,
                       epoch: Optional[int] = None) -> bool:
        """Release a sidecar reservation. Never raises."""
        if not self.enabled or not reservation_id:
            return False
        try:
            ok, _, _ = self._rpc(OP_RELEASE, {
                "reservation_id": reservation_id,
                "epoch": int(epoch if epoch is not None
                             else self.believed_epoch),
                "outcome": "succeeded",
            }, "shadow-rel-%s" % reservation_id[-8:])
            return bool(ok)
        except Exception:
            return False

    def track_resolve(self, logical_request_id: str
                      ) -> "Optional[tuple[str, int]]":
        """Find the live sidecar reservation for a logical request.

        Read-only; used after the sidecar promotes a queued entry so the
        mirror can release the resulting reservation. Returns
        (reservation_id, epoch) or None. Never raises.
        """
        if not self.enabled or not logical_request_id:
            return None
        try:
            ok, resp_body, _ = self._rpc(OP_RESOLVE, {
                "logical_request_id": logical_request_id,
            }, "shadow-resolve-%d" % self._next_sequence())
            if not ok or resp_body is None:
                return None
            rsv = str(resp_body.get("reservation_id", ""))
            if not rsv:
                return None
            try:
                epoch = int(resp_body.get("epoch", 0) or 0)
            except (TypeError, ValueError):
                epoch = 0
            return rsv, epoch
        except Exception:
            return None

    def track_cancel(self, queue_token: str = "",
                     logical_request_id: str = "") -> bool:
        """Withdraw a sidecar queue entry. Never raises."""
        if not self.enabled or not (queue_token or logical_request_id):
            return False
        try:
            ok, _, _ = self._rpc(OP_CANCEL_PENDING, {
                "queue_token": queue_token,
                "logical_request_id": logical_request_id,
            }, "shadow-cancel-%d" % self._next_sequence())
            return bool(ok)
        except Exception:
            return False

    def track_drain(self, draining: bool) -> bool:
        """Mirror the drain switch to the sidecar. Never raises."""
        if not self.enabled:
            return False
        try:
            ok, _, _ = self._rpc(OP_SET_DRAIN, {"draining": bool(draining)},
                                 "shadow-drain-%d" % self._next_sequence())
            return bool(ok)
        except Exception:
            return False

    def track_generation(self, generation: int) -> bool:
        """Advance the sidecar epoch and adopt it as believed. Never raises.

        Returns False (without adopting) when the sidecar refuses, so the
        mirror never claims an epoch the authority did not grant.

        The op moves the authority epoch AND the published policy
        revision, so the cached revision is dropped: the mirror asks the
        authority for the revision it now has installed instead of
        deriving one from the epoch.
        """
        if not self.enabled:
            return False
        try:
            gen = int(generation)
        except (TypeError, ValueError):
            return False
        try:
            ok, _, _ = self._rpc(OP_UPDATE_GENERATION,
                                 {"generation": gen},
                                 "shadow-gen-%d" % gen)
            if not ok:
                return False
            with self._lock:
                self._believed_epoch = gen
                # The op moved the published policy too: the cached
                # revision must not survive it. The mirror re-learns it
                # from the authority on the next vote.
                self._policy_revision = 0
            return True
        except Exception:
            return False

    # ---- observability ----

    def compare_log(self) -> List[Dict[str, Any]]:
        try:
            with self._lock:
                return list(self._log)
        except Exception:
            return []

    def parity_summary(self) -> Dict[str, int]:
        try:
            with self._lock:
                snapshot = dict(self._comparison_counts)
                snapshot["total"] = snapshot["observed"]
                # Compatibility alias: historical callers used this name
                # for diagnostic-ring eviction, not lost observations.
                snapshot["dropped_records"] = snapshot[
                    "diagnostic_records_evicted"]
                return snapshot
        except Exception:
            return {"total": 0, "observed": 0, "matched": 0,
                    "mismatched": 0,
                    "unverified": 0, "policy_skew": 0,
                    "state_incomparable": 0,
                    "policy_revision_unknown": 0,
                    "preview_responses": 0, "transport_failures": 0,
                    "protocol_failures": 0, "comparable": 0,
                    "observations_dropped": 0,
                    "diagnostic_records_evicted": 0,
                    "dropped_records": 0}

    def counter_snapshot(self) -> Dict[str, Any]:
        """Return cumulative counters bound to this mirror process instance."""
        try:
            return {
                "mirror_instance_id": self._instance_id,
                "process_id": self._process_id,
                "started_monotonic": self._started_monotonic,
                "captured_monotonic": time.monotonic(),
                "counters": self.parity_summary(),
            }
        except Exception:
            return {
                "mirror_instance_id": "", "process_id": 0,
                "started_monotonic": 0.0,
                "captured_monotonic": time.monotonic(), "counters": {},
            }

    def qualification_window(self, baseline: Dict[str, Any]
                             ) -> Dict[str, Any]:
        """Compare two process-bound snapshots without gating on log eviction."""
        final = self.counter_snapshot()
        result: Dict[str, Any] = {
            "valid": False,
            "preview_integration_ready": False,
            "decision_parity_ready": False,
            "reason": "invalid_baseline",
            "baseline_monotonic": 0.0,
            "final_monotonic": final["captured_monotonic"],
            "counters": {},
        }
        if not isinstance(baseline, dict):
            return result
        same_process = (
            baseline.get("mirror_instance_id") == final["mirror_instance_id"]
            and baseline.get("process_id") == final["process_id"]
        )
        if not same_process or not baseline.get("mirror_instance_id"):
            result["reason"] = "mirror_process_changed"
            return result
        baseline_counts = baseline.get("counters")
        final_counts = final.get("counters")
        if not isinstance(baseline_counts, dict) or not isinstance(
                final_counts, dict):
            return result
        keys = tuple(self._comparison_counts)
        delta: Dict[str, int] = {}
        for key in keys:
            try:
                value = int(final_counts.get(key, 0)) - int(
                    baseline_counts.get(key, 0))
            except (TypeError, ValueError):
                result["reason"] = "invalid_counter_snapshot"
                return result
            if value < 0:
                result["reason"] = "counter_reset"
                return result
            delta[key] = value
        delta["dropped_records"] = delta.get(
            "diagnostic_records_evicted", 0)
        observed = delta.get("observed", 0)
        integration_ready = bool(
            observed > 0
            and delta.get("preview_responses", 0) == observed
            and delta.get("transport_failures", 0) == 0
            and delta.get("protocol_failures", 0) == 0
            and delta.get("observations_dropped", 0) == 0)
        parity_ready = bool(
            integration_ready
            and delta.get("comparable", 0) > 0
            and delta.get("matched", 0) == delta.get("comparable", 0)
            and delta.get("mismatched", 0) == 0
            and delta.get("unverified", 0) == 0
            and delta.get("policy_skew", 0) == 0
            and delta.get("state_incomparable", 0) == 0)
        result.update({
            "valid": True,
            "preview_integration_ready": integration_ready,
            "decision_parity_ready": parity_ready,
            "reason": "" if integration_ready else "preview_evidence_incomplete",
            "baseline_monotonic": float(
                baseline.get("captured_monotonic", 0.0) or 0.0),
            "counters": delta,
        })
        return result

    def reset(self) -> None:
        try:
            with self._lock:
                self._log.clear()
                self._seq = 0
                for key in self._comparison_counts:
                    self._comparison_counts[key] = 0
        except Exception:
            pass


def _is_stale_generation(verdict: str, reason: str) -> bool:
    """Whether the authority refused the request as a stale policy.

    The authority answers a request whose policy_generation is not the
    revision it has published with a rejection whose reason is
    STALE_GENERATION. Such a vote was decided under another policy, so
    it does not compare with the Python verdict.
    """
    return (str(verdict or "") == "rejected"
            and STALE_GENERATION_REASON in str(reason or "").upper())


def _recv_exact(sock: socket.socket, n: int, *,
                deadline_monotonic: Optional[float] = None,
                timeout_s: float = DEFAULT_TIMEOUT_S) -> Optional[bytes]:
    """Read exactly n bytes or return None. Never raises."""
    try:
        chunks = []
        remaining = n
        while remaining > 0:
            if deadline_monotonic is not None:
                budget = deadline_monotonic - time.monotonic()
                if budget <= 0:
                    return None
                sock.settimeout(min(timeout_s, budget))
            chunk = sock.recv(min(remaining, 65536))
            if not chunk:
                return None
            chunks.append(chunk)
            remaining -= len(chunk)
        return b"".join(chunks)
    except Exception:
        return None


# ---- coordinator hook (called from the acquire path) ----

_mirror_singleton: Optional[ConcurrencyMirror] = None
_mirror_singleton_lock = threading.Lock()


def get_mirror() -> ConcurrencyMirror:
    """Process-wide mirror, configured from the environment. Never raises."""
    global _mirror_singleton
    try:
        with _mirror_singleton_lock:
            stale_configuration = (
                isinstance(_mirror_singleton, ConcurrencyMirror)
                and _mirror_singleton._environment_configured
                and _mirror_singleton._environment_key != _mirror_environment_key()
            )
            if _mirror_singleton is None or stale_configuration:
                _mirror_singleton = ConcurrencyMirror()
            return _mirror_singleton
    except Exception:
        return ConcurrencyMirror(socket_path="")


def note_gateway_runtime_generation(generation: int) -> int:
    """Report the gateway's runtime publication generation to the mirror.

    The runtime generation belongs to the GATEWAY's runtime publication
    lifecycle, so the gateway owns the number and reports it: the
    mirror never invents one and never substitutes the epoch or the
    policy revision for it.

    The mirror carries it as an OPAQUE correlation tag. The authority
    never compares it and never gates on it
    (``concurrency/protocol.go``: an opaque correlation tag), so
    reporting it changes what the tag SAYS, never what the authority
    does.

    Zero means UNKNOWN: no publication has been reported yet. Never
    raises.
    """
    try:
        return get_mirror().note_runtime_generation(generation)
    except Exception:
        return 0


def note_python_decision(mirror: Optional[ConcurrencyMirror],
                         identity: Dict[str, Any], python_verdict: str,
                         python_reason: str = "",
                         believed_epoch: Optional[int] = None,
                         state_comparable: bool = True,
                         decision_context: Optional[Dict[str, Any]] = None
                         ) -> Optional[MirrorOutcome]:
    """Mirror one Python admission decision. Never raises.

    All coordinator hook sites funnel through here so the fail-open
    guarantee lives in exactly one place.
    """
    try:
        if mirror is None or not mirror.enabled:
            return None
        return mirror.observe(identity, python_verdict, python_reason,
                              believed_epoch=believed_epoch,
                              state_comparable=state_comparable,
                              decision_context=_safe_decision_context(
                                  decision_context))
    except Exception:
        return None


def _safe_decision_context(value: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    """Retain only bounded, content-free admission correlation evidence."""
    if not isinstance(value, dict):
        return {}
    result: Dict[str, Any] = {}
    for key in ("queued", "queue_entered_at_monotonic", "runtime_generation"):
        item = value.get(key)
        if isinstance(item, (bool, int, float)):
            result[key] = item
    snapshot = value.get("capacity_snapshot")
    if isinstance(snapshot, dict):
        safe_snapshot = {}
        for key in ("active_upstream", "queued", "max_concurrent_global",
                    "effective_max_concurrent", "gateway_wide_active"):
            if key not in snapshot:
                continue
            item = snapshot.get(key)
            if item is None or isinstance(item, (bool, int, float)):
                safe_snapshot[key] = item
        if safe_snapshot:
            result["capacity_snapshot"] = safe_snapshot
    return result


def note_reacquire_decision(holder: Any, event: Any, attempt: int,
                            result_diagnostic: Optional[Dict[str, Any]] = None,
                            mirror: Optional[ConcurrencyMirror] = None
                            ) -> Optional[MirrorOutcome]:
    """Hook for AdmissionHolder.reacquire: classify and mirror. Never raises.

    ``event`` is the _admit_request result: None (rejected), a queued
    ticket (queued — whether or not it later promotes), or an admitted
    ticket. Identity is drawn from holder fields with safe defaults that
    satisfy the sidecar's validation.
    """
    try:
        use_mirror = mirror if mirror is not None else get_mirror()
        if use_mirror is None or not use_mirror.enabled:
            return None
        request = getattr(holder, "shadow_capacity_request", None)
        if request is None:
            return None
        identity = request.identity_fields()
        verdict, reason = classify_python_ticket(event, result_diagnostic)
        # Python and the installed preview authority do not share live
        # reservations. A preview vote is useful evidence, but not parity
        # evidence until the qualification harness synchronizes occupancy.
        return note_python_decision(use_mirror, identity, verdict, reason,
                                    state_comparable=bool(getattr(
                                        holder, "shadow_state_comparable",
                                        False)))
    except Exception:
        return None
