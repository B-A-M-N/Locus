#!/usr/bin/env python3
"""Run bounded, alternating direct FI/Locus streaming latency pairs.

The command uses live inference and should be run only for an authorized
canary. It prints timing/status evidence, never credentials or response text.
"""
from __future__ import annotations

import argparse
import hashlib
import http.client
import json
import os
import statistics
import ssl
import stat
import sys
import tempfile
import time
import uuid
from pathlib import Path
from urllib.parse import urlsplit


CHAT_PATH = "/v1/chat/completions"
DEFAULT_DIRECT_URL = "https://freeinference.org"
DEFAULT_GATEWAY_URL = "http://127.0.0.1:18769"


class _TimedConnectionMixin:
    """Measure client-side connect, request-write and header-wait phases."""

    def __init__(self, *args, timings: dict, **kwargs):
        self._phase_timings = timings
        super().__init__(*args, **kwargs)

    def _add_phase(self, name: str, elapsed: float) -> None:
        self._phase_timings[name] = self._phase_timings.get(name, 0.0) + max(
            0.0, elapsed * 1000.0)

    def connect(self):
        started = time.monotonic()
        try:
            return super().connect()
        finally:
            # HTTPSConnection.connect includes DNS, TCP and TLS. Keep them
            # combined rather than reporting an invented sub-phase split.
            self._add_phase("connect_setup_ms", time.monotonic() - started)

    def send(self, data):
        started = time.monotonic()
        connect_before = self._phase_timings.get("connect_setup_ms", 0.0)
        try:
            return super().send(data)
        finally:
            elapsed = (time.monotonic() - started) * 1000.0
            connect_after = self._phase_timings.get(
                "connect_setup_ms", connect_before)
            # HTTPConnection.send() can lazily connect. Subtract that nested
            # interval so phase totals are not double-counted.
            self._phase_timings["request_write_ms"] = (
                self._phase_timings.get("request_write_ms", 0.0)
                + max(0.0, elapsed - (connect_after - connect_before)))

    def getresponse(self):
        started = time.monotonic()
        try:
            return super().getresponse()
        finally:
            self._add_phase(
                "response_headers_wait_ms", time.monotonic() - started)


class _TimedHTTPConnection(_TimedConnectionMixin, http.client.HTTPConnection):
    pass


class _TimedHTTPSConnection(_TimedConnectionMixin,
                            http.client.HTTPSConnection):
    pass


def _endpoint(base: str) -> tuple[str, str, int | None, bool, str]:
    parsed = urlsplit(base)
    if parsed.scheme not in {"http", "https"} or not parsed.hostname:
        raise ValueError("endpoint must be an http(s) URL")
    path = parsed.path.rstrip("/")
    if not path.endswith(CHAT_PATH):
        path += CHAT_PATH
    if parsed.query:
        path += "?" + parsed.query
    return parsed.scheme, parsed.hostname, parsed.port, parsed.scheme == "https", path


def _has_answer(frame: bytes) -> tuple[bool, bool]:
    reasoning = False
    answer = False
    for line in frame.splitlines():
        if not line.startswith(b"data:"):
            continue
        data = line[5:].strip()
        if not data or data == b"[DONE]":
            continue
        try:
            event = json.loads(data)
        except (UnicodeDecodeError, ValueError):
            continue
        for choice in event.get("choices", []) if isinstance(event, dict) else []:
            delta = choice.get("delta", {}) if isinstance(choice, dict) else {}
            if not isinstance(delta, dict):
                continue
            reasoning = reasoning or bool(
                delta.get("reasoning") or delta.get("reasoning_content"))
            answer = answer or bool(
                delta.get("content") or delta.get("tool_calls"))
    return reasoning, answer


def _has_terminal(frame: bytes) -> bool:
    """Recognize chat-completion terminal markers without retaining text."""
    for line in frame.splitlines():
        if not line.startswith(b"data:"):
            continue
        data = line[5:].strip()
        if data == b"[DONE]":
            return True
        try:
            event = json.loads(data)
        except (UnicodeDecodeError, ValueError):
            continue
        if not isinstance(event, dict):
            continue
        if event.get("type") in {"response.completed", "message_stop"}:
            return True
        choices = event.get("choices")
        if isinstance(choices, list) and any(
                isinstance(choice, dict)
                and choice.get("finish_reason") is not None
                for choice in choices):
            return True
    return False


def _event_identity(frame: bytes) -> dict:
    """Return only allowlisted provider identity metadata from an SSE event."""
    for line in frame.splitlines():
        if not line.startswith(b"data:"):
            continue
        data = line[5:].strip()
        if not data or data == b"[DONE]":
            continue
        try:
            event = json.loads(data)
        except (UnicodeDecodeError, ValueError):
            continue
        if isinstance(event, dict):
            identity = {
                "provider_reported_model": _safe_identifier(
                    event.get("model")),
                "provider_reported_provider": _safe_identifier(
                    event.get("provider")),
                "provider_reported_endpoint": _safe_identifier(
                    event.get("endpoint_id")),
            }
            if any(identity.values()):
                return identity
    return {}


def _safe_identifier(value: object) -> str:
    if not isinstance(value, str):
        return ""
    value = value.strip()
    if len(value) > 160 or any(ord(char) < 32 or ord(char) == 127
                               for char in value):
        return ""
    return value


def measure(base_url: str, *, api_key: str, model: str, prompt: str,
            output_tokens: int, gateway_key: str = "",
            gateway_client_label: str = "",
            request_id: str = "", timeout_seconds: float = 120.0) -> dict:
    scheme, host, port, secure, path = _endpoint(base_url)
    phases: dict[str, float] = {}
    connection_type = (
        _TimedHTTPSConnection if secure else _TimedHTTPConnection)
    options = {"timeout": timeout_seconds, "timings": phases}
    if secure:
        options["context"] = ssl.create_default_context()
    connection = connection_type(host, port, **options)
    body = json.dumps({
        "model": model,
        "messages": [{"role": "user", "content": prompt}],
        "stream": True,
        "temperature": 0,
        "max_tokens": output_tokens,
    }, separators=(",", ":")).encode("utf-8")
    headers = {"Content-Type": "application/json", "Accept": "text/event-stream"}
    if request_id:
        headers["X-Request-ID"] = request_id
    if gateway_key:
        headers["X-Locus-Gateway-Credential"] = gateway_key
    if gateway_client_label:
        # Authenticated mode uses the credential; cooperative mode requires
        # a stable caller label. Sending both lets the active route policy
        # choose without changing its authorization semantics.
        headers["X-Locus-Local-Client"] = gateway_client_label
    if api_key:
        headers["Authorization"] = "Bearer " + api_key

    result = {"status": None, "connect_setup_ms": None,
              "request_write_ms": None,
              "response_headers_wait_ms": None,
              "dispatch_to_headers_ms": None, "first_byte_ms": None,
              "first_reasoning_ms": None, "first_output_ms": None,
              "body_stream_ms": None, "max_chunk_gap_ms": None,
              "terminal_event_present": False, "complete": False,
              "headers_to_first_byte_ms": None,
              "first_byte_to_output_ms": None,
              "provider_reported_model": "",
              "provider_reported_provider": "",
              "provider_reported_endpoint": "",
              "upstream_credential_fingerprint": (
                  hashlib.sha256(api_key.encode("utf-8")).hexdigest()[:12]
                  if api_key else ""),
              "total_ms": None, "error": ""}
    started = time.monotonic()
    deadline = started + timeout_seconds
    first_chunk_at = None
    previous_chunk_at = None
    pending = bytearray()
    try:
        connection.request("POST", path, body=body, headers=headers)
        response = connection.getresponse()
        result["status"] = response.status
        for result_name, header_name in (
                ("provider_reported_model", "X-Locus-Served-Model"),
                ("provider_reported_provider", "X-Locus-Served-Provider"),
                ("provider_reported_endpoint", "X-Locus-Served-Endpoint")):
            result[result_name] = _safe_identifier(
                response.getheader(header_name))
            if not result[result_name]:
                legacy_header = header_name.replace("X-Locus-", "X-FI-")
                result[result_name] = _safe_identifier(
                    response.getheader(legacy_header))
        result["dispatch_to_headers_ms"] = (
            time.monotonic() - started) * 1000
        if not 200 <= response.status < 300:
            # Consume a bounded error response to close the connection, but
            # never retain or print the provider's body.
            _set_remaining_timeout(connection, deadline)
            response.read(64 * 1024)
        else:
            while True:
                _set_remaining_timeout(connection, deadline)
                chunk = response.read1(4096)
                if not chunk:
                    break
                now = time.monotonic()
                if first_chunk_at is None:
                    first_chunk_at = now
                if previous_chunk_at is not None:
                    gap_ms = (now - previous_chunk_at) * 1000
                    current_max = result["max_chunk_gap_ms"]
                    result["max_chunk_gap_ms"] = max(
                        gap_ms, current_max or 0.0)
                previous_chunk_at = now
                if result["first_byte_ms"] is None:
                    result["first_byte_ms"] = (now - started) * 1000
                pending.extend(chunk)
                while b"\n\n" in pending or b"\r\n\r\n" in pending:
                    boundary = pending.find(b"\n\n")
                    width = 2
                    crlf = pending.find(b"\r\n\r\n")
                    if crlf >= 0 and (boundary < 0 or crlf < boundary):
                        boundary, width = crlf, 4
                    frame = bytes(pending[:boundary])
                    del pending[:boundary + width]
                    result["terminal_event_present"] = (
                        result["terminal_event_present"]
                        or _has_terminal(frame))
                    for name, value in _event_identity(frame).items():
                        if value and not result[name]:
                            result[name] = value
                    reasoning, answer = _has_answer(frame)
                    elapsed = (time.monotonic() - started) * 1000
                    if reasoning and result["first_reasoning_ms"] is None:
                        result["first_reasoning_ms"] = elapsed
                    if answer and result["first_output_ms"] is None:
                        result["first_output_ms"] = elapsed
        finished = time.monotonic()
        result["total_ms"] = (finished - started) * 1000
        if first_chunk_at is not None:
            result["body_stream_ms"] = max(
                0.0, finished - first_chunk_at) * 1000
        if (result["dispatch_to_headers_ms"] is not None
                and result["first_byte_ms"] is not None
                and result["first_byte_ms"] >=
                result["dispatch_to_headers_ms"]):
            result["headers_to_first_byte_ms"] = (
                result["first_byte_ms"]
                - result["dispatch_to_headers_ms"])
        if (result["first_byte_ms"] is not None
                and result["first_output_ms"] is not None
                and result["first_output_ms"] >= result["first_byte_ms"]):
            result["first_byte_to_output_ms"] = (
                result["first_output_ms"] - result["first_byte_ms"])
        result["complete"] = bool(
            200 <= response.status < 300
            and result["terminal_event_present"]
            and result["first_output_ms"] is not None)
    except (OSError, http.client.HTTPException, TimeoutError) as exc:
        result["error"] = type(exc).__name__
        result["total_ms"] = (time.monotonic() - started) * 1000
    finally:
        for name in ("connect_setup_ms", "request_write_ms",
                     "response_headers_wait_ms"):
            result[name] = phases.get(name)
        connection.close()
    return result


def run_qualification(*, direct_url: str, gateway_url: str,
                      direct_key: str, gateway_key: str, model: str,
                      cases: list[dict], pairs: int,
                      timeout_seconds: float,
                      gateway_log: str = "") -> list[dict]:
    """Run alternating direct/Locus pairs and retain each bounded sample."""
    if (not isinstance(pairs, int) or isinstance(pairs, bool)
            or not 1 <= pairs <= 2):
        raise ValueError("pairs must be between 1 and 2")
    if not isinstance(cases, list) or not cases:
        raise ValueError("cases must be a non-empty list")
    planned_requests = 2 * pairs * len(cases)
    if planned_requests > 8:
        raise ValueError("qualification cannot exceed 8 inference requests")
    samples = []
    for case_index, case in enumerate(cases):
        for pair_number in range(1, pairs + 1):
            pair_id = "fi-latency-%s-%02d-%s" % (
                case["name"], pair_number, uuid.uuid4().hex[:8])
            direct = {
                "base_url": direct_url,
                "api_key": direct_key,
                "model": model,
                "prompt": case["prompt"],
                "output_tokens": case["output_tokens"],
                "request_id": pair_id + "-direct",
                "timeout_seconds": timeout_seconds,
            }
            locus = {
                "base_url": gateway_url,
                "api_key": "",
                "gateway_key": gateway_key,
                "model": model,
                "prompt": case["prompt"],
                "output_tokens": case["output_tokens"],
                "gateway_client_label": "locus-benchmark",
                "request_id": pair_id + "-locus",
                "timeout_seconds": timeout_seconds,
            }
            direct_first = (pair_number + case_index) % 2 == 1
            order = ([("direct", direct), ("locus", locus)]
                     if direct_first else [("locus", locus), ("direct", direct)])
            measured = {}
            for path_name, request in order:
                measured[path_name] = measure(**request)
            samples.append({
                "case": case["name"],
                "pair": pair_number,
                "order": "direct_first" if direct_first else "locus_first",
                "request_group": pair_id,
                "direct_request_id": pair_id + "-direct",
                "locus_request_id": pair_id + "-locus",
                "direct": measured["direct"],
                "locus": measured["locus"],
                "locus_minus_direct_first_output_ms": (
                    _difference_ms(measured["direct"].get("first_output_ms"),
                                   measured["locus"].get("first_output_ms"))),
                "locus_minus_direct_total_ms": (
                    _difference_ms(measured["direct"].get("total_ms"),
                                   measured["locus"].get("total_ms"))),
            })
    if gateway_log:
        _attach_gateway_evidence(samples, gateway_log, model)
    else:
        for sample in samples:
            sample["gateway_evidence_status"] = "INCONCLUSIVE"
            sample["route_equivalence"] = "INCONCLUSIVE"
    return samples


def _attach_gateway_evidence(samples: list[dict], path: str,
                             requested_model: str) -> None:
    """Attach bounded phase and identity evidence from correlated JSONL rows."""
    wanted = {sample["locus_request_id"]: sample for sample in samples}
    matched = {}
    try:
        if os.path.getsize(path) > 32 * 1024 * 1024:
            raise ValueError("gateway log exceeds 32 MiB read bound")
        with open(path, "r", encoding="utf-8") as stream:
            for line in stream:
                if len(line) > 2 * 1024 * 1024:
                    continue
                try:
                    row = json.loads(line)
                except (UnicodeDecodeError, ValueError):
                    continue
                request_id = row.get("incoming_request_id")
                if request_id in wanted:
                    matched[request_id] = row
    except (OSError, ValueError):
        matched = {}

    phases = (
        "admission_wait_ms", "proxy_entry_to_admission_ms",
        "admission_return_to_first_attempt_start_ms",
        "proxy_entry_to_first_attempt_start_ms", "duration_ms",
    )
    attempt_names = (
        "provider", "account", "resolved_model", "served_model",
        "served_provider", "served_endpoint_id", "upstream_credential_mode",
        "upstream_credential_reference",
        "upstream_credential_version_reference",
        "upstream_credential_fingerprint", "upstream_service_ms",
        "header_latency_ms", "transport_connect_setup_ms",
        "transport_request_write_ms", "transport_response_headers_wait_ms",
        "first_upstream_byte_latency_ms",
        "first_answer_or_tool_latency_ms", "precommit_hold_ms",
        "downstream_write_block_ms",
    )
    for request_id, sample in wanted.items():
        row = matched.get(request_id)
        if not isinstance(row, dict):
            sample["gateway_evidence_status"] = "INCONCLUSIVE"
            sample["route_equivalence"] = "INCONCLUSIVE"
            continue
        attempts = row.get("physical_attempts")
        attempt = attempts[-1] if isinstance(attempts, list) and attempts else {}
        if not isinstance(attempt, dict):
            attempt = {}
        evidence = {name: _safe_number(row.get(name)) for name in phases}
        for name in attempt_names:
            value = attempt.get(name)
            if isinstance(value, str) and len(value) <= 160:
                evidence[name] = value
            else:
                evidence[name] = _safe_number(value)
        sample["gateway_evidence_status"] = "MATCHED"
        sample["gateway_phases"] = evidence
        direct, locus = sample["direct"], sample["locus"]
        direct_fingerprint = direct.get("upstream_credential_fingerprint")
        locus_fingerprint = evidence.get("upstream_credential_fingerprint")
        direct_model = direct.get("provider_reported_model")
        locus_model = locus.get("provider_reported_model")
        direct_provider = direct.get("provider_reported_provider")
        locus_provider = (locus.get("provider_reported_provider")
                          or evidence.get("served_provider"))
        bound_provider = evidence.get("provider")
        identity_values = (
            direct_fingerprint, locus_fingerprint, direct_model, locus_model,
            direct_provider, locus_provider, bound_provider,
        )
        contradictory = bool(
            (direct_fingerprint and locus_fingerprint
             and direct_fingerprint != locus_fingerprint)
            or (direct_model and direct_model != requested_model)
            or (locus_model and locus_model != requested_model)
            or (evidence.get("served_model")
                and evidence["served_model"] != requested_model)
            or (direct_provider and locus_provider
                and direct_provider != locus_provider)
            or (direct_provider and bound_provider
                and direct_provider != bound_provider)
            or (locus_provider and bound_provider
                and locus_provider != bound_provider))
        same = bool(all(identity_values)
                    and direct_model == requested_model
                    and locus_model == requested_model
                    and direct_provider == locus_provider == bound_provider
                    and direct_fingerprint == locus_fingerprint)
        sample["route_equivalence_checks"] = {
            "same_outbound_key_fingerprint": (
                "match" if direct_fingerprint and locus_fingerprint
                and direct_fingerprint == locus_fingerprint else
                "mismatch" if direct_fingerprint and locus_fingerprint
                else "missing"),
            "both_paths_report_requested_served_model": (
                "match" if direct_model == locus_model == requested_model
                else "mismatch" if (
                    (direct_model and direct_model != requested_model)
                    or (locus_model and locus_model != requested_model))
                else "missing"),
            "reported_provider_matches_bound_route": (
                "match" if direct_provider == locus_provider == bound_provider
                else "mismatch" if contradictory and all((
                    direct_provider, locus_provider, bound_provider))
                else "missing"),
        }
        sample["gateway_evidence_status"] = "MATCHED"
        sample["route_equivalence"] = (
            "PASS" if same else "INVALID" if contradictory
            else "INCONCLUSIVE")


def _safe_number(value):
    if (isinstance(value, (int, float)) and not isinstance(value, bool)
            and 0 <= float(value) < float("inf")):
        return float(value)
    return None


def _difference_ms(direct: float | None, locus: float | None):
    if direct is None or locus is None:
        return None
    return float(locus) - float(direct)


def _set_remaining_timeout(connection, deadline: float) -> None:
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("qualification deadline expired")
    if connection.sock is not None:
        connection.sock.settimeout(remaining)


def _fmt(value):
    return "—" if value is None else f"{value:.0f} ms"


def _print_samples(samples: list[dict]) -> None:
    print("\nCase       Pair Order         Path    Status Complete Reported model Connect  Write  Header wait  To headers  Headers→byte  First byte  Byte→output  First output  Body stream  Total")
    for sample in samples:
        for path_name, label in (("direct", "Direct"), ("locus", "Locus")):
            result = sample[path_name]
            print(f"{sample['case']:10} {sample['pair']:<4} "
                  f"{sample['order']:13} {label:7} "
                  f"{str(result['status'] or '—'):6} "
                  f"{('yes' if result['complete'] else 'no'):8} "
                  f"{(result['provider_reported_model'] or 'unreported')[:20]:20} "
                  f"{_fmt(result['connect_setup_ms']):8} "
                  f"{_fmt(result['request_write_ms']):7} "
                  f"{_fmt(result['response_headers_wait_ms']):12} "
                  f"{_fmt(result['dispatch_to_headers_ms']):11} "
                  f"{_fmt(result['headers_to_first_byte_ms']):13} "
                  f"{_fmt(result['first_byte_ms']):11} "
                  f"{_fmt(result['first_byte_to_output_ms']):13} "
                  f"{_fmt(result['first_output_ms']):14} "
                  f"{_fmt(result['body_stream_ms']):13} "
                  f"{_fmt(result['total_ms'])}")
            if path_name == "locus":
                print(f"  Locus dashboard request: {sample['locus_request_id']}")
                if sample.get("gateway_evidence_status") == "MATCHED":
                    phases = sample["gateway_phases"]
                    print("  Locus admission / connect / headers / first byte / "
                          "first answer / precommit / write block: "
                          + " / ".join(_fmt(phases.get(key)) for key in (
                              "admission_wait_ms",
                              "transport_connect_setup_ms",
                              "transport_response_headers_wait_ms",
                              "first_upstream_byte_latency_ms",
                              "first_answer_or_tool_latency_ms",
                              "precommit_hold_ms",
                              "downstream_write_block_ms")))
                    print("  Route equivalence: "
                          + sample.get("route_equivalence", "inconclusive"))
                elif sample.get("gateway_evidence_status"):
                    print("  Gateway phase evidence unavailable; "
                          "route equivalence: inconclusive")
        print(f"  Locus − direct: first output "
              f"{_fmt(sample['locus_minus_direct_first_output_ms'])}; total "
              f"{_fmt(sample['locus_minus_direct_total_ms'])}")
    by_case = {}
    for sample in samples:
        by_case.setdefault(sample["case"], []).append(sample)
    for name, rows in by_case.items():
        output_deltas = [row["locus_minus_direct_first_output_ms"]
                         for row in rows
                         if row["locus_minus_direct_first_output_ms"] is not None]
        total_deltas = [row["locus_minus_direct_total_ms"] for row in rows
                        if row["locus_minus_direct_total_ms"] is not None]
        if output_deltas and total_deltas:
            print(f"{name} paired median delta: first output "
                  f"{statistics.median(output_deltas):+.0f} ms; total "
                  f"{statistics.median(total_deltas):+.0f} ms "
                  f"(n={min(len(output_deltas), len(total_deltas))})")


def _local_gateway_credential() -> str:
    """Read the launcher's private client credential without printing it."""
    value = os.environ.get("LOCUS_BENCH_CLIENT_KEY", "").strip()
    if value:
        return value
    home = Path.home()
    for path in (home / ".fi-gateway" / "client_secret",
                 home / ".local" / "state" / "locus" / "client_secret"):
        try:
            if path.is_symlink():
                continue
            info = path.stat()
            if (not stat.S_ISREG(info.st_mode)
                    or stat.S_IMODE(info.st_mode) & 0o077):
                continue
            raw = path.read_text(encoding="utf-8").strip()
            return raw.split(":", 1)[1] if ":" in raw else raw
        except OSError:
            continue
    return ""


def _direct_fi_credential() -> str:
    """Use the same managed FI source as the Locus launcher when available."""
    value = os.environ.get("LOCUS_API_KEY", "").strip()
    if value:
        return value
    try:
        repo_root = str(Path(__file__).resolve().parents[1])
        if repo_root not in sys.path:
            sys.path.insert(0, repo_root)
        from ops.launch_locus import load_keys

        load_keys()
    except Exception:
        return ""
    return os.environ.get("LOCUS_API_KEY", "").strip()


def main() -> int:
    parser = argparse.ArgumentParser(
        description=("Run bounded, alternating direct FI/Locus latency pairs "
                     "for short-answer and normal-stream cases."))
    parser.add_argument(
        "--model", default="glm-5.3-flash",
        help=("Model ID sent to both paths (default: glm-5.3-flash; selected "
              "from recent successful FI history, served identity unreported)"))
    parser.add_argument(
        "--short-prompt", default="Reply with exactly the word OK.",
        help="Prompt for the short-answer case")
    parser.add_argument(
        "--stream-prompt",
        default=("Explain in eight concise sentences how HTTP streaming "
                 "differs from a buffered HTTP response."),
        help="Prompt for the normal streamed-answer case")
    parser.add_argument("--short-output-tokens", type=int, default=32,
                        help="Short-answer cap (default: 32)")
    parser.add_argument("--stream-output-tokens", type=int, default=128,
                        help="Normal stream cap (default: 128)")
    parser.add_argument("--pairs", type=int, default=2,
                        help="Pairs per case, 1–2; at most 8 calls (default: 2)")
    parser.add_argument("--timeout-seconds", type=float, default=120,
                        help="Absolute deadline per request (default: 120)")
    parser.add_argument("--gateway", default=DEFAULT_GATEWAY_URL,
                        help=f"Local Locus URL (default: {DEFAULT_GATEWAY_URL})")
    parser.add_argument("--direct", default=DEFAULT_DIRECT_URL,
                        help=f"Direct FI URL (default: {DEFAULT_DIRECT_URL})")
    parser.add_argument("--json-out", default="",
                        help="Path for secret-free timings (default: unique file under /tmp)")
    parser.add_argument(
        "--gateway-log", default="",
        help=("Optional isolated Locus JSONL request log for phase and route "
              "evidence; without it route equivalence is inconclusive"))
    args = parser.parse_args()
    if not 1 <= args.short_output_tokens <= 4096:
        parser.error("--short-output-tokens must be between 1 and 4096")
    if not 1 <= args.stream_output_tokens <= 4096:
        parser.error("--stream-output-tokens must be between 1 and 4096")
    if not 1 <= args.pairs <= 2:
        parser.error("--pairs must be between 1 and 2 (maximum 8 requests)")
    if not 5 <= args.timeout_seconds <= 300:
        parser.error("--timeout-seconds must be between 5 and 300")
    for name, prompt in (("--short-prompt", args.short_prompt),
                         ("--stream-prompt", args.stream_prompt)):
        if not prompt.strip() or len(prompt.encode("utf-8")) > 16000:
            parser.error(f"{name} must contain 1–16000 UTF-8 bytes")

    fi_key = _direct_fi_credential()
    client_key = _local_gateway_credential()
    if not fi_key:
        print(
            "Missing direct FI credential (set LOCUS_API_KEY or configure "
            "the managed source in upgrade.txt).", file=sys.stderr)
        return 2

    cases = [
        {"name": "short", "prompt": args.short_prompt,
         "output_tokens": args.short_output_tokens},
        {"name": "stream", "prompt": args.stream_prompt,
         "output_tokens": args.stream_output_tokens},
    ]
    requests = 2 * args.pairs * len(cases)
    print(f"Model: {args.model} · {requests} bounded live requests "
          f"({args.pairs} pairs per case, two cases)")
    print("Order alternates between direct FI and Locus; response text and keys are not printed.")
    samples = run_qualification(
        direct_url=args.direct, gateway_url=args.gateway,
        direct_key=fi_key, gateway_key=client_key, model=args.model,
        cases=cases, pairs=args.pairs,
        timeout_seconds=args.timeout_seconds, gateway_log=args.gateway_log)
    _print_samples(samples)
    output_path = (Path(args.json_out).expanduser() if args.json_out else
                   Path(tempfile.gettempdir()) /
                   ("locus-fi-latency-%s.json" % uuid.uuid4().hex[:12]))
    output_path.write_text(json.dumps({
        "model": args.model,
        "direct_host": _endpoint(args.direct)[1],
        "gateway_host": _endpoint(args.gateway)[1],
        "pairs_per_case": args.pairs,
        "timeout_seconds_per_request": args.timeout_seconds,
        "request_settings": {"stream": True, "temperature": 0},
        "output_settings": {
            case["name"]: case["output_tokens"] for case in cases
        },
        "prompt_sha256": {
            case["name"]: hashlib.sha256(
                case["prompt"].encode("utf-8")).hexdigest()
            for case in cases
        },
        "samples": samples,
    }, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(f"Per-request timings: {output_path}")
    if not args.gateway_log:
        print("No Locus JSONL log supplied; route equivalence is inconclusive.")
    return 0 if all(
        row["direct"]["complete"] and row["locus"]["complete"]
        and row.get("route_equivalence") == "PASS"
        for row in samples) else 1


if __name__ == "__main__":
    raise SystemExit(main())
