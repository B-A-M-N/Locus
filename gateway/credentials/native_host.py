"""Chrome Native Messaging host that forwards dashboard rotation over UDS.

The host accepts one bounded native message and connects only to the
configured Locus credential-recipient Unix socket. Provider secrets never
cross the dashboard's HTTP connection or appear in command-line arguments,
logs, or native-host replies.
"""
from __future__ import annotations

import json
import os
import re
import socket
import stat
import struct
import sys
from pathlib import Path
from typing import Callable

MAX_NATIVE_MESSAGE = 12 * 1024
MAX_REPLY_BYTES = 4096
_IDENTIFIER = re.compile(r"[a-z0-9][a-z0-9._-]{0,63}\Z")
_CONFIG_PATH = Path.home() / ".config" / "locus" / "credential-bridge.json"
_SAFE_CREDENTIAL_KEYS = frozenset({
    "credential_id", "provider", "account", "version", "status",
    "fingerprint", "expires_at",
})


def _safe_reply(result: dict) -> dict:
    safe = {}
    for key in ("ok", "success", "validation_performed",
                "provider_revocation_performed"):
        if key in result and isinstance(result[key], bool):
            safe[key] = result[key]
    status = result.get("provider_revocation_status")
    if isinstance(status, str) and status in {
            "unknown", "unsupported", "verified", "failed",
            "reconciliation_required", "not_attempted"}:
        safe["provider_revocation_status"] = status
    if result.get("failure_reason") == "rotation rejected":
        safe["failure_reason"] = "rotation rejected"
    error = result.get("error")
    if isinstance(error, str) and error in {"invalid_request", "unauthorized_peer",
                 "unauthorized_destination", "conflicting_operation",
                 "provider_validation_required", "request_failed",
                 "recipient_unavailable"}:
        safe["error"] = error
    record = result.get("credential")
    if isinstance(record, dict):
        safe["credential"] = {
            key: record[key] for key in _SAFE_CREDENTIAL_KEYS if key in record
        }
    if result.get("available") is True:
        safe["available"] = True
    return safe


def _read_config(path: Path = _CONFIG_PATH) -> str:
    info = path.lstat()
    if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
            or stat.S_IMODE(info.st_mode) & 0o077 or info.st_size > 4096):
        raise ValueError("credential bridge configuration is not private")
    raw = path.read_bytes()
    if len(raw) > 4096:
        raise ValueError("credential bridge configuration is too large")
    payload = json.loads(raw.decode("utf-8"))
    socket_path = payload.get("socket_path") if isinstance(payload, dict) else None
    if (not isinstance(socket_path, str) or not socket_path.startswith("/")
            or len(socket_path) > 100):
        raise ValueError("credential bridge socket path is invalid")
    return socket_path


def _valid_request(message: object) -> dict | None:
    if message == {"op": "status"}:
        return message
    if not isinstance(message, dict) or set(message) != {
            "op", "provider", "account", "credential"}:
        return None
    if (message.get("op") != "rotate"
            or not isinstance(message.get("provider"), str)
            or not _IDENTIFIER.fullmatch(message["provider"])
            or not isinstance(message.get("account"), str)
            or not _IDENTIFIER.fullmatch(message["account"])
            or not isinstance(message.get("credential"), str)
            or not message["credential"]
            or len(message["credential"].encode("utf-8")) > 8192
            or any(c in message["credential"] for c in "\x00\r\n")):
        return None
    return message


def _socket_exchange(socket_path: str, message: dict) -> dict:
    wire = json.dumps(message, separators=(",", ":")).encode("utf-8") + b"\n"
    if len(wire) > MAX_NATIVE_MESSAGE:
        return {"ok": False, "error": "invalid_request"}
    connection = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        connection.settimeout(8.0)
        connection.connect(socket_path)
        connection.sendall(wire)
        chunks = bytearray()
        while len(chunks) <= MAX_REPLY_BYTES:
            block = connection.recv(min(1024, MAX_REPLY_BYTES + 1 - len(chunks)))
            if not block:
                break
            chunks.extend(block)
            if b"\n" in block:
                break
        if len(chunks) > MAX_REPLY_BYTES or b"\n" not in chunks:
            return {"ok": False, "error": "recipient_unavailable"}
        result = json.loads(bytes(chunks).split(b"\n", 1)[0].decode("utf-8"))
        if not isinstance(result, dict):
            return {"ok": False, "error": "recipient_unavailable"}
        return _safe_reply(result)
    finally:
        connection.close()


def process_message(message: object, *, socket_path: str | None = None,
                    exchange: Callable[[str, dict], dict] = _socket_exchange) -> dict:
    request = _valid_request(message)
    if request is None:
        return {"ok": False, "error": "invalid_request"}
    try:
        selected_socket = socket_path or _read_config()
        if request.get("op") == "status":
            result = exchange(selected_socket, {"op": "probe"})
            return _safe_reply(result) if isinstance(result, dict) else {
                "ok": False, "error": "recipient_unavailable"}
        recipient_request = {
            "op": "rotate",
            "provider": request["provider"],
            "account": request["account"],
            "credential": request["credential"],
        }
        result = exchange(selected_socket, recipient_request)
        if not isinstance(result, dict):
            return {"ok": False, "error": "recipient_unavailable"}
        return _safe_reply(result)
    except Exception:
        # Native-host stderr and protocol output never carry exception text,
        # request contents, socket paths, or provider credentials.
        return {"ok": False, "error": "recipient_unavailable"}


def _read_native_message(stream) -> object:
    header = stream.read(4)
    if not header:
        return None
    if len(header) != 4:
        raise ValueError("invalid native message frame")
    length = struct.unpack("<I", header)[0]
    if length <= 0 or length > MAX_NATIVE_MESSAGE:
        raise ValueError("native message exceeds limit")
    body = stream.read(length)
    if len(body) != length:
        raise ValueError("truncated native message")
    return json.loads(body.decode("utf-8"))


def _write_native_message(stream, message: dict) -> None:
    body = json.dumps(message, separators=(",", ":")).encode("utf-8")
    if len(body) > MAX_REPLY_BYTES:
        body = b'{"ok":false,"error":"recipient_unavailable"}'
    stream.write(struct.pack("<I", len(body)))
    stream.write(body)
    stream.flush()


def main() -> int:
    try:
        message = _read_native_message(sys.stdin.buffer)
        if message is None:
            return 0
        reply = process_message(message)
    except Exception:
        reply = {"ok": False, "error": "invalid_request"}
    _write_native_message(sys.stdout.buffer, reply)
    return 0


if __name__ == "__main__":  # pragma: no cover - exercised by browser host
    raise SystemExit(main())
