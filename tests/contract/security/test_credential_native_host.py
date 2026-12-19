"""Tests for the browser-to-UDS credential handoff boundary."""
from __future__ import annotations

import io
import json
import os
import struct
from pathlib import Path

from gateway.credentials import bridge_install, native_host


def test_native_host_forwards_rotation_only_to_credential_socket():
    seen = []
    secret = "synthetic-provider-key-do-not-print"

    def exchange(path, payload):
        seen.append((path, payload))
        return {"ok": True, "success": True,
                "credential": {"fingerprint": "opaque", "secret": secret},
                "secret": secret}

    result = native_host.process_message({
        "op": "rotate", "provider": "openrouter", "account": "primary",
        "credential": secret,
    }, socket_path="/run/locus/credentials.sock", exchange=exchange)
    assert seen == [("/run/locus/credentials.sock", {
        "op": "rotate", "provider": "openrouter", "account": "primary",
        "credential": secret,
    })]
    assert result["success"] is True
    assert "secret" not in result
    assert secret not in json.dumps(result)


def test_native_host_rejects_invalid_message_without_socket_access():
    called = []
    result = native_host.process_message({
        "op": "rotate", "provider": "openrouter", "account": "primary",
        "credential": "bad\nkey",
    }, socket_path="/unused", exchange=lambda *_: called.append(True))
    assert result == {"ok": False, "error": "invalid_request"}
    assert called == []


def test_native_messaging_frame_is_bounded_and_round_trips():
    message = {"op": "status"}
    body = json.dumps(message).encode("utf-8")
    stream = io.BytesIO(struct.pack("<I", len(body)) + body)
    assert native_host._read_native_message(stream) == message

    output = io.BytesIO()
    native_host._write_native_message(output, {"ok": True})
    frame = output.getvalue()
    size = struct.unpack("<I", frame[:4])[0]
    assert json.loads(frame[4:4 + size]) == {"ok": True}


def test_bridge_installer_writes_private_host_and_socket_configuration(tmp_path):
    extension_id = "a" * 32
    socket_path = "/run/locus/credentials.sock"
    config, manifest = bridge_install.install(
        extension_id, socket_path, "chromium", home=tmp_path,
        host_path="/opt/locus/bin/locus-credential-native-host")
    assert json.loads(config.read_text()) == {"socket_path": socket_path}
    data = json.loads(manifest.read_text())
    assert data["allowed_origins"] == [f"chrome-extension://{extension_id}/"]
    assert data["path"] == "/opt/locus/bin/locus-credential-native-host"
    assert os.stat(config).st_mode & 0o777 == 0o600
    assert os.stat(manifest).st_mode & 0o777 == 0o600


def test_browser_bridge_is_scoped_to_loopback_and_native_messaging():
    manifest = json.loads(Path(
        "ops/browser_credential_bridge/manifest.json").read_text(encoding="utf-8"))
    assert "nativeMessaging" in manifest["permissions"]
    assert manifest["host_permissions"] == [
        "http://127.0.0.1:18800/*", "http://localhost:18800/*"]
    assert manifest["content_scripts"][0]["matches"] == manifest["host_permissions"]
