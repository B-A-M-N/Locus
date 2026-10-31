"""Local Locus operations dashboard with a small authenticated API proxy."""
from __future__ import annotations

import argparse
import ipaddress
import json
import os
import socket
import stat
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Optional
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import Request, urlopen

from gateway.environment import normalize_gateway_environment

normalize_gateway_environment()

_MAX_BODY = 65536
_RELOADABLE_SETTINGS = {
    "max_concurrent_per_client",
    "max_concurrent_per_credential",
    "max_concurrent_per_model", "model_max_concurrent",
    "max_queue_wait_seconds", "circuit_breaker_threshold",
    "max_retries_small", "max_retries_medium",
    "max_retries_large", "max_retries_very_large", "provider_limits",
}


def _valid_provider_limits(value) -> bool:
    if not isinstance(value, dict) or len(value) > 64:
        return False
    for name, limit in value.items():
        if (not isinstance(name, str)
                or not name
                or len(name) > 96
                or not all(ch in "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_.-"
                           for ch in name)
                or isinstance(limit, bool)
                or not isinstance(limit, int)
                or not 0 <= limit <= 512):
            return False
    return True


def _loopback_url(value: str) -> str:
    parsed = urlsplit(value)
    if parsed.scheme != "http" or not parsed.hostname or parsed.username or parsed.password:
        raise ValueError("gateway URL must be an unauthenticated local HTTP URL")
    if parsed.path not in ("", "/") or parsed.query or parsed.fragment:
        raise ValueError("gateway URL must contain only the local origin")
    host = parsed.hostname.lower()
    try:
        is_loopback = ipaddress.ip_address(host).is_loopback
    except ValueError:
        is_loopback = host == "localhost"
    if not is_loopback:
        raise ValueError("dashboard may connect only to a loopback gateway")
    return "http://%s:%d" % ("[" + host + "]" if ":" in host else host,
                              parsed.port or 18769)


def _loopback_bind(value: str) -> bool:
    if value.lower() == "localhost":
        return True
    try:
        return ipaddress.ip_address(value).is_loopback
    except ValueError:
        return False


def _local_status_key() -> str:
    """Resolve the dashboard credential without sharing the client key."""
    configured = (os.environ.get("LOCUS_STATUS_API_KEY") or
                  os.environ.get("FI_GW_STATUS_API_KEY", "")).strip()
    if configured:
        return configured
    home = Path.home()
    for path in (home / ".fi-gateway" / "status_secret",
                 home / ".local" / "state" / "locus" / "status_secret"):
        try:
            if path.is_symlink() or stat.S_IMODE(path.stat().st_mode) & 0o077:
                continue
            value = path.read_text(encoding="utf-8").strip()
            if value:
                return value
        except OSError:
            continue
    return ""


def make_handler(gateway_url: str, status_key: str, page: bytes,
                 dev_page_path: Optional[str] = None):
    class DashboardHandler(BaseHTTPRequestHandler):
        server_version = "LocusDashboard/1"

        def _valid_host(self) -> bool:
            try:
                host = urlsplit("//" + self.headers.get("Host", "")).hostname
                port = urlsplit("//" + self.headers.get("Host", "")).port
                if not host or port != self.server.server_port:
                    return False
                try:
                    return ipaddress.ip_address(host).is_loopback
                except ValueError:
                    return host.lower() == "localhost"
            except ValueError:
                return False

        def _send(self, status: int, payload: bytes, content_type: str):
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(payload)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("X-Frame-Options", "DENY")
            self.send_header("Referrer-Policy", "no-referrer")
            self.send_header("Content-Security-Policy",
                             "default-src 'self'; style-src 'self' 'unsafe-inline'; "
                             "script-src 'self' 'unsafe-inline'; connect-src 'self'; "
                             "img-src 'self' data:; base-uri 'none'; frame-ancestors 'none'")
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(payload)

        def _proxy(self, method: str, path: str, body: bytes = b""):
            headers = {"Accept": "application/json"}
            if status_key:
                headers["X-FI-Gateway-Status-Key"] = status_key
            if body:
                headers["Content-Type"] = "application/json"
            req = Request(gateway_url + path, data=body or None,
                          headers=headers, method=method)
            try:
                with urlopen(req, timeout=8) as response:
                    return response.status, response.read(_MAX_BODY + 1)
            except HTTPError as exc:
                return exc.code, exc.read(_MAX_BODY + 1)
            except (URLError, TimeoutError, OSError) as exc:
                return 502, json.dumps({"error": "gateway_unreachable",
                                        "message": str(getattr(exc, "reason", exc))}).encode()

        def do_GET(self):
            if not self._valid_host():
                self._send(400, b"Invalid Host", "text/plain; charset=utf-8")
                return
            if self.path == "/":
                document = page
                if dev_page_path:
                    try:
                        document = Path(dev_page_path).read_bytes()
                        document = document.replace(
                            b'<html lang="en">',
                            b'<html lang="en" data-dev-reload="1">', 1)
                    except OSError:
                        self._send(500, b"Dashboard source is unavailable",
                                   "text/plain; charset=utf-8")
                        return
                self._send(200, document, "text/html; charset=utf-8")
            elif self.path == "/api/dev-version" and dev_page_path:
                try:
                    stat = os.stat(dev_page_path)
                    version = "%s:%s" % (stat.st_mtime_ns, stat.st_size)
                except OSError:
                    version = "unavailable"
                self._send(200, version.encode(), "text/plain; charset=utf-8")
            elif self.path == "/api/status":
                status, body = self._proxy("GET", "/__fi_gateway_status")
                self._send(status, body[:_MAX_BODY], "application/json; charset=utf-8")
            else:
                self._send(404, b"Not found", "text/plain; charset=utf-8")

        def do_POST(self):
            if not self._valid_host():
                self._send(400, b"Invalid Host", "text/plain; charset=utf-8")
                return
            if self.path != "/api/settings":
                self._send(404, b"Not found", "text/plain; charset=utf-8")
                return
            try:
                length = int(self.headers.get("Content-Length", "-1"))
                if length < 0 or length > _MAX_BODY:
                    raise ValueError("request body must be between 0 and 65536 bytes")
                data = json.loads(self.rfile.read(length))
                if not isinstance(data, dict) or set(data) - {"config", "expected_generation"}:
                    raise ValueError("invalid settings request")
                config = data.get("config", {})
                if not isinstance(config, dict) or set(config) - _RELOADABLE_SETTINGS:
                    raise ValueError("unsupported setting")
                if not config:
                    raise ValueError("choose at least one setting")
                if ("provider_limits" in config
                        and not _valid_provider_limits(config["provider_limits"])):
                    raise ValueError(
                        "provider limits must map provider names to integers from 0 to 512")
                payload = json.dumps(data, separators=(",", ":")).encode()
            except (ValueError, TypeError, json.JSONDecodeError) as exc:
                self._send(400, json.dumps({"error": "invalid_settings",
                                             "message": str(exc)}).encode(),
                           "application/json; charset=utf-8")
                return
            status, body = self._proxy("POST", "/__fi_gateway_reload", payload)
            self._send(status, body[:_MAX_BODY], "application/json; charset=utf-8")

        def log_message(self, _format, *_args):
            # Do not log query strings, headers, request bodies, or credentials.
            return

    return DashboardHandler


def main(argv=None):
    parser = argparse.ArgumentParser(description="Launch the local Locus dashboard")
    parser.add_argument("--gateway", default=os.environ.get(
        "LOCUS_DASHBOARD_GATEWAY", "http://127.0.0.1:18769"))
    parser.add_argument("--bind", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=18800)
    parser.add_argument("--dev", action="store_true",
                        help="serve dashboard.html from the checkout with browser auto-reload")
    args = parser.parse_args(argv)
    if not _loopback_bind(args.bind):
        parser.error("dashboard bind must be a loopback address")
    try:
        gateway_url = _loopback_url(args.gateway)
    except ValueError as exc:
        parser.error(str(exc))
    status_key = _local_status_key()
    page = (Path(__file__).with_name("dashboard.html")).read_bytes()
    class DashboardServer(ThreadingHTTPServer):
        address_family = socket.AF_INET6 if ":" in args.bind else socket.AF_INET

    server = DashboardServer((args.bind, args.port),
                             make_handler(
                                 gateway_url, status_key, page,
                                 dev_page_path=(str(Path(__file__).with_name(
                                     "dashboard.html")) if args.dev else None)))
    server.daemon_threads = True
    print("Locus dashboard: http://%s:%d" % (args.bind, server.server_address[1]), flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
