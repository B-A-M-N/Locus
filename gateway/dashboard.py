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
from urllib.parse import parse_qs, urlsplit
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


def _unique_json_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON property")
        result[key] = value
    return result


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


def _proxy_error(code: str, message: str):
    """A typed local API failure; never return a truncated upstream body."""
    body = json.dumps({
        "error": {"code": code, "message": message, "status": 502},
    }, separators=(",", ":")).encode("utf-8")
    return 502, body


def _validated_json_response(status: int, body: bytes):
    """Bound and validate one gateway API response before forwarding it."""
    if len(body) > _MAX_BODY:
        return _proxy_error(
            "gateway_response_too_large",
            "Gateway response exceeds the dashboard API size limit.",
        )
    try:
        payload = json.loads(body)
    except (UnicodeDecodeError, ValueError, TypeError):
        return _proxy_error(
            "gateway_invalid_response",
            "Gateway returned an invalid JSON response.",
        )
    if not isinstance(payload, dict):
        return _proxy_error(
            "gateway_invalid_response",
            "Gateway returned an invalid JSON response.",
        )
    return status, body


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
                 dev_page_path: Optional[str] = None, *,
                 telemetry=None, asset_dir: Optional[str] = None):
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

        def _same_origin(self) -> bool:
            """Require a browser Origin matching this exact local HTTP origin."""
            origin = self.headers.get("Origin", "")
            host_header = self.headers.get("Host", "")
            if not origin or not host_header:
                return False
            try:
                parsed_origin = urlsplit(origin)
                parsed_host = urlsplit("//" + host_header)
                origin_host = parsed_origin.hostname
                request_host = parsed_host.hostname
                origin_port = parsed_origin.port
                request_port = parsed_host.port
                return bool(
                    parsed_origin.scheme.lower() == "http"
                    and origin_host and request_host
                    and origin_host.lower() == request_host.lower()
                    and origin_port == self.server.server_port
                    and request_port == self.server.server_port
                    and not parsed_origin.username
                    and not parsed_origin.password
                    and parsed_origin.path == ""
                    and not parsed_origin.query
                    and not parsed_origin.fragment
                )
            except ValueError:
                return False

        def _json_content_type(self) -> bool:
            value = self.headers.get("Content-Type", "")
            media_type = value.split(";", 1)[0].strip().lower()
            return media_type == "application/json"

        def _send(self, status: int, payload: bytes, content_type: str):
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(payload)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("X-Frame-Options", "DENY")
            self.send_header("Referrer-Policy", "no-referrer")
            self.send_header("Content-Security-Policy",
                             "default-src 'self'; style-src 'self'; "
                             "script-src 'self'; connect-src 'self'; "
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
                    return _validated_json_response(
                        response.status, response.read(_MAX_BODY + 1))
            except HTTPError as exc:
                return _validated_json_response(
                    exc.code, exc.read(_MAX_BODY + 1))
            except (URLError, TimeoutError, OSError):
                return _proxy_error(
                    "gateway_unreachable",
                    "The gateway could not be reached.",
                )

        def _proxy_text(self, path: str):
            headers = {"Accept": "text/plain"}
            if status_key:
                headers["X-FI-Gateway-Status-Key"] = status_key
            try:
                with urlopen(Request(gateway_url + path, headers=headers), timeout=4) as response:
                    body = response.read(4097)
                    if len(body) > 4096:
                        return 502, "probe response exceeds limit"
                    return response.status, body.decode("utf-8", "replace")
            except HTTPError as exc:
                return exc.code, exc.read(4096).decode("utf-8", "replace")
            except (URLError, TimeoutError, OSError):
                return 0, ""

        def _local_json(self, status: int, payload):
            try:
                body = json.dumps(payload, separators=(",", ":"),
                                  ensure_ascii=True).encode("utf-8")
            except (TypeError, ValueError):
                status, body = _proxy_error("dashboard_serialization_failed",
                                            "Dashboard data could not be serialized.")
            if len(body) > _MAX_BODY:
                status, body = 500, json.dumps({
                    "error": {"code": "dashboard_response_too_large",
                              "message": "Dashboard response exceeds its size limit.",
                              "status": 500}}, separators=(",", ":")).encode()
            self._send(status, body, "application/json; charset=utf-8")

        def _query(self, allowed):
            parsed = urlsplit(self.path)
            values = parse_qs(parsed.query, keep_blank_values=True,
                              max_num_fields=16, strict_parsing=True)
            if set(values) - set(allowed) or any(len(v) != 1 for v in values.values()):
                raise ValueError("unsupported or repeated query parameter")
            return {key: items[0] for key, items in values.items()}

        def _gateway_snapshot(self):
            status_code, status_body = self._proxy("GET", "/__fi_gateway_status")
            try:
                status = json.loads(status_body) if status_code == 200 else {}
            except (ValueError, TypeError):
                status = {}
            live_status, live_body = self._proxy_text("/__fi_gateway_liveness")
            ready_status, ready_body = self._proxy("GET", "/__fi_gateway_readiness")
            try:
                readiness = json.loads(ready_body) if ready_status in (200, 503) else {}
            except (ValueError, TypeError):
                readiness = {}
            return status, status_code == 200, live_status, live_body, ready_status, readiness

        def _telemetry_api(self, path):
            if telemetry is None:
                self._local_json(503, {"error": {"code": "telemetry_unavailable",
                                                   "message": "Dashboard telemetry index is not configured.",
                                                   "status": 503}})
                return
            try:
                query = self._query({"window", "provider", "model", "outcome", "limit", "cursor"})
                window = query.get("window", "15m")
                provider = query.get("provider", "")
                model = query.get("model", "")
                if path == "/api/overview":
                    status, connected, live_code, live_body, ready_code, ready = self._gateway_snapshot()
                    result = telemetry.overview(window=window, gateway_status=status,
                        liveness_status=live_code, liveness_body=live_body,
                        readiness_status=ready_code, readiness=ready,
                        status_connected=connected)
                elif path == "/api/timeseries":
                    result = telemetry.timeseries(window=window, provider=provider, model=model)
                elif path == "/api/requests":
                    result = telemetry.requests(window=window, provider=provider,
                        model=model, outcome=query.get("outcome", ""),
                        limit=query.get("limit", 50), cursor=query.get("cursor", ""))
                elif path.startswith("/api/requests/"):
                    request_id = path[len("/api/requests/"):]
                    result = telemetry.request_detail(request_id)
                elif path == "/api/providers":
                    status, _connected, _live_code, _live_body, ready_code, ready = self._gateway_snapshot()
                    if ready_code not in (200, 503):
                        ready = {"status": "unknown"}
                    result = telemetry.providers(window=window, provider=provider,
                        model=model, readiness=ready, gateway_status=status)
                elif path == "/api/cache":
                    result = telemetry.cache(window=window, provider=provider, model=model)
                elif path == "/api/diagnostics":
                    result = telemetry.diagnostics(window=window, provider=provider, model=model)
                else:
                    self._send(404, b"Not found", "text/plain; charset=utf-8")
                    return
                self._local_json(200, result)
            except KeyError:
                self._local_json(404, {"error": {"code": "request_not_found",
                                                    "message": "Request not found.",
                                                    "status": 404}})
            except (ValueError, OverflowError) as exc:
                self._local_json(400, {"error": {"code": "invalid_query",
                                                    "message": str(exc), "status": 400}})
            except (OSError, TimeoutError):
                self._local_json(503, {"error": {"code": "telemetry_unavailable",
                                                   "message": "Dashboard telemetry is temporarily unavailable.",
                                                   "status": 503}})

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
            elif self.path in ("/static/dashboard.css", "/static/dashboard.js"):
                if not asset_dir:
                    self._send(404, b"Not found", "text/plain; charset=utf-8")
                    return
                filename = "dashboard.css" if self.path.endswith(".css") else "dashboard.js"
                try:
                    asset = (Path(asset_dir) / filename).read_bytes()
                    content_type = "text/css; charset=utf-8" if filename.endswith(".css") else "text/javascript; charset=utf-8"
                    self._send(200, asset, content_type)
                except OSError:
                    self._send(404, b"Not found", "text/plain; charset=utf-8")
            elif self.path == "/api/dev-version" and dev_page_path:
                try:
                    stat = os.stat(dev_page_path)
                    version = "%s:%s" % (stat.st_mtime_ns, stat.st_size)
                except OSError:
                    version = "unavailable"
                self._send(200, version.encode(), "text/plain; charset=utf-8")
            elif self.path == "/api/status":
                status, body = self._proxy("GET", "/__fi_gateway_status")
                self._send(status, body, "application/json; charset=utf-8")
            elif urlsplit(self.path).path.startswith("/api/"):
                self._telemetry_api(urlsplit(self.path).path)
            else:
                self._send(404, b"Not found", "text/plain; charset=utf-8")

        def do_POST(self):
            if not self._valid_host():
                self._send(400, b"Invalid Host", "text/plain; charset=utf-8")
                return
            if self.path != "/api/settings":
                self._send(404, b"Not found", "text/plain; charset=utf-8")
                return
            if not self._same_origin():
                self._send(403, json.dumps({
                    "error": {"code": "same_origin_required",
                              "message": "Settings changes require a same-origin request.",
                              "status": 403},
                }).encode(), "application/json; charset=utf-8")
                return
            if not self._json_content_type():
                self._send(415, json.dumps({
                    "error": {"code": "application_json_required",
                              "message": "Settings changes require application/json.",
                              "status": 415},
                }).encode(), "application/json; charset=utf-8")
                return
            try:
                length = int(self.headers.get("Content-Length", "-1"))
                if length < 0 or length > _MAX_BODY:
                    raise ValueError("request body must be between 0 and 65536 bytes")
                data = json.loads(self.rfile.read(length),
                                  object_pairs_hook=_unique_json_object)
                if not isinstance(data, dict) or set(data) - {"config", "expected_generation"}:
                    raise ValueError("invalid settings request")
                generation = data.get("expected_generation")
                if isinstance(generation, bool) or not isinstance(generation, int) or generation < 0:
                    raise ValueError("expected_generation must be a non-negative integer")
                config = data.get("config", {})
                if not isinstance(config, dict) or set(config) - _RELOADABLE_SETTINGS:
                    raise ValueError("unsupported setting")
                if not config:
                    raise ValueError("choose at least one setting")
                if ("provider_limits" in config
                        and not _valid_provider_limits(config["provider_limits"])):
                    raise ValueError(
                        "provider limits must map provider names to integers from 0 to 512")
                # The browser sends only edited provider keys. Rebuild the
                # replacement map from the authenticated active generation,
                # then let the gateway enforce the generation precondition
                # again at publication time.
                if "provider_limits" in config:
                    status_code, status_body = self._proxy("GET", "/__fi_gateway_status")
                    try:
                        active = json.loads(status_body) if status_code == 200 else {}
                    except (ValueError, TypeError):
                        active = {}
                    settings = active.get("settings") if isinstance(active, dict) else None
                    current = settings.get("provider_limits") if isinstance(settings, dict) else None
                    if active.get("generation") != generation or not isinstance(current, dict):
                        self._send(409, json.dumps({
                            "error": {"code": "generation_conflict",
                                      "message": "Active policy changed or provider limits are unavailable. Refresh before applying edits.",
                                      "status": 409}}, separators=(",", ":")).encode(),
                            "application/json; charset=utf-8")
                        return
                    config["provider_limits"] = {**current, **config["provider_limits"]}
                payload = json.dumps(data, separators=(",", ":")).encode()
            except (ValueError, TypeError, json.JSONDecodeError) as exc:
                self._send(400, json.dumps({"error": "invalid_settings",
                                             "message": str(exc)}).encode(),
                           "application/json; charset=utf-8")
                return
            status, body = self._proxy("POST", "/__fi_gateway_reload", payload)
            self._send(status, body, "application/json; charset=utf-8")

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
    asset_dir = str(Path(__file__).parent)
    page = (Path(asset_dir) / "dashboard.html").read_bytes()
    from gateway.dashboard_data import DashboardData
    from gateway.dashboard_index import SQLiteTelemetryIndex
    telemetry = DashboardData(SQLiteTelemetryIndex())
    class DashboardServer(ThreadingHTTPServer):
        address_family = socket.AF_INET6 if ":" in args.bind else socket.AF_INET

    server = DashboardServer((args.bind, args.port),
                             make_handler(
                                 gateway_url, status_key, page,
                                 dev_page_path=(str(Path(asset_dir) / "dashboard.html") if args.dev else None),
                                 telemetry=telemetry, asset_dir=asset_dir))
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
